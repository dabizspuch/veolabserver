import pymysql
import base64
import json
import logging
import time
from .database_config import DatabaseConfig
from datetime import datetime
from collections import namedtuple
from html import unescape

# Códigos del mensaje de iGEO que se usan para buscar en los mapeos de Veolab.
IGEO_MAPPING_CODES = ('codigoDelegacion', 'codigoGrupoObjetoAnalisis', 'codigoObjetoAnalisis')


# Errores de MySQL ajenos al mensaje, que se arreglan esperando: sin conexión, servidor parándose o saturado, disco lleno,
# solo lectura por mantenimiento, bloqueos e interbloqueos
MYSQL_TEMPORARY_ERRORS = {
    1021, 1040, 1042, 1043, 1053, 1114, 1158, 1159, 1160, 1161, 1203, 1205, 1213, 1226, 1290, 1836,
    2002, 2003, 2005, 2006, 2013, 2055
}


class DatabaseUnavailable(Exception):
    # La base de datos no responde: el mensaje de iGEO no se ha podido tratar y hay que repetirlo, no descartarlo
    pass


def is_unavailable(error):
    # ¿El error es de la base de datos y pasajero, y no del mensaje?
    if isinstance(error, DatabaseUnavailable):
        return True
    if not isinstance(error, pymysql.Error):
        return False
    codigo = error.args[0] if error.args else None
    # Con la conexión ya cerrada, pymysql da InterfaceError(0, '')
    return codigo in MYSQL_TEMPORARY_ERRORS or (isinstance(error, pymysql.err.InterfaceError) and codigo == 0)


def normalize_igeo_codes(payload):
    # iGEO a veces manda los códigos con entidades HTML (p.ej. "TORR-F&amp;Q" en vez
    # de "TORR-F&Q"), y así no coinciden con el mapeo del laboratorio. Se deshace el
    # escapado solo en los códigos de mapeo; el resto del mensaje (y el JSON guardado
    # en OPECJSO) queda tal cual llega.
    def fix(obj):
        for key in IGEO_MAPPING_CODES:
            if isinstance(obj.get(key), str):
                obj[key] = unescape(obj[key])

    fix(payload)
    for objeto in payload.get('objetosAnalisis') or []:
        if isinstance(objeto, dict):
            fix(objeto)
    return payload


def split_references(text):
    # Códigos de iGEO de un mapeo (SYCCREF, TYCCREF): lista separada por comas o por punto y coma, con posibles
    # espacios junto al separador y entidades HTML. Los espacios interiores forman parte del código («OTR-ae 22»)
    return [code.strip() for code in unescape(text or "").replace(';', ',').split(',') if code.strip()]


def sql_references(column):
    # La misma lectura de la lista en SQL, para compararla con FIND_IN_SET. «&amp;» va antes que el punto y coma
    sql = f"REPLACE(REPLACE({column}, '&amp;', '&'), ';', ',')"
    for space in (', ', ', ', ' ,', ' ,'):
        sql = f"REPLACE({sql}, '{space}', ',')"
    return f"TRIM({sql})"


class DatabaseVeolab (object):
    """
    Esta clase permite conectarse a la base de datos de Veolab y realizar
    actualizaciones y consultas concretas necesarias para sincronizar con IGEO. 
    """

    def __init__(self, connection=None, cursor=None, serial=None, division=None):
        self.connection = connection  
        self.cursor = cursor         
        self.serial = serial  # Serie
        self.division = division  # Delegación
        self._col_cache = {}  # Caché de existencia de columnas opcionales (OPECJSO, INFCJSO...)
        self._version_cache = None  # (¿Veolab 3?, momento de la lectura) para las notificaciones
        self._notif_cache = None  # (¿activadas en LABCON.CONBIGE?, momento de la lectura)
        self._sol_cache = None  # (¿las tomas entran como solicitudes? (ACCPAR.PARBIGS), momento de la lectura)
        self._rejected_cache = None  # (¿el Veolab autorizado conoce el estado «rechazado»?, momento de la lectura)
        self.environment = None  # Entorno de iGEO de la conexión (P producción, T pruebas); None: sin separar (antes de la 3.2)
        self.client_warning = None  # Aviso de la última búsqueda de cliente (get_client), si no fue segura

    def connect(self):
        # Conecta a MySQL y crea el cursor. Si no se puede, la conexión queda a None y se lanza el error
        self.connection = None
        self.cursor = None
        db_config = DatabaseConfig()
        db_config.read_config()
        self.connection = pymysql.connect(host=db_config.host,
                                    port=int(db_config.port), 
                                    user=db_config.user,
                                    password=db_config.passwd,
                                    database=db_config.database,
                                    cursorclass=pymysql.cursors.DictCursor,
                                    connect_timeout=20,
                                    # Con la base en otra máquina, un corte de red sin aviso dejaba el hilo esperando
                                    # la respuesta hasta que caducaba TCP (unos 15 minutos). Al vencer da el error
                                    # 2013, que es de los que se reintentan
                                    read_timeout=300,
                                    write_timeout=300)
        self.cursor = self.connection.cursor()

    def open(self):
        # Conecta a la base de datos, prepara el cursor y carga la configuración
        try:
            self.connect()
            # Lee la configuración de serie y delegación
            self.refresh_serial()

        except pymysql.Error as e:
            logging.error(f"Error al establecer la conexión con la base de datos: {e}")
            if self.connection is not None:
                try:
                    self.logdb("ERROR", "Error al establecer la conexión con la base de datos:", e, True)
                except pymysql.Error:
                    pass

    def close(self):
        # Desconecta la base de datos
        try:
            if self.connection is not None:
                self.connection.close()
        except pymysql.Error:
            pass

    def ensure_connection(self):
        try:
            if self.connection is None:
                raise pymysql.Error("Conexión no inicializada")
            self.connection.ping(reconnect=True)
        except pymysql.Error as e:
            logging.warning(f"Conexión perdida. Reintentando... {e}")
            try:
                self.connect()
            except pymysql.Error as error:
                # Sea cual sea la causa, sin conexión no se puede tratar el mensaje
                raise DatabaseUnavailable(str(error)) from error
            self.refresh_serial()

    def column_exists(self, table, column):
        # Comprueba (cacheado) si una columna existe. Sirve para campos opcionales
        # que el usuario puede haber añadido en Veolab (p.ej. OPECJSO, INFCJSO) o no.
        # Lo que existe se recuerda siempre; lo que no, solo una hora: así, cuando el
        # laboratorio actualiza Veolab (p.ej. a la 3.0), el servicio lo nota sin reiniciar.
        key = (table, column)
        cache = self._col_cache.get(key)
        if cache is None or (not cache[0] and time.time() - cache[1] > 3600):
            try:
                self.cursor.execute(
                    "SELECT 1 FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s AND COLUMN_NAME = %s LIMIT 1",
                    (table, column)
                )
                self._col_cache[key] = (self.cursor.fetchone() is not None, time.time())
            except pymysql.Error as e:
                if is_unavailable(e):
                    raise       # No saber si existe no es lo mismo que no existir
                logging.warning(f"No se pudo comprobar la existencia de {table}.{column}: {e}")
                return False
        return self._col_cache[key][0]

    def refresh_serial(self):
        # Resuelve la delegación y la serie a usar para operaciones:
        #   1) PARCIGS (serie configurada para IGEO en ACCPAR), si está informada.
        #   2) Si no, la serie predeterminada de LABOPE (CLTBPRE='T'), igual que la
        #      función DBS_ObtenSeriePredeterminada de Veolab.
        # Se relee en cada alta para no depender del reinicio del servicio cuando
        # cambia la serie predeterminada en Veolab.
        self.cursor.execute("SELECT PARCIGS, PARCIGD FROM ACCPAR WHERE PAR1COD = 1")
        row = self.cursor.fetchone()
        if row is None:
            return
        self.division = row['PARCIGD'] if row['PARCIGD'] is not None else ""
        self.serial = self.environment_serial(row['PARCIGS']) or ""
        if self.serial == "":
            self.cursor.execute(
                "SELECT CLTCSER FROM ACCCLT WHERE DEL3COD = %s AND CLTCTAB = 'LABOPE' AND CLTBPRE = 'T'",
                (self.division, )
            )
            row = self.cursor.fetchone()
            if row is not None:
                self.serial = row['CLTCSER'] if row['CLTCSER'] is not None else ""

    def get_rabbit_config(self):
        # PARCIGE (Veolab 3.2) es el entorno activo; los demás campos son los de su conexión
        entorno = ", PARCIGE" if self.column_exists('ACCPAR', 'PARCIGE') else ""
        query = f"SELECT PARCIGI, PARCIGP, PARCIGV, PARCIGU, PARCIGC, PARNSEC{entorno} FROM ACCPAR WHERE PAR1COD = 1;"
        self.cursor.execute(query)
        row = self.cursor.fetchone()
        return row

    @staticmethod
    def config_environment(rb_config):
        # Entorno de una configuración: P producción o T pruebas. None si la base de datos aún no los separa. Sin elegir
        # en Veolab, se deduce del servidor, como la conversión a la 3.2
        if not rb_config or 'PARCIGE' not in rb_config:
            return None
        if rb_config['PARCIGE'] in ('P', 'T'):
            return rb_config['PARCIGE']
        return 'T' if ".pre." in (rb_config.get('PARCIGI') or "").lower() else 'P'

    def environment_condition(self, column, strict=False):
        # Condición SQL para no mezclar operaciones o solicitudes de un entorno con las del otro. Las que no tienen
        # entorno son anteriores a la 3.2: al buscarlas valen en los dos; con strict (enviar informes, bajas), solo
        # cuentan como de producción
        # Con entorno, la columna existe (la conversión la crea antes que ACCPAR.PARCIGE). No se comprueba: un fallo al
        # hacerlo quitaría la condición y los informes saldrían sin separar
        if self.environment is None:
            return ""
        if self.environment == 'T' and strict:
            return f" AND {column} = 'T'"
        return f" AND ({column} = '{'T' if self.environment == 'T' else 'P'}' OR {column} = '' OR {column} IS NULL)"

    def environment_serial(self, serial):
        # Serie del entorno de esta conexión. Si en Veolab se acaba de cambiar de entorno y el servicio aún no se ha
        # reiniciado, la de ACCPAR ya es la del otro
        if self.environment is None:
            return serial
        self.cursor.execute("SELECT PARCIGE FROM ACCPAR WHERE PAR1COD = 1")
        activo = (self.cursor.fetchone() or {}).get('PARCIGE')
        if not activo or activo == self.environment:
            return serial
        self.cursor.execute("SELECT ENTCSER FROM IGEENT WHERE ENT1COD = %s", (self.environment,))
        row = self.cursor.fetchone()
        return serial if row is None else row['ENTCSER']

    def is_pre_environment(self):
        # Distingue PRE de PRO por el host de RabbitMQ configurado en ACCPAR
        # (p.ej. pdi.pre.igeoapp.com en PRE vs pdi.igeoapp.com en PRO). Solo
        # cambia esta cuenta/conexion entre entornos, no la BD de Veolab.
        # Desde la 3.2 el entorno se elige en Veolab
        if self.environment is not None:
            return self.environment == 'T'
        rb_config = self.get_rabbit_config()
        host = (rb_config or {}).get('PARCIGI') or ""
        return ".pre." in host.lower()

    def get_technical_key(self, table_name):
        # Obtiene la clave técnica para tabla de entrada
        query = """
            SELECT CLTNVAL FROM ACCCLT 
            WHERE DEL3COD = %s AND CLTCTAB = %s AND CLTCSER = %s 
            FOR UPDATE
        """
        self.cursor.execute(query, (self.division, table_name, self.serial))
        row = self.cursor.fetchone()
        
        if row is None:
            next_key = 1
            query = """
                INSERT INTO ACCCLT (CLTNVAL, DEL3COD, CLTCTAB, CLTCSER) 
                VALUES (%s, %s, %s, %s)
            """
        else:
            max_key = row['CLTNVAL']
            next_key = max_key + 1
            query = """
                UPDATE ACCCLT SET CLTNVAL = %s 
                WHERE DEL3COD = %s AND CLTCTAB = %s AND CLTCSER = %s
            """

        val = (next_key, self.division, table_name, self.serial)
        self.cursor.execute(query, val)
        self.connection.commit()
        return next_key 

    def next_igelog_key(self):
        # IGELOG tiene PK (DEL3COD, LOG1COD), SIN serie, y solo lo escribe este servicio.
        # Por eso el contador va por delegación (no por serie, a diferencia de get_technical_key).
        return self.next_division_key('IGELOG', 'LOG1COD', self.division)

    def next_division_key(self, table, key_column, division):
        # Clave técnica por delegación y sin serie (ACCCLT con CLTCSER = ''), la misma que usa
        # DBS_Autoincremento en Veolab para IGELOG, ACCNOT o ACCAVI. Se sincroniza con el
        # máximo real para no colisionar tras restauraciones, cambios de serie o limpiezas.
        self.cursor.execute(
            "SELECT CLTNVAL FROM ACCCLT WHERE DEL3COD = %s AND CLTCTAB = %s AND CLTCSER = '' FOR UPDATE",
            (division, table)
        )
        row = self.cursor.fetchone()
        self.cursor.execute(
            f"SELECT COALESCE(MAX({key_column}), 0) AS maximo FROM {table} WHERE DEL3COD = %s",
            (division,)
        )
        max_real = self.cursor.fetchone()['maximo']
        contador = row['CLTNVAL'] if row is not None else 0
        next_key = max(contador, max_real) + 1
        if row is None:
            self.cursor.execute(
                "INSERT INTO ACCCLT (CLTNVAL, DEL3COD, CLTCTAB, CLTCSER) VALUES (%s, %s, %s, '')",
                (next_key, division, table)
            )
        else:
            self.cursor.execute(
                "UPDATE ACCCLT SET CLTNVAL = %s WHERE DEL3COD = %s AND CLTCTAB = %s AND CLTCSER = ''",
                (next_key, division, table)
            )
        self.connection.commit()
        return next_key

    def end_transaction(self):
        # Cierra la transacción abierta por las consultas. En REPEATABLE READ sin autocommit, un SELECT posterior al
        # último commit deja fijada una foto de la base: el mensaje siguiente leería la configuración (serie,
        # delegación, solicitudes) y las operaciones tal como estaban entonces, aunque hayan pasado horas
        self.rollback()

    def rollback(self):
        # Deshace lo que haya quedado a medias del mensaje en curso (p. ej. un alta que falla entre un INSERT y el
        # siguiente). Sin esto, el registro del error en IGELOG, que confirma la transacción, lo dejaría grabado:
        # una solicitud sin líneas o una operación sin parte de sus tablas.
        try:
            if self.connection is not None:
                self.connection.rollback()
        except pymysql.Error as e:
            logging.warning(f"No se pudo deshacer la transacción en curso: {e}")

    def logdb(self, command, text, details, commit=False):
        val = None
        try:
            cod = self.next_igelog_key()
            query = """
                INSERT INTO IGELOG (DEL3COD, LOG1COD, LOGTFEC, LOGCTIP, LOGCDES, LOGCDET) 
                VALUES (%s, %s, %s, %s, %s, %s)
            """
            dateReg = datetime.now().strftime('%Y/%m/%d %H:%M:%S')
            str_details = str(details).replace("\n", "").replace("\t", "")
            val = (self.division, cod, dateReg, command, text, str_details)
            self.cursor.execute(query, val)
            if commit:
                self.connection.commit()

            # Logging con nivel según el tipo de comando
            fecha = time.strftime('%d/%m/%y')
            mensaje = f"{text} {fecha} - {details}"
            if command == "ERROR":
                logging.error(mensaje)
            elif command == "WARNING":
                logging.warning(mensaje)
            else:
                logging.info(mensaje)

        except pymysql.Error as e:
            import traceback
            logging.error(f"Error al registrar en log de base de datos: {e}")
            logging.error(f"Intento de insertar: {val}")
            logging.error(traceback.format_exc())            
            # Un interbloqueo deshace toda la transacción: si se sigue, se confirmaría un alta que ya no está
            if is_unavailable(e):
                raise


    # Notificación de Veolab para los errores al recibir muestras (ACCNOT.NOTCTIP = 'G').
    # Solo la entiende Veolab 3: en 2.x el aviso se borraría sin mostrarse, así que en esas
    # bases de datos no se crea y el único canal sigue siendo IGELOG.
    NOTIF_IGEO_ERROR = 'G'
    AVISO_NOTIFICACION = 'N'
    FUNCION_RECEPCION = 'LAB_REC'

    def purge_log(self, months=12):
        # Borra de IGELOG lo anterior a los meses dados, por tandas para no retener la tabla. El servicio anota al menos
        # una fila por mensaje y dos por informe, y nada lo vaciaba salvo el botón de Configurar iGEO. Devuelve las borradas
        total = 0
        for _ in range(50):
            borradas = self.cursor.execute(
                "DELETE FROM IGELOG WHERE LOGTFEC < DATE_SUB(NOW(), INTERVAL %s MONTH) LIMIT 5000", (int(months),)
            )
            self.connection.commit()
            total += borradas
            if borradas < 5000:
                break
        return total

    def supports_notifications(self):
        # Veolab deja ACCPAR.PARCVBD = '3.0' al terminar la actualización. Se relee cada
        # hora para que el cliente que actualice empiece a recibir avisos sin reiniciar.
        ahora = time.time()
        if self._version_cache is None or ahora - self._version_cache[1] > 3600:
            soporta = False
            try:
                self.cursor.execute("SELECT PARCVBD FROM ACCPAR WHERE PAR1COD = 1")
                row = self.cursor.fetchone()
                version = ((row or {}).get('PARCVBD') or "").strip()
                soporta = int(version.split('.')[0]) >= 3
            except Exception as e:
                if is_unavailable(e):
                    raise       # Se repetirá: no se da por 2.x durante una hora
                # Ante cualquier duda (versión ilegible...) se comporta como 2.x
                soporta = False
            self._version_cache = (soporta, ahora)
        return self._version_cache[0]

    def notifications_enabled(self):
        # Además de ser Veolab 3, el laboratorio puede desactivarlas en Configurar
        # notificaciones (LABCON.CONBIGE). Se relee cada 5 minutos para que el cambio de
        # la casilla se note sin reiniciar el servicio.
        if not self.supports_notifications():
            return False
        ahora = time.time()
        if self._notif_cache is None or ahora - self._notif_cache[1] > 300:
            activadas = False
            try:
                self.cursor.execute("SELECT CONBIGE FROM LABCON WHERE CON1COD = 1")
                row = self.cursor.fetchone()
                activadas = (row or {}).get('CONBIGE') == 'T'
            except Exception:
                # Sin el campo (BD sin actualizar del todo) se consideran desactivadas
                activadas = False
            self._notif_cache = (activadas, ahora)
        return self._notif_cache[0]

    def clear_reception_notifications(self, reference, operation=None, commit=False):
        # Quita la notificación de error de una muestra. Con operación se busca por ella;
        # sin operación, por el código de la muestra al principio del texto.
        if operation is not None:
            condicion = "ACCNOT.OPE2DEL = %s AND ACCNOT.OPE2SER = %s AND ACCNOT.OPE2COD = %s"
            params = tuple(operation)
        elif reference:
            patron = reference.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            condicion = "ACCNOT.OPE2COD IS NULL AND ACCNOT.NOTCAVI LIKE %s"
            params = (patron + ": %",)
        else:
            return
        # Primero se buscan por el índice de tipo: lo normal es que no haya ninguna y así
        # no se bloquean ACCNOT ni ACCAVI con cada mensaje recibido.
        self.cursor.execute(
            f"SELECT DEL3COD, NOT1COD FROM ACCNOT WHERE ACCNOT.NOTCTIP = %s AND {condicion}",
            (self.NOTIF_IGEO_ERROR,) + params
        )
        claves = [(row['DEL3COD'], row['NOT1COD']) for row in self.cursor.fetchall()]
        for clave in claves:
            self.cursor.execute(
                "DELETE FROM ACCAVI WHERE NOT2DEL = %s AND NOT2COD = %s AND AVICTIP = %s",
                clave + (self.AVISO_NOTIFICACION,)
            )
            self.cursor.execute("DELETE FROM ACCNOT WHERE DEL3COD = %s AND NOT1COD = %s", clave)
        if commit and claves:
            self.connection.commit()

    def notify_reception_error(self, reference, text, operation=None):
        # Notifica a los usuarios con escritura en Recepción, igual que reparte Veolab las
        # notificaciones de cartas de control. Sustituye a la anterior de la misma muestra
        # para no acumular avisos con cada reenvío. Nunca interrumpe el proceso del
        # mensaje: si falla, queda el rastro en IGELOG.
        try:
            if not self.notifications_enabled():
                return
            self.clear_reception_notifications(reference, operation)
            self.cursor.execute(
                "SELECT ACCUSU.DEL3COD, ACCUSU.USU1COD FROM ACCUSU "
                "LEFT JOIN ACCPYF ON (ACCUSU.PER2DEL = ACCPYF.DEL3COD AND ACCUSU.PER2COD = ACCPYF.PER3COD) "
                "WHERE ACCPYF.FUN3COD = %s AND (ACCPYF.PYFNACC MOD 4) = 3 AND ACCUSU.USUNTIP = 0 "
                "AND (ACCUSU.USUBBAJ IS NULL OR ACCUSU.USUBBAJ <> 'T')",
                (self.FUNCION_RECEPCION,)
            )
            usuarios = self.cursor.fetchall()
            # Siempre "muestra: error" (aunque no haya muestra): Veolab separa así las dos columnas
            texto = f"{reference}: {text}"[:255]
            ope = tuple(operation) if operation is not None else (None, None, None)
            for usuario in usuarios:
                delegacion = usuario['DEL3COD'] or ""
                cod_not = self.next_division_key('ACCNOT', 'NOT1COD', delegacion)
                self.cursor.execute(
                    "INSERT INTO ACCNOT (DEL3COD, NOT1COD, NOTTFEC, NOTCTIP, NOTCAVI, USU2DEL, USU2COD, "
                    "OPE2DEL, OPE2SER, OPE2COD) VALUES (%s, %s, NOW(), %s, %s, %s, %s, %s, %s, %s)",
                    (delegacion, cod_not, self.NOTIF_IGEO_ERROR, texto, delegacion, usuario['USU1COD']) + ope
                )
                cod_avi = self.next_division_key('ACCAVI', 'AVI1COD', delegacion)
                self.cursor.execute(
                    "INSERT INTO ACCAVI (DEL3COD, AVI1COD, AVITFEC, AVICTIP, USU2DEL, USU2COD, NOT2DEL, NOT2COD) "
                    "VALUES (%s, %s, NOW(), %s, %s, %s, %s, %s)",
                    (delegacion, cod_avi, self.AVISO_NOTIFICACION, delegacion, usuario['USU1COD'], delegacion, cod_not)
                )
            self.connection.commit()
        except Exception as e:
            logging.error(f"No se pudo crear la notificación de error de recepción de {reference}: {e}")

    def get_client(self, client_igeo, codigo_delegacion=None):
        # Obtiene el código del cliente según Veolab. Si el mismo Id. iGEO
        # (CLICIGC) está repetido en varios clientes, se desambigua por
        # CLICSUB (código de delegación, opcional) cuando el mensaje trae
        # codigoDelegacion y ese cliente tiene CLICSUB informado. Si hay varios y
        # ninguno casa, se usa el primero, como siempre, pero client_warning lleva el
        # aviso: la muestra puede haber quedado en el cliente equivocado.
        self.client_warning = None
        has_clicsub = self.column_exists('SINCLI', 'CLICSUB')
        if has_clicsub:
            query = "SELECT DEL3COD, CLI1COD, CLICSUB FROM SINCLI WHERE CLICIGC = %s"
        else:
            query = "SELECT DEL3COD, CLI1COD FROM SINCLI WHERE CLICIGC = %s"
        self.cursor.execute(query, (client_igeo, ))
        rows = self.cursor.fetchall()
        if not rows:
            return "", ""
        if has_clicsub and codigo_delegacion:
            for row in rows:
                if row['CLICSUB'] and row['CLICSUB'] == codigo_delegacion:
                    return row['DEL3COD'], row['CLI1COD']
        row = rows[0]
        if len(rows) > 1:
            motivo = f"delegación {codigo_delegacion} sin asignar a ninguno" if codigo_delegacion \
                else "el mensaje no trae delegación"
            self.client_warning = (f"Cliente dudoso (SINCLI.CLICSUB): {len(rows)} clientes con el Id. {client_igeo} y "
                                   f"{motivo}; se ha usado {row['CLI1COD']}")
        return row['DEL3COD'], row['CLI1COD']

    def describe_client(self, client_igeo, payload, div_client, cod_client):
        # Empresa y delegación de iGEO de una muestra y, si se conoce, su cliente en Veolab, para los avisos
        texto = f"Empresa iGEO {client_igeo}"
        if payload.get('codigoDelegacion'):
            texto += f", delegación {payload['codigoDelegacion']}"
        if cod_client != "":
            self.cursor.execute("SELECT CLICNOM FROM SINCLI WHERE DEL3COD = %s AND CLI1COD = %s", (div_client, cod_client))
            nombre = (self.cursor.fetchone() or {}).get('CLICNOM') or ""
            texto += f": {cod_client} {nombre}".rstrip()
            if self.client_warning:
                texto += " (dudoso)"
        return texto

    def get_service(self, service_igeo, div_client, cod_client):
        # Obtiene datos del servicio buscando por el mapeo de cliente. Aplica el
        # precio especial por cliente (LABSYC) igual que Veolab
        # (FAC_ObtenerPrecioServicio): si el cliente no tiene precio/descuento
        # propio, usa el del servicio. También devuelve la normativa del
        # servicio (LABSER.NOR2DEL/NOR2COD) para resolver la leyenda RESCNOR.
        # SYCCREF admite varios códigos de grupo (sql_references), como TYCCREF en las
        # técnicas; si el código coincide entero con el de un servicio, ese tiene preferencia.
        query = f"""
            SELECT LABSER.DEL3COD, LABSER.SER1COD, LABSER.SERNPRE, LABSER.SERCDTO, LABSER.TIO2DEL, LABSER.TIO2COD, LABSER.MAT2DEL, LABSER.MAT2COD,
                LABSER.NOR2DEL, LABSER.NOR2COD, LABSYC.SYCNPRE, LABSYC.SYCCDTO
            FROM LABSYC
            LEFT JOIN LABSER ON (LABSYC.SER3DEL = LABSER.DEL3COD AND LABSYC.SER3COD = LABSER.SER1COD)
            WHERE (LABSYC.SYCCREF = %s OR FIND_IN_SET(%s, {sql_references('LABSYC.SYCCREF')}) > 0)
                AND LABSYC.CLI3DEL = %s AND LABSYC.CLI3COD = %s
            ORDER BY (LABSYC.SYCCREF = %s) DESC, LABSYC.SER3DEL, LABSYC.SER3COD
        """
        self.cursor.execute(query, (service_igeo, service_igeo, div_client, cod_client, service_igeo))
        row = self.cursor.fetchone()
        if row is not None:
            precio = row['SYCNPRE'] if row['SYCNPRE'] else row['SERNPRE']
            descuento = row['SYCCDTO'] if row['SYCCDTO'] else row['SERCDTO']
            return (
                row['DEL3COD'],
                row['SER1COD'],
                precio,
                descuento,
                row['TIO2DEL'],
                row['TIO2COD'],
                row['MAT2DEL'],
                row['MAT2COD'],
                row['NOR2DEL'],
                row['NOR2COD']
            )
        else:
            return ("", "", 0, "", "", 0, "", 0, "", "")

    def get_parameter(self, parameter_igeo, div_client, cod_client, div_nor="", cod_nor=""):
        # Obtiene datos de la técnica buscando por el id de IGEO. Aplica el
        # precio especial por cliente (LABTYC) igual que Veolab
        # (FAC_ObtenerPrecioTecnica), y resuelve RESCNOR igual que
        # AcumulaGrabarTecnicas: usa la leyenda de la normativa del servicio
        # (LABTYN.TYNCVAL) si existe, si no la genérica de la técnica (TECCNOR).
        query = f"""
            SELECT LABTEC.DEL3COD, LABTEC.TEC1COD, LABTEC.TECCNOM, LABTEC.TECCNOI, LABTEC.TECBCUR, LABTEC.TECDACR, LABTEC.TECCPAR,
                LABTEC.TECCABR, LABTEC.TECCCAS, LABTEC.TECNPRE, LABTEC.TECCDTO, LABTEC.TECCUNI, LABTEC.TECCLEY, LABTEC.TECCMET,
                LABTEC.TECCMEA,
                CASE WHEN LABTYN.TYNCVAL <> '' THEN LABTYN.TYNCVAL ELSE LABTEC.TECCNOR END AS TECCNOR,
                LABTEC.TECNTIE, LABTEC.TECCLIM, LABTEC.TECCMIN, LABTEC.TECCINC, LABTEC.TECCINS,
                LABTEC.TECBEXP, LABTEC.SEC2DEL, LABTEC.SEC2COD,
                LABTYC.TYCNPRE, LABTYC.TYCCDTO
            FROM LABTYC
            LEFT JOIN LABTEC ON (LABTYC.TEC3DEL = LABTEC.DEL3COD AND LABTYC.TEC3COD = LABTEC.TEC1COD)
            LEFT JOIN LABTYN ON (LABTYN.TEC3DEL = LABTEC.DEL3COD AND LABTYN.TEC3COD = LABTEC.TEC1COD
                AND LABTYN.NOR3DEL = %s AND LABTYN.NOR3COD = %s)
            WHERE FIND_IN_SET(%s, {sql_references('LABTYC.TYCCREF')}) > 0
                AND LABTYC.CLI3DEL = %s
                AND LABTYC.CLI3COD = %s
        """
        self.cursor.execute(query, (div_nor, cod_nor, parameter_igeo, div_client, cod_client))
        row = self.cursor.fetchone()
        if row is None:
            return None
        tyc_precio = row.pop('TYCNPRE')
        tyc_descuento = row.pop('TYCCDTO')
        row['TECNPRE'] = tyc_precio if tyc_precio else row['TECNPRE']
        row['TECCDTO'] = tyc_descuento if tyc_descuento else row['TECCDTO']
        return row

    def get_parameters_op(self, division, serial, code_op):
        # Obtiene la lista de técnicas de la operación de entrada
        query = """
            SELECT RESCNOM, RESCREF, RESCMET, RESCMIN, CORCVAL, RESCUNI 
            FROM LABRES 
            LEFT JOIN LABCOR ON (LABRES.OPE3DEL = LABCOR.OPE3DEL 
                AND LABRES.OPE3SER = LABCOR.OPE3SER 
                AND LABRES.OPE3COD = LABCOR.OPE3COD 
                AND LABRES.TEC3DEL = LABCOR.TEC3DEL 
                AND LABRES.TEC3COD = LABCOR.TEC3COD)
            WHERE LABRES.OPE3DEL = %s AND LABRES.OPE3SER = %s AND LABRES.OPE3COD = %s AND COR1COD = 1
        """
        self.cursor.execute(query, (division, serial, code_op))
        rows = self.cursor.fetchall()
        return rows

    def get_analyst(self, division, code):
        # Obtiene el código del primer analista asignado a la técnica
        query = "SELECT EMP3DEL, EMP3COD FROM LABTYE WHERE TEC3DEL = %s AND TEC3COD = %s"
        self.cursor.execute(query, (division, code))
        row = self.cursor.fetchone()
        return row

    def get_breakdown_type(self):
        # Obtiene el tipo de desglose configurado en Veolab
        query = "SELECT CONCTID FROM LABCON WHERE CON1COD = 1"
        self.cursor.execute(query)        
        row = self.cursor.fetchone()
        if row is not None:
            return row['CONCTID']
        else:
            return ""        

    def get_operations_to_delete(self, reference_op, client_igeo, codigo_delegacion=None, igeo_id=None):
        # Operaciones de una toma que iGEO da de baja: por el id inmutable de iGEO (OPECIDG) y, solo si ninguna lo
        # tiene, por referencia + cliente entre las que no guardaron id. Devuelve una lista (vacía si no hay)
        columnas = "SELECT DEL3COD, OPE1SER, OPE1COD, OPENEST, OPECIGE FROM LABOPE "
        entorno = self.environment_condition('LABOPE.OPECIGO', strict=True)
        if igeo_id is not None and str(igeo_id).strip() != "":
            self.cursor.execute(columnas + "WHERE OPECIDG = %s" + entorno, (igeo_id,))
            rows = list(self.cursor.fetchall())
            if rows:
                return rows
        if not reference_op:
            return []
        div_client, cod_client = self.get_client(client_igeo, codigo_delegacion)
        self.cursor.execute(
            columnas + "WHERE OPECREF = %s AND CLI2DEL = %s AND CLI2COD = %s "
            "AND (OPECIDG IS NULL OR OPECIDG = 0) AND OPECIGE IN ('R', 'E', 'X')" + entorno,
            (reference_op, div_client, cod_client)
        )
        return list(self.cursor.fetchall())

    def get_report_group_code(self, row):
        # Código del grupo de análisis para el informe: el que pidió iGEO (mensaje guardado en OPECJSO). El del
        # mapeo (SYCCREF) puede ser una lista de códigos separados por comas, que iGEO no entendería
        codigo = self.get_requested_group_code(row)
        if codigo:
            return codigo
        codigos = split_references(row['SYCCREF'])
        if not codigos:
            return row['SYCCREF']
        if len(codigos) > 1:
            # Sin el mensaje no se sabe cuál de los códigos se pidió: va el primero, nunca la lista
            logging.warning(f"Grupo de {row['OPECREF']} con varios códigos y sin mensaje de iGEO guardado: {row['SYCCREF']}")
        return codigos[0]

    def get_requested_group_code(self, row):
        # Código del grupo que pidió iGEO, leído del mensaje guardado en la operación; None si no se conserva
        if self.column_exists('LABOPE', 'OPECJSO'):
            self.cursor.execute(
                "SELECT OPECJSO FROM LABOPE WHERE DEL3COD = %s AND OPE1SER = %s AND OPE1COD = %s",
                (row['OPE1DEL'], row['OPE1SER'], row['OPE1COD'])
            )
            guardado = (self.cursor.fetchone() or {}).get('OPECJSO')
            if guardado:
                try:
                    datos = normalize_igeo_codes(json.loads(guardado)['datos'])
                    codigo = datos.get('codigoGrupoObjetoAnalisis')
                    if not codigo:
                        objetos = datos.get('objetosAnalisis') or []
                        codigo = objetos[0].get('codigoGrupoObjetoAnalisis') if objetos else None
                    if codigo:
                        return codigo
                except (ValueError, KeyError, TypeError, AttributeError) as e:
                    logging.warning(f"No se pudo leer el grupo del mensaje de iGEO de {row['OPECREF']}: {e}")
        return None

    def choose_report_row(self, rows):
        # De las filas de una operación (una por informe enviado y por servicio, el informe más reciente primero) se
        # queda con el informe más reciente y, si la operación tiene varios servicios, con el que pidió iGEO: el
        # nombre del grupo que se devuelve es el suyo y no el de un servicio añadido después en el laboratorio
        informe = (rows[0]['INF1DEL'], rows[0]['INF1SER'], rows[0]['INF1COD'])
        candidatas = [row for row in rows if (row['INF1DEL'], row['INF1SER'], row['INF1COD']) == informe]
        if len(candidatas) > 1:
            pedido = self.get_requested_group_code(candidatas[0])
            if pedido:
                pedido = str(pedido).strip().casefold()
                for row in candidatas:
                    if pedido in [codigo.casefold() for codigo in split_references(row['SYCCREF'])]:
                        return row
            # Sin mensaje guardado o sin coincidencia: el primer servicio que tenga código de iGEO para el cliente
            for row in candidatas:
                if split_references(row['SYCCREF']):
                    return row
        return candidatas[0]

    def get_report_document(self, division, serial, code_inf):
        # Obtiene el último PDF del informe que no está en la papelera. Veolab
        # manda a la papelera con DIR2COD = 0 pero deja la fila en DOCFAT, así
        # que al reexportar conviven el documento viejo y el nuevo.
        query = """
            SELECT DEL3COD, FAT1COD, FATCNOM, VER2COD FROM DOCFAT
            WHERE DEL3COD = %s AND INF2SER = %s AND INF2COD = %s
              AND COALESCE(DIR2COD, -1) <> 0
              AND LOWER(FATCTIP) LIKE '%%pdf'
            ORDER BY FATTMOD DESC, FAT1COD DESC
            LIMIT 1
        """
        self.cursor.execute(query, (division, serial, code_inf))
        return self.cursor.fetchone()

    def get_document_pdf(self, document):
        # Obtiene el contenido en PDF en base 64 de la versión actual del documento
        if document is None:
            return ""
        query = """
            SELECT BLOLCON, BLONTAM FROM DOCBLO
            WHERE DEL3COD = %s AND FAT3COD = %s AND VER3COD = %s
            ORDER BY BLO1COD
        """
        self.cursor.execute(query, (document['DEL3COD'], document['FAT1COD'], document['VER2COD']))
        rows = self.cursor.fetchall()
        blob = b""
        for row in rows:
            chunk = row['BLOLCON']
            size = row['BLONTAM']
            blob += chunk[:size]  
        
        return base64.b64encode(blob).decode('utf8')

    def get_report_rows(self):
        # Una fila por operación con informe pendiente de enviar a iGEO. El informe se construye después, de uno en
        # uno (build_report): con todos en memoria, cada uno con su PDF, un reenvío múltiple ocupaba cientos de MB
        # y, mientras se construían, no se atendía la conexión de RabbitMQ
        query = """
            SELECT DISTINCT LABOPE.DEL3COD AS OPE1DEL, OPE1COD, OPE1SER, OPECREF, OPECDES, 
                OPEDREG, OPETREC, OPECOBS, LABOPE.CLI2DEL, LABOPE.CLI2COD, OPECTEM, OPECENV, 
                OPECLUR, OPECCAN, OPECREC, OPECTIP, OPENPRE, OPECDTO, OPECTEC, OPEBFAB, OPECTID, 
                LABOPE.TIO2DEL, LABOPE.TIO2COD, LABOPE.MAT2DEL, LABOPE.MAT2COD, OPEDINI, OPEDFIN, 
                OPECIDG, SINCLI.CLICIGC, SINCLI.CLICCIG, LABSER.SERCNOM, LABSYC.SYCCREF, 
                LABINF.DEL3COD AS INF1DEL, INF1SER, INF1COD, LABINF.INFDENV
            FROM LABOPE
            LEFT JOIN SINCLI ON (LABOPE.CLI2DEL = SINCLI.DEL3COD
                AND LABOPE.CLI2COD = SINCLI.CLI1COD)
            LEFT JOIN LABIYO ON (LABOPE.DEL3COD = LABIYO.OPE3DEL 
                AND LABOPE.OPE1SER = LABIYO.OPE3SER 
                AND LABOPE.OPE1COD = LABIYO.OPE3COD)
            LEFT JOIN LABINF ON (LABIYO.INF3DEL = LABINF.DEL3COD 
                AND LABIYO.INF3SER = LABINF.INF1SER 
                AND LABIYO.INF3COD = LABINF.INF1COD) 
            LEFT JOIN LABOYS ON (LABOPE.DEL3COD = LABOYS.OPE3DEL
                AND LABOPE.OPE1SER = LABOYS.OPE3SER
                AND LABOPE.OPE1COD = LABOYS.OPE3COD)
            LEFT JOIN LABSER ON (LABOYS.SER3DEL = LABSER.DEL3COD
                AND LABOYS.SER3COD = LABSER.SER1COD)
            LEFT JOIN LABSYC ON (LABSER.DEL3COD = LABSYC.SER3DEL 
                AND LABSER.SER1COD = LABSYC.SER3COD 
                AND LABOPE.CLI2DEL = LABSYC.CLI3DEL 
                AND LABOPE.CLI2COD = LABSYC.CLI3COD)
            WHERE LABOPE.OPECIGE = 'R' AND LABINF.INFDENV IS NOT NULL
        """
        # Solo los del entorno de esta conexión: un informe nunca sale hacia el entorno del que no vino la toma
        query += self.environment_condition('LABOPE.OPECIGO', strict=True)
        # Como en Veolab: ni los enlaces históricos de la operación ni los informes sustituidos. Sin esto, al reenviar
        # una operación cuyo informe nuevo aún no tenía fecha de envío salía el PDF del sustituido y quedaba enviada
        if self.column_exists('LABIYO', 'IYOBHIS'):
            query += " AND (LABIYO.IYOBHIS IS NULL OR LABIYO.IYOBHIS <> 'T')"
        if self.column_exists('LABINF', 'INFBSUS'):
            query += " AND (LABINF.INFBSUS IS NULL OR LABINF.INFBSUS <> 'T')"
        # El informe enviado más reciente primero: de cada operación solo sale uno (ver abajo)
        query += " ORDER BY LABOPE.DEL3COD, OPE1SER, OPE1COD, LABINF.INFDENV DESC, INF1SER DESC, INF1COD DESC"
        self.cursor.execute(query)
        rows = self.cursor.fetchall()
        chosen = []
        # Un mensaje por operación y ciclo: con varios informes enviados, o con varios servicios en la operación,
        # salía la misma muestra varias veces y iGEO se quedaba con el último que le llegara
        operations = {}
        for row in rows:
            operations.setdefault((row['OPE1DEL'], row['OPE1SER'], row['OPE1COD']), []).append(row)
        for operation_rows in operations.values():
            try:
                chosen.append(self.choose_report_row(operation_rows))
            except Exception as e:
                logging.error(
                    f"Error al elegir el informe de la operación {operation_rows[0].get('OPECREF')}: {e}. "
                    f"Se omite esa muestra y se continúa con el resto."
                )
        return chosen

    def get_reports(self):
        # Todos los informes pendientes ya construidos. El servicio no lo usa (ver get_report_rows)
        include_pdf_json = self.is_pre_environment()
        reports = []
        for row in self.get_report_rows():
            try:
                reports.append(self.build_report(row, include_pdf_json))
            except Exception as e:
                logging.error(
                    f"Error al construir el informe de la operación {row.get('OPECREF')}: {e}. "
                    f"Se omite esa muestra y se continúa con el resto."
                )
        return reports

    def build_report(self, row, include_pdf_json=False):
        # Construye el dict de un informe a partir de una fila de get_reports.
        # Aislado para que un fallo en una muestra (p.ej. fecha nula) no tumbe todo el lote.
        # include_pdf_json: en PRE se guarda pdfAnalitica tambien en INFCJSO (para
        # poder inspeccionar el JSON completo que recibiria IGEO); en PRO se sigue
        # omitiendo para no engordar la BD con PDFs en base64.
        def fmt_dt(value):
            return value.strftime('%d/%m/%Y %H:%M:%S') if value else None

        def to_int(value):
            # IGEO espera empresaId numérico, pero CLICIGC se guarda como varchar.
            if value is None or str(value).strip() == "":
                return None
            try:
                return int(value)
            except (TypeError, ValueError):
                logging.warning(f"empresaId no numérico ({value!r}) en la operación {row['OPECREF']}; se envía tal cual")
                return value

        report = {}
        report['tipoEntidadIgeo'] = "ANALITICA"
        report['idEntidadIgeo'] = row['OPECIDG']
        report['codigoEntidadIgeo'] = row['OPECREF']
        report['comando'] = "UPDATE"
        report['fecha'] = datetime.now().date().strftime('%d/%m/%Y %H:%M:%S')

        report['datos'] = {}
        report['datos']['id'] = row['OPECIDG']
        report['datos']['codigoMuestra'] = row['OPECREF']
        report['datos']['muestra'] = row['OPECDES']
        report['datos']['fechaCreacion'] = fmt_dt(row['OPETREC'])
        report['datos']['observaciones'] = row['OPECOBS']
        report['datos']['fechaInicioMuestra'] = fmt_dt(row['OPEDINI'])
        report['datos']['fechaFinMuestra'] = fmt_dt(row['OPEDFIN'])
        report['datos']['lugarRecogidaMuestra'] = row['OPECLUR']
        report['datos']['temperatura'] = row['OPECTEM']
        report['datos']['tipoEnvase'] = row['OPECENV']
        report['datos']['codigoGrupoObjetoAnalisis'] = self.get_report_group_code(row)
        report['datos']['grupoObjetoAnalisis'] = row['SERCNOM']
        report['datos']['volumenMuestra'] = row['OPECCAN']
        report['datos']['transportista'] = row['OPECREC']

        report['datos']['objetosAnalisis'] = []
        tec_rows = self.get_parameters_op(row['OPE1DEL'], row['OPE1SER'], row['OPE1COD'])
        for tec_row in tec_rows:
            # Sin código de iGEO (técnica añadida en el laboratorio que iGEO no pidió) no se devuelve: con
            # codigoObjetoAnalisis null iGEO no recogía los resultados del informe (LabTecnic, 26-05-2026)
            if not tec_row['RESCREF']:
                logging.info(f"Técnica sin código de iGEO no enviada en {row['OPECREF']}: {tec_row['RESCNOM']}")
                continue
            objeto_analisis = {
                'objetoAnalisis': tec_row['RESCNOM'],
                'codigoObjetoAnalisis': tec_row['RESCREF'],
                'metodo': tec_row['RESCMET'],
                'minimo': tec_row['RESCMIN'],
                'resultado': tec_row['CORCVAL'],
                'unidadDeMedida': tec_row['RESCUNI']
            }
            report['datos']['objetosAnalisis'].append(objeto_analisis)

        document = self.get_report_document(row['INF1DEL'], row['INF1SER'], row['INF1COD'])
        report['datos']['nombreDocumento'] = document['FATCNOM'] if document else None
        report['datos']['pdfAnalitica'] = self.get_document_pdf(document)
        report['empresaId'] = to_int(row['CLICIGC'])

        # Autodefinibles
        query_aut = """
            SELECT AUT3DEL, AUT3COD, OYACVAL, AUTCNOM FROM LABOYA
                LEFT JOIN LABAUT ON (LABOYA.AUT3DEL = LABAUT.DEL3COD AND LABOYA.AUT3COD = LABAUT.AUT1COD)
                WHERE OPE3DEL = %s AND OPE3SER = %s AND OPE3COD = %s
        """
        self.cursor.execute(query_aut, (row['OPE1DEL'], row['OPE1SER'], row['OPE1COD']))
        rows_selfdefining = self.cursor.fetchall()

        for row_selfdefining in rows_selfdefining:
            if row_selfdefining['AUTCNOM'] is not None:
                field_selfdefining = self.get_field_selfdefining(row_selfdefining['AUTCNOM'])
                report['datos'][field_selfdefining] = row_selfdefining['OYACVAL']

        # Guarda el JSON que se envía a IGEO si el usuario ha añadido la columna
        # INFCJSO en LABINF (opcional). En este punto report aún no lleva la
        # clave 'cola', así que coincide con el mensaje que se envía a la cola.
        # El PDF se omite salvo en PRE (include_pdf_json), donde interesa ver
        # el JSON completo tal cual se envía a IGEO.
        if row['INF1COD'] is not None and self.column_exists('LABINF', 'INFCJSO'):
            try:
                envio = dict(report)
                if include_pdf_json:
                    envio['datos'] = dict(report['datos'])
                else:
                    envio['datos'] = {k: v for k, v in report['datos'].items() if k != 'pdfAnalitica'}
                # El visor de JSON de Veolab espera saltos de línea CRLF; json.dumps
                # solo pone \n, así que se normaliza en json_for_viewer.
                json_envio = self.json_for_viewer(envio)
                self.cursor.execute(
                    "UPDATE LABINF SET INFCJSO = %s WHERE DEL3COD = %s AND INF1SER = %s AND INF1COD = %s",
                    (json_envio, row['INF1DEL'], row['INF1SER'], row['INF1COD'])
                )
                self.connection.commit()
            except Exception as e:
                logging.warning(f"No se pudo guardar INFCJSO de la operación {row['OPECREF']}: {e}")

        report['cola'] = row['CLICCIG']
        # Clave de la operación, para marcarla como enviada; como la cola, no forma parte del mensaje
        report['operacion'] = (row['OPE1DEL'], row['OPE1SER'], row['OPE1COD'])
        return report

    def mark_sample_sent(self, operation):
        # Actualiza a enviada a IGEO la operación del informe, por su clave: la referencia puede estar vacía o
        # repetida y marcaría otras que aún no se han enviado
        query = "UPDATE LABOPE SET OPECIGE = 'E' WHERE OPECIGE = 'R' AND DEL3COD = %s AND OPE1SER = %s AND OPE1COD = %s"
        self.cursor.execute(query, tuple(operation))

    def rejected_supported(self):
        # El estado «rechazado» (OPECIGE = 'X') lo entiende Veolab desde la 3.1.1: antes, un informe corregido con ese
        # estado no volvería a enviarse, así que en esas versiones se queda en enviado ('E'), como siempre.
        # ACCPAR.PARCVAU es la versión autorizada en el laboratorio; se relee cada hora
        ahora = time.time()
        if self._rejected_cache is None or ahora - self._rejected_cache[1] > 3600:
            soporta = False
            try:
                self.cursor.execute("SELECT PARCVAU FROM ACCPAR WHERE PAR1COD = 1")
                version = ((self.cursor.fetchone() or {}).get('PARCVAU') or "").strip()
                soporta = tuple(int(parte) for parte in version.split('.')) >= (3, 1, 1)
            except Exception:
                soporta = False
            self._rejected_cache = (soporta, ahora)
        return self._rejected_cache[0]

    def get_reported_operations(self, reference_op, igeo_id=None):
        # Operaciones con el informe enviado o rechazado a las que se refiere una respuesta de iGEO: por el id de iGEO
        # o, si la respuesta no lo trae, por la referencia
        if igeo_id:
            condicion, valor = "OPECIDG = %s", igeo_id
        elif reference_op:
            condicion, valor = "OPECREF = %s", reference_op
        else:
            return []
        self.cursor.execute(
            f"SELECT DEL3COD, OPE1SER, OPE1COD, OPECREF, OPECIGE FROM LABOPE WHERE {condicion} AND OPECIGE IN ('E', 'X')"
            + self.environment_condition('LABOPE.OPECIGO', strict=True),
            (valor,)
        )
        return list(self.cursor.fetchall())

    def set_report_state(self, row, state):
        # Cambia el estado de iGEO de una operación si no ha cambiado desde que se leyó
        self.cursor.execute(
            "UPDATE LABOPE SET OPECIGE = %s WHERE DEL3COD = %s AND OPE1SER = %s AND OPE1COD = %s AND OPECIGE = %s",
            (state, row['DEL3COD'], row['OPE1SER'], row['OPE1COD'], row['OPECIGE'])
        )
        return self.cursor.rowcount

    def report_accepted(self, reference_op, igeo_id, message):
        # iGEO ha aceptado el informe. El entorno de pruebas repite la confirmación cada minuto: si no cambia ninguna
        # operación, no se anota otra vez en IGELOG
        cambiadas = [row for row in self.get_reported_operations(reference_op, igeo_id) if self.set_report_state(row, 'I')]
        if not cambiadas:
            logging.info(f"Confirmación de iGEO sin cambios: {reference_op}")
            return
        self.logdb("OK", message, reference_op, True)
        # Si antes se rechazó, el aviso ya no procede
        if self.supports_notifications():
            for row in cambiadas:
                try:
                    self.clear_reception_notifications(None, (row['DEL3COD'], row['OPE1SER'], row['OPE1COD']), True)
                except Exception as e:
                    logging.warning(f"No se pudieron quitar los avisos de {reference_op}: {e}")

    def report_rejected(self, reference_op, igeo_id, message, errors):
        # iGEO ha rechazado el informe: se marca la operación y se avisa a Recepción, con la muestra de que se trata
        filas = self.get_reported_operations(reference_op, igeo_id)
        if filas and all(row['OPECIGE'] == 'X' for row in filas):
            logging.info(f"Rechazo de iGEO repetido: {reference_op or igeo_id}")
            return
        enviadas = [row for row in filas if row['OPECIGE'] == 'E']
        if self.rejected_supported():
            for row in enviadas:
                self.set_report_state(row, 'X')
        referencia = reference_op or (enviadas[0]['OPECREF'] if enviadas else "") or ""
        muestra = referencia or (f"idEntidadIgeo={igeo_id}" if igeo_id else "muestra sin identificar")
        self.logdb("ERROR", f"Informe rechazado por iGEO: {muestra}", f"{message} | {errors}", True)
        texto = f"Informe rechazado por iGEO: {self.rejection_text(message, errors)}"
        if enviadas:
            for row in enviadas:
                self.notify_reception_error(row['OPECREF'] or muestra, texto,
                                            (row['DEL3COD'], row['OPE1SER'], row['OPE1COD']))
        else:
            self.notify_reception_error(muestra, texto)

    @staticmethod
    def rejection_text(message, errors):
        # Motivo del rechazo en una frase, para el aviso: los textos de «errores» o, si no los hay, el mensaje
        motivos = []
        for error in errors if isinstance(errors, list) else [errors]:
            motivo = error.get('error') if isinstance(error, dict) else error
            if motivo:
                motivos.append(str(motivo))
        return "; ".join(motivos) or str(message or "sin motivo")

    def get_selfdefining(self, field):
        # Obtiene el autodefinible de Veolab para el campo de entrada que corresponda con la nomenclatura
        import re
        humanName = re.sub(r'([A-Z])', r' \1', field).capitalize()
        # La comparación de MySQL no distingue mayúsculas ni tildes, así que puede haber varios candidatos
        # (LabTecnic tiene «Instalación» 1 e «Instalacion» 47). Orden fijo: primero los que no están de baja y,
        # entre ellos, el de código menor, que es el que se ha usado siempre (antes salía por el orden de la clave
        # primaria sin pedirlo). No se prefiere el nombre exacto: cambiaría el campo que reciben los laboratorios.
        # Las filas de configuración de campos fijos (AUTCTDD = 'X', Veolab 3) no son autodefinibles.
        query = "SELECT DEL3COD, AUT1COD FROM LABAUT WHERE AUTCNOM = %s"
        if self.column_exists('LABAUT', 'AUTCTDD'):
            query += " AND (AUTCTDD IS NULL OR AUTCTDD <> 'X')"
        if self.column_exists('LABAUT', 'AUTBBAJ'):
            query += " ORDER BY CASE WHEN AUTBBAJ = 'T' THEN 1 ELSE 0 END, DEL3COD, AUT1COD"
        else:
            query += " ORDER BY DEL3COD, AUT1COD"
        self.cursor.execute(query, (humanName, ))
        row = self.cursor.fetchone()
        if row is not None:
            SelfDefining = namedtuple('SelfDefining', ['division', 'code'])
            return SelfDefining(row['DEL3COD'], row['AUT1COD'])
        return None
    
    def get_field_selfdefining(self, human_name):
        parts = human_name.split()
        field = parts[0].lower() + ''.join(part.capitalize() for part in parts[1:])
        return field
    
    def json_for_viewer(self, data):
        # Formatea un JSON para el visor de Veolab (OPECJSO/INFCJSO): siempre
        # indentado y con saltos CRLF. El visor no muestra bien los JSON
        # minificados o con solo LF, y iGEO no siempre los manda formateados.
        # `data` puede ser una cadena JSON (el body recibido) o un dict.
        try:
            obj = json.loads(data) if isinstance(data, str) else data
            texto = json.dumps(obj, ensure_ascii=False, indent=2)
        except (ValueError, TypeError):
            # Último recurso: si no se puede parsear, se guarda tal cual.
            return data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)
        return texto.replace("\n", "\r\n")

    @staticmethod
    def cut(value, size):
        # Recorta un texto de iGEO al tamaño de su columna. MySQL lo corta sin avisar, pero en un servidor en modo
        # estricto es el error 1406 y la toma no entraba
        return value[:size] if isinstance(value, str) else value

    @staticmethod
    def sample_datetime(payload):
        # Fecha de la toma. Si iGEO no la manda o viene con otro formato se toma la de ahora, en lugar de tirar la toma
        try:
            return datetime.strptime(payload.get('fechaCreacion'), '%d/%m/%Y %H:%M:%S')
        except (TypeError, ValueError):
            return datetime.now()

    def iter_fields_with_subgroup(self, payload, subgroup_key):
        for field, value in payload.items():
            if field == subgroup_key and isinstance(value, dict):
                for subfield, subvalue in value.items():
                    yield subfield, subvalue
            else:
                yield field, value

    def script_create_sample (self, payload, client_id, igeo_id, raw_json=None):
        # Acumula los códigos IGEO que no se han podido mapear a Veolab. Se avisan en
        # IGELOG al final y marcan la operación (OPEBMAP) para que el usuario los detecte.
        errores_mapeo = []
        div_client, cod_client = self.get_client(client_id, payload.get('codigoDelegacion'))
        if div_client == "" and cod_client == "":
            errores_mapeo.append(f"Cliente sin mapear (SINCLI.CLICIGC): {client_id}")
        elif self.client_warning:
            errores_mapeo.append(self.client_warning)

        group_code = payload.get("codigoGrupoObjetoAnalisis")

        if not group_code:
            objetos = payload.get("objetosAnalisis") or []
            if objetos:
                group_code = objetos[0].get("codigoGrupoObjetoAnalisis")

        if not group_code:
            # Sin grupo no hay servicio y la muestra no se crea. El error identifica la
            # muestra y su cliente para que el laboratorio pueda reclamar el reenvío: al
            # reenviarla, el UPDATE no la encontrará y la dará de alta completa.
            # codigoCliente es el cliente final de iGEO: el del laboratorio es la empresa y su
            # delegación, que van primero porque la notificación se corta a 255 caracteres.
            cliente = " ".join(
                str(payload.get(campo)) for campo in ('codigoCliente', 'nombreCliente') if payload.get(campo)
            )
            empresa = self.describe_client(client_id, payload, div_client, cod_client)
            raise ValueError(
                "Muestra NO creada: grupo de análisis no informado (codigoGrupoObjetoAnalisis)"
                + f" | {empresa}"
                + (f" | Cliente final: {cliente}" if cliente else "")
            )
            
        (
            div_service,
            cod_service,
            prize,
            discount,
            div_op_type,
            cod_op_type,
            div_matrix,
            cod_matrix,
            div_nor,
            cod_nor
        ) = self.get_service(group_code, div_client, cod_client)
        if cod_service == "":
            errores_mapeo.append(f"Grupo/servicio sin mapear (LABSYC.SYCCREF): {group_code}")

        breakdown_type = self.get_breakdown_type()
        id_op = self.get_technical_key('LABOPE')    

        # Tabla LABRES (parámetros)
        array_val = []
        array_parameters = []
        array_employes = []
        array_sections = []
        array_cor = []
        # LABRES: columnas fijas + RESCOBS opcional (observaciones del objeto de análisis).
        labres_columns = [
            "OPE3DEL", "OPE3SER", "OPE3COD", "TEC3DEL", "TEC3COD", "RESCNOM",
            "RESCNOI", "RESBCUR", "RESDACR", "RESCPAR", "RESCABR", "RESCCAS", "RESNPRE", "RESCDTO",
            "RESCUNI", "RESCLEY", "RESCMET", "RESCMEA", "RESCNOR", "RESNTIE", "RESCLIM", "RESCMIN",
            "RESCINC", "RESCINS", "RESBEXP", "SEC2DEL", "SEC2COD", "RESNORD", "EMP2DEL", "EMP2COD",
            "SER2DEL", "SER2COD", "RESCREF"
        ]
        has_rescobs = self.column_exists('LABRES', 'RESCOBS')
        if has_rescobs:
            labres_columns.append("RESCOBS")
        labres_query = (
            "INSERT INTO LABRES (" + ", ".join(labres_columns) + ") "
            "VALUES (" + ", ".join(["%s"] * len(labres_columns)) + ")"
        )
        resnord = 1  # Ordinal 1..n de la técnica en la operación (convenio RESNORD); solo avanza en filas insertadas
        for igeo_parameter in payload['objetosAnalisis']:
            tec_fields = self.get_parameter(igeo_parameter['codigoObjetoAnalisis'], div_client, cod_client, div_nor, cod_nor)
            if tec_fields is not None:
                analyst = self.get_analyst(tec_fields['DEL3COD'], tec_fields['TEC1COD'])
                if analyst is not None:
                    div_analyst = analyst['EMP3DEL']
                    cod_analyst = analyst['EMP3COD']
                else:
                    div_analyst = ""
                    cod_analyst = 0

                val = [
                    self.division,
                    self.serial,
                    id_op,
                    *tec_fields.values(),
                    resnord,
                    div_analyst,
                    cod_analyst,
                    div_service,
                    cod_service,
                    igeo_parameter['codigoObjetoAnalisis']
                ]
                # Vuelca las observaciones del objeto de análisis si existe RESCOBS.
                if has_rescobs:
                    val.append(igeo_parameter.get('observaciones'))
                array_val.append(val)
                resnord += 1
                # Nombres de técnicas para OPECTEC
                array_parameters.append(tec_fields['TECCNOM']) 
                # Vector de secciones para generar LABOYD
                tuple_section = (tec_fields['SEC2DEL'], tec_fields['SEC2COD'])
                if tuple_section not in array_sections:
                    array_sections.append (tuple_section)  
                # Vector de analistas para generar LABOYE
                tuple_analyst = (div_analyst, cod_analyst)
                if tuple_analyst not in array_employes and tuple_analyst[1] != 0:                        
                    array_employes.append(tuple_analyst)      
                # Vector para generar LABCOR
                array_cor.append ((self.division, self.serial, id_op, tec_fields['DEL3COD'], tec_fields['TEC1COD']))
            else:
                errores_mapeo.append(f"Parámetro sin mapear (LABTYC.TYCCREF): {igeo_parameter['codigoObjetoAnalisis']}")

        if len(array_val) > 0:
            self.cursor.executemany(labres_query, array_val)

        # Tabla LABCOR (columnas)
        query = """
            INSERT INTO LABCOR (OPE3DEL, OPE3SER, OPE3COD, TEC3DEL, TEC3COD, COR1COD, CORCTIT, 
                CORCTI2, CORCTI3, CORBINF, CORBRES, CORBEDI, CORBACT)
            SELECT %s, %s, %s, TEC3DEL, TEC3COD, COT1COD, COTCTIT, 
                COTCTI2, COTCTI3, COTBINF, COTBRES, COTBEDI, COTBACT FROM LABCOT                
            WHERE TEC3DEL = %s AND TEC3COD = %s
        """
        self.cursor.executemany(query, array_cor)

        # Tabla LABOPE (operaciones)
        columns = [
            "DEL3COD", "OPE1SER", "OPE1COD", "OPECREF", "OPECDES",
            "OPEDREG", "OPETREC", "OPECOBS", "CLI2DEL", "CLI2COD", "OPECTEM", "OPECENV", "OPECLUR",
            "OPECCAN", "OPECREC", "OPECTIP", "OPENPRE", "OPECDTO", "OPECTEC", "OPEBFAB", "OPECTID",
            "TIO2DEL", "TIO2COD", "MAT2DEL", "MAT2COD", "OPECIDG", "OPECIGE"
        ]
        val = [
            self.division,
            self.serial,
            id_op,
            self.cut(payload['codigoMuestra'], 255),
            payload.get('muestra'),
            datetime.now().date(),
            self.sample_datetime(payload),
            payload.get('observaciones'),
            div_client,
            cod_client,
            self.cut(payload.get('temperatura'), 50),
            self.cut(payload.get('tipoEnvase'), 255),
            self.cut(payload.get('lugarRecogidaMuestra'), 100),
            self.cut(payload.get('volumenMuestra'), 50),
            self.cut(payload.get('transportista'), 100),
            "E",
            prize,
            discount,
            ", ".join(array_parameters),
            "T",
            breakdown_type,
            div_op_type,
            cod_op_type,
            div_matrix,
            cod_matrix,
            igeo_id,
            "R"
        ]
        # Entorno del que viene la toma (Veolab 3.2): el informe solo volverá a ese
        if self.environment is not None:
            columns.append("OPECIGO")
            val.append(self.environment)
        # Guarda el JSON recibido si el usuario ha añadido la columna OPECJSO (opcional).
        # Se normaliza (indentado + CRLF) para que el visor de Veolab lo muestre bien.
        if raw_json is not None and self.column_exists('LABOPE', 'OPECJSO'):
            columns.append("OPECJSO")
            val.append(self.json_for_viewer(raw_json))
        # Marca la operación si hubo errores de mapeo (columna opcional OPEBMAP).
        if self.column_exists('LABOPE', 'OPEBMAP'):
            columns.append("OPEBMAP")
            val.append("T" if errores_mapeo else "F")
        placeholders = ", ".join(["%s"] * len(val))
        query = f"INSERT INTO LABOPE ({', '.join(columns)}) VALUES ({placeholders})"
        self.cursor.execute(query, val)
        
        # Tabla LABOYA (valores de autodefinibles)
        query = """
            INSERT INTO LABOYA (OPE3DEL, OPE3SER, OPE3COD, AUT3DEL, AUT3COD) 
            VALUES (%s, %s, %s, %s, %s)
        """
        val = (self.division, self.serial, id_op, '', 0) # El autodefinible cero es obligatorio
        self.cursor.execute(query, val)

        for field, value in self.iter_fields_with_subgroup(payload, "otrosParametros"):
            selfdefining = self.get_selfdefining(field)
            if selfdefining is not None:
                # Inserta los campos autodefinibles
                query = """
                    INSERT INTO LABOYA (OPE3DEL, OPE3SER, OPE3COD, AUT3DEL, AUT3COD, OYACVAL) 
                    VALUES (%s, %s, %s, %s, %s, %s)
                """
                val = (self.division, self.serial, id_op, selfdefining.division, selfdefining.code, value)
                self.cursor.execute(query, val)

        # Tabla LABOYS (servicios)
        if cod_service is not None:
            query = """
                INSERT INTO LABOYS (OPE3DEL, OPE3SER, OPE3COD, SER3DEL, SER3COD, OYSNPRE, OYSCDTO, OYSNPOS, OYSBPRE) 
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'T')
            """
            val = (self.division, self.serial, id_op, div_service, cod_service, prize, discount, 1)
            self.cursor.execute(query, val)
        
        # Tabla LABOYE (empleados)
        array_val.clear()
        query = """
            INSERT INTO LABOYE (OPE3DEL, OPE3SER, OPE3COD, EMP3DEL, EMP3COD) 
            VALUES (%s, %s, %s, %s, %s)
        """
        for employe in array_employes:
            array_val.append((self.division, self.serial, id_op, employe[0], employe[1]))        
        if len(array_val) > 0:
            self.cursor.executemany(query, array_val)

        # Tabla LABOYD (departamentos)            
        # La sentencia del INSERT va aparte de la consulta de la sección: con una sola variable, si la última sección
        # no tenía fila en LABSEC se ejecutaba el SELECT con los valores del INSERT y la toma se deshacía. Cada
        # departamento entra una sola vez: dos secciones del mismo departamento daban clave duplicada en LABOYD
        array_val.clear()
        array_departments = []
        for section in array_sections:
            self.cursor.execute(
                "SELECT DISTINCT DEP2DEL, DEP2COD FROM LABSEC WHERE DEL3COD = %s AND SEC1COD = %s ", section)
            row = self.cursor.fetchone()
            if row is not None and row['DEP2COD'] is not None:
                tuple_department = (row['DEP2DEL'] or '', row['DEP2COD'])
                if tuple_department not in array_departments:
                    array_departments.append(tuple_department)
                    array_val.append((self.division, self.serial, id_op) + tuple_department)

        if len(array_val) > 0:
            query = """
                INSERT INTO LABOYD (OPE3DEL, OPE3SER, OPE3COD, DEP3DEL, DEP3COD)
                VALUES (%s, %s, %s, %s, %s)
            """
            self.cursor.executemany(query, array_val)

        # Avisos de errores de mapeo en IGELOG (el canal que el usuario consulta en Veolab).
        # Se emiten con la operación ya insertada: un aviso por código y un resumen por muestra.
        if errores_mapeo:
            ref = payload['codigoMuestra']
            for err in errores_mapeo:
                self.logdb("WARNING", err, ref)
            # Escala a ERROR si la muestra queda inservible: sin cliente o sin ningún parámetro.
            sin_cliente = (div_client == "" and cod_client == "")
            sin_parametros = len(array_parameters) == 0
            nivel = "ERROR" if (sin_cliente or sin_parametros) else "WARNING"
            self.logdb(nivel, f"Muestra creada con errores de mapeo: {ref}", "; ".join(errores_mapeo))
            self.notify_reception_error(ref, "Errores de mapeo: " + "; ".join(errores_mapeo),
                                        (self.division, self.serial, id_op))

    def script_delete_sample(self, reference_op, operation):
        # Borra la operación (delegación, serie y código) y todos sus registros
        if operation is not None:
            val = list(operation)
            query = "DELETE FROM LABCOR WHERE OPE3DEL = %s AND OPE3SER = %s AND OPE3COD = %s"
            self.cursor.execute(query, val)
            query = "DELETE FROM LABOYE WHERE OPE3DEL = %s AND OPE3SER = %s AND OPE3COD = %s"
            self.cursor.execute(query, val)
            query = "DELETE FROM LABOYD WHERE OPE3DEL = %s AND OPE3SER = %s AND OPE3COD = %s"
            self.cursor.execute(query, val)
            query = "DELETE FROM LABOYA WHERE OPE3DEL = %s AND OPE3SER = %s AND OPE3COD = %s"
            self.cursor.execute(query, val)
            query = "DELETE FROM LABOYS WHERE OPE3DEL = %s AND OPE3SER = %s AND OPE3COD = %s"
            self.cursor.execute(query, val)        
            query = "DELETE FROM LABRES WHERE OPE3DEL = %s AND OPE3SER = %s AND OPE3COD = %s"
            self.cursor.execute(query, val)
            query = "DELETE FROM LABOPE WHERE DEL3COD = %s AND OPE1SER = %s AND OPE1COD = %s"
            self.cursor.execute(query, val)
            # Si la operación salió de una solicitud, su muestra vuelve a quedar pendiente (como al borrar en Veolab)
            if self.column_exists('LABSOM', 'OPE2COD'):
                self.cursor.execute(
                    "UPDATE LABSOM SET OPE2DEL = NULL, OPE2SER = NULL, OPE2COD = NULL "
                    "WHERE OPE2DEL = %s AND OPE2SER = %s AND OPE2COD = %s", val
                )
            # Como al borrar en Veolab, se quitan sus notificaciones (solo existen en Veolab 3)
            if self.supports_notifications():
                try:
                    self.clear_reception_notifications(None, tuple(val))
                except Exception as e:
                    if is_unavailable(e):
                        raise       # La baja está en la misma transacción
                    logging.warning(f"No se pudieron quitar las notificaciones de {reference_op}: {e}")

    def sample_exists(self, reference_op, client_igeo, codigo_delegacion=None, igeo_id=None):
        # Comprueba si ya existe la operación (para idempotencia: RabbitMQ puede
        # reentregar un mensaje no confirmado tras una reconexión, y no se debe crear
        # la muestra dos veces). Reutiliza la misma lógica de emparejamiento que el UPDATE.
        return self.get_operation_full(reference_op, client_igeo, codigo_delegacion, igeo_id) is not None

    def get_operation_full(self, reference_op, client_igeo, codigo_delegacion=None, igeo_id=None):
        # Localiza la operación con su estado operativo (OPENEST), sin filtrar por estado.
        # Empareja primero por el id inmutable de iGEO (OPECIDG = idEntidadIgeo): es estable
        # entre el CREATE y sus UPDATE, y no depende de cómo se resuelva el cliente (que puede
        # cambiar entre mensajes y provocaba duplicados). Si no hay id o no aparece, se cae al
        # emparejamiento histórico por referencia (OPECREF) + cliente Veolab resuelto.
        # Devuelve dict (DEL3COD, OPE1SER, OPE1COD, OPENEST) o None.
        if igeo_id is not None and str(igeo_id).strip() != "":
            self.cursor.execute(
                "SELECT DEL3COD, OPE1SER, OPE1COD, OPENEST FROM LABOPE WHERE OPECIDG = %s"
                + self.environment_condition('LABOPE.OPECIGO'),
                (igeo_id,)
            )
            row = self.cursor.fetchone()
            if row is not None:
                return row
            # Con id en el mensaje, el respaldo solo vale para operaciones que no tienen el suyo (anteriores a
            # OPECIDG o creadas a mano). Una con OTRO id es otra toma con el mismo código de muestra: casarla
            # descartaba el alta como duplicada, o el UPDATE pisaba su cabecera y le cambiaba el id
            sin_id = " AND (OPECIDG IS NULL OR OPECIDG = 0)"
        else:
            sin_id = ""
        div_client, cod_client = self.get_client(client_igeo, codigo_delegacion)
        query = """
            SELECT DEL3COD, OPE1SER, OPE1COD, OPENEST FROM LABOPE
            WHERE OPECREF = %s AND CLI2DEL = %s AND CLI2COD = %s
        """ + sin_id + self.environment_condition('LABOPE.OPECIGO')
        self.cursor.execute(query, (reference_op, div_client, cod_client))
        return self.cursor.fetchone()

    # ------------------------------------------------------------------ Tomas como solicitudes (Veolab 3)
    # Con la casilla «Recibir como solicitudes» de Configurar iGEO (ACCPAR.PARBIGS = 'T') las tomas no crean la
    # operación: entran como solicitudes de cliente (LABSOL con origen G) que el laboratorio acepta o rechaza en Veolab.
    # Al generar la operación, Veolab le pone OPECIDG, OPECIGE = 'R', OPECREF (código de la muestra) y los RESCREF de
    # los parámetros, así que el informe vuelve a iGEO como hasta ahora. Sin la columna o con F, todo sigue igual.
    NOTIF_SOLICITUD = 'L'
    FUNCION_SOLICITUDES = 'LAB_SOL'
    MOTIVO_BAJA_IGEO = "Eliminada en iGEO"

    def requests_enabled(self):
        # Se relee cada 5 minutos para que el cambio de la casilla se note sin reiniciar el servicio
        ahora = time.time()
        if self._sol_cache is None or ahora - self._sol_cache[1] > 300:
            activas = False
            try:
                if self.supports_notifications() and self.column_exists('ACCPAR', 'PARBIGS') \
                        and self.column_exists('LABSOL', 'SOLCIDG'):
                    self.cursor.execute("SELECT PARBIGS FROM ACCPAR WHERE PAR1COD = 1")
                    row = self.cursor.fetchone()
                    activas = (row or {}).get('PARBIGS') == 'T'
                    if activas:
                        # El módulo de solicitudes desactivado en Veolab manda: entonces, operaciones
                        self.cursor.execute("SELECT MODBACT FROM ACCMOD WHERE MOD1COD = 'SOL'")
                        row = self.cursor.fetchone()
                        activas = row is not None and row.get('MODBACT') == 'T'
            except Exception as e:
                if is_unavailable(e):
                    raise       # Si no, la toma entraría como operación
                logging.warning(f"No se pudo comprobar si las tomas entran como solicitudes: {e}")
                activas = False
            self._sol_cache = (activas, ahora)
        return self._sol_cache[0]

    def request_serial(self):
        # Serie de las solicitudes de iGEO: la misma de Configurar iGEO (PARCIGS), que vale para operaciones o
        # solicitudes según cómo se reciban; si está vacía, la predeterminada de solicitudes de la delegación y, si
        # tampoco la hay, sin serie
        self.cursor.execute("SELECT PARCIGS FROM ACCPAR WHERE PAR1COD = 1")
        row = self.cursor.fetchone()
        serie = (self.environment_serial((row or {}).get('PARCIGS')) or "").strip()
        if serie == "":
            self.cursor.execute(
                "SELECT CLTCSER FROM ACCCLT WHERE DEL3COD = %s AND CLTCTAB = 'LABSOL' AND CLTBPRE = 'T'",
                (self.division,)
            )
            row = self.cursor.fetchone()
            serie = ((row or {}).get('CLTCSER') or "")
        return serie

    def next_request_key(self, serial):
        # Código de la solicitud con el contador de Veolab (ACCCLT, por delegación y serie), sin quedarse por debajo
        # del máximo real (códigos puestos a mano o importados)
        self.cursor.execute(
            "SELECT CLTNVAL FROM ACCCLT WHERE DEL3COD = %s AND CLTCTAB = 'LABSOL' AND CLTCSER = %s FOR UPDATE",
            (self.division, serial)
        )
        row = self.cursor.fetchone()
        self.cursor.execute(
            "SELECT COALESCE(MAX(SOL1COD), 0) AS maximo FROM LABSOL WHERE DEL3COD = %s AND SOL1SER = %s",
            (self.division, serial)
        )
        maximo = self.cursor.fetchone()['maximo']
        siguiente = max(row['CLTNVAL'] if row is not None else 0, maximo) + 1
        if row is None:
            self.cursor.execute(
                "INSERT INTO ACCCLT (CLTNVAL, DEL3COD, CLTCTAB, CLTCSER) VALUES (%s, %s, 'LABSOL', %s)",
                (siguiente, self.division, serial)
            )
        else:
            self.cursor.execute(
                "UPDATE ACCCLT SET CLTNVAL = %s WHERE DEL3COD = %s AND CLTCTAB = 'LABSOL' AND CLTCSER = %s",
                (siguiente, self.division, serial)
            )
        return siguiente

    def get_request(self, reference, igeo_id=None):
        # Solicitud de una toma: por el id inmutable de iGEO y, si no, por el código de la muestra (solo origen G).
        # Devuelve dict con la clave, el estado y si ya generó algo (operaciones, toma prevista o presupuesto)
        row = None
        entorno = self.environment_condition('LABSOL.SOLCIGO')
        if igeo_id is not None and str(igeo_id).strip() != "":
            self.cursor.execute(
                "SELECT DEL3COD, SOL1SER, SOL1COD, SOLCEST, PLO2COD, PRE2COD FROM LABSOL WHERE SOLCIDG = %s" + entorno,
                (str(igeo_id)[:50],)
            )
            row = self.cursor.fetchone()
        if row is None and reference:
            # Como en get_operation_full: con id en el mensaje no se casa con la solicitud de otra toma
            sin_id = ""
            if igeo_id is not None and str(igeo_id).strip() != "":
                sin_id = " AND (SOLCIDG IS NULL OR SOLCIDG = '' OR SOLCIDG = '0')"
            self.cursor.execute(
                "SELECT DEL3COD, SOL1SER, SOL1COD, SOLCEST, PLO2COD, PRE2COD FROM LABSOL "
                "WHERE SOLCORI = 'G' AND SOLCREF = %s" + sin_id + entorno + " ORDER BY SOLTFEC DESC",
                (str(reference)[:100],)
            )
            row = self.cursor.fetchone()
        if row is None:
            return None
        self.cursor.execute(
            "SELECT COUNT(*) AS n FROM LABSOM WHERE SOL3DEL = %s AND SOL3SER = %s AND SOL3COD = %s AND OPE2COD IS NOT NULL",
            (row['DEL3COD'], row['SOL1SER'], row['SOL1COD'])
        )
        row['generada'] = self.cursor.fetchone()['n'] > 0 or row['PLO2COD'] is not None or row['PRE2COD'] is not None
        return row

    def resolve_request(self, payload, client_id, raw_json=None):
        # Cliente, servicio y técnicas de una toma según el catálogo de Veolab, con los errores de mapeo. No escribe nada
        errores_mapeo = []
        div_client, cod_client = self.get_client(client_id, payload.get('codigoDelegacion'))
        if div_client == "" and cod_client == "":
            errores_mapeo.append(f"Cliente sin mapear (SINCLI.CLICIGC): {client_id}")
        elif self.client_warning:
            errores_mapeo.append(self.client_warning)

        group_code = payload.get("codigoGrupoObjetoAnalisis")
        if not group_code:
            objetos = payload.get("objetosAnalisis") or []
            if objetos:
                group_code = objetos[0].get("codigoGrupoObjetoAnalisis")
        # Sin grupo de análisis la solicitud entra igualmente, con la línea de servicio por asignar: la
        # referencia de la muestra es lo único imprescindible (LabTecnic, 31-07-2026)
        if group_code:
            (div_service, cod_service, prize, discount, div_op_type, cod_op_type,
             div_matrix, cod_matrix, div_nor, cod_nor) = self.get_service(group_code, div_client, cod_client)
        else:
            (div_service, cod_service, prize, discount, div_op_type, cod_op_type,
             div_matrix, cod_matrix, div_nor, cod_nor) = ("", "", 0, "", "", 0, "", 0, "", "")
            errores_mapeo.append("Grupo de análisis no informado (codigoGrupoObjetoAnalisis)")
        nombre_servicio = None
        if cod_service == "":
            if group_code:
                errores_mapeo.append(f"Grupo/servicio sin mapear (LABSYC.SYCCREF): {group_code}")
        else:
            self.cursor.execute("SELECT SERCNOM FROM LABSER WHERE DEL3COD = %s AND SER1COD = %s", (div_service, cod_service))
            row = self.cursor.fetchone()
            nombre_servicio = (row or {}).get('SERCNOM')

        div_tar, cod_tar = None, None
        nombre_cliente = ""
        if cod_client != "":
            self.cursor.execute("SELECT TAR2DEL, TAR2COD, CLICNOM FROM SINCLI WHERE DEL3COD = %s AND CLI1COD = %s",
                                (div_client, cod_client))
            row = self.cursor.fetchone() or {}
            if row.get('TAR2COD'):
                div_tar, cod_tar = row.get('TAR2DEL') or "", row['TAR2COD']
            nombre_cliente = row.get('CLICNOM') or ""

        # Parámetros: se resuelven ahora para avisar de los que faltan
        lineas_tecnica = []
        for igeo_parameter in payload.get('objetosAnalisis') or []:
            codigo = igeo_parameter.get('codigoObjetoAnalisis')
            tec_fields = self.get_parameter(codigo, div_client, cod_client, div_nor, cod_nor) if codigo else None
            if tec_fields is None:
                errores_mapeo.append(f"Parámetro sin mapear (LABTYC.TYCCREF): {codigo}")
                lineas_tecnica.append((None, None, codigo, igeo_parameter.get('objetoAnalisis') or codigo))
            else:
                lineas_tecnica.append((tec_fields['DEL3COD'], tec_fields['TEC1COD'], codigo,
                                       tec_fields['TECCNOM'] or igeo_parameter.get('objetoAnalisis')))

        try:
            fecha_toma = datetime.strptime(payload['fechaCreacion'], '%d/%m/%Y %H:%M:%S')
        except (KeyError, TypeError, ValueError):
            fecha_toma = None
        referencia = payload['codigoMuestra']
        descripcion = payload.get('muestra') or nombre_servicio or group_code
        json_texto = self.json_for_viewer(raw_json) if raw_json is not None else None

        return {
            'errores': errores_mapeo, 'div_client': div_client, 'cod_client': cod_client, 'nombre_cliente': nombre_cliente,
            'group_code': group_code, 'div_service': div_service, 'cod_service': cod_service, 'prize': prize,
            'discount': discount, 'div_op_type': div_op_type, 'cod_op_type': cod_op_type, 'div_matrix': div_matrix,
            'cod_matrix': cod_matrix, 'nombre_servicio': nombre_servicio, 'div_tar': div_tar, 'cod_tar': cod_tar,
            'lineas_tecnica': lineas_tecnica, 'fecha_toma': fecha_toma, 'referencia': referencia,
            'descripcion': descripcion, 'json_texto': json_texto,
        }

    def script_create_request(self, payload, client_id, igeo_id, raw_json=None, existing=None):
        # Crea (o, con existing, reescribe) la solicitud de una toma: una línea de servicio por el grupo de análisis,
        # una línea de técnica por parámetro (con su código de iGEO, para el informe de vuelta), una muestra con el
        # código de iGEO como identificación y los otrosParametros que son campos de Veolab. Lo que no se resuelve
        # queda con su código de iGEO y la solicitud marcada (SOLBMAP) para resolverlo en Veolab.
        # Es el modo de las bases sin LABSOM.SOMCIDG (anteriores a la 3.2): una solicitud por toma. Con ella, place_sample
        # Devuelve (delegación, serie, código, texto del aviso, errores de mapeo)
        datos = self.resolve_request(payload, client_id, raw_json)
        errores_mapeo = datos['errores']
        div_client, cod_client, nombre_cliente = datos['div_client'], datos['cod_client'], datos['nombre_cliente']
        group_code, div_service, cod_service = datos['group_code'], datos['div_service'], datos['cod_service']
        prize, discount, nombre_servicio = datos['prize'], datos['discount'], datos['nombre_servicio']
        div_op_type, cod_op_type = datos['div_op_type'], datos['cod_op_type']
        div_matrix, cod_matrix = datos['div_matrix'], datos['cod_matrix']
        div_tar, cod_tar, lineas_tecnica = datos['div_tar'], datos['cod_tar'], datos['lineas_tecnica']
        fecha_toma, referencia = datos['fecha_toma'], datos['referencia']
        descripcion, json_texto = datos['descripcion'], datos['json_texto']

        if existing is None:
            division = self.division
            serial = self.request_serial()
            code = self.next_request_key(serial)
            self.cursor.execute(
                "INSERT INTO LABSOL (DEL3COD, SOL1SER, SOL1COD, SOLTFEC, SOLCORI, SOLCEST, SOLCREF, SOLCDES, SOLCOBS, SOLCTOM, "
                "SOLBPRE, SOLBURG, SOLCLUR, SOLCIDG, SOLCJSO, SOLBMAP, CLI2DEL, CLI2COD, TIO2DEL, TIO2COD, MAT2DEL, MAT2COD, "
                "TAR2DEL, TAR2COD) VALUES (%s, %s, %s, NOW(), 'G', 'P', %s, %s, %s, 'C', 'F', 'F', %s, %s, %s, %s, %s, %s, "
                "%s, %s, %s, %s, %s, %s)",
                (division, serial, code, str(referencia)[:100], str(descripcion)[:255], payload.get('observaciones'),
                 (payload.get('lugarRecogidaMuestra') or None) and str(payload.get('lugarRecogidaMuestra'))[:100],
                 str(igeo_id)[:50] if igeo_id is not None else None, json_texto, "T" if errores_mapeo else "F",
                 div_client if cod_client != "" else None, cod_client or None,
                 div_op_type if cod_op_type else None, cod_op_type or None,
                 div_matrix if cod_matrix else None, cod_matrix or None, div_tar, cod_tar)
            )
            # Entorno del que viene la toma (Veolab 3.2): pasa a la operación al generarla
            if self.environment is not None:
                self.cursor.execute(
                    "UPDATE LABSOL SET SOLCIGO = %s WHERE DEL3COD = %s AND SOL1SER = %s AND SOL1COD = %s",
                    (self.environment, division, serial, code)
                )
        else:
            division, serial, code = existing['DEL3COD'], existing['SOL1SER'], existing['SOL1COD']
            self.cursor.execute(
                "UPDATE LABSOL SET SOLCREF = %s, SOLCDES = %s, SOLCOBS = %s, SOLCLUR = %s, SOLCIDG = %s, SOLCJSO = %s, "
                "SOLBMAP = %s, CLI2DEL = %s, CLI2COD = %s, TIO2DEL = %s, TIO2COD = %s, MAT2DEL = %s, MAT2COD = %s, "
                "TAR2DEL = %s, TAR2COD = %s WHERE DEL3COD = %s AND SOL1SER = %s AND SOL1COD = %s",
                (str(referencia)[:100], str(descripcion)[:255], payload.get('observaciones'),
                 (payload.get('lugarRecogidaMuestra') or None) and str(payload.get('lugarRecogidaMuestra'))[:100],
                 str(igeo_id)[:50] if igeo_id is not None else None, json_texto, "T" if errores_mapeo else "F",
                 div_client if cod_client != "" else None, cod_client or None,
                 div_op_type if cod_op_type else None, cod_op_type or None,
                 div_matrix if cod_matrix else None, cod_matrix or None, div_tar, cod_tar,
                 division, serial, code)
            )
            clave = (division, serial, code)
            self.cursor.execute("DELETE FROM LABSMA WHERE SOL3DEL = %s AND SOL3SER = %s AND SOL3COD = %s", clave)
            self.cursor.execute("DELETE FROM LABSOM WHERE SOL3DEL = %s AND SOL3SER = %s AND SOL3COD = %s", clave)
            self.cursor.execute("DELETE FROM LABLSO WHERE SOL3DEL = %s AND SOL3SER = %s AND SOL3COD = %s", clave)

        # Línea del servicio (grupo de análisis) y sus parámetros
        self.cursor.execute(
            "INSERT INTO LABLSO (SOL3DEL, SOL3SER, SOL3COD, LSO1COD, LSOCTIP, SER2DEL, SER2COD, LSOCREF, LSOCDES, "
            "LSONCAN, LSONPRE, LSOCDTO) VALUES (%s, %s, %s, 1, 'S', %s, %s, %s, %s, 1, %s, %s)",
            (division, serial, code, div_service if cod_service else None, cod_service or None,
             (str(group_code)[:50] if group_code else None),
             str(nombre_servicio or payload.get('grupoObjetoAnalisis') or group_code or "Sin grupo de análisis")[:255],
             prize or 0, discount or None)
        )
        for linea, (div_tec, cod_tec, codigo, nombre) in enumerate(lineas_tecnica, 2):
            self.cursor.execute(
                "INSERT INTO LABLSO (SOL3DEL, SOL3SER, SOL3COD, LSO1COD, LSOCTIP, TEC2DEL, TEC2COD, LSOCREF, LSOCDES) "
                "VALUES (%s, %s, %s, %s, 'T', %s, %s, %s, %s)",
                (division, serial, code, linea, div_tec, cod_tec, (str(codigo)[:50] if codigo else None),
                 (str(nombre)[:255] if nombre else None))
            )

        # La muestra: una por toma, con el código de iGEO como identificación (será la referencia de la operación)
        self.cursor.execute(
            "INSERT INTO LABSOM (SOL3DEL, SOL3SER, SOL3COD, SOM1COD, LSO2COD, SOMCIDE, SOMCDES, SOMTTOM, SOMBDES) "
            "VALUES (%s, %s, %s, 1, 1, %s, %s, %s, 'F')",
            (division, serial, code, str(referencia)[:100], (str(payload.get('muestra'))[:255] if payload.get('muestra') else None),
             fecha_toma)
        )
        # Los otrosParametros que son campos de Veolab pasan a la operación al generarla (cada campo una vez)
        vistos = set()
        for field, value in self.iter_fields_with_subgroup(payload, "otrosParametros"):
            if value is None or str(value).strip() == "":
                continue
            selfdefining = self.get_selfdefining(field)
            if selfdefining is not None and (selfdefining.division, selfdefining.code) not in vistos:
                vistos.add((selfdefining.division, selfdefining.code))
                self.cursor.execute(
                    "INSERT INTO LABSMA (SOL3DEL, SOL3SER, SOL3COD, SOM3COD, AUT3DEL, AUT3COD, SMACVAL) "
                    "VALUES (%s, %s, %s, 1, %s, %s, %s)",
                    (division, serial, code, selfdefining.division, selfdefining.code, str(value))
                )

        texto = f"{nombre_cliente}: {descripcion}"[:255]
        return division, serial, code, texto, errores_mapeo

    # ------------------------------------------------------------------ Tomas agrupadas en una solicitud (Veolab 3.2)
    # Las tomas del mismo cliente con la misma orden de trabajo de iGEO (numeroOrdenDeTrabajo) entran en una sola solicitud
    # mientras siga pendiente y no haya generado nada; si no, se abre otra. Sin orden, una solicitud por toma. Los datos de
    # iGEO van en cada muestra (LABSOM.SOMCIDG, SOMCJSO...) y las líneas (LABLSO) se comparten: una por servicio, con las
    # muestras que lo piden como cantidad, y una por técnica; SOMCLIN dice qué líneas de técnica son de cada muestra.
    # Las solicitudes anteriores a la 3.2 (sin SOMCIDG) siguen el modo de una por toma.
    LINEAS_ELIMINADA = 'X'      # SOMCLIN de una muestra dada de baja en iGEO
    MINUTOS_TANDA = 10      # Tomas añadidas a una solicitud en este tiempo desde el último aviso: no se avisa otra vez
    CLAVE_SOL = "SOL3DEL = %s AND SOL3SER = %s AND SOL3COD = %s"
    CLAVE_CAB = "DEL3COD = %s AND SOL1SER = %s AND SOL1COD = %s"

    def grouping_enabled(self):
        return self.column_exists('LABSOM', 'SOMCIDG')

    @staticmethod
    def work_order(payload):
        return str(payload.get('numeroOrdenDeTrabajo') or "").strip()[:50]

    def find_request_sample(self, reference, igeo_id=None):
        # Muestra de una toma en su solicitud, por el id inmutable de iGEO y, si no, por su código. La más reciente: una
        # solicitud rechazada conserva las tomas que el cliente corrigió después, pero sin su id
        # Es lo primero de cada mensaje: sin una lectura anterior abierta, que ocultaría lo que se haya hecho en Veolab
        self.connection.commit()
        consulta = (
            "SELECT LABSOL.DEL3COD, LABSOL.SOL1SER, LABSOL.SOL1COD, LABSOL.SOLCEST, LABSOL.SOLCOTR, LABSOL.CLI2DEL, "
            "LABSOL.CLI2COD, LABSOL.PLO2COD, LABSOL.PRE2COD, LABSOM.SOM1COD, LABSOM.OPE2COD, LABSOM.SOMBDES FROM LABSOM "
            "INNER JOIN LABSOL ON (LABSOM.SOL3DEL = LABSOL.DEL3COD AND LABSOM.SOL3SER = LABSOL.SOL1SER "
            "AND LABSOM.SOL3COD = LABSOL.SOL1COD) WHERE LABSOL.SOLCORI = 'G' AND {}"
            + self.environment_condition('LABSOL.SOLCIGO')
            + " ORDER BY LABSOL.SOLTFEC DESC, LABSOL.SOL1COD DESC LIMIT 1"
        )
        row = None
        if igeo_id is not None and str(igeo_id).strip() != "":
            self.cursor.execute(consulta.format("LABSOM.SOMCIDG = %s"), (str(igeo_id)[:50],))
            row = self.cursor.fetchone()
        if row is None and reference:
            # Con id en el mensaje, el código solo vale para las que no tienen el suyo: con otro id es otra toma
            con_id = igeo_id is not None and str(igeo_id).strip() != ""
            sin_id = "LABSOM.SOMCIDG = ''" if con_id else "LABSOM.SOMCIDG IS NOT NULL"
            self.cursor.execute(consulta.format("LABSOM.SOMCIDE = %s AND " + sin_id), (str(reference)[:100],))
            row = self.cursor.fetchone()
        return row

    def lock_request(self, key):
        # Bloquea la solicitud hasta el commit (Veolab hace lo mismo al grabarla): nadie la decide ni la graba entretanto.
        # Las lecturas que siguen van con FOR UPDATE para ver lo último, no la instantánea de la transacción
        self.cursor.execute(
            "SELECT SOLCEST, SOLBMAP, SOLCOTR, CLI2DEL, CLI2COD, PLO2COD, PRE2COD FROM LABSOL WHERE " + self.CLAVE_CAB
            + " FOR UPDATE", key
        )
        return self.cursor.fetchone()

    def request_samples(self, key):
        self.cursor.execute(
            "SELECT SOM1COD, LSO2COD, SOMCLIN, SOMBDES, OPE2COD FROM LABSOM WHERE " + self.CLAVE_SOL + " FOR UPDATE", key
        )
        return list(self.cursor.fetchall())

    def request_lines(self, key):
        self.cursor.execute(
            "SELECT LSO1COD, LSOCTIP, SER2DEL, SER2COD, TEC2DEL, TEC2COD, LSOCREF, LSONCAN FROM LABLSO WHERE "
            + self.CLAVE_SOL + " ORDER BY LSO1COD FOR UPDATE", key
        )
        return list(self.cursor.fetchall())

    def find_open_request(self, order, div_client, cod_client):
        # Solicitud abierta de la orden de trabajo y el cliente, ya bloqueada, o None
        if order == "":
            return None
        self.cursor.execute(
            "SELECT DEL3COD, SOL1SER, SOL1COD FROM LABSOL WHERE SOLCOTR = %s AND SOLCORI = 'G' AND SOLCEST = 'P' "
            "AND COALESCE(CLI2DEL, '') = %s AND COALESCE(CLI2COD, '') = %s"
            + self.environment_condition('LABSOL.SOLCIGO') + " ORDER BY SOLTFEC DESC, SOL1COD DESC",
            (order, div_client or "", cod_client or "")
        )
        for row in self.cursor.fetchall():
            key = (row['DEL3COD'], row['SOL1SER'], row['SOL1COD'])
            cabecera = self.lock_request(key)
            if cabecera is not None and cabecera['SOLCEST'] == 'P' and cabecera['PLO2COD'] is None \
                    and cabecera['PRE2COD'] is None and all(m['OPE2COD'] is None for m in self.request_samples(key)):
                return key
        return None

    def script_create_header(self, payload, datos, order):
        # Cabecera de una solicitud nueva, sin muestras. Lo de cada toma (lugar, observaciones, tipo, matriz) no va aquí
        division = self.division
        serial = self.request_serial()
        code = self.next_request_key(serial)
        con_cliente = datos['cod_client'] != ""
        self.cursor.execute(
            "INSERT INTO LABSOL (DEL3COD, SOL1SER, SOL1COD, SOLTFEC, SOLCORI, SOLCEST, SOLCREF, SOLCDES, SOLCTOM, SOLBPRE, "
            "SOLBURG, SOLBMAP, SOLCOTR, CLI2DEL, CLI2COD, TAR2DEL, TAR2COD) VALUES (%s, %s, %s, NOW(), 'G', 'P', %s, %s, 'C', "
            "'F', 'F', 'F', %s, %s, %s, %s, %s)",
            (division, serial, code, str(order or datos['referencia'])[:100],
             str((order and payload.get('nombreCliente')) or datos['descripcion'] or "")[:255], order or None,
             datos['div_client'] if con_cliente else None, datos['cod_client'] or None, datos['div_tar'], datos['cod_tar'])
        )
        if self.environment is not None:
            self.cursor.execute("UPDATE LABSOL SET SOLCIGO = %s WHERE " + self.CLAVE_CAB,
                                (self.environment, division, serial, code))
        return division, serial, code

    def script_write_sample(self, key, payload, datos, igeo_id, number=None):
        # Escribe la toma en la solicitud (number: su muestra, si ya está), con sus líneas de servicio y de técnicas. Lo que
        # iGEO manda sin equivalencia sigue a la línea que ya tenga ese código, también si en Veolab se le asignó algo del
        # catálogo. Devuelve los errores de mapeo que no estaban ya en la solicitud
        lineas = self.request_lines(key)
        muestras = self.request_samples(key)
        anterior = next((m for m in muestras if m['SOM1COD'] == number), None)
        siguiente = max([linea['LSO1COD'] for linea in lineas], default=0) + 1
        nuevos = []

        # Servicio
        grupo = str(datos['group_code'])[:50] if datos['group_code'] else None
        servicios = [linea for linea in lineas if linea['LSOCTIP'] != 'T']
        if datos['cod_service'] != "":
            linea = next((x for x in servicios if x['SER2COD'] == datos['cod_service']
                          and (x['SER2DEL'] or "") == (datos['div_service'] or "")), None)
        else:
            linea = next((x for x in servicios if (x['LSOCREF'] or None) == grupo and (grupo or not x['SER2COD'])), None)
        if linea is None:
            linea_servicio = siguiente
            siguiente += 1
            con_servicio = datos['cod_service'] != ""
            self.cursor.execute(
                "INSERT INTO LABLSO (SOL3DEL, SOL3SER, SOL3COD, LSO1COD, LSOCTIP, SER2DEL, SER2COD, LSOCREF, LSOCDES, "
                "LSONCAN, LSONPRE, LSOCDTO) VALUES (%s, %s, %s, %s, 'S', %s, %s, %s, %s, 0, %s, %s)",
                key + (linea_servicio, datos['div_service'] if con_servicio else None, datos['cod_service'] or None, grupo,
                       str(datos['nombre_servicio'] or payload.get('grupoObjetoAnalisis') or grupo
                           or "Sin grupo de análisis")[:255], datos['prize'] or 0, datos['discount'] or None)
            )
            nuevos += [e for e in datos['errores'] if e.startswith("Grupo")]
        else:
            linea_servicio = linea['LSO1COD']

        # Técnicas: la misma línea para todas las tomas que piden ese código
        propias = []
        for div_tec, cod_tec, codigo, nombre in datos['lineas_tecnica']:
            referencia = str(codigo)[:50] if codigo else None
            candidatas = [x for x in lineas if x['LSOCTIP'] == 'T' and (x['LSOCREF'] or None) == referencia]
            if cod_tec is not None:
                linea = next((x for x in candidatas if x['TEC2COD'] == cod_tec and (x['TEC2DEL'] or "") == (div_tec or "")), None)
            else:
                linea = candidatas[0] if candidatas and referencia else None
            if linea is None:
                linea = {'LSO1COD': siguiente, 'LSOCTIP': 'T', 'TEC2DEL': div_tec, 'TEC2COD': cod_tec, 'LSOCREF': referencia}
                siguiente += 1
                self.cursor.execute(
                    "INSERT INTO LABLSO (SOL3DEL, SOL3SER, SOL3COD, LSO1COD, LSOCTIP, TEC2DEL, TEC2COD, LSOCREF, LSOCDES) "
                    "VALUES (%s, %s, %s, %s, 'T', %s, %s, %s, %s)",
                    key + (linea['LSO1COD'], div_tec, cod_tec, referencia, str(nombre)[:255] if nombre else None)
                )
                lineas.append(linea)
                if cod_tec is None:
                    nuevos += [e for e in datos['errores'] if e == f"Parámetro sin mapear (LABTYC.TYCCREF): {codigo}"]
            if linea['LSO1COD'] not in propias:
                propias.append(linea['LSO1COD'])

        # La muestra. Lo que se haya completado en Veolab (punto, etiqueta, tipo declarado) se conserva
        lugar = payload.get('lugarRecogidaMuestra')
        valores = (
            linea_servicio, str(datos['referencia'])[:100], str(datos['descripcion'])[:255] if datos['descripcion'] else None,
            datos['fecha_toma'], payload.get('observaciones'), str(lugar)[:100] if lugar else None,
            ",".join(str(n) for n in propias) or "0", datos['json_texto'],
            str(igeo_id)[:50] if igeo_id is not None else "",      # Vacío, no NULL: así consta que los datos están aquí
            datos['div_op_type'] if datos['cod_op_type'] else None, datos['cod_op_type'] or None,
            datos['div_matrix'] if datos['cod_matrix'] else None, datos['cod_matrix'] or None
        )
        if anterior is None:
            number = max([m['SOM1COD'] for m in muestras], default=0) + 1
            self.cursor.execute(
                "INSERT INTO LABSOM (LSO2COD, SOMCIDE, SOMCDES, SOMTTOM, SOMCOBS, SOMCLUR, SOMCLIN, SOMCJSO, SOMCIDG, TIO2DEL, "
                "TIO2COD, MAT2DEL, MAT2COD, SOMBDES, SOL3DEL, SOL3SER, SOL3COD, SOM1COD) VALUES (%s, %s, %s, %s, %s, %s, %s, "
                "%s, %s, %s, %s, %s, %s, 'F', %s, %s, %s, %s)", valores + key + (number,)
            )
        else:
            self.cursor.execute(
                "UPDATE LABSOM SET LSO2COD = %s, SOMCIDE = %s, SOMCDES = %s, SOMTTOM = %s, SOMCOBS = %s, SOMCLUR = %s, "
                "SOMCLIN = %s, SOMCJSO = %s, SOMCIDG = %s, TIO2DEL = %s, TIO2COD = %s, MAT2DEL = %s, MAT2COD = %s, "
                "SOMBDES = 'F' WHERE " + self.CLAVE_SOL + " AND SOM1COD = %s", valores + key + (number,)
            )

        # Los otrosParametros que son campos de Veolab, cada uno una vez; los demás campos rellenos en Veolab no se tocan
        vistos = set()
        for field, value in self.iter_fields_with_subgroup(payload, "otrosParametros"):
            campo = self.get_selfdefining(field)
            if campo is None or (campo.division, campo.code) in vistos:
                continue
            lleno = value is not None and str(value).strip() != ""
            if lleno:
                vistos.add((campo.division, campo.code))
            clave = key + (number, campo.division, campo.code)
            self.cursor.execute("DELETE FROM LABSMA WHERE " + self.CLAVE_SOL + " AND SOM3COD = %s AND AUT3DEL = %s AND AUT3COD = %s",
                                clave)
            if lleno:
                self.cursor.execute(
                    "INSERT INTO LABSMA (SOL3DEL, SOL3SER, SOL3COD, SOM3COD, AUT3DEL, AUT3COD, SMACVAL) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)", clave + (str(value),)
                )

        self.tidy_request_lines(key, {linea_servicio, anterior['LSO2COD'] if anterior else None},
                                self.sample_lines(anterior) if anterior else set())
        self.refresh_request_mapping(key, datos['errores'])
        return nuevos

    def sample_lines(self, sample):
        # Líneas de técnica de una muestra (vacío si no tiene o si se eliminó en iGEO)
        return {int(n) for n in str(sample['SOMCLIN'] or "").split(",") if n.strip().isdigit() and int(n) > 0}

    def tidy_request_lines(self, key, services, techniques):
        # Tras cambiar o quitar una toma: la cantidad de sus líneas de servicio pasa a ser las muestras que las piden, y las
        # líneas que ya no pide ninguna se quitan. Solo mira las líneas indicadas: el resto no ha cambiado
        lineas = {linea['LSO1COD']: linea for linea in self.request_lines(key)}
        muestras = self.request_samples(key)
        hechas = set()
        for numero in services:
            linea = lineas.get(numero)
            if linea is None or numero in hechas or linea['LSOCTIP'] == 'T':
                continue
            # El mismo servicio puede estar en varias líneas (asignado en Veolab): se dejan en la primera
            grupo = [n for n, x in lineas.items() if x['LSOCTIP'] != 'T' and (n == numero or (
                linea['SER2COD'] and x['SER2COD'] == linea['SER2COD'] and (x['SER2DEL'] or "") == (linea['SER2DEL'] or "")))]
            hechas.update(grupo)
            suyas = [m for m in muestras if m['LSO2COD'] in grupo and m['SOMCLIN'] != self.LINEAS_ELIMINADA]
            vivas = sum(m['SOMBDES'] != 'T' for m in suyas)
            primera = min(grupo) if suyas else None
            self.cursor.execute(
                "UPDATE LABSOM SET LSO2COD = %s WHERE " + self.CLAVE_SOL + " AND LSO2COD IN ("
                + ", ".join(str(n) for n in grupo) + ")", (primera,) + key
            )
            for n in grupo:
                if n == primera:
                    self.cursor.execute("UPDATE LABLSO SET LSONCAN = %s WHERE " + self.CLAVE_SOL + " AND LSO1COD = %s",
                                        (vivas,) + key + (n,))
                else:
                    self.cursor.execute("DELETE FROM LABLSO WHERE " + self.CLAVE_SOL + " AND LSO1COD = %s", key + (n,))
        if techniques and all(m['SOMCLIN'] is not None for m in muestras if m['SOMBDES'] != 'T'):
            usadas = set().union(*(self.sample_lines(m) for m in muestras)) if muestras else set()
            for n in techniques - usadas:
                self.cursor.execute("DELETE FROM LABLSO WHERE " + self.CLAVE_SOL + " AND LSO1COD = %s AND LSOCTIP = 'T'",
                                    key + (n,))

    def unresolved_lines(self, key):
        # ¿Queda algo pedido sin servicio o técnica del catálogo?
        self.cursor.execute(
            "SELECT 1 FROM LABLSO WHERE " + self.CLAVE_SOL + " AND ((LSOCTIP = 'T' AND COALESCE(TEC2COD, '') = '') "
            "OR (COALESCE(LSOCTIP, 'S') <> 'T' AND COALESCE(SER2COD, '') = '' AND COALESCE(LSONCAN, 0) > 0)) LIMIT 1", key
        )
        return self.cursor.fetchone() is not None

    def refresh_request_mapping(self, key, errors=()):
        # Marca de la solicitud (SOLBMAP): queda algo sin equivalencia, falta el cliente o hay que comprobarlo
        pendientes = any(e.startswith("Cliente") for e in errors)
        pendientes = pendientes or self.unresolved_lines(key)
        self.cursor.execute("UPDATE LABSOL SET SOLBMAP = %s WHERE " + self.CLAVE_CAB, ("T" if pendientes else "F",) + key)

    def place_sample(self, payload, datos, igeo_id):
        # Toma nueva: a la solicitud abierta de su orden de trabajo y su cliente o, si no hay, a una nueva.
        # Devuelve (clave, si la solicitud es nueva, errores de los que avisar)
        order = self.work_order(payload)
        key = self.find_open_request(order, datos['div_client'], datos['cod_client'])
        nueva = key is None
        if nueva:
            key = self.script_create_header(payload, datos, order)
        errores = self.script_write_sample(key, payload, datos, igeo_id)
        return key, nueva, datos['errores'] if nueva else errores

    def remove_sample(self, key, number):
        # Quita la toma de la solicitud (ha pasado a otra)
        anterior = next(m for m in self.request_samples(key) if m['SOM1COD'] == number)
        self.cursor.execute("DELETE FROM LABSMA WHERE " + self.CLAVE_SOL + " AND SOM3COD = %s", key + (number,))
        self.cursor.execute("DELETE FROM LABSOM WHERE " + self.CLAVE_SOL + " AND SOM1COD = %s", key + (number,))
        self.tidy_request_lines(key, {anterior['LSO2COD']}, self.sample_lines(anterior))

    def notice_text(self, datos, payload):
        return f"{datos['nombre_cliente']}: {(self.work_order(payload) and payload.get('nombreCliente')) or datos['descripcion']}"[:255]

    def create_grouped(self, payload, client_id, igeo_id, raw_json=None, event="CREATE", text="Solicitud creada"):
        datos = self.resolve_request(payload, client_id, raw_json)
        key, nueva, errores = self.place_sample(payload, datos, igeo_id)
        referencia = datos['referencia']
        self.logdb(event, f"{text if nueva else 'Toma añadida a la solicitud'}: {referencia}", "/".join(str(k) for k in key))
        if not nueva:
            self.mark_unseen(key)
        self.connection.commit()
        self.report_request_mapping(referencia, errores)
        if nueva:       # Un aviso por solicitud, no por toma
            self.notify_new_request(key, self.notice_text(datos, payload))
        else:
            self.notify_request_change(key, f"Toma añadida: {referencia}", True)

    def update_grouped(self, muestra, payload, client_id, igeo_id, raw_json=None):
        # Modificación de una toma agrupada: solo cambia su muestra. Devuelve False si ya tiene operación (o la solicitud,
        # planificación o presupuesto) y hay que seguir por las operaciones
        key = (muestra['DEL3COD'], muestra['SOL1SER'], muestra['SOL1COD'])
        numero = muestra['SOM1COD']
        cabecera = self.lock_request(key)
        muestras = self.request_samples(key)
        actual = next((m for m in muestras if m['SOM1COD'] == numero), None)
        if cabecera is None or actual is None:
            # Se borró en Veolab entretanto: entra como nueva
            self.create_grouped(payload, client_id, igeo_id, raw_json)
            return True
        if actual['OPE2COD'] is not None or cabecera['PLO2COD'] is not None or cabecera['PRE2COD'] is not None:
            self.connection.rollback()      # Suelta el bloqueo
            return False

        datos = self.resolve_request(payload, client_id, raw_json)
        referencia = datos['referencia']
        order = self.work_order(payload)
        cliente = (datos['div_client'] or "", datos['cod_client'] or "")
        cliente_sol = (cabecera['CLI2DEL'] or "", cabecera['CLI2COD'] or "")
        # Sin cliente en Veolab no se quita el que se haya elegido a mano; y si la solicitud no lo tenía, se completa
        otro_sitio = order != (cabecera['SOLCOTR'] or "") or (cliente[1] != "" and cliente_sol[1] != "" and cliente != cliente_sol)
        decidida = cabecera['SOLCEST'] in ('R', 'C')
        descartada = actual['SOMBDES'] == 'T'
        otras = sum(m['SOM1COD'] != numero and m['SOMBDES'] != 'T' for m in muestras)
        destino = None
        if otro_sitio or decidida:
            if cliente[1] == "":
                cliente = cliente_sol
            destino = self.find_open_request(order, *cliente)
            if destino == key:
                destino = None
        if destino is not None or ((otro_sitio or decidida) and otras > 0):
            # Cambia de orden o de cliente, o el cliente corrige una de las tomas rechazadas: sale de esta solicitud y entra
            # en la abierta de su orden o en una nueva. La rechazada la conserva, sin su id, como registro de lo decidido
            if cliente[1] != "" and datos['cod_client'] == "":
                self.keep_request_client(datos, cabecera)
            if decidida:
                self.cursor.execute("UPDATE LABSOM SET SOMCIDG = NULL WHERE " + self.CLAVE_SOL + " AND SOM1COD = %s", key + (numero,))
            else:
                self.remove_sample(key, numero)
                if otras == 0:
                    self.cursor.execute(
                        "UPDATE LABSOL SET SOLCEST = 'C', SOLCMOT = %s, SOLTDEC = NOW() WHERE " + self.CLAVE_CAB,
                        (f"La toma {referencia} ha pasado en iGEO a la orden de trabajo {order}"[:255],) + key
                    )
                else:
                    self.refresh_request_mapping(key)
            nuevo, nueva, errores = self.place_sample(payload, datos, igeo_id)
            self.logdb("UPDATE", f"Toma pasada a otra solicitud: {referencia}",
                       "/".join(str(k) for k in key) + " -> " + "/".join(str(k) for k in nuevo))
            sigue = not decidida and otras > 0      # La de origen, pendiente y con una toma menos
            if sigue:
                self.mark_unseen(key)
            if not nueva:
                self.mark_unseen(nuevo)
            self.connection.commit()
            self.report_request_mapping(referencia, errores)
            if nueva:
                self.notify_new_request(nuevo, self.notice_text(datos, payload))
            else:
                self.notify_request_change(nuevo, f"Toma añadida: {referencia}", True)
            if sigue:
                self.notify_request_change(key, f"Toma pasada a otra solicitud: {referencia}")
            return True

        if otro_sitio:
            # Es su única toma: la solicitud sigue a la toma
            self.cursor.execute("UPDATE LABSOL SET SOLCOTR = %s, SOLCREF = %s WHERE " + self.CLAVE_CAB,
                                (order or None, str(order or referencia)[:100]) + key)
        if datos['cod_client'] != "" and (datos['div_client'] or "", datos['cod_client']) != cliente_sol:
            self.cursor.execute("UPDATE LABSOL SET CLI2DEL = %s, CLI2COD = %s, TAR2DEL = %s, TAR2COD = %s WHERE " + self.CLAVE_CAB,
                                (datos['div_client'], datos['cod_client'], datos['div_tar'], datos['cod_tar']) + key)
        elif datos['cod_client'] == "" and cliente_sol[1] != "":
            datos['errores'] = [e for e in datos['errores'] if not e.startswith("Cliente sin mapear")]
        antes = self.sample_contents(key, numero)
        errores = self.script_write_sample(key, payload, datos, igeo_id, numero)
        cambio = self.sample_change(antes, self.sample_contents(key, numero), referencia)
        if cambio or decidida or descartada:
            self.mark_unseen(key)
        if decidida:
            # El cliente la corrige tras la reclamación del laboratorio: vuelve a quedar pendiente de decidir
            self.cursor.execute("UPDATE LABSOL SET SOLCEST = 'P', SOLCMOT = NULL, SOLTDEC = NULL, USR2DEL = NULL, USR2COD = NULL WHERE "
                                + self.CLAVE_CAB, key)
        self.logdb("UPDATE", f"Solicitud {'reabierta' if decidida else 'actualizada'}: {referencia}", "/".join(str(k) for k in key))
        self.connection.commit()
        self.report_request_mapping(referencia, errores)
        if decidida or descartada:
            self.notify_new_request(key, self.notice_text(datos, payload))
        elif cambio:
            self.notify_request_change(key, cambio)
        return True

    def keep_request_client(self, datos, cabecera):
        # La toma sigue sin cliente en iGEO, pero en su solicitud se eligió a mano: se lo lleva a la solicitud nueva
        datos['div_client'], datos['cod_client'] = cabecera['CLI2DEL'] or "", cabecera['CLI2COD']
        datos['errores'] = [e for e in datos['errores'] if not e.startswith("Cliente sin mapear")]
        self.cursor.execute("SELECT TAR2DEL, TAR2COD, CLICNOM FROM SINCLI WHERE DEL3COD = %s AND CLI1COD = %s",
                            (datos['div_client'], datos['cod_client']))
        row = self.cursor.fetchone() or {}
        datos['nombre_cliente'] = row.get('CLICNOM') or ""
        if row.get('TAR2COD'):
            datos['div_tar'], datos['cod_tar'] = row.get('TAR2DEL') or "", row['TAR2COD']

    def delete_grouped(self, muestra, referencia):
        # Baja de una toma agrupada: queda descartada en su solicitud; si no quedan otras, la solicitud se cancela. Devuelve
        # False si ya tiene operación (o la solicitud, planificación o presupuesto)
        key = (muestra['DEL3COD'], muestra['SOL1SER'], muestra['SOL1COD'])
        numero = muestra['SOM1COD']
        cabecera = self.lock_request(key)
        muestras = self.request_samples(key)
        actual = next((m for m in muestras if m['SOM1COD'] == numero), None)
        if cabecera is not None and actual is not None:
            if actual['OPE2COD'] is not None or cabecera['PLO2COD'] is not None or cabecera['PRE2COD'] is not None:
                self.connection.rollback()
                return False
            if cabecera['SOLCEST'] in ('P', 'A'):
                if any(m['SOM1COD'] != numero and m['SOMBDES'] != 'T' for m in muestras):
                    self.cursor.execute(
                        "UPDATE LABSOM SET SOMBDES = 'T', SOMCLIN = %s WHERE " + self.CLAVE_SOL + " AND SOM1COD = %s",
                        (self.LINEAS_ELIMINADA,) + key + (numero,)
                    )
                    # La marca de errores solo se revisa si podía venir de sus líneas (también se pone por el cliente)
                    revisar = (cabecera['CLI2COD'] or "") != "" and self.unresolved_lines(key)
                    self.tidy_request_lines(key, {actual['LSO2COD']}, self.sample_lines(actual))
                    if revisar:
                        self.refresh_request_mapping(key)
                    self.logdb("DELETE", f"Toma descartada en su solicitud (eliminada en iGEO): {referencia}",
                               "/".join(str(k) for k in key))
                    if actual['SOMBDES'] != 'T':
                        self.mark_unseen(key)
                    self.connection.commit()
                    if actual['SOMBDES'] != 'T':
                        self.notify_request_change(key, f"Toma dada de baja en iGEO: {referencia}")
                    return True
                self.cursor.execute(
                    "UPDATE LABSOL SET SOLCEST = 'C', SOLCMOT = %s, SOLTDEC = NOW() WHERE " + self.CLAVE_CAB,
                    (self.MOTIVO_BAJA_IGEO,) + key
                )
        self.logdb("DELETE", f"Solicitud cancelada (eliminada en iGEO): {referencia}", "")
        self.connection.commit()
        return True

    def report_request_mapping(self, reference, errores_mapeo):
        # Errores de mapeo de la solicitud en IGELOG y aviso G (sin operación) para Recepción
        if not errores_mapeo:
            return
        for err in errores_mapeo:
            self.logdb("WARNING", err, reference)
        self.logdb("WARNING", f"Solicitud creada con errores de mapeo: {reference}", "; ".join(errores_mapeo))
        self.notify_reception_error(reference, "Solicitud con errores de mapeo: " + "; ".join(errores_mapeo))

    def mark_unseen(self, key):
        # Veolab la señala en el listado (círculo azul) hasta que alguien del laboratorio la abra. Dentro de la transacción
        if self.column_exists('LABSOL', 'SOLBVIS'):
            self.cursor.execute("UPDATE LABSOL SET SOLBVIS = NULL WHERE " + self.CLAVE_CAB, key)

    def sample_contents(self, key, number):
        # Lo que ve el laboratorio de una toma: (lo que se analiza, sus demás datos). Para saber si iGEO ha cambiado algo
        self.cursor.execute(
            "SELECT LSO2COD, SOMCLIN, SOMCIDE, SOMCDES, SOMCTIM, SOMTTOM, SOMCLUR, SOMCOBS, MAT2DEL, MAT2COD FROM LABSOM WHERE "
            + self.CLAVE_SOL + " AND SOM1COD = %s", key + (number,)
        )
        toma = self.cursor.fetchone()
        if toma is None:
            return None
        lineas = self.request_lines(key)
        # Sin SOMCLIN (solicitud anterior a la 3.2), las técnicas son todas las de la solicitud
        propias = {ln['LSO1COD'] for ln in lineas} if toma['SOMCLIN'] is None else self.sample_lines(toma)
        analisis = sorted(
            [str(ln[c] or "") for c in ('LSOCTIP', 'SER2DEL', 'SER2COD', 'TEC2DEL', 'TEC2COD', 'LSOCREF')]
            for ln in lineas if ln['LSO1COD'] == toma['LSO2COD'] or (ln['LSOCTIP'] == 'T' and ln['LSO1COD'] in propias)
        )
        self.cursor.execute(
            "SELECT AUT3DEL, AUT3COD, SMACVAL FROM LABSMA WHERE " + self.CLAVE_SOL + " AND SOM3COD = %s ORDER BY AUT3DEL, AUT3COD",
            key + (number,)
        )
        campos = [tuple(str(v or "") for v in c.values()) for c in self.cursor.fetchall()]
        datos = [str(v or "") for c, v in toma.items() if c not in ('LSO2COD', 'SOMCLIN')]
        return analisis, (datos, campos)

    @staticmethod
    def sample_change(before, after, reference):
        # Texto del aviso, o vacío si iGEO ha reenviado la toma sin cambiar nada
        if before is None or after is None or before == after:
            return ""
        if before[0] != after[0]:
            return f"Servicio o parámetros cambiados: {reference}"
        return f"Datos cambiados: {reference}"

    def notify_request_change(self, key, text, added=False):
        # Aviso de que una solicitud que ya estaba ha cambiado, a quien puede decidirla. Nunca interrumpe el proceso
        try:
            self.cursor.execute(
                "SELECT SINCLI.CLICNOM FROM LABSOL LEFT JOIN SINCLI ON (LABSOL.CLI2DEL = SINCLI.DEL3COD "
                "AND LABSOL.CLI2COD = SINCLI.CLI1COD) WHERE LABSOL.DEL3COD = %s AND LABSOL.SOL1SER = %s AND LABSOL.SOL1COD = %s "
                "AND LABSOL.SOLCEST = 'P'", key
            )
            row = self.cursor.fetchone()
            if row is not None:         # Decidida o cancelada: no hay nada que decidir
                self.notify_new_request(key, f"{row['CLICNOM'] or ''}: {text}"[:255], 'added' if added else 'changed')
        except Exception as e:
            logging.error(f"No se pudo avisar del cambio en la solicitud {key}: {e}")
        finally:
            self.connection.commit()        # Cierra la lectura aunque no se haya avisado a nadie

    def replace_request_notice(self, key, user, added):
        # Antes de avisar de un cambio a un usuario: False si aún no ha visto el aviso anterior de esa solicitud (o, si es una
        # toma añadida, si se le avisó hace menos de MINUTOS_TANDA: las de una orden llegan seguidas). Si no, quita el
        # anterior: cada usuario conserva solo el último de cada solicitud, como en Veolab
        self.cursor.execute(
            "SELECT ACCNOT.DEL3COD, ACCNOT.NOT1COD, ACCNOT.NOTTFEC > NOW() - INTERVAL %s MINUTE AS RECIENTE, "
            "(SELECT COUNT(*) FROM ACCAVI WHERE ACCAVI.AVICTIP = %s AND ACCAVI.NOT2DEL = ACCNOT.DEL3COD "
            "AND ACCAVI.NOT2COD = ACCNOT.NOT1COD) AS SINVER FROM ACCNOT WHERE ACCNOT.NOTCTIP = %s AND ACCNOT.USU2DEL = %s "
            "AND ACCNOT.USU2COD = %s AND ACCNOT.SOL2DEL = %s AND ACCNOT.SOL2SER = %s AND ACCNOT.SOL2COD = %s",
            (self.MINUTOS_TANDA, self.AVISO_NOTIFICACION, self.NOTIF_SOLICITUD, user['DEL3COD'] or "", user['USU1COD']) + tuple(key)
        )
        anteriores = self.cursor.fetchall()
        if any(a['SINVER'] or (added and a['RECIENTE']) for a in anteriores):
            return False
        for a in anteriores:
            self.cursor.execute("DELETE FROM ACCNOT WHERE DEL3COD = %s AND NOT1COD = %s", (a['DEL3COD'], a['NOT1COD']))
        return True

    def notify_new_request(self, request_key, text, change=None):
        # Aviso de solicitud nueva (L) a quien puede decidirla, como hace Veolab al registrarla (LABCON.CONBSOL). Con change
        # ('added' o 'changed'), de un cambio en una que ya estaba
        try:
            self.cursor.execute("SELECT CONBSOL FROM LABCON WHERE CON1COD = 1")
            if (self.cursor.fetchone() or {}).get('CONBSOL') != 'T':
                return
            self.cursor.execute(
                "SELECT DISTINCT ACCUSU.DEL3COD, ACCUSU.USU1COD FROM ACCUSU "
                "INNER JOIN ACCPYF ON (ACCUSU.PER2DEL = ACCPYF.DEL3COD AND ACCUSU.PER2COD = ACCPYF.PER3COD) "
                "WHERE ACCPYF.FUN3COD = %s AND (ACCPYF.PYFNACC MOD 4) = 3 AND ACCUSU.USUNTIP = 0 "
                "AND (ACCUSU.USUBBAJ IS NULL OR ACCUSU.USUBBAJ <> 'T')",
                (self.FUNCION_SOLICITUDES,)
            )
            for usuario in self.cursor.fetchall():
                if change and not self.replace_request_notice(request_key, usuario, change == 'added'):
                    continue
                delegacion = usuario['DEL3COD'] or ""
                cod_not = self.next_division_key('ACCNOT', 'NOT1COD', delegacion)
                self.cursor.execute(
                    "INSERT INTO ACCNOT (DEL3COD, NOT1COD, NOTTFEC, NOTCTIP, NOTCAVI, USU2DEL, USU2COD, SOL2DEL, SOL2SER, "
                    "SOL2COD) VALUES (%s, %s, NOW(), %s, %s, %s, %s, %s, %s, %s)",
                    (delegacion, cod_not, self.NOTIF_SOLICITUD, text, delegacion, usuario['USU1COD']) + tuple(request_key)
                )
                cod_avi = self.next_division_key('ACCAVI', 'AVI1COD', delegacion)
                self.cursor.execute(
                    "INSERT INTO ACCAVI (DEL3COD, AVI1COD, AVITFEC, AVICTIP, USU2DEL, USU2COD, NOT2DEL, NOT2COD) "
                    "VALUES (%s, %s, NOW(), %s, %s, %s, %s, %s)",
                    (delegacion, cod_avi, self.AVISO_NOTIFICACION, delegacion, usuario['USU1COD'], delegacion, cod_not)
                )
            self.connection.commit()
        except Exception as e:
            logging.error(f"No se pudo avisar de la solicitud nueva {request_key}: {e}")

    def create_request(self, payload, client_id, igeo_id, raw_json=None):
        # Alta de una toma como solicitud. Idempotente: si ya hay solicitud u operación de esa toma, no se repite
        self.ensure_connection()
        self.refresh_serial()
        referencia = payload['codigoMuestra']
        if (self.grouping_enabled() and self.find_request_sample(referencia, igeo_id) is not None) or \
                self.get_request(referencia, igeo_id) is not None or \
                self.sample_exists(referencia, client_id, payload.get('codigoDelegacion'), igeo_id):
            self.logdb("WARNING", f"Alta duplicada ignorada (la solicitud o la muestra ya existe): {referencia}", "", True)
            return
        if self.grouping_enabled():
            self.create_grouped(payload, client_id, igeo_id, raw_json)
            return
        division, serial, code, texto, errores = self.script_create_request(payload, client_id, igeo_id, raw_json)
        self.logdb("CREATE", f"Solicitud creada: {referencia}", f"{division}/{serial}/{code}")
        self.connection.commit()
        self.report_request_mapping(referencia, errores)
        self.notify_new_request((division, serial, code), texto)

    def update_request(self, payload, client_id, igeo_id, raw_json=None):
        # Modificación de una toma que entró como solicitud. Devuelve False si la toma tiene que seguir el camino de
        # las operaciones (la solicitud ya generó su operación, o no hay solicitud pero sí operación)
        self.ensure_connection()
        referencia = payload['codigoMuestra']
        agrupar = self.grouping_enabled()
        muestra = self.find_request_sample(referencia, igeo_id) if agrupar else None
        if muestra is not None:
            self.refresh_serial()       # Puede pasar a una solicitud nueva
            return self.update_grouped(muestra, payload, client_id, igeo_id, raw_json)
        solicitud = self.get_request(referencia, igeo_id)
        if solicitud is None:
            if self.sample_exists(referencia, client_id, payload.get('codigoDelegacion'), igeo_id):
                return False
            # No existía: se da de alta como solicitud
            self.refresh_serial()
            if agrupar:
                self.create_grouped(payload, client_id, igeo_id, raw_json, "WARNING", "UPDATE de toma inexistente; se crea como solicitud")
                return True
            division, serial, code, texto, errores = self.script_create_request(payload, client_id, igeo_id, raw_json)
            self.logdb("WARNING", f"UPDATE de toma inexistente; se crea como solicitud: {referencia}", f"idEntidadIgeo={igeo_id}")
            self.connection.commit()
            self.report_request_mapping(referencia, errores)
            self.notify_new_request((division, serial, code), texto)
            return True
        if solicitud['generada']:
            return False
        clave = (solicitud['DEL3COD'], solicitud['SOL1SER'], solicitud['SOL1COD'])
        antes = self.sample_contents(clave, 1) if agrupar else None
        division, serial, code, texto, errores = self.script_create_request(payload, client_id, igeo_id, raw_json, solicitud)
        reabierta = solicitud['SOLCEST'] in ('R', 'C')
        cambio = self.sample_change(antes, self.sample_contents(clave, 1), referencia) if agrupar else ""
        if agrupar and (cambio or reabierta):
            self.mark_unseen(clave)
        if reabierta:
            # El cliente la corrige tras la reclamación del laboratorio: vuelve a quedar pendiente de decidir
            self.cursor.execute(
                "UPDATE LABSOL SET SOLCEST = 'P', SOLCMOT = NULL, SOLTDEC = NULL, USR2DEL = NULL, USR2COD = NULL "
                "WHERE DEL3COD = %s AND SOL1SER = %s AND SOL1COD = %s", (division, serial, code)
            )
        self.logdb("UPDATE", f"Solicitud {'reabierta' if reabierta else 'actualizada'}: {referencia}", f"{division}/{serial}/{code}")
        self.connection.commit()
        self.report_request_mapping(referencia, errores)
        if reabierta:
            self.notify_new_request((division, serial, code), texto)
        elif cambio:
            self.notify_request_change(clave, cambio)
        return True

    def delete_request(self, payload, igeo_id=None):
        # Baja de una toma que entró como solicitud: si sigue sin generar nada, queda cancelada con el motivo. Devuelve
        # False si hay que borrar operaciones como hasta ahora (la solicitud ya generó su operación o no hay solicitud)
        self.ensure_connection()
        referencia = payload['codigoMuestra']
        muestra = self.find_request_sample(referencia, igeo_id) if self.grouping_enabled() else None
        if muestra is not None:
            return self.delete_grouped(muestra, referencia)
        solicitud = self.get_request(referencia, igeo_id)
        if solicitud is None or solicitud['generada']:
            return False
        if solicitud['SOLCEST'] in ('P', 'A'):
            self.cursor.execute(
                "UPDATE LABSOL SET SOLCEST = 'C', SOLCMOT = %s, SOLTDEC = NOW() WHERE DEL3COD = %s AND SOL1SER = %s AND SOL1COD = %s",
                (self.MOTIVO_BAJA_IGEO, solicitud['DEL3COD'], solicitud['SOL1SER'], solicitud['SOL1COD'])
            )
        self.logdb("DELETE", f"Solicitud cancelada (eliminada en iGEO): {referencia}", "")
        self.connection.commit()
        return True

    def create_sample(self, payload, client_id, igeo_id, raw_json=None):
        self.ensure_connection()
        # Relee la serie predeterminada vigente (puede haber cambiado sin reiniciar).
        self.refresh_serial()
        if self.sample_exists(payload['codigoMuestra'], client_id, payload.get('codigoDelegacion'), igeo_id):
            self.logdb("WARNING", f"Alta duplicada ignorada (la muestra ya existe): {payload['codigoMuestra']}", "", True)
            return
        self.script_create_sample(payload, client_id, igeo_id, raw_json)
        self.logdb("CREATE", f"Muestra creada: {payload['codigoMuestra']}", "")
        self.connection.commit()

    def script_update_sample(self, payload, op, igeo_id=None, raw_json=None):
        # Actualiza SOLO la cabecera de la operación y rehace los autodefinibles.
        # No toca parámetros (LABRES/LABCOR) ni resultados del laboratorio.
        div, serial, code = op['DEL3COD'], op['OPE1SER'], op['OPE1COD']

        set_cols = ["OPECDES = %s", "OPECOBS = %s", "OPETREC = %s", "OPECTEM = %s",
                    "OPECENV = %s", "OPECLUR = %s", "OPECCAN = %s", "OPECREC = %s"]
        set_val = [
            payload.get('muestra'),
            payload.get('observaciones'),
            self.sample_datetime(payload),
            self.cut(payload.get('temperatura'), 50),
            self.cut(payload.get('tipoEnvase'), 255),
            self.cut(payload.get('lugarRecogidaMuestra'), 100),
            self.cut(payload.get('volumenMuestra'), 50),
            self.cut(payload.get('transportista'), 100),
        ]
        # Si la operación se emparejó por referencia+cliente (respaldo) pero no tenía el
        # id de iGEO guardado, se rellena ahora OPECIDG para que los próximos UPDATE la
        # localicen directamente por id.
        if igeo_id is not None and str(igeo_id).strip() != "":
            set_cols.append("OPECIDG = %s")
            set_val.append(igeo_id)
        # Actualiza el JSON recibido si el usuario ha añadido la columna OPECJSO (opcional).
        # Se normaliza (indentado + CRLF) para que el visor de Veolab lo muestre bien.
        if raw_json is not None and self.column_exists('LABOPE', 'OPECJSO'):
            set_cols.append("OPECJSO = %s")
            set_val.append(self.json_for_viewer(raw_json))
        query = (
            "UPDATE LABOPE SET " + ", ".join(set_cols) +
            " WHERE DEL3COD = %s AND OPE1SER = %s AND OPE1COD = %s"
        )
        val = tuple(set_val) + (div, serial, code)
        self.cursor.execute(query, val)

        # Los autodefinibles son valores del técnico (sin resultados de laboratorio),
        # así que se pueden rehacer a partir del payload.
        self.cursor.execute(
            "DELETE FROM LABOYA WHERE OPE3DEL = %s AND OPE3SER = %s AND OPE3COD = %s",
            (div, serial, code)
        )
        # El autodefinible cero es obligatorio
        self.cursor.execute(
            "INSERT INTO LABOYA (OPE3DEL, OPE3SER, OPE3COD, AUT3DEL, AUT3COD) VALUES (%s, %s, %s, %s, %s)",
            (div, serial, code, '', 0)
        )
        for field, value in self.iter_fields_with_subgroup(payload, "otrosParametros"):
            selfdefining = self.get_selfdefining(field)
            if selfdefining is not None:
                self.cursor.execute(
                    "INSERT INTO LABOYA (OPE3DEL, OPE3SER, OPE3COD, AUT3DEL, AUT3COD, OYACVAL) VALUES (%s, %s, %s, %s, %s, %s)",
                    (div, serial, code, selfdefining.division, selfdefining.code, value)
                )

    def update_sample(self, payload, client_id, igeo_id, raw_json=None):
        # Modifica una muestra existente EN SITIO: solo cabecera + autodefinibles, y solo
        # si está registrada (OPENEST=0). Si no se encuentra, se da de alta. No borra ni recrea.
        self.ensure_connection()
        op = self.get_operation_full(payload['codigoMuestra'], client_id, payload.get('codigoDelegacion'), igeo_id)
        if op is None:
            # No existía (p.ej. el CREATE se perdió o la muestra se borró en Veolab): se crea
            # como alta, dejando aviso de que llegó como UPDATE. El emparejamiento por el id
            # inmutable de iGEO (OPECIDG) es el que evita crear duplicados aquí.
            # Relee la serie predeterminada vigente para el alta.
            self.refresh_serial()
            # El aviso se escribe DESPUÉS del alta: si el alta falla (p.ej. la muestra
            # llega sin grupo de análisis) no debe quedar en IGELOG un "se crea como
            # alta" de una muestra que en realidad no ha entrado.
            self.script_create_sample(payload, client_id, igeo_id, raw_json)
            self.logdb("WARNING", f"UPDATE de muestra inexistente; se crea como alta: {payload['codigoMuestra']}", f"idEntidadIgeo={igeo_id}", True)
            self.connection.commit()
            return
        try:
            registrada = int(op['OPENEST']) == 0
        except (TypeError, ValueError):
            registrada = False
        if not registrada:
            self.logdb("WARNING", f"UPDATE no aplicado: la muestra ya avanzó de estado y no admite cambios (OPENEST={op['OPENEST']}): {payload['codigoMuestra']}", "", True)
            # Aviso a Recepción: el cliente cambió la toma en iGEO cuando ya se estaba analizando (LabTecnic, 19-05-2026)
            self.notify_reception_error(payload['codigoMuestra'],
                                        "Modificación de iGEO no aplicada: la muestra ya no está en estado registrada",
                                        (op['DEL3COD'], op['OPE1SER'], op['OPE1COD']))
            return
        self.script_update_sample(payload, op, igeo_id, raw_json)
        self.logdb("UPDATE", f"Muestra actualizada: {payload['codigoMuestra']}", "")
        self.connection.commit()

    def delete_sample(self, payload, client_id, igeo_id=None):
        # Borra de la base de datos la muestra de entrada, solo si sigue registrada (OPENEST = 0), igual que las
        # modificaciones: con trabajo o resultados del laboratorio, o con varias operaciones de la misma toma, no
        # se borra nada y se avisa a Recepción
        self.ensure_connection()
        referencia = payload['codigoMuestra']
        operaciones = self.get_operations_to_delete(referencia, client_id, payload.get('codigoDelegacion'), igeo_id)
        if not operaciones:
            self.logdb("WARNING", f"DELETE ignorado, muestra inexistente: {referencia}", f"idEntidadIgeo={igeo_id}", True)
            return
        motivo = None
        if len(operaciones) > 1:
            motivo = "hay varias operaciones de la misma toma"
        elif str(operaciones[0]['OPENEST'] or 0) != "0" or operaciones[0]['OPECIGE'] not in ('R', 'E', 'X'):
            motivo = "la muestra ya no está en estado registrada"
        op = operaciones[0]
        clave = (op['DEL3COD'], op['OPE1SER'], op['OPE1COD'])
        if motivo is not None:
            self.logdb("WARNING", f"DELETE no aplicado, {motivo}: {referencia}", f"idEntidadIgeo={igeo_id}", True)
            self.notify_reception_error(referencia, f"Eliminada en iGEO, pero no en Veolab: {motivo}", clave)
            return
        self.script_delete_sample(referencia, clave)
        self.logdb("DELETE", f"Muestra eliminada: {referencia}", "")
        self.connection.commit()