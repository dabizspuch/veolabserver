import pika
import json
import time
import signal
import os
import re
import logging
import hashlib
from logging.handlers import RotatingFileHandler
from threading import Thread, Event
from .database.database_config import DatabaseConfig
from .database.database_veolab import DatabaseVeolab, DatabaseUnavailable, is_unavailable, normalize_igeo_codes
from pika.exceptions import AMQPConnectionError, IncompatibleProtocolError

db_cfg = DatabaseConfig()
db_cfg.read_config()

instance_id = re.sub(r"[^a-zA-Z0-9_-]", "_", db_cfg.database.lower())

base_log_dir = "/var/log/veolabserver"
if os.name == 'nt':  # Windows
    base_log_dir = "C:\\veolabserver\\logs"

log_dir = os.path.join(base_log_dir, instance_id)
os.makedirs(log_dir, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        RotatingFileHandler(
            os.path.join(log_dir, "veolabserver.log"),
            maxBytes=5 * 1024 * 1024, backupCount=3, encoding='utf-8'
        ),
        logging.StreamHandler()
    ]
)
# pika es muy verboso en INFO (estado de canales, "Connection is idle", etc.);
# solo nos interesan sus avisos y errores.
logging.getLogger("pika").setLevel(logging.WARNING)

stop_event = Event()

def process_received(body, database):
    # Procesa mensajes recibidos en la cola de analíticasRecibidas
    referencia = ""
    comando = ""
    try:
        # La conexión puede haberse cerrado por inactividad. Se revisa antes de consultar nada: si no, no se vería que
        # las tomas entran como solicitudes. Y se parte de una transacción nueva, para no leer datos antiguos
        database.ensure_connection()
        database.end_transaction()
        json_body = json.loads(body)
        # Se guardan antes de procesar: si algo falla, el aviso de IGELOG tiene que
        # identificar la muestra para que el laboratorio sepa cuál no ha entrado y
        # pueda pedir que se la reenvíen.
        referencia = json_body.get('codigoEntidadIgeo') or ""

        payload = normalize_igeo_codes(json_body['datos'])
        client_id = json_body['empresaId']
        igeo_id = json_body['idEntidadIgeo']
        raw_json = body.decode('utf-8')  # JSON recibido tal cual, para guardarlo en OPECJSO

        comando = json_body['comando'] or 'CREATE'
        logging.info(f"Recibido {comando} muestra {json_body.get('codigoEntidadIgeo')} (empresa {client_id})")
        logging.debug(f"Payload recibido: {raw_json}")

        # Con «Recibir como solicitudes» (ACCPAR.PARBIGS) las tomas entran como solicitudes de cliente; las que ya
        # generaron su operación (o entraron antes como operaciones) siguen el camino de siempre
        solicitudes = database.requests_enabled()
        if json_body['comando'] == 'CREATE' or json_body['comando'] is None:
            if solicitudes:
                database.create_request(payload, client_id, igeo_id, raw_json)
            else:
                database.create_sample(payload, client_id, igeo_id, raw_json)
        elif json_body['comando'] == 'UPDATE':
            if not (solicitudes and database.update_request(payload, client_id, igeo_id, raw_json)):
                database.update_sample(payload, client_id, igeo_id, raw_json)
        elif json_body['comando'] == 'DELETE':
            if not (solicitudes and database.delete_request(payload, igeo_id)):
                database.delete_sample(payload, client_id, igeo_id)
        else:
            # Se confirma igualmente, pero deja rastro: antes desaparecía sin anotar nada
            database.logdb("WARNING", f"Mensaje de iGEO con un comando desconocido: {comando}", referencia, True)

        # Si la muestra había fallado antes y ahora entra (p.ej. al reenviarla), se quita
        # su notificación de error. Solo Veolab 3 tiene estas notificaciones.
        # Un fallo aquí no debe hacer pasar la muestra por no procesada.
        if referencia:
            try:
                if database.supports_notifications():
                    database.clear_reception_notifications(referencia, commit=True)
            except Exception as e:
                logging.warning(f"No se pudo quitar la notificación de error de {referencia}: {e}")

    except json.JSONDecodeError as e:
        database.rollback()
        database.logdb("ERROR", "Error al decodificar el cuerpo JSON:", e, True)
        database.notify_reception_error("", f"Mensaje de iGEO con JSON no válido: {e}")
    except Exception as e:
        # Lo grabado a medias se deshace antes de anotar el error (logdb confirma la transacción)
        database.rollback()
        if is_unavailable(e):
            # No es culpa de la toma: no se descarta, se repite cuando la base de datos responda (handle_message)
            raise DatabaseUnavailable(str(e)) from e
        # El mensaje se descarta (se hace ack igualmente), así que este aviso es el único
        # rastro que le queda al laboratorio: lleva la referencia de iGEO para poder
        # reclamar el reenvío de la muestra.
        etiqueta = f" ({comando})" if comando else ""
        if referencia:
            texto = f"Muestra NO procesada{etiqueta}: {referencia}"
        else:
            texto = f"Muestra NO procesada{etiqueta}: sin referencia en el mensaje"
        database.logdb("ERROR", texto, e, True)
        database.notify_reception_error(referencia, f"Muestra NO procesada{etiqueta}: {e}")
    finally:
        # Todo lo que había que grabar ya está confirmado: las consultas de después no deben dejar una transacción abierta
        database.end_transaction()


def performed_sample(json_body):
    # Referencia e id de iGEO de la muestra de una respuesta. En los rechazos, mensajeEnviado puede no venir; entonces el
    # id se saca del texto de los errores («Formulario de ejecución no encontrado para id 5271404»)
    enviado = json_body.get('mensajeEnviado')
    if isinstance(enviado, str):
        try:
            enviado = json.loads(enviado)
        except ValueError:
            enviado = None
    if not isinstance(enviado, dict):
        enviado = {}
    datos = enviado.get('datos') if isinstance(enviado.get('datos'), dict) else {}
    referencia = datos.get('codigoMuestra') or enviado.get('codigoEntidadIgeo')
    igeo_id = enviado.get('idEntidadIgeo') or datos.get('id')
    if not igeo_id and not referencia:
        encontrado = re.search(r"\bpara id (\d+)", str(json_body.get('errores') or ""))
        igeo_id = int(encontrado.group(1)) if encontrado else None
    return referencia, igeo_id


def process_performed(body, database):
    # Procesa mensajes recibidos en la cola de resultadoAnaliticasRealizadas
    try:
        # La conexión MySQL de este listener puede haberse cerrado por inactividad;
        # la revalidamos/reconectamos antes de marcar la muestra o escribir en el log.
        database.ensure_connection()
        database.end_transaction()
        json_body = json.loads(body)
        referencia, igeo_id = performed_sample(json_body)
        if json_body['codigo'] == "1":  # Sin errores
            database.report_accepted(referencia, igeo_id, json_body['mensaje'])
        else:
            database.report_rejected(referencia, igeo_id, json_body.get('mensaje'), json_body.get('errores'))

    except json.JSONDecodeError as e:
        database.rollback()
        database.logdb("ERROR", "Error al decodificar el cuerpo JSON:", e, True)
    except Exception as e:
        database.rollback()
        if is_unavailable(e):
            raise DatabaseUnavailable(str(e)) from e
        database.logdb("ERROR", "Error inesperado:", e, True)
    finally:
        database.end_transaction()


# Informes que no han podido salir: clave de la operación -> motivo, hora del último aviso y del último intento. Sin
# esto, un informe atascado (cliente sin cola, sin PDF, cola inexistente) anotaba una fila en IGELOG por ciclo, para
# siempre. Vive en memoria: al reiniciar el servicio se avisa una vez más
held_reports = {}
last_log_purge = 0.0            # Última purga de IGELOG (una al día)
LOG_MONTHS = 12                 # Meses de registro que se conservan (decidido por David el 23-dic-2026); 0 = no se borra nada
HELD_NOTICE_SECONDS = 3600      # Entre avisos del mismo informe por el mismo motivo
HELD_RETRY_SECONDS = 600        # Entre intentos de envío de un informe cuyo envío ha fallado


def hold_report(database, operation, reference, reason, text, details=""):
    # Deja un informe sin enviar. Lo anota en IGELOG la primera vez y luego una vez por hora, y avisa a Recepción
    # la primera vez (la notificación sustituye a la anterior de la misma operación)
    now = time.time()
    held = held_reports.get(operation)
    first = held is None or held['reason'] != reason
    if first or now - held['noticed'] >= HELD_NOTICE_SECONDS:
        held_reports[operation] = {'reason': reason, 'noticed': now, 'tried': now}
        database.logdb("ERROR", text, f"{reference} {details}".strip(), True)
        if first:
            database.notify_reception_error(reference or "", text, operation)
    else:
        held['tried'] = now


def release_report(database, operation, reference):
    # El informe ha salido: se olvida y se quita su aviso
    if held_reports.pop(operation, None) is None:
        return
    try:
        if database.supports_notifications():
            database.clear_reception_notifications(reference, operation, commit=True)
    except Exception as e:
        logging.warning(f"No se pudo quitar la notificación del informe {reference}: {e}")


def purge_log(database):
    # Una vez al día quita del registro de Veolab (IGELOG) lo anterior a LOG_MONTHS meses. Un fallo no detiene los informes
    global last_log_purge
    if LOG_MONTHS <= 0:
        return
    if time.time() - last_log_purge < 86400:
        return
    last_log_purge = time.time()
    try:
        borradas = database.purge_log(LOG_MONTHS)
        if borradas:
            logging.info(f"Registro de iGEO: borradas {borradas} filas de más de {LOG_MONTHS} meses")
    except Exception as e:
        database.rollback()
        logging.warning(f"No se pudo purgar el registro de iGEO: {e}")


def process_reports(connection, channel, environment=None):
    # Envía informes finalizados a la cola de analiticasRealizadas. Devuelve el canal en uso: si el recibido estaba
    # cerrado se abre otro, y quien llama tiene que seguir con ese
    database = None
    try:
        database = DatabaseVeolab()
        # El entorno es el de la conexión abierta, no el que haya ahora en Veolab: si se acaba de cambiar, los informes
        # del nuevo esperan a que el servicio se reinicie con su servidor
        database.environment = environment
        database.open()

        if database.connection is not None:
            purge_log(database)
            include_pdf_json = database.is_pre_environment()
            rows = database.get_report_rows()
            pending = set()
            for row in rows:
                if stop_event.is_set():
                    break
                operation = (row['OPE1DEL'], row['OPE1SER'], row['OPE1COD'])
                reference = row.get('OPECREF') or ""
                pending.add(operation)

                # Sin cola del cliente (SINCLI.CLICCIG) no hay a dónde publicar: no se intenta
                queue = row.get('CLICCIG')
                if not queue:
                    hold_report(database, operation, reference, 'cola',
                                "Informe NO enviado a iGEO: el cliente no tiene cola de iGEO")
                    continue

                # Sin PDF (fecha de envío puesta a mano o documento borrado) iGEO recibiría los resultados sin documento
                # y la operación quedaría como enviada: se deja pendiente hasta que el informe tenga su PDF
                if database.get_report_document(row['INF1DEL'], row['INF1SER'], row['INF1COD']) is None:
                    hold_report(database, operation, reference, 'pdf',
                                "Informe NO enviado a iGEO: el informe no tiene documento PDF")
                    continue

                # Un envío fallido no se repite en cada ciclo
                held = held_reports.get(operation)
                if held is not None and held['reason'] == 'envio' and time.time() - held['tried'] < HELD_RETRY_SECONDS:
                    continue

                try:
                    report = database.build_report(row, include_pdf_json)
                except Exception as e:
                    logging.error(f"Error al construir el informe de la operación {reference}: {e}. "
                                  f"Se omite esa muestra y se continúa con el resto.")
                    continue
                if not report['datos'].get('pdfAnalitica'):
                    hold_report(database, operation, reference, 'pdf',
                                "Informe NO enviado a iGEO: el documento PDF del informe está vacío")
                    continue

                report_copy = {k: v for k, v in report.items() if k not in ('cola', 'operacion')}
                report_json = json.dumps(report_copy, ensure_ascii=False).encode('utf8')

                logging.info(f"Enviando informe a IGEO: {report['codigoEntidadIgeo']}")
                if logging.getLogger().isEnabledFor(logging.DEBUG):
                    report_to_log = dict(report_copy)
                    report_to_log['datos'] = {k: v for k, v in report_copy['datos'].items() if k != 'pdfAnalitica'}
                    logging.debug(f"JSON enviado a IGEO - {report['codigoEntidadIgeo']}: "
                                  f"{json.dumps(report_to_log, ensure_ascii=False)}")
                del report, report_copy

                error = None
                for attempt in range(3):  # Hasta 3 intentos
                    try:
                        if not channel.is_open:
                            channel = connection.channel()
                            channel.confirm_delivery()

                        channel.basic_publish(
                            exchange='analiticasRealizadas_exchange',
                            routing_key=queue,
                            body=report_json,
                            properties=pika.BasicProperties(delivery_mode=2),
                            mandatory=True
                        )
                        error = None
                        break  # Éxito, salir del bucle de reintentos

                    except pika.exceptions.UnroutableError as e:
                        # La cola del cliente no existe en el servidor: repetirlo no lo arregla
                        error = f"la cola {queue} no existe en el servidor de iGEO ({e})"
                        break
                    except Exception as e:
                        error = str(e) or type(e).__name__
                        logging.warning(f"Intento {attempt+1} fallido al enviar informe {reference}: {error}")
                        if attempt < 2:
                            time.sleep(2)

                if error is None:
                    database.mark_sample_sent(operation)
                    database.logdb("OK", "Informe enviado", reference, True)
                    release_report(database, operation, reference)
                else:
                    hold_report(database, operation, reference, 'envio',
                                "Informe NO enviado a iGEO: fallo al publicarlo", error)

                # Entre informe e informe se atiende la conexión, para que no caduque con una tanda larga
                try:
                    if connection.is_open:
                        connection.process_data_events(time_limit=0)
                except Exception as e:
                    logging.warning(f"Conexión de informes perdida durante el envío: {e}")
                    break

            # Los que ya no están pendientes (enviados a mano, anulados) se olvidan
            if not stop_event.is_set():
                for operation in [op for op in held_reports if op not in pending]:
                    held_reports.pop(operation, None)

        logging.debug("Procesando informes ...")

    except Exception as e:
        logging.error(f"Error inesperado: {e}")

    finally:
        if database is not None:
            database.close()

    return channel


def handle_message(channel, method, body, database, process, queue):
    # Trata un mensaje y lo confirma a RabbitMQ solo cuando ha quedado resuelto: grabado o, si el fallo es del propio
    # mensaje, anotado y avisado. Si la base de datos no responde se espera y se repite, sin confirmarlo: así no se pierde y
    # los siguientes entran después, en su orden. Si el servicio se para mientras tanto, RabbitMQ lo vuelve a entregar
    espera = 5
    desde = None
    while not stop_event.is_set():
        try:
            process(body, database)
            break
        except Exception as e:
            if not is_unavailable(e):
                # Ni grabado ni anotado (falló hasta el registro del error). Antes se salía sin confirmarlo ni
                # rechazarlo: quedaba retenido hasta reiniciar a mano y, con 50 así, la cola se paraba con el servicio
                # vivo. Se reinicia tras una espera (para no hacerlo en bucle) y RabbitMQ lo entrega de nuevo
                logging.error(f"Error al procesar mensaje en {queue}, el servicio se reiniciará: {e}")
                stop_event.wait(60)
                if not stop_event.is_set():
                    os._exit(1)
                return
            if desde is None:
                desde = time.time()
            logging.error(f"Base de datos no disponible. El mensaje de {queue} queda en espera, reintento en {espera}s: {e}")
            # connection.sleep atiende los heartbeats; con time.sleep, RabbitMQ cerraría la conexión
            channel.connection.sleep(espera)
            espera = min(espera * 2, 60)
            if not channel.is_open:
                # RabbitMQ cierra el canal si se tarda mucho en confirmar (30 minutos). Al reiniciar, lo entrega de nuevo
                logging.error(f"Canal de {queue} cerrado durante la espera, reiniciando servicio")
                os._exit(1)
    else:
        return      # Parada del servicio: sin confirmar
    channel.basic_ack(delivery_tag=method.delivery_tag)
    if desde is not None:
        minutos = max(1, round((time.time() - desde) / 60))
        notify_db(database, "WARNING", "La base de datos no respondía: los mensajes de iGEO han esperado y se han procesado",
                  f"{queue}, {minutos} min")


def listener_failed(queue, database, error):
    # Un escuchador no puede empezar a consumir su cola (no existe, sin permiso, canal cerrado). Antes el hilo moría y el
    # servicio seguía en marcha sin recibir nada. Se anota, se espera (para no reiniciar en bucle) y se reinicia
    logging.error(f"No se puede escuchar la cola {queue}: {error}")
    notify_db(database, "ERROR", f"No se puede escuchar la cola {queue} de iGEO; el servicio se reiniciará", str(error))
    stop_event.wait(300)
    if not stop_event.is_set():
        os._exit(1)


def listener_receive(channel, database):
    # Escucha la cola analiticasRecibidas
    def callback(ch, method, properties, body):
        handle_message(ch, method, body, database, process_received, 'analiticasRecibidas')

    def on_cancel_callback(method_frame):
        logging.warning(f"Consumidor cancelado en analiticasRecibidas: {method_frame}")

    try:
        channel.basic_qos(prefetch_count=50)
        channel.basic_consume(queue='analiticasRecibidas', on_message_callback=callback, auto_ack=False)
        channel.add_on_cancel_callback(on_cancel_callback)
    except Exception as e:
        listener_failed('analiticasRecibidas', database, e)
        return

    logging.info("Esperando muestras ...")
    while not stop_event.is_set():
        try:
            channel.connection.process_data_events(time_limit=1)  # Reemplaza start_consuming
        except Exception as e:
            if stop_event.is_set():
                break
            # Conexión perdida (p.ej. heartbeat por inactividad). Salimos para que
            # systemd (Restart=always) reinicie el servicio y reconecte.
            logging.error(f"Conexión perdida en analiticasRecibidas, reiniciando servicio: {e}")
            os._exit(1)


def listener_perform(channel, database):
    # Escucha la cola resultadoAnaliticasRealizadas
    def callback(ch, method, properties, body):
        handle_message(ch, method, body, database, process_performed, 'resultadoAnaliticasRealizadas')

    def on_cancel_callback(method_frame):
        logging.warning(f"Consumidor cancelado en resultadoAnaliticasRealizadas: {method_frame}")

    try:
        channel.basic_qos(prefetch_count=50)
        channel.basic_consume(queue='resultadoAnaliticasRealizadas', on_message_callback=callback, auto_ack=False)
        channel.add_on_cancel_callback(on_cancel_callback)
    except Exception as e:
        listener_failed('resultadoAnaliticasRealizadas', database, e)
        return
    
    logging.info("Esperando resultados ...")
    while not stop_event.is_set():
        try:
            channel.connection.process_data_events(time_limit=1)
        except Exception as e:
            if stop_event.is_set():
                break
            # Conexión perdida. Salimos para que systemd reinicie y reconecte.
            logging.error(f"Conexión perdida en resultadoAnaliticasRealizadas, reiniciando servicio: {e}")
            os._exit(1)

def wait_rabbit_config(database):
    # Configuración de RabbitMQ. Si la base de datos no responde, espera a que lo haga: sin esto, el servicio se quedaba en
    # marcha sin escuchar una cola o sin enviar informes. None si se pide parada
    while not stop_event.is_set():
        try:
            database.ensure_connection()
            return database.get_rabbit_config()
        except Exception as e:
            if not is_unavailable(e):
                raise
            logging.error(f"Base de datos no disponible al arrancar, reintento en 10s: {e}")
            stop_event.wait(10)
    return None

def process_reports_loop():
    database = DatabaseVeolab()
    rb_config = wait_rabbit_config(database)
    database.close()

    if not rb_config or not is_valid_rabbit_config(rb_config):
        logging.error("Configuración RabbitMQ inválida. No se puede iniciar el bucle de informes.")
        return

    environment = DatabaseVeolab.config_environment(rb_config)
    seconds = int(rb_config.get('PARNSEC', 60))
    if seconds <= 0:
        seconds = 60

    connection = None
    channel = None

    while not stop_event.is_set():
        try:
            if not connection or connection.is_closed:
                logging.info("Creando nueva conexión RabbitMQ para informes.")
                connection = pika.BlockingConnection(pika.ConnectionParameters(
                    host=rb_config['PARCIGI'],
                    port=rb_config['PARCIGP'],
                    virtual_host=rb_config['PARCIGV'],
                    credentials=pika.PlainCredentials(rb_config['PARCIGU'], rb_config['PARCIGC']),
                    heartbeat=30,
                    blocked_connection_timeout=300
                ))
                channel = connection.channel()
                channel.confirm_delivery()
                logging.info("Canal RabbitMQ creado correctamente.")

            channel = process_reports(connection, channel, environment)
        except Exception as e:
            logging.error(f"Error en el bucle de informes: {e}")

        # Espera entre ciclos atendiendo la conexión (heartbeats), para que el
        # broker no la cierre por inactividad y el siguiente envío no se resetee.
        deadline = time.time() + seconds
        while not stop_event.is_set() and time.time() < deadline:
            try:
                if connection is not None and connection.is_open:
                    connection.process_data_events(time_limit=1)
                else:
                    stop_event.wait(1)
            except Exception as e:
                logging.warning(f"Conexión de informes perdida durante la espera: {e}")
                break

    if connection and not connection.is_closed:
        connection.close()

def hash_config(config):
    config_string = ''.join([config.get(k) or '' for k in ['PARCIGU', 'PARCIGC', 'PARCIGI', 'PARCIGP', 'PARCIGV', 'PARCIGE']])
    return hashlib.sha256(config_string.encode()).hexdigest()

def monitor_config_changes(initial_hash):
    while not stop_event.is_set():
        try:
            db = DatabaseVeolab()
            db.open()
            if db.connection is not None:
                new_config = db.get_rabbit_config()
                new_hash = hash_config(new_config)
                if new_hash != initial_hash:
                    logging.info("Cambio detectado en configuración Rabbit. Reiniciando servicio...")
                    os._exit(1)
        except Exception as e:
            logging.error(f"Error al comprobar cambios en configuración: {e}")
        finally:
            db.close()
        time.sleep(60)

def is_valid_rabbit_config(config):
    required_keys = ['PARCIGU', 'PARCIGC', 'PARCIGI', 'PARCIGP', 'PARCIGV']
    return all(config.get(k) for k in required_keys)

def notify_db(database, level, text, details=""):
    # Escribe un aviso en el log de Veolab (IGELOG). Va por MySQL, que es
    # independiente de RabbitMQ, así que el cliente se entera aunque la cola esté caída.
    try:
        database.ensure_connection()
        database.logdb(level, text, details, True)
    except Exception as e:
        logging.error(f"No se pudo registrar el aviso en el log de Veolab: {e}")

def connect_rabbit(conn_params, role, database):
    # Conecta a RabbitMQ reintentando indefinidamente con backoff (5s..60s).
    # Avisa en IGELOG al primer fallo y luego, como mucho, una vez por hora
    # mientras siga caído. Devuelve la conexión, o None si se pide parada.
    first_failure = None
    last_notified = 0.0
    backoff = 5
    while not stop_event.is_set():
        try:
            return pika.BlockingConnection(conn_params)
        except Exception as e:
            now = time.time()
            if first_failure is None:
                first_failure = now
                notify_db(database, "WARNING", f"Sin conexión con RabbitMQ ({role}), reintentando", str(e))
                last_notified = now
            elif now - last_notified >= 3600:
                horas = int((now - first_failure) / 3600)
                notify_db(database, "WARNING", f"Sigue sin conexión con RabbitMQ ({role}) tras {horas} h", str(e))
                last_notified = now
            logging.error(f"Error de conexión con RabbitMQ ({role}): {e}. Reintento en {backoff}s")
            stop_event.wait(backoff)
            backoff = min(backoff * 2, 60)
    return None

def run():
    thread_receive = None
    thread_perform = None
    thread_report = None    
    database = None
    database_receive = None
    database_perform = None
    connection_reports = None
    connection_receive = None
    connection_perform = None
    channel_receive = None
    channel_perform = None

    try:
        database = DatabaseVeolab()
        rb_config = wait_rabbit_config(database)
        if stop_event.is_set():
            return

        if rb_config and is_valid_rabbit_config(rb_config):
            credentials = pika.PlainCredentials(rb_config['PARCIGU'], rb_config['PARCIGC'])
            conn_params = pika.ConnectionParameters(
                host=rb_config['PARCIGI'],
                port=rb_config['PARCIGP'],
                virtual_host=rb_config['PARCIGV'],
                credentials=credentials,
                heartbeat=30,
                blocked_connection_timeout=300)

            # Entorno de iGEO de estas conexiones (Veolab 3.2)
            environment = DatabaseVeolab.config_environment(rb_config)

            # Iniciar monitor de cambios de configuración
            initial_hash = hash_config(rb_config)
            Thread(target=monitor_config_changes, args=(initial_hash,), daemon=True).start()
            
            # Inicia el escuchador para la cola analiticasRecibidas 
            database_receive = DatabaseVeolab()
            database_receive.environment = environment
            wait_rabbit_config(database_receive)      # Conecta, esperando si hace falta
            if database_receive.connection is not None:
                connection_receive = connect_rabbit(conn_params, "analiticasRecibidas", database)
                if connection_receive is not None:
                    channel_receive = connection_receive.channel()
                    channel_receive.add_on_cancel_callback(lambda method_frame: logging.warning(f"Canal analiticasRecibidas cancelado: {method_frame}"))
                    thread_receive = Thread(target=listener_receive, args=(channel_receive, database_receive))
                    thread_receive.start()
                    notify_db(database, "OK", "Servicio conectado a RabbitMQ", (rb_config.get('PARCIGV') or '') + {'P': ' (producción)', 'T': ' (pruebas)'}.get(environment, ''))

            # Inicia el escuchador para la cola resultadoAnaliticasRealizadas
            database_perform = DatabaseVeolab()
            database_perform.environment = environment
            wait_rabbit_config(database_perform)      # Conecta, esperando si hace falta
            if database_perform.connection is not None:
                connection_perform = connect_rabbit(conn_params, "resultadoAnaliticasRealizadas", database)
                if connection_perform is not None:
                    channel_perform = connection_perform.channel()
                    channel_perform.add_on_cancel_callback(lambda method_frame: logging.warning(f"Canal resultadoAnaliticasRealizadas cancelado: {method_frame}"))
                    thread_perform = Thread(target=listener_perform, args=(channel_perform, database_perform))
                    thread_perform.start()

            # Inicia una consulta periódica a la base de datos para procesar informes
            thread_report = Thread(target=process_reports_loop)
            thread_report.start()            

            # Se vigilan los tres hilos: si alguno termina sin que se haya pedido la parada (un error que no ha
            # tratado), el servicio sale para que systemd lo reinicie, en lugar de seguir vivo a medias
            hilos = (("analiticasRecibidas", thread_receive), ("resultadoAnaliticasRealizadas", thread_perform),
                     ("informes", thread_report))
            while not stop_event.is_set():
                time.sleep(1)
                for nombre, hilo in hilos:
                    if hilo is not None and not hilo.is_alive() and not stop_event.is_set():
                        logging.error(f"El hilo de {nombre} ha terminado, reiniciando servicio")
                        os._exit(1)

            if channel_receive is not None and channel_receive.is_open:
                channel_receive.stop_consuming()
            if channel_perform is not None and channel_perform.is_open:
                channel_perform.stop_consuming()

            if thread_receive is not None:
                thread_receive.join()
            if thread_perform is not None:
                thread_perform.join()
            if thread_report is not None:
                thread_report.join()
        else:
            logging.error("Configuración RabbitMQ incompleta o inválida. Reiniciando servicio...")
            time.sleep(3)
            os._exit(1)            

    except pika.exceptions.AMQPError as e:
        logging.error(f"Error de conexión RabbitMQ: {e}")
    except Exception as e:
        logging.error(f"Error inesperado: {e}")

    finally:
        if connection_receive is not None and not connection_receive.is_closed:
            connection_receive.close()
        if connection_perform is not None and not connection_perform.is_closed:
            connection_perform.close()
        if connection_reports is not None and not connection_reports.is_closed:
            connection_reports.close()

        if database is not None:
            database.close()
        if database_receive is not None:
            database_receive.close()
        if database_perform is not None:
            database_perform.close()

def run_with_reconnect():
    while not stop_event.is_set():
        try:
            run()            
        except pika.exceptions.AMQPError as e:
            logging.error(f"RabbitMQ error, reconectando en 5 segundos: {e}")
            time.sleep(5)
        except Exception as e:
            logging.error(f"Error inesperado, reconectando en 5 segundos: {e}")
            time.sleep(5)

if __name__ == '__main__':
    def handle_interrupt(signal_received, frame):
        logging.info("Interrumpido")        
        stop_event.set()
        os._exit(0)

    signal.signal(signal.SIGINT, handle_interrupt)   
    run_with_reconnect()