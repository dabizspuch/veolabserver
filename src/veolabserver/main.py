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


def process_reports(connection, channel, environment=None):
    # Envía informes finalizados a la cola de analiticasRealizadas
    database = None
    try:
        database = DatabaseVeolab()
        # El entorno es el de la conexión abierta, no el que haya ahora en Veolab: si se acaba de cambiar, los informes
        # del nuevo esperan a que el servicio se reinicie con su servidor
        database.environment = environment
        database.open()

        if database.connection is not None:
            reports = database.get_reports()
            if reports is not None:                
                for report in reports:
                    queue = report.get('cola') # or 'analiticasRealizadas'
                    report_copy = {k: v for k, v in report.items() if k not in ('cola', 'operacion')}
                    report_json = json.dumps(report_copy, ensure_ascii=False)

                    report_to_log = report_copy.copy()
                    if 'datos' in report_to_log:
                        report_to_log['datos'] = report_to_log['datos'].copy()
                        report_to_log['datos'].pop('pdfAnalitica', None)

                    report_json_log = json.dumps(report_to_log, ensure_ascii=False)

                    logging.info(f"Enviando informe a IGEO: {report['codigoEntidadIgeo']}")
                    logging.debug(
                        f"JSON enviado a IGEO - {report['codigoEntidadIgeo']}: {report_json_log}"
                    )

                    if not channel.is_open:
                        database.logdb("EXCEPTION", "Canal cerrado, no se pudo enviar informe", report['codigoEntidadIgeo'], True)
                        channel = connection.channel()
                        channel.confirm_delivery()                        

                    for attempt in range(3):  # Hasta 3 intentos
                        try:
                            if not channel.is_open:
                                raise Exception("Canal cerrado")

                            channel.basic_publish(
                                exchange='analiticasRealizadas_exchange',
                                routing_key=queue,
                                body=report_json.encode('utf8'),
                                properties=pika.BasicProperties(delivery_mode=2),
                                mandatory=True
                            )
                            database.mark_sample_sent(report['operacion'])
                            database.logdb("OK", "Informe enviado", report['codigoEntidadIgeo'], True)
                            break  # Éxito, salir del bucle de reintentos
                        
                        except Exception as e:
                            logging.warning(f"Intento {attempt+1} fallido al enviar informe {report['codigoEntidadIgeo']}: {e}")
                            time.sleep(2)
                            if attempt == 2:  # último intento
                                database.logdb("EXCEPTION", f"Excepción al enviar informe {report['codigoEntidadIgeo']}: {str(e)}", report['codigoEntidadIgeo'], True)

        logging.debug("Procesando informes ...")

    except Exception as e:
        logging.error(f"Error inesperado: {e}")

    finally:
        if database is not None:
            database.close()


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
                logging.error(f"Error al procesar mensaje en {queue}: {e}")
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


def listener_receive(channel, database):
    # Escucha la cola analiticasRecibidas
    def callback(ch, method, properties, body):
        handle_message(ch, method, body, database, process_received, 'analiticasRecibidas')

    def on_cancel_callback(method_frame):
        logging.warning(f"Consumidor cancelado en analiticasRecibidas: {method_frame}")

    channel.basic_qos(prefetch_count=50)
    channel.basic_consume(queue='analiticasRecibidas', on_message_callback=callback, auto_ack=False)
    channel.add_on_cancel_callback(on_cancel_callback)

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

    channel.basic_qos(prefetch_count=50)
    channel.basic_consume(queue='resultadoAnaliticasRealizadas', on_message_callback=callback, auto_ack=False)
    channel.add_on_cancel_callback(on_cancel_callback)
    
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

            process_reports(connection, channel, environment)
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

            while not stop_event.is_set():
                time.sleep(1) 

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