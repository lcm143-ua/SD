# SIMULA el hardware de la estacióno de riego. Se conecta al monitor y responde a cada HEALTH con el estado de salud.
import socket
import ssl
import sys
import os
import base64
import json
import threading
import time
import random
import logging
import sqlite3
import uuid
from kafka import KafkaProducer, KafkaConsumer, TopicPartition   # pip install kafka-python
from kafka import ConsumerRebalanceListener

# WM_Security.py está en la raíz del repo (lo comparten Central y WS). En Docker está
# junto al script en /app y esta línea no cambia nada.
sys.path.insert(1, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import WM_Security as wm_security

FORMAT = 'utf-8'
FIN = "FIN"

# Protocolo de sockets recomendado en el enunciado: <STX><DATA><ETX><LRC>
#   - Al conectar, el cliente envía ENQ y el servidor contesta ACK (handshake).
#   - Cada trama recibida se confirma con ACK (LRC correcto) o NACK (corrupta);
#     con NACK el emisor la reenvía, como mucho MAX_REINTENTOS veces.
#   - Al cerrar de forma ordenada se envía EOT.
STX = b'\x02'
ETX = b'\x03'
EOT = b'\x04'
ENQ = b'\x05'
ACK = b'\x06'
NACK = b'\x15'
MAX_REINTENTOS = 3
MAX_TRAMA = 16 * 1024   # sobres AEAD tienen más overhead que los mensajes originales

# Protocolo Monitor <-> Engine (el mismo que en WM_WS_M)
HEALTH = "HEALTH"       # pregunta del monitor cada segundo, a la que el engine responde con OK o KO según su estado de salud
OK = "OK"               # todo funciona
KO = "KO"               # avería simulada (fuga)
CENTRAL = "CENTRAL"     # CENTRAL#OK / CENTRAL#KO: el monitor nos dice si tiene conexión con la central
SIN_CENTRAL = "Imposible conectar con WM_Central"
SIN_CLAVE = "SIN_CLAVE"  # el monitor no tiene clave de la central (sin autenticar o revocada)
REINTENTO_MONITOR = 3   # segundos entre intentos de conexión al monitor
TIMEOUT_MONITOR = 5     # segundos sin recibir nada del monitor = monitor caído (envía HEALTH cada segundo)

# Simulación del caudalímetro (litros/minuto)
CAUDAL_MIN = 15.0 # el caudal simulado es un número aleatorio entre 15 y 25
CAUDAL_MAX = 25.0
OPERARIO_LOCAL = "LOCAL"    # riego activado desde el menú de la propia estación

# Motivos por los que termina un riego
FIN_TIEMPO = "TIEMPO"       # se alcanzó el límite de tiempo
FIN_MANUAL = "MANUAL"       # comando P en el menú de la estación
FIN_FUGA = "FUGA"           # avería durante el riego
FIN_APAGADO = "APAGADO"     # el engine se apaga con FIN
FIN_BLOQUEO = "BLOQUEO"     # orden BLOQUEAR de la central (llega por Kafka)
FIN_SIN_MONITOR = "SIN_MONITOR"     # se ha perdido el monitor: la estación queda averiada
FIN_CAIDA_ENGINE = "CAIDA_ENGINE"   # el engine se cayó regando; se envía al volver a arrancar

# Kafka: el engine publica sus eventos de riego y escucha las órdenes de la central
TOPIC_EVENTOS = "WM_eventos"    # Engine -> Central: RIEGO_INICIO, TELEMETRIA, RIEGO_FIN, RECHAZADO
TOPIC_ORDENES = "WM_ordenes"    # Central -> Engine: REGAR, BLOQUEAR, ACTIVAR
REINTENTO_KAFKA = 3             # segundos entre intentos de conexión con el broker
# Si el engine se reinicia, el broker tarda como mucho esto en dar por muerta la
# sesión anterior del grupo y repartirle la partición a la nueva
SESION_KAFKA_MS = 6000
# Si el grupo del engine no tiene posición guardada, se leen las órdenes desde este
# margen antes de recibir la clave (en vez de solo las que lleguen tras la asignación)
MARGEN_ORDENES = 5
# Una orden de una sesión posterior a la del engine se espera como mucho esto (lo que
# tarda en llegar la clave nueva del monitor tras una renovación); después se descarta.
# Si la Central cambia de base de datos, las sesiones vuelven a empezar y en Kafka
# pueden quedar órdenes viejas con números de sesión más altos.
ESPERA_CLAVE_NUEVA = 10

# Fichero donde se guarda el riego en curso cada segundo (riego_WS_01.json):
# si el engine se cae regando, al volver envía el RIEGO_FIN con lo que se llegó a regar
FICHERO_RIEGO = "riego_{}.json"

# kafka-python escribe sus propios avisos en la consola y taparían el menú
logging.getLogger("kafka").setLevel(logging.CRITICAL)

# Estado de salud que se responde al monitor. Lo cambia el teclado (hilo principal)
# y lo lee el hilo del monitor; es una simple asignación, no hace falta lock.
estado_engine = OK
id_ws = None
clave_sesion = None
sesion_criptografica = None
sesion_engine = None
id_asignado = threading.Event()     # el consumidor de órdenes necesita el ID para su grupo
momento_clave = None                # cuándo llegó la clave del monitor (time.time())
# Prueba de la guía: clave cambiada solo en este extremo (comando X). Los mensajes de
# Kafka se cifran y descifran con una clave distinta de la de la Central hasta repetir X.
clave_alterada = False
secure_sockets = {}
secure_sockets_lock = threading.Lock()

# Sin monitor la estación está AVERIADA: no se puede regar (ni a mano) y el riego
# en curso se corta, porque nadie vigila si hay fugas
monitor_conectado = False

# Con la central caída no se aceptan riegos nuevos (tampoco manuales); el que
# esté en curso sigue hasta terminar. Solo lo sabe el monitor, que nos lo avisa.
central_conectada = True

# Productor de Kafka (None hasta que el broker responde)
productor = None

# Orden BLOQUEAR de la central: mientras dure no se puede regar, ni siquiera a mano
bloqueada = False

# Riego en curso (None si la electroválvula está cerrada). Lo usan el hilo del
# teclado y el hilo del riego, así que se protege con un lock.
riego = None
lock_riego = threading.Lock()


def clave_kafka(clave):
    # Clave con la que se cifra/descifra en Kafka. Con X se altera el primer byte:
    # la Central (que tiene la buena) ya no puede leer nada de esta estación y viceversa.
    if clave is None or not clave_alterada:
        return clave
    return bytes([clave[0] ^ 0xFF]) + clave[1:]


def asignar_identidad_monitor(mensaje):
    global id_ws, clave_sesion, sesion_criptografica, sesion_engine, momento_clave
    partes = mensaje.split("#")
    if partes[0] != "ID" or len(partes) != 5 or not partes[1]:
        raise ValueError("identidad del monitor no válida")

    try:
        clave = base64.b64decode(partes[2].encode("ascii"), altchars=b"-_", validate=True)
    except (UnicodeEncodeError, ValueError):
        raise ValueError("clave del monitor no válida") from None
    if len(clave) != 32:
        raise ValueError("clave del monitor no válida")

    if (
        not partes[3].isdigit()
        or not partes[4].startswith(f"{partes[3]}.")
        or not partes[4][len(partes[3]) + 1:].isdigit()
    ):
        raise ValueError("sesión del monitor no válida")
    id_ws = partes[1]
    clave_sesion = clave
    sesion_criptografica = partes[3]
    sesion_engine = partes[4]
    momento_clave = time.time()
    id_asignado.set()
    return id_ws


def aceptar_identidad_monitor(mensaje):
    global monitor_conectado
    estacion = asignar_identidad_monitor(mensaje)
    monitor_conectado = True
    return estacion


########## PROTOCOLO <STX><DATA><ETX><LRC> ##########

def calcular_lrc(datos):
    # XOR byte a byte del mensaje
    lrc = 0
    for byte in datos:
        lrc ^= byte
    return lrc


def empaquetar(msg):
    datos = msg.encode(FORMAT)
    if STX in datos or ETX in datos:
        raise ValueError("el mensaje no puede contener los caracteres STX/ETX")
    return STX + datos + ETX + bytes([calcular_lrc(datos)])


def recibir_bytes(sock, size):
    # recv puede devolver menos bytes de los pedidos: se repite hasta tenerlos todos
    data = bytearray()
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            return None
        data.extend(part)
    return bytes(data)


def recibir_trama(sock):
    # Devuelve (datos, lrc_correcto) o None si la conexión se cierra o llega EOT
    byte = recibir_bytes(sock, 1)
    while byte is not None and byte != STX:   # se descarta lo que haya antes de STX
        if byte == EOT:
            return None
        byte = recibir_bytes(sock, 1)
    if byte is None:
        return None

    datos = bytearray()
    byte = recibir_bytes(sock, 1)
    while byte is not None and byte != ETX and len(datos) <= MAX_TRAMA:
        datos.extend(byte)
        byte = recibir_bytes(sock, 1)
    if byte is None:
        return None
    if byte != ETX:
        return bytes(datos), False

    lrc = recibir_bytes(sock, 1)
    if lrc is None:
        return None
    return bytes(datos), lrc[0] == calcular_lrc(datos)


def send(sock, msg):
    # El mensaje inicial de identidad se encuentra protegido por TLS. El resto de
    # mensajes del canal local lleva además autenticación AES-GCM.
    secure = _socket_cifrado(sock)
    if secure is not None:
        sequence = wm_security.next_sequence(
            secure["state_db"], secure["station"], secure["session"],
            secure["channel"], secure["send_direction"],
        )
        msg = wm_security.seal_message(
            secure["key"], secure["station"], secure["session"],
            secure["channel"], secure["send_direction"], sequence, msg,
        ).decode("ascii")
    trama = empaquetar(msg)
    for _ in range(MAX_REINTENTOS):
        sock.sendall(trama)
        confirmacion = recibir_bytes(sock, 1)
        if confirmacion is None:
            raise ConnectionError("conexión cerrada esperando ACK")
        if confirmacion == ACK:
            return
    raise ConnectionError(f"trama rechazada {MAX_REINTENTOS} veces")


def _socket_cifrado(sock):
    with secure_sockets_lock:
        return secure_sockets.get(sock)


def _activar_socket_cifrado(sock, key, station_id, session_id, channel,
                            send_direction, receive_direction, state_db):
    with secure_sockets_lock:
        secure_sockets[sock] = {
            "key": key,
            "station": station_id,
            "session": str(session_id),
            "channel": channel,
            "send_direction": send_direction,
            "receive_direction": receive_direction,
            "state_db": state_db,
        }


def _desactivar_socket_cifrado(sock):
    with secure_sockets_lock:
        secure_sockets.pop(sock, None)


def receive(sock):
    # Recibe una trama, la valida con el LRC y contesta ACK o NACK.
    # Devuelve el mensaje, o None si el otro extremo ha cerrado.
    for _ in range(MAX_REINTENTOS):
        trama = recibir_trama(sock)
        if trama is None:
            return None
        datos, correcta = trama
        if correcta:
            try:
                msg = datos.decode(FORMAT)
                sock.sendall(ACK)
                secure = _socket_cifrado(sock)
                if secure is not None:
                    msg, envelope = wm_security.open_message(
                        secure["key"], datos, secure["station"], secure["session"],
                        secure["channel"], secure["receive_direction"],
                    )
                    if not wm_security.mark_message_seen(
                            secure["state_db"], secure["station"], secure["session"],
                            secure["channel"], secure["receive_direction"],
                            envelope["message_id"], envelope["sequence"]):
                        raise wm_security.MessageSecurityError(
                            "replayed encrypted message")
                return msg
            except UnicodeDecodeError:
                pass
        sock.sendall(NACK)
    raise ConnectionError(f"{MAX_REINTENTOS} tramas corruptas seguidas")


def saludar(sock):
    # Handshake del lado cliente: ENQ -> ACK
    sock.sendall(ENQ)
    if recibir_bytes(sock, 1) != ACK:
        raise ConnectionError("el servidor no aceptó el ENQ")


def despedirse(sock):
    # Cierre ordenado: EOT y close (si el otro ya cerró, da igual)
    try:
        sock.sendall(EOT)
    except OSError:
        pass
    sock.close()


########## KAFKA ##########

def conectar_kafka(bootstrap):
    # El broker puede no estar listo todavía: se reintenta hasta que conteste.
    # Después kafka-python se reconecta solo si el broker se cae un rato.
    global productor
    while productor is None:
        try:
            # max_block_ms: si el broker cae, send no se queda bloqueado 60 s (por defecto)
            productor = KafkaProducer(bootstrap_servers=bootstrap, max_block_ms=2000)
        except Exception:
            print(f"\n[KAFKA] No se puede conectar con el broker {bootstrap}, reintentando en {REINTENTO_KAFKA}s")
            time.sleep(REINTENTO_KAFKA)
    print(f"\n[KAFKA] Conectado al broker {bootstrap}")
    escuchar_ordenes(bootstrap)


def publicar_evento(mensaje, confirmar=False, message_id=None, identidad=None):
    # Publica un evento de riego para WM_Central (que se lo reenvía al operario).
    # Formatos:
    #   RIEGO_INICIO#id_ws#operario#limite_segundos
    #   TELEMETRIA#id_ws#caudal#volumen_acumulado
    #   RIEGO_FIN#id_ws#operario#volumen_total#duracion#motivo
    #   RECHAZADO#id_ws#operario#motivo   (orden REGAR que la estación no puede cumplir)
    # La clave es el ID de la estación: así sus eventos van siempre en orden.
    # Con confirmar=True se espera a que el broker lo guarde (para el RIEGO_FIN,
    # que no se puede perder). Devuelve True si se ha publicado.
    # identidad = (id_ws, clave, sesion) con la que empezó el riego: si el monitor se
    # cae a mitad, el engine olvida la clave actual, pero el RIEGO_FIN se tiene que
    # poder enviar igualmente con la de ese riego.
    if productor is None:
        print("[KAFKA] Sin conexión con el broker; evento pendiente")
        return False
    estacion, clave, sesion = identidad or (id_ws, clave_sesion, sesion_criptografica)
    clave = clave_kafka(clave)
    if estacion is None or clave is None or len(clave) != 32 or sesion is None:
        print("[KAFKA] Evento denegado: no hay una sesión criptográfica válida")
        return False
    try:
        sequence = wm_security.next_sequence(
            wm_security.station_state_db_path(estacion), estacion,
            sesion, f"kafka:{TOPIC_EVENTOS}", "engine->central",
        )
        encrypted = wm_security.seal_message(
            clave, estacion, sesion,
            f"kafka:{TOPIC_EVENTOS}", "engine->central", sequence,
            mensaje, message_id=message_id,
        )
        envio = productor.send(
            TOPIC_EVENTOS, key=estacion.encode(FORMAT), value=encrypted)
        if confirmar:
            envio.get(timeout=5)
    except Exception as e:
        print(f"[KAFKA] No se ha podido publicar el evento ({type(e).__name__})")
        return False
    return True


class PosicionInicialOrdenes(ConsumerRebalanceListener):
    # Con "latest", un grupo sin posición guardada (engine nuevo, o que nunca llegó a
    # confirmar una orden) empieza a leer cuando Kafka le asigna la partición. Tras un
    # reinicio eso tarda hasta SESION_KAFKA_MS, y la Central puede haber mandado ya una
    # orden (el monitor la da por disponible en cuanto el engine responde OK): se perdería.
    # Por eso, si no hay posición guardada, se empieza en el momento en que llegó la clave.
    def __init__(self, consumidor):
        self.consumidor = consumidor

    def on_partitions_revoked(self, revoked):
        pass

    def on_partitions_assigned(self, assigned):
        if momento_clave is None:
            return
        desde = int((momento_clave - MARGEN_ORDENES) * 1000)
        for tp in assigned:
            try:
                if self.consumidor.committed(tp) is not None:
                    continue
                posicion = self.consumidor.offsets_for_times({tp: desde}).get(tp)
                if posicion is not None:
                    self.consumidor.seek(tp, posicion.offset)
            except Exception:
                pass    # si falla, se queda en "latest" como antes


def _orden_para_clave_futura(envelope):
    # True si la orden es de una sesión que el engine todavía no tiene (merece esperar).
    if envelope is None:
        return False
    if clave_sesion is None or sesion_criptografica is None:
        return True
    try:
        return int(envelope["session"]) > int(sesion_criptografica)
    except (KeyError, TypeError, ValueError):
        return False


def escuchar_ordenes(bootstrap):
    # Recibe las órdenes de la central. Todas las estaciones leen el mismo topic
    # y cada engine se queda solo con las que llevan su ID.
    # Cada engine tiene su propio grupo (WM_engine_WS_01) y confirma (commit) cada
    # orden después de atenderla: si el engine está caído, las órdenes le esperan
    # en Kafka y las recibe al volver. "latest" solo se usa la primera vez que
    # arranca ese grupo, para no ejecutar órdenes de otras pruebas.
    id_asignado.wait()
    recuperar_riego_pendiente()

    consumidor = None
    while consumidor is None:
        try:
            consumidor = KafkaConsumer(bootstrap_servers=bootstrap,
                                       group_id=f"WM_engine_{id_ws}", auto_offset_reset="latest",
                                       enable_auto_commit=False, session_timeout_ms=SESION_KAFKA_MS,
                                       heartbeat_interval_ms=SESION_KAFKA_MS // 3)
            consumidor.subscribe([TOPIC_ORDENES], listener=PosicionInicialOrdenes(consumidor))
        except Exception:
            consumidor = None
            time.sleep(REINTENTO_KAFKA)

    espera_reintento = 1
    esperando = None    # (offset, desde) de la orden que espera una clave nueva
    for registro in consumidor:
        envelope = None
        try:
            if not isinstance(registro.key, bytes) or not isinstance(registro.value, bytes):
                raise wm_security.MessageSecurityError("invalid Kafka message")
            envelope = wm_security.peek_envelope(registro.value)
            if envelope["station"] != id_ws:
                consumidor.commit()
                continue
            if registro.key != id_ws.encode(FORMAT):
                raise wm_security.MessageSecurityError("Kafka key mismatch")
            if (
                clave_sesion is None
                or sesion_criptografica is None
                or envelope["session"] != str(sesion_criptografica)
            ):
                raise wm_security.MessageSecurityError("stale station session")
            mensaje, envelope = wm_security.open_message(
                clave_kafka(clave_sesion), registro.value, id_ws, sesion_criptografica,
                f"kafka:{TOPIC_ORDENES}", "central->engine",
            )
            state_db = wm_security.station_state_db_path(id_ws)
            if wm_security.message_seen(
                    state_db, id_ws, sesion_criptografica,
                    f"kafka:{TOPIC_ORDENES}", "central->engine",
                    envelope["message_id"], envelope["sequence"]):
                consumidor.commit()
                continue
            partes = mensaje.split("#")
            if len(partes) < 2 or partes[1] != id_ws:
                raise wm_security.MessageSecurityError("inner station mismatch")
            atender_orden(partes, envelope["message_id"])
            wm_security.mark_message_seen(
                state_db, id_ws, sesion_criptografica,
                f"kafka:{TOPIC_ORDENES}", "central->engine",
                envelope["message_id"], envelope["sequence"],
            )
            consumidor.commit()
            espera_reintento = 1
        except wm_security.MessageSecurityError as error:
            if esperando is None or esperando[0] != registro.offset:
                esperando = (registro.offset, None)
            if clave_sesion is None:
                # Sin clave no se puede leer ni hacer nada: se espera a que llegue
                consumidor.seek(
                    TopicPartition(registro.topic, registro.partition), registro.offset)
                time.sleep(1)
                continue
            if esperando[1] is None:
                esperando = (registro.offset, time.time())
            if (_orden_para_clave_futura(envelope)
                    and time.time() - esperando[1] < ESPERA_CLAVE_NUEVA):
                # Orden de una sesión posterior (le está llegando la clave nueva del
                # monitor): se deja pendiente un momento y se vuelve a intentar
                consumidor.seek(
                    TopicPartition(registro.topic, registro.partition), registro.offset)
                time.sleep(1)
            else:
                # Clave distinta, sesión antigua o mensaje manipulado: no se podrá leer
                # nunca, así que se descarta para no bloquear las órdenes siguientes
                if envelope is not None and str(envelope.get("session")) == str(sesion_criptografica):
                    print("\n[SEGURIDAD] ERROR: orden de la Central descartada, no se puede descifrar"
                          " con la clave de esta estación (¿clave distinta en un extremo o mensaje"
                          " manipulado?)")
                else:
                    print("[KAFKA] Orden antigua de otra sesión descartada")
                consumidor.commit()
                esperando = None
                espera_reintento = 1
        except sqlite3.Error as error:
            print(f"[KAFKA] Orden no procesada ({type(error).__name__}); offset pendiente")
            consumidor.seek(
                TopicPartition(registro.topic, registro.partition), registro.offset)
            time.sleep(espera_reintento)
            espera_reintento = min(espera_reintento * 2, 30)
        except Exception as error:
            print(f"[KAFKA] Error al procesar una orden ({type(error).__name__}); offset pendiente")
            consumidor.seek(
                TopicPartition(registro.topic, registro.partition), registro.offset)
            time.sleep(espera_reintento)
            espera_reintento = min(espera_reintento * 2, 30)


def atender_orden(partes, message_id=None):
    global bloqueada
    orden = partes[0]

    if orden == "REGAR" and len(partes) == 4 and partes[3].isdigit():
        operario = partes[2]
        ok, motivo = iniciar_riego(operario, int(partes[3]), message_id)
        if not ok:
            print(f"[RIEGO] No se puede regar: {motivo}")
            publicar_evento(f"RECHAZADO#{id_ws}#{operario}#{motivo}")
    elif orden == "BLOQUEAR":
        bloqueada = True
        print("[BLOQUEO] Estación OUT OF SERVICE (fuera de servicio) por orden de la central")
        if parar_riego(FIN_BLOQUEO):
            print("[BLOQUEO] Riego en curso cortado")
    elif orden == "ACTIVAR":
        bloqueada = False
        print("[ACTIVAR] Estación activada de nuevo por la central")
    else:
        print("[CENTRAL] Orden autenticada no válida; se ignora")


########## RIEGO ##########

def iniciar_riego(operario, limite, order_message_id=None):
    # Abre la electroválvula si la estación puede regar. Devuelve (ok, motivo).
    # La usan el menú local y la orden REGAR que llega de la central.
    global riego
    with lock_riego:
        if id_ws is None:
            return False, "la estación aún no está autenticada (sin ID del monitor)"
        if not monitor_conectado:
            return False, "la estación está AVERIADA (sin conexión con el monitor)"
        if not central_conectada:
            return False, SIN_CENTRAL
        if bloqueada:
            return False, "la estación está fuera de servicio (bloqueada por la central)"
        if estado_engine == KO:
            return False, "hay una avería (fuga) detectada"
        if riego is not None:
            return False, "ya hay un riego en curso"
        # permite cortar el riego sin esperar al segundo
        riego = {
            "operario": operario,
            "limite": limite,
            "inicio": time.time(),
            "volumen": 0.0,
            "caudal": 0.0,
            "motivo_fin": None,
            "order_message_id": order_message_id,
            "start_message_id": uuid.uuid4().hex,
            "end_message_id": uuid.uuid4().hex,
            "despertar": threading.Event(),
            # ID, clave y sesión de este riego (ver publicar_evento)
            "identidad": (id_ws, clave_sesion, sesion_criptografica),
        }
        # se crea el hilo del riego
        riego["hilo"] = threading.Thread(target=bucle_riego, args=(riego,), daemon=True)

    print(f"\n[RIEGO] Electroválvula ABIERTA. Operario: {operario} | Límite: {limite} s")
    guardar_riego(riego, 0)
    publicar_evento(
        f"RIEGO_INICIO#{id_ws}#{operario}#{limite}",
        message_id=riego["start_message_id"], identidad=riego["identidad"],
    )
    riego["hilo"].start()
    return True, ""


def parar_riego(motivo):
    # Pide al hilo del riego que termine. Devuelve False si no había riego.
    with lock_riego:
        if riego is None or riego["motivo_fin"] is not None:
            return False
        riego["motivo_fin"] = motivo
        riego["despertar"].set()
    return True


def bucle_riego(r): # Solo existe mientras se riega: mie el caudal cada segundo y decide cuándo parar
    # Cada segundo mide el caudal, acumula el volumen y comprueba si hay que parar
    global riego
    estacion = r["identidad"][0]
    terminado = False
    while not terminado:
        r["despertar"].wait(1)

        with lock_riego:
            if r["motivo_fin"] is None and estado_engine == KO:
                r["motivo_fin"] = FIN_FUGA
            if r["motivo_fin"] is None and not monitor_conectado:
                r["motivo_fin"] = FIN_SIN_MONITOR

            if r["motivo_fin"] is None:
                r["caudal"] = round(random.uniform(CAUDAL_MIN, CAUDAL_MAX), 2)
                r["volumen"] += r["caudal"] / 60     # l/min durante 1 segundo
                transcurrido = time.time() - r["inicio"]
                print(f"[RIEGO] Caudal: {r['caudal']:.2f} l/min | Acumulado: {r['volumen']:.2f} l | {int(transcurrido)}/{r['limite']} s")
                publicar_evento(f"TELEMETRIA#{estacion}#{r['caudal']:.2f}#{r['volumen']:.2f}",
                                identidad=r["identidad"])
                guardar_riego(r, int(transcurrido))
                if transcurrido >= r["limite"]:
                    r["motivo_fin"] = FIN_TIEMPO

            terminado = r["motivo_fin"] is not None

    duracion = int(time.time() - r["inicio"])
    with lock_riego:
        riego = None

    print(f"\n[RIEGO] Electroválvula CERRADA. Motivo: {r['motivo_fin']}")
    print(f"[RESUMEN] Operario: {r['operario']} | Volumen total: {r['volumen']:.2f} l | Duración: {duracion} s")
    # Solo se borra el fichero si el broker ha recibido el RIEGO_FIN: si no, se
    # reenvía cuando el engine vuelva a arrancar
    guardar_riego(r, duracion)
    if publicar_evento(
            f"RIEGO_FIN#{estacion}#{r['operario']}#{r['volumen']:.2f}#{duracion}#{r['motivo_fin']}",
            confirmar=True, message_id=r["end_message_id"], identidad=r["identidad"]):
        borrar_riego(estacion)


def guardar_riego(r, duracion):
    # Lo regado hasta ahora, por si el engine se cae a mitad del riego.
    # El nombre sale del ID del riego, no de id_ws (que es None si el monitor se ha caído)
    try:
        with open(FICHERO_RIEGO.format(r["identidad"][0]), "w", encoding=FORMAT) as f:
            json.dump({
                "operario": r["operario"],
                "volumen": round(r["volumen"], 2),
                "duracion": duracion,
                "order_message_id": r.get("order_message_id"),
                "start_message_id": r.get("start_message_id"),
                "end_message_id": r.get("end_message_id"),
            }, f)
    except OSError as e:
        print(f"[RIEGO] No se puede guardar el riego en disco: {e}")


def borrar_riego(estacion):
    try:
        os.remove(FICHERO_RIEGO.format(estacion))
    except OSError:
        pass


def recuperar_riego_pendiente():
    # Al arrancar: si hay un riego guardado es que el engine se cayó regando (o que
    # no pudo enviar el RIEGO_FIN). Se envía ahora con lo que se llegó a regar,
    # con la clave de la sesión actual (la del riego ya no se conoce).
    estacion = id_ws
    if estacion is None:
        return
    try:
        with open(FICHERO_RIEGO.format(estacion), encoding=FORMAT) as f:
            r = json.load(f)
    except (OSError, ValueError):
        return
    print(f"\n[RIEGO] Riego interrumpido por una caída del engine: {r['volumen']:.2f} l en {r['duracion']} s. Se informa a la central")
    end_message_id = r.get("end_message_id") or uuid.uuid4().hex
    while not publicar_evento(
            f"RIEGO_FIN#{estacion}#{r['operario']}#{r['volumen']:.2f}#{r['duracion']}#{FIN_CAIDA_ENGINE}",
            confirmar=True, message_id=end_message_id):
        time.sleep(REINTENTO_KAFKA)
    borrar_riego(estacion)


def atender_monitor(addr_monitor): # habla por sockets con WM_WS_M, recibe el ID y responde a cada HEALTH
    # Se conecta al monitor y responde a cada HEALTH con el estado actual.
    # Si el monitor se cae, vuelve a intentarlo cada REINTENTO_MONITOR segundos.
    global id_ws, clave_sesion, sesion_criptografica, sesion_engine
    global monitor_conectado, central_conectada
    ultimo_aviso = None     # mientras no cambie la situación no se repite el aviso cada 3 s

    while True:
        monitor_conectado = False
        clave_sesion = None
        sesion_criptografica = None
        sesion_engine = None
        id_asignado.clear()
        try:
            # El timeout queda puesto en el socket: si el monitor deja de enviar
            # HEALTH (caída silenciosa, red cortada...) el receive salta y se reconecta
            conn = socket.create_connection(addr_monitor, timeout=TIMEOUT_MONITOR)
            context = wm_security.tls_client_context(
                "WM_WS_TLS_CA", "WM_WS_TLS_CLIENT_CERTFILE",
                "WM_WS_TLS_CLIENT_KEYFILE",
            )
            server_name = os.environ.get("WM_WS_TLS_SERVER_NAME", addr_monitor[0])
            conn = context.wrap_socket(conn, server_hostname=server_name)
            saludar(conn)
        except (OSError, RuntimeError, ssl.SSLError):
            if ultimo_aviso != "SIN_MONITOR":
                print(f"\n[MONITOR] No se puede conectar a {addr_monitor}, reintentando cada {REINTENTO_MONITOR}s")
                ultimo_aviso = "SIN_MONITOR"
            time.sleep(REINTENTO_MONITOR)
            continue

        conectado = True
        identidad_recibida = False
        sin_clave = False
        while conectado:
            try:
                mensaje = receive(conn) # recibe el mensaje del monitor
            except socket.timeout:
                print(f"\n[MONITOR] {TIMEOUT_MONITOR}s sin noticias del monitor")
                mensaje = None
            except OSError:
                mensaje = None

            if mensaje is None:
                conectado = False
            elif not identidad_recibida and mensaje == SIN_CLAVE:
                sin_clave = True
                conectado = False
            elif not identidad_recibida:
                try:
                    estacion = aceptar_identidad_monitor(mensaje)
                except ValueError:
                    print("[MONITOR] Identidad recibida no válida")
                    conectado = False
                else:
                    _activar_socket_cifrado(
                        conn, clave_sesion, estacion, sesion_engine,
                        "tcp:monitor-engine", "engine->monitor", "monitor->engine",
                        wm_security.station_state_db_path(estacion),
                    )
                    identidad_recibida = True
                    ultimo_aviso = None
                    print(f"\n[MONITOR] Conectado al monitor en {addr_monitor}")
                    print(f"[MONITOR] ID asignado a este engine: {estacion}. Clave de cifrado recibida")
            elif mensaje.startswith("ID#"):
                print("[MONITOR] Identidad inesperada; se cierra la conexión")
                conectado = False
            elif mensaje.startswith(f"{CENTRAL}#"):
                conectada = mensaje.split('#')[1] == OK
                if conectada and not central_conectada:
                    print("\n[CENTRAL] Conexión con WM_Central restablecida: se aceptan riegos")
                elif not conectada and central_conectada:
                    print(f"\n[CENTRAL] {SIN_CENTRAL}: no se aceptan riegos nuevos (el que esté en curso sigue)")
                central_conectada = conectada
            elif mensaje == HEALTH:
                try:
                    send(conn, estado_engine) # estado de saludo del engine
                except OSError:
                    conectado = False
            else:
                print(f"\n[MONITOR] Mensaje desconocido: {mensaje}")

        _desactivar_socket_cifrado(conn)
        despedirse(conn)
        monitor_conectado = False
        clave_sesion = None
        sesion_criptografica = None
        sesion_engine = None
        id_ws = None
        id_asignado.clear()
        if sin_clave:
            # Monitor vivo pero sin clave: no se puede cifrar nada con la central
            if ultimo_aviso != SIN_CLAVE:
                print("\n[SEGURIDAD] El monitor no tiene clave de la Central (sin autenticar o revocada):"
                      " estación FUERA DE SERVICIO, no se aceptan riegos")
                ultimo_aviso = SIN_CLAVE
        elif identidad_recibida:
            print("\n[ESTADO] Estación AVERIADA: sin monitor no se aceptan riegos")
            print(f"[MONITOR] Conexión con el monitor perdida, reintentando en {REINTENTO_MONITOR}s")
        if parar_riego(FIN_SIN_MONITOR):
            print("[AVERÍA] Riego en curso cortado: nadie vigila la estación")
        time.sleep(REINTENTO_MONITOR)


def mostrar_menu():
    print("Comandos:")
    print("  R <segundos> = iniciar riego manual\n")
    print("  P = parar riego\n")
    print("  K = provocar avería (KO)\n")
    print("  O = resolver avería (OK)\n")
    print("  X = cambiar/restaurar la clave de cifrado SOLO en esta estación (prueba)\n")
    print("  FIN = salir")


def main():
    global estado_engine, clave_alterada
    num_argumentos = len(sys.argv)
    if num_argumentos != 5:
        print("Uso: python WM_WS_E.py <ip_broker> <puerto_broker> <ip_monitor> <puerto_monitor>")
        print("Ejemplo: python WM_WS_E.py 127.0.0.1 9092 127.0.0.1 8000")
    else:
        ip_broker = sys.argv[1]
        puerto_broker = int(sys.argv[2])
        ip_monitor = sys.argv[3]
        puerto_monitor = int(sys.argv[4])
        addr_monitor = (ip_monitor, puerto_monitor)

        # Hilos del monitor y de Kafka. daemon=True para que mueran con FIN.
        hilo_monitor = threading.Thread(target=atender_monitor, args=(addr_monitor,), daemon=True)
        hilo_monitor.start()
        hilo_kafka = threading.Thread(target=conectar_kafka, args=(f"{ip_broker}:{puerto_broker}",), daemon=True)
        hilo_kafka.start()

        # El hilo principal se queda leyendo el teclado
        mostrar_menu()
        salir = False
        while not salir:
            try:
                partes = input().strip().split()
            except EOFError:    # sin teclado (p. ej. docker sin -it): se apaga como con FIN
                partes = [FIN]
            comando = partes[0].upper() if partes else ""

            if comando == "K":
                estado_engine = KO
                print("[AVERÍA] Fuga simulada: se responderá KO al monitor")
                # Una fuga durante el riego lo corta inmediatamente (punto 9)
                if parar_riego(FIN_FUGA):
                    print("[AVERÍA] Riego en curso cortado por la fuga")
            elif comando == "O":
                estado_engine = OK
                print("[AVERÍA] Fuga resuelta: se responderá OK al monitor")
            elif comando == "X":
                clave_alterada = not clave_alterada
                if clave_alterada:
                    print("[SEGURIDAD] Clave de cifrado CAMBIADA solo en esta estación: la Central"
                          " no podrá leer sus mensajes ni esta estación las órdenes de la Central")
                else:
                    print("[SEGURIDAD] Clave de cifrado RESTAURADA: vuelve a coincidir con la de la Central")
            elif comando == "R":
                if len(partes) != 2 or not partes[1].isdigit() or int(partes[1]) <= 0:
                    print("Uso: R <segundos>   (ejemplo: R 30)")
                else:
                    ok, motivo = iniciar_riego(OPERARIO_LOCAL, int(partes[1]))
                    if not ok:
                        print(f"[RIEGO] No se puede regar: {motivo}")
            elif comando == "P":
                if not parar_riego(FIN_MANUAL):
                    print("[RIEGO] No hay ningún riego en curso")
            elif comando == FIN:
                with lock_riego:
                    r = riego
                if parar_riego(FIN_APAGADO):
                    r["hilo"].join(6)   # deja que se envíe el RIEGO_FIN y se borre el fichero antes de salir
                if productor is not None:
                    productor.flush(5)  # que el RIEGO_FIN llegue a la central antes de salir
                print("[DESCONEXIÓN] Apagando engine.")
                salir = True
            elif comando:
                print("Comando no válido.")
                mostrar_menu()


########## MAIN ##########

if __name__ == "__main__":
    print("****** WM_WS_E - ENGINE DE ESTACIÓN DE RIEGO ****")
    main()
