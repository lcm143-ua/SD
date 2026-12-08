import socket
import ssl
import sys
import os
import ipaddress
import base64
import json
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
import WM_Security as wm_security

FORMAT = 'utf-8'
FIN = "FIN"

# Protocolo de sockets recomendado en el enunciado: <STX><DATA><ETX><LRC>
#   - Al conectar, el cliente envía ENQ y el servidor contesta ACK (handshake).
#   - Cada trama recibida se confirma con ACK (LRC correcto) o NACK (corrupta);
#     con NACK el emisor la reenvía, como mucho MAX_REINTENTOS veces.
#   - Al cerrar de forma ordenada se envía EOT.
# Mensajería de los frofes
STX = b'\x02'
ETX = b'\x03'
EOT = b'\x04'
ENQ = b'\x05'
ACK = b'\x06'
NACK = b'\x15'
MAX_REINTENTOS = 3
MAX_TRAMA = 16 * 1024   # sobres AEAD tienen más overhead que los mensajes originales

# Protocolo Monitor <-> Engine
HEALTH = "HEALTH"       # el monitor lo envía cada segundo
OK = "OK"               # respuesta del engine si todo va bien
KO = "KO"               # respuesta del engine si detecta avería (fuga)
CENTRAL = "CENTRAL"     # CENTRAL#OK / CENTRAL#KO: el monitor avisa al engine si hay conexión con la central
                        # (el engine solo habla con la central por Kafka y no puede saberlo)
INTERVALO_HEALTH = 1    # segundos entre HEALTH
TIMEOUT_ENGINE = 3      # segundos sin respuesta (o sin conexión) del engine = avería

# Conexión Monitor <-> Central
INTERVALO_LATIDO = 2    # cada cuánto se envía PING a la central si no hay nada que contar
TIMEOUT_CENTRAL = 5     # segundos esperando una respuesta de la central
REINTENTO_CENTRAL = 3   # segundos entre intentos de reconexión
TIMEOUT_REGISTRY = 5    # segundos esperando el alta HTTP en WM_Registry


class RegistryClientError(RuntimeError):
    pass

# Estados que el monitor comunica a la central (mismos nombres que en WM_Central)
AVAILABLE = "AVAILABLE"
LEAK = "LEAK"

# Socket con la central (None mientras está caída). Lo usan el hilo del menú y el
# hilo que mantiene la conexión; el lock garantiza que cada send va seguido de SU
# receive sin mezclarse.
central = None
lock_central = threading.Lock()
clave_sesion = None
sesion_criptografica = None
generacion_clave = 0
solicitar_reautenticacion = threading.Event()
sesion_central_disponible = threading.Event()
lock_engine = threading.Lock()
conn_engine_activa = None
secure_sockets = {}
secure_sockets_lock = threading.Lock()

# estado_ws lo escribe el hilo del engine; el hilo de la central lo comunica.
# Así el bucle de HEALTH nunca se queda bloqueado esperando a la central.
estado_ws = AVAILABLE
cambio_estado = threading.Event()
saliendo = threading.Event()


def _cerrar_engine_activo():
    with lock_engine:
        conn = conn_engine_activa
    if conn is not None:
        try:
            conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            conn.close()
        except OSError:
            pass


def pedir_reautenticacion():
    if saliendo.is_set():
        return False
    solicitar_reautenticacion.set()
    cambio_estado.set()
    return True


########## PROTOCOLO <STX><DATA><ETX><LRC> ##########

def calcular_lrc(datos): #LRC
    # XOR byte a byte del mensaje
    lrc = 0
    for byte in datos:
        lrc ^= byte
    return lrc


def empaquetar(msg): #Convierte un mensaje de texto en una trama lista para enviar por el socket.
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


def send(sock, msg):
    # Las fases iniciales del protocolo solo se envían antes de activar la sesión;
    # después el framing contiene exclusivamente el sobre AEAD.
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


def aceptar_saludo(sock):
    # Handshake del lado servidor: espera ENQ y contesta ACK
    if recibir_bytes(sock, 1) == ENQ:
        sock.sendall(ACK)
        return True
    return False


def despedirse(sock):
    # Cierre ordenado: EOT y close (si el otro ya cerró, da igual)
    try:
        sock.sendall(EOT)
    except OSError:
        pass
    sock.close()


########## CONEXIÓN CON LA CENTRAL ##########

def registrarse(addr, id_ws, ubicacion, credencial):
    global sesion_criptografica
    # Devuelve (socket, respuesta saneada, clave) tras validar el ACK de autenticación.
    # Si la central no está accesible lanza OSError.
    sock = socket.create_connection(addr, timeout=TIMEOUT_CENTRAL)
    try:
        context = wm_security.tls_client_context("WM_CENTRAL_TLS_CA")
        server_name = os.environ.get("WM_CENTRAL_TLS_SERVER_NAME", addr[0])
        sock = context.wrap_socket(sock, server_hostname=server_name)
        saludar(sock)
        send(sock, f"REGISTER#{id_ws}#{ubicacion}#{credencial}")
        respuesta = receive(sock)
    except OSError:
        sock.close()
        raise

    if respuesta == "NACK#AUTH_KO":
        despedirse(sock)
        return None, respuesta, None

    partes = respuesta.split("#") if respuesta is not None else []
    try:
        if partes[:3] != ["ACK", "REGISTER_OK", id_ws] or len(partes) != 5:
            raise ValueError
        clave = base64.b64decode(partes[3].encode("ascii"), altchars=b"-_", validate=True)
        session_id = partes[4]
        if len(clave) != 32 or not session_id.isdigit():
            raise ValueError
    except (UnicodeEncodeError, ValueError):
        despedirse(sock)
        return None, "NACK#AUTH_KO", None

    _activar_socket_cifrado(
        sock, clave, id_ws, session_id, "tcp:central-monitor",
        "monitor->central", "central->monitor",
        wm_security.station_state_db_path(id_ws),
    )
    sesion_criptografica = session_id
    return sock, f"ACK#REGISTER_OK#{id_ws}", clave


def hablar_central(msg):
    # Envía un mensaje a la central y devuelve su respuesta (None si no hay conexión).
    # Si la conexión falla se da por perdida y el hilo de la central la recupera.
    global central, clave_sesion, sesion_criptografica, generacion_clave
    desconectada = False
    with lock_central:
        if central is None:
            return None
        try:
            send(central, msg)
            respuesta = receive(central)
        except OSError:  # incluye socket.timeout y conexión reseteada
            respuesta = None
        if respuesta is None:
            _desactivar_socket_cifrado(central)
            central.close()
            central = None
            clave_sesion = None
            sesion_criptografica = None
            generacion_clave += 1
            sesion_central_disponible.clear()
            desconectada = True
    if desconectada:
        _cerrar_engine_activo()
    return respuesta


def mantener_central(addr, id_ws, ubicacion, credencial):
    # Hilo que se ocupa de la conexión con la central:
    #   - comunica los cambios de estado (solo transiciones)
    #   - si no hay nada que contar envía un PING para que la central sepa que seguimos vivos
    #   - si la conexión se pierde, se reconecta y vuelve a registrarse
    global central, clave_sesion, sesion_criptografica, generacion_clave
    estado_notificado = AVAILABLE   # la central nos deja en AVAILABLE al registrarnos
    caida_avisada = False

    while not saliendo.is_set():
        cambio_estado.wait(INTERVALO_LATIDO)
        if saliendo.is_set():
            break

        if solicitar_reautenticacion.is_set():
            solicitar_reautenticacion.clear()
            if not credencial:
                print("[AUTH] No hay credencial de Registry; configúrala antes de reautenticar")
                continue
            cambio_estado.clear()
            with lock_central:
                anterior = central
                central = None
                clave_sesion = None
                sesion_criptografica = None
                generacion_clave += 1
                sesion_central_disponible.clear()
            if anterior is not None:
                _desactivar_socket_cifrado(anterior)
            _cerrar_engine_activo()
            if anterior is not None:
                despedirse(anterior)
            print("[AUTH] Reautenticación solicitada; se invalidó la sesión y la clave en memoria")
            caida_avisada = False
            continue

        if central is None:
            if not caida_avisada:
                print(f"\n[CENTRAL] Conexión perdida, reintentando cada {REINTENTO_CENTRAL}s")
                caida_avisada = True
            try:
                sock, respuesta, clave = registrarse(addr, id_ws, ubicacion, credencial)
            except OSError:
                sock, respuesta, clave = None, None, None
            if sock is None:
                if respuesta is not None:
                    print(f"[CENTRAL] Registro rechazado: {respuesta}")
                time.sleep(REINTENTO_CENTRAL)
            else:
                with lock_central:
                    central = sock
                    clave_sesion = clave
                    generacion_clave += 1
                    sesion_central_disponible.set()
                print(f"\n[CENTRAL] Reconectado. [RESPUESTA CENTRAL]: {respuesta}")
                estado_notificado = AVAILABLE
                caida_avisada = False
            continue

        cambio_estado.clear()
        estado = estado_ws
        if estado != estado_notificado:
            respuesta = hablar_central(f"ESTADO#{id_ws}#{estado}")
            if respuesta is not None:
                estado_notificado = estado
                print(f"[RESPUESTA CENTRAL]: {respuesta}")
        else:
            hablar_central(f"PING#{id_ws}")


def cambiar_estado(id_ws, nuevo_estado):
    # Solo se avisa a la central cuando el estado cambia de verdad (transición).
    # El aviso lo envía el hilo de la central, para no frenar el bucle de HEALTH.
    global estado_ws
    if nuevo_estado != estado_ws:
        estado_ws = nuevo_estado
        print(f"\n[ESTADO] {id_ws} pasa a {nuevo_estado}")
        cambio_estado.set()


########## CONEXIÓN CON EL ENGINE ##########

def vigilar_engine(conn_engine, id_ws): # vigila la salud del engine (KO o silencio = fuga)
    global conn_engine_activa
    try:
        conn_engine.settimeout(TIMEOUT_ENGINE)
        conn_engine = wm_security.tls_server_context(
            "WM_WS_TLS_CERTFILE", "WM_WS_TLS_KEYFILE",
            client_ca_env="WM_WS_TLS_CLIENT_CA",
        ).wrap_socket(conn_engine, server_side=True)
    except (OSError, RuntimeError, ssl.SSLError) as error:
        try:
            conn_engine.close()
        except OSError:
            pass
        print(f"\n[ENGINE] TLS local rechazado ({type(error).__name__})")
        return
    conectado = True
    central_avisada = None      # último estado de la central que se le ha dicho a este engine
    with lock_engine:
        conn_engine_activa = conn_engine

    # Lo primero: handshake y decirle al engine qué ID tiene (ya validado por la central)
    try:
        with lock_central:
            clave = clave_sesion
            central_session = sesion_criptografica
            generacion_sesion = generacion_clave
        if clave is None or len(clave) != 32 or central_session is None:
            print("\n[ENGINE] No hay una clave válida para entregar al engine")
            conectado = False
        elif aceptar_saludo(conn_engine):
            with lock_central:
                sesion_actual = (
                    clave_sesion is not None
                    and generacion_clave == generacion_sesion
                    and sesion_criptografica == central_session
                )
            if sesion_actual:
                engine_generation = wm_security.next_sequence(
                    wm_security.station_state_db_path(id_ws),
                    id_ws, central_session, "tcp:engine-session", "monitor",
                )
                engine_session = f"{central_session}.{engine_generation}"
                clave_codificada = base64.urlsafe_b64encode(clave).decode("ascii")
                send(
                    conn_engine,
                    f"ID#{id_ws}#{clave_codificada}#{central_session}#{engine_session}",
                )
                _activar_socket_cifrado(
                    conn_engine, clave, id_ws, engine_session, "tcp:monitor-engine",
                    "monitor->engine", "engine->monitor",
                    wm_security.station_state_db_path(id_ws),
                )
            else:
                conectado = False
        else:
            print("\n[ENGINE] La conexión no empezó con ENQ, se descarta")
            conectado = False
    except (OSError, RuntimeError):
        conectado = False

    while conectado:
        with lock_central:
            sesion_actual = (
                clave_sesion is not None
                and generacion_clave == generacion_sesion
                and sesion_criptografica == central_session
            )
            central_disponible = central is not None
        if not sesion_actual:
            conectado = False
            break
        try:
            # Si ha cambiado la conexión con la central (o es un engine recién
            # conectado) se le avisa antes del HEALTH
            central_ok = OK if central_disponible else KO
            if central_ok != central_avisada:
                send(conn_engine, f"{CENTRAL}#{central_ok}")
                central_avisada = central_ok
            if clave != clave_avisada:
                send(conn_engine, f"CLAVE#{clave or 'NINGUNA'}")
                clave_avisada = clave
            send(conn_engine, HEALTH)
            respuesta = receive(conn_engine)
        except OSError:  # incluye socket.timeout y conexión reseteada
            respuesta = None

        if respuesta == OK:
            cambiar_estado(id_ws, AVAILABLE)
        elif respuesta is None:
            with lock_central:
                sesion_actual = (
                    clave_sesion is not None
                    and generacion_clave == generacion_sesion
                    and sesion_criptografica == central_session
                )
            if not sesion_actual:
                conectado = False
                break
            print("\n[ENGINE] El engine no responde o se ha desconectado")
            cambiar_estado(id_ws, LEAK)
            conectado = False
        else:
            print(f"\n[ENGINE] Respuesta de avería recibida: {respuesta}")
            cambiar_estado(id_ws, LEAK)

        if conectado:
            time.sleep(INTERVALO_HEALTH)

    _desactivar_socket_cifrado(conn_engine)
    despedirse(conn_engine)
    with lock_engine:
        if conn_engine_activa is conn_engine:
            conn_engine_activa = None


def servidor_engine(server, puerto_engine, id_ws):
    # Servidor de sockets que el monitor ofrece a WM_WS_E (un engine a la vez).
    # Si el engine no llega en TIMEOUT_ENGINE segundos también se considera avería.
    server.settimeout(TIMEOUT_ENGINE)
    print(f"[ENGINE] Esperando conexión del engine en el puerto {puerto_engine}")

    while True:
        try:
            conn_engine, addr_engine = server.accept()
        except socket.timeout:
            if estado_ws != LEAK:
                print(f"\n[ENGINE] Ningún engine conectado en {TIMEOUT_ENGINE}s")
                cambiar_estado(id_ws, LEAK)
            continue
        except OSError:     # main ha cerrado el socket al salir (opción 0)
            return

        print(f"\n[ENGINE] Engine conectado desde {addr_engine}")
        vigilar_engine(conn_engine, id_ws)
        print(f"[ENGINE] Esperando reconexión del engine en el puerto {puerto_engine}")

########## CREDENCIALES PARA EL REGISTRY ##########

def fichero_credencial(id_ws):
    return FICHERO_CREDENCIALES.format(id_ws)

def cargar_credenciales(id_ws):
    global token #esto no me gusta global, lo dejamos de momento para probar
    token = None
    if os.path.exists(fichero_credencial(id_ws)):
        with open(fichero_credencial(id_ws), encoding="utf-8") as f:
            datos = json.load(f)
        token = datos.get("token") #da None

def guardar_credenciales(id_ws):
    with open(fichero_credencial(id_ws), "w", encoding="utf-8") as f:
        json.dump({"id": id_ws, "token": token}, f)


def borrar_credenciales(id_ws):
    global token
    token = None
    if os.path.exists(fichero_credencial(id_ws)):
        os.remove(fichero_credencial(id_ws))
        
        
########## DAR DE ALTA Y BAJA ##########
def verificacion(): #registry en railway: cert publico valido --> verificacion normal
    return True if "railway.app" in url_registry else CERT

def peticion_registry(metodo, id_ws, **kwargs):
    try:
        return requests.request(metodo, f"{url_registry}/api/ws/{id_ws}",verify=verificacion(), timeout=5, **kwargs)
    except requests.exceptions.SSLError:
        print("[REGISTRY] Certificado NO válido: no se envía nada (¿MITM o certificado equivocado?)")
    except requests.RequestException as e:
        print(f"[REGISTRY] No se puede conectar con WM_Registry ({type(e).__name__})")
    return None


def alta_registry(id_ws, ubicacion):
    global token
    r = peticion_registry("PUT", id_ws, json={"ubicacion": ubicacion})
    if r is None:
        return
    if r.status_code == 201:
        token = r.json()["token"]
        guardar_credenciales(id_ws)
        print(f"[REGISTRY] Alta correcta de {id_ws}. Credenciales guardadas en {fichero_credencial(id_ws)}")
        cambio_estado.set()
    elif r.status_code == 409:
        print(f"[REGISTRY] {id_ws} ya estaba dada de alta")
    else:
        print(f"[REGISTRY] Alta rechazada: HTTP {r.status_code} {r.text}")


def baja_registry(id_ws):
    if token is None:
        print("[REGISTRY] No hay credenciales: primero hay que darse de alta")
        return
    r = peticion_registry("DELETE", id_ws, headers={"Authorization": f"Bearer {token}"})
    if r is None:
        return
    if r.status_code in (200, 404):
        borrar_credenciales(id_ws)
        cerrar_central()
        print(f"[REGISTRY] Baja de {id_ws} hecha. Desconectada de la Central")
    else:
        print(f"[REGISTRY] Baja rechazada: HTTP {r.status_code} {r.text}")

########## CONECTARSE A CENTRAL ##########
def conectr_tls(addr):
    ctx = ssl.create_default_context(cafile = CERT)
    ctx.check_hostname = False
    sock = socket.create_connection(addr, timeout = TIMEOUT_CENTRAL)
    try:
        return ctx.wrap_socket(sock)
    except OSError:
        sock.close()
        raise
    
def autenticarse(addr, id_ws):
    # Conecta por TLS, hace el handshake y envía AUTH.
    # Devuelve:
    #   (sock, respuesta) -> autenticada
    #   (None, respuesta) -> la central ha rechazado las credenciales
    #   (None, None)      -> no se ha podido conectar (se reintentará)
    global clave
    sock = None
    try:
        sock = conectr_tls(addr)
        saludar(sock)
    except OSError as e:                # ssl.SSLError también es un OSError
        if isinstance(e, ssl.SSLError):
            print(f"\n[CENTRAL] Certificado de la Central NO válido ({e.reason}): no se envían credenciales")
        if sock is not None:
            sock.close()
        return None, None
    respuesta = enviar_y_recibir(sock, f"AUTH#{id_ws}#{token}")
    if respuesta is None or not respuesta.startswith("ACK#AUTH_OK#"):
        despedirse(sock)
        return None, respuesta 
    clave = respuesta.split("#")[3]
    return sock, respuesta

########## HABLAR CON CENTRAL ##########
def enviar_y_recibir(sock, msg):
    # Único sitio donde se capturan los fallos de red con la central.
    # Devuelve la respuesta, o None si la conexión se ha perdido.
    try:
        send(sock, msg)
        return receive(sock)
    except OSError:     # incluye socket.timeout y conexión reseteada
        return None


def hablar_central(msg):
    # Envía un mensaje a la central y devuelve su respuesta (None si no hay conexión).
    # Si la conexión falla se da por perdida y el hilo de la central la recupera.
    global central, clave
    with lock_central:
        if central is None:
            return None
        respuesta = enviar_y_recibir(central, msg)
        if respuesta is None:
            central.close()
            central = None
    if respuesta is not None and respuesta.startswith("NACK#CLAVE_REVOCADA"):
        if clave is not None:
            print("\n[SEGURIDAD] La Central ha REVOCADO la clave: WS fuera de servicio."
                  " Usa la opción 3 para obtener una nueva")
        clave = None
    return respuesta
    
def mantener_central(addr, id_ws):
    global central, auth_rechazada
    estado_notificado = AVAILABLE   # la central nos deja en AVAILABLE al autenticarnos
    caida_avisada = False

    while not saliendo.is_set():
        cambio_estado.wait(INTERVALO_LATIDO)
        if saliendo.is_set():
            break

        if central is None:
            if token is None or auth_rechazada:
                cambio_estado.clear()
                continue    
            if not caida_avisada:
                print(f"\n[CENTRAL] Sin conexión, intentando autenticarse cada {REINTENTO_CENTRAL}s")
                caida_avisada = True
            sock, respuesta = autenticarse(addr, id_ws)
            if sock is None:
                if respuesta is not None:
                    print(f"\n[CENTRAL] Autenticación rechazada: {respuesta}. Usa la opción 3 para reintentar")
                    auth_rechazada = True   
                    caida_avisada = False
                time.sleep(REINTENTO_CENTRAL)
            else:
                with lock_central:
                    central = sock
                print(f"\n[CENTRAL] Autenticada. Clave de cifrado recibida ({clave[:6]}...)")
                estado_notificado = AVAILABLE
                caida_avisada = False
            continue
        
        cambio_estado.clear()
        estado = estado_ws
        if estado != estado_notificado:
            respuesta = hablar_central(f"ESTADO#{id_ws}#{estado}")
            if respuesta is not None:
                estado_notificado = estado
                print(f"[RESPUESTA CENTRAL]: {respuesta}")
        else:
            hablar_central(f"PING#{id_ws}")


######### CAMBIAMOS EL ESTADO #######
def cambiar_estado(id_ws, nuevo_estado):
    global estado_ws
    if nuevo_estado != estado_ws:
        estado_ws = nuevo_estado
        print(f"\n[ESTADO] {id_ws} pasa a {nuevo_estado}")
        cambio_estado.set()
        


########## CERRARCENTRAL ##########
def cerrar_central():
    global central, clave 
    with lock_central:
        if central is not None:
            try:
                send(central, FIN)
            except OSError:
                pass
            despedirse(central)
            central = None
    clave = None

def volver_autenticar(id_ws):
    global auth_rechazada, clave
    if token is None:
        print("[CENTRAL] No hay credenciales: primero hay que darse de alta (opción 1)")
        return
    auth_rechazada = False 
    if central is None:
        print("[CENTRAL] Sin conexión: se autenticará en segundo plano en cuanto conecte")
        cambio_estado.set()
        return
    respuesta = hablar_central(f"AUTH#{id_ws}#{token}")
    if respuesta is not None and respuesta.startswith("ACK#AUTH_OK#"):
        clave = respuesta.split("#")[3]
        print(f"[CENTRAL] Autenticada. Clave nueva recibida ({clave[:6]}...)")
    else:
        print(f"[CENTRAL] Autenticación rechazada: {respuesta}")
        
        
########## MENÚ ##########

MENU = """
=============== WM_WS_M  {id} ===============
  1. Alta en WM_Registry
  2. Baja en WM_Registry
  3. Autenticarse en la Central (clave nueva)
  4. Ver estado
  5. Enviar un comando a la Central
  M. Ver este menú
  0. Salir
============================================="""


def ver_estado(id_ws, ubicacion, addr):
    print(f"  WS:          {id_ws} ({ubicacion})")
    print(f"  Registry:    {url_registry} -> {'dada de alta' if token else 'SIN ALTA'}")
    print(f"  Central:     {addr[0]}:{addr[1]} -> {'conectada' if central else 'SIN CONEXIÓN'}")
    if clave:
        print(f"  Clave:       {clave[:6]}... (vigente)")
    else:
        print(f"  Clave:       ninguna{' (autenticación rechazada)' if auth_rechazada else ''}")
    print(f"  Estado WS:   {estado_ws}")


########## MAIN ##########

def main():
    global central, clave_sesion, sesion_criptografica
    if len(sys.argv) != 6 or not sys.argv[1].isdigit() or not sys.argv[3].isdigit():
        print("Uso: python WM_WS_M.py <puerto_engine> <ip_central> <puerto_central> <id_ws> <ubicacion>")
        print('Ejemplo: python WM_WS_M.py 8000 127.0.0.1 9999 WS_01 "Bosque_Dioses"')
        return

    puerto_engine = int(sys.argv[1])
    addr = (sys.argv[2], int(sys.argv[3]))
    id_ws = sys.argv[4]
    ubicacion = sys.argv[5]
    credencial = os.environ.get("WM_WS_CREDENTIAL", "").strip()

    if (
        not id_ws
        or not ubicacion
        or '#' in id_ws
        or '#' in ubicacion
        or STX.decode(FORMAT) in id_ws
        or ETX.decode(FORMAT) in id_ws
        or STX.decode(FORMAT) in ubicacion
        or ETX.decode(FORMAT) in ubicacion
    ):
        print("[AUTH] ID y ubicación deben respetar el formato del protocolo")
        return

    try:
        wm_security.tls_client_context("WM_CENTRAL_TLS_CA")
        wm_security.tls_server_context("WM_WS_TLS_CERTFILE", "WM_WS_TLS_KEYFILE")
    except (OSError, RuntimeError, ssl.SSLError) as error:
        print(f"[TLS] Configuración de certificados incompleta ({type(error).__name__})")
        return

    # Se abre antes el puerto del engine: si está ocupado no tiene sentido registrarse
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        server.bind(("0.0.0.0", puerto_engine))
    except OSError as e:
        print(f"No se puede abrir el puerto {puerto_engine} para el engine: {e}")
        return
    server.listen(1)

    if not credencial:
        try:
            opcion = input(
                "[REGISTRY] Selecciona R para registrar la estación en WM_Registry "
                "o cualquier otra tecla para cancelar: "
            ).strip().upper()
        except EOFError:
            opcion = ""
        if opcion not in ("R", "REGISTRAR"):
            print("[REGISTRY] Alta cancelada; no se ha enviado ninguna solicitud")
            server.close()
            return
        try:
            credencial = conectar_registry(id_ws, ubicacion)
        except RegistryClientError as error:
            print(f"[REGISTRY] {error}")
            server.close()
            return
        print(f"[REGISTRY] Alta completada para '{id_ws}'; credencial conservada en memoria")

    if (
        not credencial
        or '#' in credencial
        or STX.decode(FORMAT) in credencial
        or ETX.decode(FORMAT) in credencial
    ):
        print("[AUTH] La credencial recibida no respeta el formato del protocolo")
        server.close()
        return

    # La central puede no estar arrancada todavía: se reintenta hasta que conteste.
    # Un rechazo explícito (p. ej. ID ya conectado) sí termina el monitor.
    sock = None
    while sock is None:
        try:
            sock, respuesta, clave = registrarse(addr, id_ws, ubicacion, credencial)
        except OSError:
            print(f"No se pudo conectar con la central en {addr}, reintentando en {REINTENTO_CENTRAL}s")
            time.sleep(REINTENTO_CENTRAL)
            continue
        if sock is None:
            print(f"Registro rechazado o conexión cerrada por la central: {respuesta}")
            server.close()
            return

    with lock_central:
        central = sock
        clave_sesion = clave
        generacion_clave += 1
        sesion_central_disponible.set()
    print(f"Conexión establecida con {addr}")
    print(f"[RESPUESTA CENTRAL]: {respuesta}")

    # Hilos del engine y de la central. daemon=True para que mueran con FIN.
    threading.Thread(target=servidor_engine, args=(server, puerto_engine, id_ws), daemon=True).start()
    threading.Thread(
        target=mantener_central,
        args=(addr, id_ws, ubicacion, credencial),
        daemon=True,
    ).start()

    print(MENU.format(id=id_ws))
    while not saliendo.is_set():
        try:
            msg = input("Comando/estado, 'A' reautenticar o 'FIN' salir: ").strip()
        except EOFError:
            opcion = "0"
        if opcion == "1":
            alta_registry(id_ws, ubicacion)
        elif opcion == "2":
            baja_registry(id_ws)
        elif opcion == "3":
            volver_autenticar(id_ws)
        elif opcion == "4":
            ver_estado(id_ws, ubicacion, addr)
        elif opcion == "5":
            msg = input("  Comando: ").strip()
            respuesta = hablar_central(msg) if msg else None
            print(f"[RESPUESTA CENTRAL]: {respuesta}" if respuesta else "[CENTRAL] Sin conexión con la central")
        elif opcion.upper() == "M":
            print(MENU.format(id=id_ws))
        elif opcion in ("0", FIN):
            saliendo.set()
            cambio_estado.set()     # despierta al hilo de la central para que termine
            with lock_central:
                if central is not None:
                    try:
                        send(central, FIN)
                    except OSError:
                        pass
                    despedirse(central)
                    _desactivar_socket_cifrado(central)
                    central = None
                    clave_sesion = None
                    sesion_criptografica = None
                    generacion_clave += 1
                    sesion_central_disponible.clear()
            print("[DESCONEXIÓN] Cerrando conexión.")
            salir = True
        elif msg.upper() in ("A", "REAUTH", "REAUTENTICAR"):
            if not credencial:
                print("[AUTH] Falta la credencial original. Obtén/configura una credencial mediante WM_Registry.")
            elif pedir_reautenticacion():
                print("[AUTH] Reautenticación solicitada.")
        elif msg:
            respuesta = hablar_central(msg)
            if respuesta is None:
                print("[CENTRAL] Sin conexión con la central (se está reintentando en segundo plano)")
            else:
                print(f"[RESPUESTA CENTRAL]: {respuesta}")

    server.close()


def conectar_registry(id_ws, ubicacion):
    registry_url = os.environ.get("WM_REGISTRY_URL", "").strip().rstrip("/")
    if not registry_url:
        raise RegistryClientError("Configura WM_REGISTRY_URL para registrar la estación")

    try:
        parsed_url = urlsplit(registry_url)
        hostname = parsed_url.hostname
        if not hostname or parsed_url.username or parsed_url.password:
            raise ValueError
        if parsed_url.query or parsed_url.fragment:
            raise ValueError
        loopback = hostname.lower() == "localhost"
        if not loopback:
            try:
                loopback = ipaddress.ip_address(hostname).is_loopback
            except ValueError:
                loopback = False
        if parsed_url.scheme != "https" and not (
            parsed_url.scheme == "http" and loopback
        ):
            raise ValueError
    except ValueError:
        raise RegistryClientError(
            "WM_REGISTRY_URL debe usar HTTPS (HTTP solo se permite en localhost)"
        ) from None

    request = Request(
        f"{registry_url}/api/v1/estaciones",
        data=json.dumps({"id": id_ws, "ubicacion": ubicacion}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=TIMEOUT_REGISTRY) as response:
            body = response.read(16 * 1024 + 1)
            status = response.status
    except HTTPError as error:
        if error.code == 409:
            raise RegistryClientError(
                "La estación ya existe; configura WM_WS_CREDENTIAL con la credencial "
                "del alta original"
            ) from None
        raise RegistryClientError(
            f"WM_Registry rechazó el alta (HTTP {error.code})"
        ) from None
    except (URLError, OSError, TimeoutError):
        raise RegistryClientError("No se pudo conectar de forma segura con WM_Registry") from None

    if status != 201 or len(body) > 16 * 1024:
        raise RegistryClientError("WM_Registry devolvió una respuesta no válida")
    try:
        payload = json.loads(body.decode("utf-8"))
        station = payload["estacion"]
        credential = payload["credencial"]
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError):
        raise RegistryClientError("WM_Registry devolvió una respuesta no válida") from None

    if (
        not isinstance(station, dict)
        or station.get("id") != id_ws
        or station.get("estado_registro") != "REGISTERED"
        or not isinstance(credential, str)
        or not credential
        or len(credential) > 256
        or any(character in credential for character in ("#", STX.decode(FORMAT), ETX.decode(FORMAT)))
    ):
        raise RegistryClientError("WM_Registry devolvió datos de alta no válidos")
    return credential


if __name__ == "__main__":
    print("****** WELCOME TO OUR BRILLIANT SD UA CURSO 2026/2027 SOCKET CLIENT ****")
    main()
