# WM_WS_M: monitor de una estación de riego (Release 2).
#   - Alta y baja en WM_Registry por HTTPS (opciones 1 y 2 del menú).
#   - Autenticación en WM_Central por TLS con la credencial del Registry.
#     La Central devuelve la clave simétrica de la WS (AES-256-GCM) y a partir
#     de ahí todos los mensajes con la Central van cifrados.
#   - Entrega la clave al engine (WM_WS_E) por un socket TLS local y vigila su salud.
#   - Si la Central revoca la clave, la WS queda fuera de servicio hasta que se
#     pide una clave nueva con la opción 3.
import base64
import hashlib
import ipaddress
import json
import os
import socket
import ssl
import sys
import threading
import time
from urllib.parse import quote, urlsplit

import requests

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
MAX_TRAMA = 16 * 1024   # los sobres AEAD ocupan más que el mensaje original

# Protocolo Monitor <-> Engine
HEALTH = "HEALTH"       # el monitor lo envía cada segundo
OK = "OK"               # respuesta del engine si todo va bien
KO = "KO"               # respuesta del engine si detecta avería (fuga)
CENTRAL = "CENTRAL"     # CENTRAL#OK / CENTRAL#KO: el monitor avisa al engine si hay sesión con la central
SIN_CLAVE = "SIN_CLAVE" # primer mensaje al engine si no hay clave (sin autenticar o revocada)
CLAVE_REVOCADA = "CLAVE_REVOCADA"   # motivo de NACK#AUTH_KO#... cuando la central ha revocado la clave
INTERVALO_HEALTH = 1    # segundos entre HEALTH
TIMEOUT_ENGINE = 3      # segundos sin respuesta (o sin conexión) del engine = avería

# Conexión Monitor <-> Central
INTERVALO_LATIDO = 2    # cada cuánto se envía PING a la central si no hay nada que contar
TIMEOUT_CENTRAL = 5     # segundos esperando una respuesta de la central
REINTENTO_CENTRAL = 3   # segundos entre intentos de reconexión

# Registry
TIMEOUT_REGISTRY = 5
FICHERO_CREDENCIALES = "credenciales_{}.json"   # en .gitignore: nunca va al repo

# Estados que el monitor comunica a la central (mismos nombres que en WM_Central)
AVAILABLE = "AVAILABLE"
LEAK = "LEAK"


class AutenticacionRechazada(Exception):
    """La Central ha contestado NACK#AUTH_KO: con la misma credencial fallaría siempre."""


# ---------------------------------------------------------------- estado compartido
# Sesión con la central. Lo usan el hilo del menú, el de la central y el del engine;
# lock_central garantiza que cada send va seguido de SU receive y que la sesión
# (socket + clave + id de sesión) cambia de golpe.
central = None
clave_sesion = None             # 32 bytes que da la central (None = sin autenticar)
sesion_criptografica = None     # id de sesión criptográfica de la central
generacion_clave = 0            # cambia cada vez que cambia la sesión: el engine se reconecta
clave_desde = 0.0               # cuándo llegó la clave (el engine tarda hasta 3 s en reconectarse)
lock_central = threading.Lock()

url_registry = None
credencial = None               # secreto que da el Registry en el alta (nunca se imprime)
auth_rechazada = False          # la central dijo AUTH_KO: no se reintenta solo (opción 3)
renovar_clave = False           # opción 3: la próxima autenticación pide clave nueva (RENOVAR)

# estado_ws lo escribe el hilo del engine; el hilo de la central lo comunica.
estado_ws = AVAILABLE
cambio_estado = threading.Event()
saliendo = threading.Event()

conn_engine_activa = None
lock_engine = threading.Lock()

# Sockets que ya tienen el cifrado AEAD activado -> contexto del sobre
secure_sockets = {}
secure_sockets_lock = threading.Lock()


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


def _socket_cifrado(sock):
    with secure_sockets_lock:
        return secure_sockets.get(sock)


def _activar_socket_cifrado(sock, key, station_id, session_id, channel,
                            send_direction, receive_direction):
    with secure_sockets_lock:
        secure_sockets[sock] = {
            "key": key,
            "station": station_id,
            "session": str(session_id),
            "channel": channel,
            "send_direction": send_direction,
            "receive_direction": receive_direction,
            "state_db": wm_security.station_state_db_path(station_id),
        }


def _desactivar_socket_cifrado(sock):
    with secure_sockets_lock:
        secure_sockets.pop(sock, None)


def send(sock, msg):
    # Antes de autenticar la trama lleva el texto (dentro de TLS); después,
    # el sobre AEAD con el mensaje cifrado.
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
    # Recibe una trama, la valida con el LRC, contesta ACK o NACK y, si el socket
    # está cifrado, abre el sobre (un mensaje manipulado o repetido corta la conexión).
    # Devuelve el mensaje, o None si el otro extremo ha cerrado.
    for _ in range(MAX_REINTENTOS):
        trama = recibir_trama(sock)
        if trama is None:
            return None
        datos, correcta = trama
        if correcta:
            try:
                msg = datos.decode(FORMAT)
            except UnicodeDecodeError:
                sock.sendall(NACK)
                continue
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
                    raise wm_security.MessageSecurityError("mensaje cifrado repetido")
            return msg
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


def huella(clave):
    # Lo que se enseña de una clave: 8 caracteres de su SHA-256, nunca la clave
    return hashlib.sha256(clave).hexdigest()[:8] if clave else None


########## CREDENCIALES ##########

def fichero_credenciales(id_ws):
    return FICHERO_CREDENCIALES.format(id_ws)


def cargar_credenciales(id_ws):
    # La credencial puede venir del fichero del alta o, si se ha provisionado a
    # mano, de la variable WM_WS_CREDENTIAL. Si no hay ninguna, hace falta el alta.
    global credencial
    credencial = os.environ.get("WM_WS_CREDENTIAL", "").strip() or None
    if credencial:
        return "variable WM_WS_CREDENTIAL"
    try:
        with open(fichero_credenciales(id_ws), encoding=FORMAT) as f:
            datos = json.load(f)
        if datos.get("id") == id_ws and credencial_valida(datos.get("credencial")):
            credencial = datos["credencial"]
            return fichero_credenciales(id_ws)
    except (OSError, ValueError, AttributeError):
        pass
    return None


def guardar_credenciales(id_ws):
    with open(fichero_credenciales(id_ws), "w", encoding=FORMAT) as f:
        json.dump({"id": id_ws, "credencial": credencial}, f)


def borrar_credenciales(id_ws):
    global credencial
    credencial = None
    try:
        os.remove(fichero_credenciales(id_ws))
    except OSError:
        pass


def credencial_valida(valor):
    # Viaja dentro de REGISTER#id#ubicacion#credencial: no puede romper el protocolo
    return (isinstance(valor, str) and 0 < len(valor) <= 256
            and not any(c in valor for c in ("#", "\x02", "\x03")))


########## WM_REGISTRY (HTTPS) ##########

def comprobar_url_registry(url):
    # Solo HTTPS. HTTP se permite únicamente contra localhost (pruebas en el mismo PC).
    partes = urlsplit(url)
    host = partes.hostname or ""
    if not host or partes.username or partes.password or partes.query or partes.fragment:
        return False
    if partes.scheme == "https":
        return True
    try:
        loopback = host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = False
    return partes.scheme == "http" and loopback


def verificacion_registry():
    # Registry en Railway: certificado público -> verificación normal (True).
    # Registry con certificado autofirmado: WM_REGISTRY_TLS_CA apunta a su .crt.
    # Nunca verify=False: cifraría, pero aceptaría el certificado de un atacante (MITM).
    configurada = os.environ.get("WM_REGISTRY_TLS_CA", "").strip()
    if configurada:
        return configurada
    host = (urlsplit(url_registry).hostname or "").lower()
    if host.endswith(".railway.app"):
        return True
    # Registry propio en el aula: por defecto, el certs/servidor.crt de generar_certificado.py
    return wm_security.tls_path("WM_REGISTRY_TLS_CA") or True


def peticion_registry(metodo, ruta, **kwargs):
    try:
        return requests.request(metodo, f"{url_registry}{ruta}", timeout=TIMEOUT_REGISTRY,
                                verify=verificacion_registry(), **kwargs)
    except requests.exceptions.SSLError:
        print("[REGISTRY] Certificado NO válido: no se envía nada (¿MITM o certificado equivocado?)")
    except requests.RequestException as e:
        print(f"[REGISTRY] No se puede conectar con WM_Registry ({type(e).__name__})")
    return None


def alta_registry(id_ws, ubicacion):
    global credencial, auth_rechazada
    if credencial is not None:
        print(f"[REGISTRY] {id_ws} ya tiene credenciales. Si quieres un alta nueva, haz antes la baja (opción 2)")
        return
    r = peticion_registry("POST", "/api/v1/estaciones", json={"id": id_ws, "ubicacion": ubicacion})
    if r is None:
        return
    if r.status_code == 201:
        try:
            datos = r.json()
            nueva = datos["credencial"]
            estacion = datos["estacion"]
        except (ValueError, KeyError, TypeError):
            print("[REGISTRY] Respuesta de alta no válida")
            return
        if estacion.get("id") != id_ws or not credencial_valida(nueva):
            print("[REGISTRY] Respuesta de alta no válida")
            return
        credencial = nueva
        guardar_credenciales(id_ws)
        auth_rechazada = False
        print(f"[REGISTRY] Alta correcta de {id_ws}. Credencial guardada en {fichero_credenciales(id_ws)}")
        cambio_estado.set()     # el hilo de la central se autentica ya, sin esperar al latido
    elif r.status_code == 409:
        print(f"[REGISTRY] {id_ws} ya estaba dada de alta y este PC no tiene su credencial."
              " Hay que darla de baja en el Registry con la credencial original")
    else:
        print(f"[REGISTRY] Alta rechazada: HTTP {r.status_code} {r.text[:120]}")


def baja_registry(id_ws):
    if credencial is None:
        print("[REGISTRY] No hay credenciales: primero hay que darse de alta (opción 1)")
        return
    # La baja exige la credencial: sin ella cualquiera podría dar de baja una WS ajena
    r = peticion_registry("DELETE", f"/api/v1/estaciones/{quote(id_ws, safe='')}",
                          headers={"Authorization": f"Bearer {credencial}"})
    if r is None:
        return
    if r.status_code in (200, 404):     # 404: ya no existía, el resultado es el mismo
        borrar_credenciales(id_ws)
        cerrar_central()
        print(f"[REGISTRY] Baja de {id_ws} hecha. Desconectada de la Central")
    else:
        print(f"[REGISTRY] Baja rechazada: HTTP {r.status_code} {r.text[:120]}")


########## CONEXIÓN CON LA CENTRAL ##########

def autenticarse(addr, id_ws, ubicacion):
    # Conecta por TLS, hace el handshake y envía REGISTER (o RENOVAR, si se ha pedido
    # clave nueva con la opción 3) con la credencial del Registry.
    # Devuelve (socket, clave, sesión). Lanza AutenticacionRechazada si la central
    # dice NACK#AUTH_KO y OSError si no se puede hablar con ella.
    comando = "RENOVAR" if renovar_clave else "REGISTER"
    sock = socket.create_connection(addr, timeout=TIMEOUT_CENTRAL)
    try:
        contexto = wm_security.tls_client_context("WM_CENTRAL_TLS_CA")
        nombre = os.environ.get("WM_CENTRAL_TLS_SERVER_NAME", addr[0])
        sock = contexto.wrap_socket(sock, server_hostname=nombre)
        saludar(sock)
        send(sock, f"{comando}#{id_ws}#{ubicacion}#{credencial}")
        respuesta = receive(sock)
    except (OSError, RuntimeError):
        sock.close()
        raise

    partes = respuesta.split("#") if respuesta else []
    if partes[:2] == ["NACK", "AUTH_KO"]:
        despedirse(sock)
        raise AutenticacionRechazada(partes[2] if len(partes) > 2 else "autenticación no válida")
    try:
        if partes[:3] != ["ACK", "REGISTER_OK", id_ws] or len(partes) != 5:
            raise ValueError
        clave = base64.b64decode(partes[3].encode("ascii"), altchars=b"-_", validate=True)
        if len(clave) != 32 or not partes[4].isdigit():
            raise ValueError
    except (UnicodeEncodeError, ValueError):
        despedirse(sock)
        raise ConnectionError("respuesta de autenticación no válida") from None

    # Desde aquí todo lo que se habla con la central va dentro de un sobre AES-GCM
    _activar_socket_cifrado(sock, clave, id_ws, partes[4], "tcp:central-monitor",
                            "monitor->central", "central->monitor")
    return sock, clave, partes[4]


def _invalidar_sesion():
    # Se llama con lock_central cogido. Devuelve el socket que había para cerrarlo fuera.
    global central, clave_sesion, sesion_criptografica, generacion_clave
    anterior = central
    central = None
    clave_sesion = None
    sesion_criptografica = None
    generacion_clave += 1
    if anterior is not None:
        _desactivar_socket_cifrado(anterior)
    return anterior


def _perder_conexion_central():
    # Se llama con lock_central cogido. Solo se pierde el socket: la clave y la sesión
    # siguen valiendo, así que el engine sigue conectado y el riego en curso continúa
    # (el engine recibe CENTRAL#KO y no acepta riegos nuevos). Si al volver la Central
    # no reconoce la clave (revocada o rechazada), entonces sí se invalida la sesión.
    global central
    anterior = central
    central = None
    if anterior is not None:
        _desactivar_socket_cifrado(anterior)
    return anterior


def _cerrar_engine_activo():
    # Al cambiar la sesión se corta el canal con el engine: al reconectarse
    # recibe la clave nueva (o ninguna, y entonces no acepta riegos)
    with lock_engine:
        conn = conn_engine_activa
    if conn is not None:
        try:
            conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def hablar_central(msg):
    # Envía un mensaje a la central y devuelve su respuesta (None si no hay conexión).
    # Si la conexión falla se da por perdida y el hilo de la central la recupera.
    with lock_central:
        if central is None:
            return None
        try:
            send(central, msg)
            respuesta = receive(central)
        except OSError:     # incluye timeouts, conexión reseteada y sobres no válidos
            respuesta = None
        anterior = _perder_conexion_central() if respuesta is None else None
    if anterior is not None:
        anterior.close()
    return respuesta


def cerrar_central():
    # Cierre ordenado (FIN) de la sesión con la central: baja y salida
    with lock_central:
        if central is not None:
            try:
                send(central, FIN)
            except OSError:
                pass
        anterior = _invalidar_sesion()
    if anterior is not None:
        despedirse(anterior)
    _cerrar_engine_activo()


def mantener_central(addr, id_ws, ubicacion):
    # Hilo que se ocupa de la conexión con la central:
    #   - se autentica en cuanto hay credencial (y tras cada caída)
    #   - comunica los cambios de estado (solo transiciones)
    #   - si no hay nada que contar envía un PING para que la central sepa que seguimos vivos
    global central, clave_sesion, sesion_criptografica, generacion_clave, auth_rechazada, clave_desde
    global renovar_clave
    estado_notificado = AVAILABLE   # la central nos deja en AVAILABLE al autenticarnos
    caida_avisada = False

    while not saliendo.is_set():
        cambio_estado.wait(INTERVALO_LATIDO)
        if saliendo.is_set():
            break

        if central is None:
            if credencial is None or auth_rechazada:
                cambio_estado.clear()
                continue    # sin credencial válida no se intenta: se espera al menú
            try:
                sock, clave, sesion = autenticarse(addr, id_ws, ubicacion)
            except AutenticacionRechazada as e:
                # La clave que se conservaba tras perder la conexión ya no vale:
                # el engine se queda sin clave (fuera de servicio)
                with lock_central:
                    tenia_clave = clave_sesion is not None
                    _invalidar_sesion()
                if tenia_clave:
                    _cerrar_engine_activo()
                if str(e) == CLAVE_REVOCADA:
                    # La central ha cerrado la sesión al revocar y no deja volver con
                    # REGISTER: la WS queda fuera de servicio hasta la opción 3
                    print("\n[SEGURIDAD] La Central ha REVOCADO la clave: WS fuera de servicio."
                          " Usa la opción 3 para obtener una clave nueva")
                else:
                    print(f"\n[CENTRAL] Autenticación rechazada ({e}). Usa la opción 3 para reintentar")
                auth_rechazada = True   # con la misma credencial fallaría siempre
                caida_avisada = False
                continue
            except ssl.SSLError as e:
                print(f"\n[CENTRAL] Certificado de la Central NO válido ({e.reason}): no se envían credenciales")
                time.sleep(REINTENTO_CENTRAL)
                continue
            except (OSError, RuntimeError):
                if not caida_avisada:
                    print(f"\n[CENTRAL] Sin conexión con {addr[0]}:{addr[1]}, reintentando cada {REINTENTO_CENTRAL}s")
                    caida_avisada = True
                time.sleep(REINTENTO_CENTRAL)
                continue
            with lock_central:
                # Tras una caída de la Central vuelve la misma clave y sesión: el engine
                # sigue conectado y el riego en curso no se interrumpe
                misma_clave = (clave_sesion is not None and clave == clave_sesion
                               and str(sesion) == str(sesion_criptografica))
                central = sock
                clave_sesion = clave
                sesion_criptografica = sesion
                if not misma_clave:
                    generacion_clave += 1
                    clave_desde = time.time()
            if misma_clave:
                print(f"\n[CENTRAL] Conexión con la Central recuperada. Sesión {sesion},"
                      f" misma clave (huella {huella(clave)})")
                renovar_clave = False
                estado_notificado = None    # se vuelve a comunicar el estado actual
                caida_avisada = False
                cambio_estado.set()
                continue
            _cerrar_engine_activo()     # el engine se reconecta y recibe la clave nueva
            print(f"\n[CENTRAL] Autenticada{' con clave NUEVA' if renovar_clave else ''}."
                  f" Sesión {sesion}, clave recibida (huella {huella(clave)})")
            renovar_clave = False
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


def reautenticar():
    # Opción 3: pide una clave nueva a la central (por ejemplo, tras una revocación).
    # Se cierra la sesión actual y el hilo de la central se autentica con RENOVAR.
    global auth_rechazada, renovar_clave
    if credencial is None:
        print("[CENTRAL] No hay credenciales: primero hay que darse de alta (opción 1)")
        return
    auth_rechazada = False
    renovar_clave = True
    with lock_central:
        anterior = _invalidar_sesion()
    if anterior is not None:
        despedirse(anterior)
    _cerrar_engine_activo()
    print("[CENTRAL] Autenticando de nuevo...")
    cambio_estado.set()


def cambiar_estado(id_ws, nuevo_estado):
    # Solo se avisa a la central cuando el estado cambia de verdad (transición).
    # El aviso lo envía el hilo de la central, para no frenar el bucle de HEALTH.
    global estado_ws
    if nuevo_estado != estado_ws:
        estado_ws = nuevo_estado
        print(f"\n[ESTADO] {id_ws} pasa a {nuevo_estado}")
        cambio_estado.set()


########## CONEXIÓN CON EL ENGINE ##########

def sesion_actual():
    with lock_central:
        return clave_sesion, sesion_criptografica, generacion_clave, central is not None


def vigilar_engine(conn_engine, id_ws):
    # Atiende al engine conectado: le pasa la identidad y la clave y vigila su
    # salud (KO o silencio = fuga). Termina si cambia la sesión con la central.
    global conn_engine_activa
    conn_engine.settimeout(TIMEOUT_ENGINE)
    try:
        conn_engine = wm_security.tls_server_context(
            "WM_WS_TLS_CERTFILE", "WM_WS_TLS_KEYFILE", client_ca_env="WM_WS_TLS_CLIENT_CA",
        ).wrap_socket(conn_engine, server_side=True)
    except (OSError, RuntimeError) as error:
        conn_engine.close()
        print(f"\n[ENGINE] TLS local rechazado ({type(error).__name__})")
        return False
    with lock_engine:
        conn_engine_activa = conn_engine

    clave, sesion, generacion, _ = sesion_actual()
    conectado = False
    try:
        if clave is None:
            # Sin clave el engine no puede trabajar: se le dice por qué y se le cierra
            # (reintenta cada 3 s y recibirá la clave en cuanto la haya)
            if aceptar_saludo(conn_engine):
                send(conn_engine, SIN_CLAVE)
        elif aceptar_saludo(conn_engine):
            # Cada conexión del engine tiene su propia sub-sesión dentro de la de la central
            n = wm_security.next_sequence(wm_security.station_state_db_path(id_ws),
                                          id_ws, sesion, "tcp:engine-session", "monitor")
            sesion_engine = f"{sesion}.{n}"
            clave_b64 = base64.urlsafe_b64encode(clave).decode("ascii")
            # Va por TLS local mutuo; los mensajes siguientes van además en sobres AES-GCM
            send(conn_engine, f"ID#{id_ws}#{clave_b64}#{sesion}#{sesion_engine}")
            _activar_socket_cifrado(conn_engine, clave, id_ws, sesion_engine, "tcp:monitor-engine",
                                    "monitor->engine", "engine->monitor")
            conectado = True
        else:
            print("\n[ENGINE] La conexión no empezó con ENQ, se descarta")
    except OSError:
        conectado = False

    entregada = conectado
    central_avisada = None
    while conectado:
        clave_ahora, _, generacion_ahora, central_ok = sesion_actual()
        if generacion_ahora != generacion or clave_ahora is None:
            break       # sesión nueva o revocada: el engine se reconecta
        try:
            estado_central = OK if central_ok else KO
            if estado_central != central_avisada:
                send(conn_engine, f"{CENTRAL}#{estado_central}")
                central_avisada = estado_central
            send(conn_engine, HEALTH)
            respuesta = receive(conn_engine)
        except OSError:  # incluye socket.timeout y conexión reseteada
            respuesta = None

        if respuesta == OK:
            cambiar_estado(id_ws, AVAILABLE)
            time.sleep(INTERVALO_HEALTH)
        elif respuesta is None:
            if sesion_actual()[2] == generacion:    # no lo ha cortado un cambio de sesión
                print("\n[ENGINE] El engine no responde o se ha desconectado")
                cambiar_estado(id_ws, LEAK)
            conectado = False
        else:
            print(f"\n[ENGINE] Respuesta de avería recibida: {respuesta}")
            cambiar_estado(id_ws, LEAK)
            time.sleep(INTERVALO_HEALTH)

    _desactivar_socket_cifrado(conn_engine)
    despedirse(conn_engine)
    with lock_engine:
        if conn_engine_activa is conn_engine:
            conn_engine_activa = None
    return entregada


def servidor_engine(server, puerto_engine, id_ws):
    # Servidor de sockets que el monitor ofrece a WM_WS_E (un engine a la vez).
    # Si el engine no llega en TIMEOUT_ENGINE segundos también se considera avería.
    server.settimeout(TIMEOUT_ENGINE)
    print(f"[ENGINE] Esperando conexión del engine en el puerto {puerto_engine}")
    sin_clave_avisado = False

    while not saliendo.is_set():
        try:
            conn_engine, addr_engine = server.accept()
        except socket.timeout:
            # Con clave y sin engine (pasado el margen para que se reconecte) = avería
            if (estado_ws != LEAK and clave_sesion is not None
                    and time.time() - clave_desde > 2 * TIMEOUT_ENGINE):
                print(f"\n[ENGINE] Ningún engine conectado en {TIMEOUT_ENGINE}s")
                cambiar_estado(id_ws, LEAK)
            continue
        except OSError:     # main ha cerrado el socket al salir (opción 0)
            return

        if clave_sesion is None:
            # El engine reintenta cada 3 s: se avisa una sola vez
            if not sin_clave_avisado:
                print("\n[ENGINE] Engine en espera: no hay clave de la Central que entregarle")
                sin_clave_avisado = True
            vigilar_engine(conn_engine, id_ws)
            continue

        sin_clave_avisado = False
        print(f"\n[ENGINE] Engine conectado desde {addr_engine}")
        if vigilar_engine(conn_engine, id_ws):
            print(f"[ENGINE] Esperando reconexión del engine en el puerto {puerto_engine}")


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
    clave, sesion, _, conectada = sesion_actual()
    print(f"  WS:          {id_ws} ({ubicacion})")
    print(f"  Registry:    {url_registry} -> {'dada de alta' if credencial else 'SIN ALTA'}")
    print(f"  Central:     {addr[0]}:{addr[1]} -> {'conectada' if conectada else 'SIN CONEXIÓN'}")
    if clave:
        print(f"  Clave:       vigente (sesión {sesion}, huella {huella(clave)})")
    else:
        print(f"  Clave:       ninguna{' (autenticación rechazada, usa la opción 3)' if auth_rechazada else ''}")
    print(f"  Estado WS:   {estado_ws}")


def main():
    global url_registry
    if len(sys.argv) != 7 or not sys.argv[1].isdigit() or not sys.argv[3].isdigit():
        print("Uso: python WM_WS_M.py <puerto_engine> <ip_central> <puerto_central> <url_registry> <id_ws> <ubicacion>")
        print('Ejemplo: python WM_WS_M.py 8000 127.0.0.1 5050 https://127.0.0.1:8443 WS_01 "Bosque_Dioses"')
        return

    puerto_engine = int(sys.argv[1])
    addr = (sys.argv[2], int(sys.argv[3]))
    url_registry = sys.argv[4].rstrip("/")
    id_ws = sys.argv[5]
    ubicacion = sys.argv[6]

    if not credencial_valida(id_ws) or not credencial_valida(ubicacion):
        print("El ID y la ubicación no pueden estar vacíos ni contener '#' (es el separador del protocolo)")
        return
    if not comprobar_url_registry(url_registry):
        print("La URL del Registry debe ser https:// (http:// solo se admite con localhost)")
        return

    # Sin certificados no se puede hablar con nadie de forma segura: se avisa ya
    try:
        wm_security.tls_client_context("WM_CENTRAL_TLS_CA")
        wm_security.tls_server_context("WM_WS_TLS_CERTFILE", "WM_WS_TLS_KEYFILE",
                                       client_ca_env="WM_WS_TLS_CLIENT_CA")
    except (OSError, RuntimeError) as error:
        print(f"[TLS] Configuración de certificados incompleta: {error}")
        return

    # Se abre antes el puerto del engine: si está ocupado no tiene sentido seguir
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        server.bind(("0.0.0.0", puerto_engine))
    except OSError as e:
        print(f"No se puede abrir el puerto {puerto_engine} para el engine: {e}")
        return
    server.listen(1)

    # Si ya se dio de alta otra vez, se reutiliza su credencial y el hilo de la
    # central se autentica solo. Si no, se espera a la opción 1.
    origen = cargar_credenciales(id_ws)
    if origen:
        print(f"[REGISTRY] Credencial de {id_ws} cargada de {origen}")
    else:
        print(f"[REGISTRY] {id_ws} no tiene credenciales: date de alta con la opción 1")

    # Hilos del engine y de la central. daemon=True para que mueran al salir.
    threading.Thread(target=servidor_engine, args=(server, puerto_engine, id_ws), daemon=True).start()
    threading.Thread(target=mantener_central, args=(addr, id_ws, ubicacion), daemon=True).start()
    cambio_estado.set()     # primer intento de autenticación sin esperar al latido

    print(MENU.format(id=id_ws))
    while not saliendo.is_set():
        try:
            opcion = input("> ").strip()
        except (EOFError, KeyboardInterrupt):
            opcion = "0"

        if opcion == "1":
            alta_registry(id_ws, ubicacion)
        elif opcion == "2":
            baja_registry(id_ws)
        elif opcion == "3":
            reautenticar()
        elif opcion == "4":
            ver_estado(id_ws, ubicacion, addr)
        elif opcion == "5":
            try:
                msg = input("  Comando: ").strip()
            except (EOFError, KeyboardInterrupt):
                msg = ""
            if msg:
                respuesta = hablar_central(msg)
                print(f"[RESPUESTA CENTRAL]: {respuesta}" if respuesta else "[CENTRAL] Sin conexión con la central")
        elif opcion.upper() == "M":
            print(MENU.format(id=id_ws))
        elif opcion.upper() in ("0", FIN):
            saliendo.set()
            cambio_estado.set()     # despierta al hilo de la central para que termine
            cerrar_central()
            print("[DESCONEXIÓN] Cerrando conexión.")
        elif opcion:
            print("Opción no válida (M para ver el menú)")

    server.close()


if __name__ == "__main__":
    print("****** WELCOME TO OUR BRILLIANT SD UA CURSO 2026/2027 SOCKET CLIENT ****")
    main()
