import socket
import ssl
import threading
import sys
import os
import ipaddress
import base64
import json
import sqlite3
import hashlib
import hmac
import secrets
import queue
import time
import logging
import uuid
from datetime import datetime, timezone
from collections import deque
from contextlib import closing, contextmanager
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from kafka import KafkaProducer, KafkaConsumer, TopicPartition   # pip install kafka-python
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

# El panel de escritorio (Tkinter) solo se abre si hay pantalla. En Railway/Docker
# no la hay: allí se usa únicamente el panel web.
try:
    import tkinter as tk
    from tkinter import messagebox, ttk
    from PIL import Image, ImageTk   # Tkinter no abre JPG por sí solo (pip install pillow)
except ImportError:
    tk = None

FORMAT = 'utf-8'
FIN = "FIN"

# Carpeta del programa: la imagen del mapa está aquí aunque se lance desde otro sitio
CARPETA = os.path.dirname(os.path.abspath(__file__))
CARPETA_RAIZ = os.path.dirname(CARPETA)
if CARPETA_RAIZ not in sys.path:
    sys.path.insert(0, CARPETA_RAIZ)
import WM_Security as wm_security
import WM_FO_Gateway as fo_gateway

# Ruta de la BD. En Railway se apunta a un volumen (WM_DB=/data/database.db)
# para que no se borre en cada despliegue.
DB_PATH = os.environ.get(
    "WM_DB",
    os.path.abspath(os.path.join(CARPETA, os.pardir, "database.db")),
)

# Kafka (ver los formatos de cada mensaje en las funciones que los envían)
TOPIC_EVENTOS = "WM_eventos"        # Engine -> Central
TOPIC_ORDENES = "WM_ordenes"        # Central -> Engine
TOPIC_PETICIONES = "WM_peticiones"  # FO -> Central
TOPIC_RESPUESTAS = "WM_respuestas"  # Central -> FO
TOPICS = (TOPIC_EVENTOS, TOPIC_ORDENES, TOPIC_PETICIONES, TOPIC_RESPUESTAS)
REINTENTO_KAFKA = 3     # segundos entre intentos de conexión con el broker
# Si la central se reinicia, el broker tarda como mucho esto en dar por muerta la
# sesión anterior del grupo y repartirle las particiones a la nueva
SESION_KAFKA_MS = 6000
OPERARIO_LOCAL = "LOCAL"    # riego lanzado desde el menú del engine (no hay FO al que avisar)

# Si una WS pasa a fuga o se desconecta regando, se espera este tiempo al RIEGO_FIN
# del engine. Si no llega (el engine ha muerto) la central cierra el riego con lo
# último que sabe y avisa al operario. Si el RIEGO_FIN llega después, lo corrige.
ESPERA_RIEGO_FIN = 5
CIERRES_PROVISIONALES = ("AVERIA", "DESCONEXION")
# Si tras enviar un REGAR la estación no confirma el inicio (RIEGO_INICIO) ni lo rechaza
# en este tiempo, la orden se da por perdida: se libera la estación y se avisa al operario
ESPERA_INICIO_RIEGO = 20
logging.getLogger("kafka").setLevel(logging.CRITICAL)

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

TIMEOUT_MONITOR = 10    # segundos sin recibir nada de un monitor (envía PING cada 2 s) = desconectado

# Consumidor de eventos Kafka. Ante un error de SQLite no se confirma el offset: se reintenta
# unas veces seguidas y, si sigue fallando, se vuelve a leer el mismo evento con una pausa
# creciente (nunca se salta ni se confirma un evento sin procesar).
REINTENTOS_EVENTO = 3           # intentos seguidos antes de dejar el evento pendiente
ESPERA_REINTENTO_EVENTO = 0.5   # segundos entre intentos seguidos (se duplica cada vez)
ESPERA_EVENTO_PENDIENTE = 5     # segundos antes de volver a leer un evento pendiente
ESPERA_MAX_EVENTO_PENDIENTE = 30
parar_hilos = threading.Event() # solo para apagar los hilos de Kafka de forma ordenada

secure_sockets = {}
secure_sockets_lock = threading.Lock()
audit_lock = threading.Lock()

# Disponible, Regando, Fuga, Out of Service, Desconectada
ESTADOS_WS = ("AVAILABLE", "WATERING", "LEAK", "STOPPED", "OFFLINE")

# Texto y color con que se muestra cada estado en el panel
TEXTO_ESTADO = {
    "AVAILABLE": "Disponible",
    "WATERING": "Regando",
    "LEAK": "Fuga",
    "STOPPED": "Out of Service",
    "OFFLINE": "Desconectada"
}
COLOR_ESTADO = {
    "AVAILABLE": "#c8e6c9",     # verde
    "WATERING": "#43a047",      # verde intenso (parpadea alternando con WATERING_OFF)
    "WATERING_OFF": "#e8f5e9",  # verde muy claro
    "LEAK": "#e53935",          # rojo
    "STOPPED": "#ffcc80",       # naranja
    "OFFLINE": "#eceff1"        # gris
}

# Operario con el que la central lanza sus propios riegos (punto 11)
OPERARIO_CENTRAL = "CENTRAL"
TODAS = "TODAS"

# Operarios dados de alta al crear la BD (los FO arrancan con uno de estos ID)
OPERARIOS_INICIALES = [
    (OPERARIO_CENTRAL, "Central de control"),
    ("FO_01", "Operario 1"),
    ("FO_02", "Operario 2"),
    ("FO_03", "Operario 3")
]

# Estaciones dadas de alta al crear la BD. Solo se pueden autenticar las WS que
# estén dadas de alta; las demás se rechazan con "WS no registrada". Las nuevas
# se dan de alta desde el panel (Tkinter o web) con su ID y su ubicación.
ESTACIONES_INICIALES = [
    ("WS_01", "Bosque_Dioses"),
    ("WS_02", "Patio_Armas"),
    ("WS_03", "Cripta"),
    ("WS_04", "Establos"),
    ("WS_05", "Septo")
]

conexion = sqlite3.connect(DB_PATH)
cursor = conexion.cursor()

#Creación de todas las tablas
cursor.execute("""
    CREATE TABLE IF NOT EXISTS estaciones(
        ID TEXT PRIMARY KEY,
        Location TEXT NOT NULL,
        Sector TEXT,
        Status TEXT NOT NULL,
        Flow REAL,
        Accum INTEGER,
        Operator TEXT
    )
""")

try:
    cursor.execute("ALTER TABLE estaciones ADD COLUMN Sector TEXT")
except sqlite3.OperationalError:
    pass

# Columnas del Registry. Las crea también WM_Registry; así da igual quién arranque primero.
_columnas = {fila[1] for fila in cursor.execute("PRAGMA table_info(estaciones)")}
if "RegistryStatus" not in _columnas:
    cursor.execute("ALTER TABLE estaciones ADD COLUMN RegistryStatus TEXT NOT NULL DEFAULT 'NOT_REGISTERED'")
if "RegistryAt" not in _columnas:
    cursor.execute("ALTER TABLE estaciones ADD COLUMN RegistryAt TEXT")
if "CredentialHash" not in _columnas:
    cursor.execute("ALTER TABLE estaciones ADD COLUMN CredentialHash TEXT")
cursor.execute("""
    CREATE UNIQUE INDEX IF NOT EXISTS idx_estaciones_credential_hash
    ON estaciones (CredentialHash)
""")

cursor.execute("""
    CREATE TABLE IF NOT EXISTS operarios(
        ID TEXT PRIMARY KEY,
        Nombre TEXT NOT NULL
    )
""")

# Un registro por cada riego: sirve para el resumen final que se envía al operario
cursor.execute("""
    CREATE TABLE IF NOT EXISTS riegos(
        ID INTEGER PRIMARY KEY AUTOINCREMENT,
        Estacion TEXT NOT NULL,
        Operario TEXT NOT NULL,
        Inicio TEXT NOT NULL,
        Limite INTEGER NOT NULL,
        Fin TEXT,
        Volumen REAL,
        Duracion INTEGER,
        Motivo TEXT
    )
""")

# Auditoría de seguridad: quién (estación, IP:puerto), cuándo, qué y con qué resultado.
# Nunca se guardan credenciales ni hashes.
cursor.execute("""
    CREATE TABLE IF NOT EXISTS auditoria(
        ID INTEGER PRIMARY KEY AUTOINCREMENT,
        Fecha TEXT NOT NULL,
        Estacion TEXT,
        Origen TEXT,
        Accion TEXT NOT NULL,
        Resultado TEXT NOT NULL,
        Detalle TEXT
    )
""")

cursor.execute("""
    CREATE TABLE IF NOT EXISTS station_keys(
        StationID TEXT PRIMARY KEY,
        Nonce BLOB NOT NULL,
        Ciphertext BLOB NOT NULL,
        KeyFingerprint BLOB NOT NULL UNIQUE
    )
""")

# La generación cambia solo cuando se rota la clave. Así, una reconexión normal conserva
# la sesión criptográfica y los eventos Kafka pendientes siguen siendo verificables.
cursor.execute("""
    CREATE TABLE IF NOT EXISTS wm_station_crypto_sessions(
        StationID TEXT PRIMARY KEY,
        SessionID INTEGER NOT NULL
    )
""")
cursor.execute("""
    CREATE TABLE IF NOT EXISTS wm_crypto_sequences(
        StationID TEXT NOT NULL,
        SessionID TEXT NOT NULL,
        Channel TEXT NOT NULL,
        Direction TEXT NOT NULL,
        NextSequence INTEGER NOT NULL,
        PRIMARY KEY (StationID, SessionID, Channel, Direction)
    )
""")
cursor.execute("""
    CREATE TABLE IF NOT EXISTS wm_crypto_received(
        StationID TEXT NOT NULL,
        SessionID TEXT NOT NULL,
        Channel TEXT NOT NULL,
        Direction TEXT NOT NULL,
        MessageID TEXT NOT NULL,
        Sequence INTEGER NOT NULL,
        PRIMARY KEY (StationID, SessionID, Channel, Direction, MessageID),
        UNIQUE (StationID, SessionID, Channel, Direction, Sequence)
    )
""")

cursor.execute("""
    CREATE TABLE IF NOT EXISTS wm_fo_gateway_nonces(
        Nonce TEXT PRIMARY KEY,
        IssuedAt INTEGER NOT NULL
    )
""")
cursor.execute("""
    CREATE TABLE IF NOT EXISTS wm_weather_alerts(
        StationID TEXT PRIMARY KEY,
        AlertAt TEXT NOT NULL,
        Description TEXT NOT NULL,
        Severity TEXT NOT NULL,
        BlockApplied INTEGER NOT NULL DEFAULT 0
    )
""")
# Último clima que WM_W ha comunicado de cada WS (PUT /api/clima/<id>), para el Front
cursor.execute("""
    CREATE TABLE IF NOT EXISTS wm_weather(
        StationID TEXT PRIMARY KEY,
        Ciudad TEXT NOT NULL,
        Temp REAL NOT NULL,
        Descripcion TEXT NOT NULL,
        Alerta INTEGER NOT NULL,
        Motivo TEXT NOT NULL,
        Hora TEXT,
        RecibidoAt TEXT NOT NULL
    )
""")

cursor.executemany("INSERT OR IGNORE INTO operarios (ID, Nombre) VALUES (?, ?)", OPERARIOS_INICIALES)
cursor.executemany("INSERT OR IGNORE INTO estaciones (ID, Location, Status) VALUES (?, ?, 'OFFLINE')", ESTACIONES_INICIALES)

#Guardar
conexion.commit()

# Diccionario en memoria con todas las estaciones. Lo usan varios hilos a la vez
# (uno por cada monitor conectado y el del panel), así que se protege con un lock.
estaciones = {}
lock_estaciones = threading.Lock()
lock_eventos_criptograficos = threading.Lock()

# Mensajes para el registro de eventos del panel. Los hilos de los sockets no pueden
# tocar la ventana de Tkinter, así que dejan los mensajes en esta cola y el panel los recoge.
# Solo se llena si hay panel de escritorio (si no, crecería sin que nadie la vacíe).
cola_log = queue.Queue()
hay_gui = False

# Últimas líneas del registro para el panel web
historial_log = deque(maxlen=300)

# Productor de Kafka (None hasta que el broker responde)
productor = None

ZONAS_SECTORES = {
    "Invernadero": [
        (100, 50), (150, 50)
    ],
    "Cripta": [
        (250, 50), (300, 50), (300, 100), (350, 100)
    ],
    "Bosque_Dioses": [
        (100, 100), (150, 100), (100, 150), (150, 150), 
        (200, 150), (250, 150), (100, 200), (150, 200), (200, 200)
    ],
    "Patio_Este": [
        (300, 150), (350, 150), (400, 100), (400, 150)
    ],
    "Patio_Armas": [
        (250, 200), (300, 200), (250, 250), (300, 250)
    ],
    "Establos": [
        (150, 300), (200, 300), (250, 300), (300, 300), 
        (250, 350), (300, 350)
    ],
    "Septo": [
        (350, 250), (400, 250), (350, 300), (400, 300), (350, 350)
    ]
}

def log(mensaje):
    print(mensaje)
    linea = f"{time.strftime('%H:%M:%S')}  {mensaje}"
    historial_log.append(linea)
    if hay_gui:
        cola_log.put(linea)

def ahora():
    return time.strftime("%Y-%m-%d %H:%M:%S")

def _limpiar(valor, maximo=64):
    # Lo que llega de la red se limpia antes de guardarlo o mostrarlo (sin saltos de línea, longitud acotada)
    if valor is None:
        return None
    return "".join(c if c.isprintable() else "?" for c in str(valor))[:maximo]

def _origen(addr):
    if isinstance(addr, tuple) and len(addr) >= 2:
        return f"{addr[0]}:{addr[1]}"
    return _limpiar(addr)

AUDIT_DETAIL_KEYS = frozenset({
    "station_id", "operator_id", "previous_state", "new_state", "state",
    "limit_seconds", "volume_l", "duration_seconds", "reason",
    "irrigation_id", "source_ip_status", "source_ip_source", "transport",
    "topic", "partition", "offset", "error_type", "result_code",
    "reconnected", "key_restored", "location", "station_ip", "database_persisted",
    "order_delivered", "request_kind", "temperature_c",
})
AUDIT_SAFE_REASONS = frozenset({
    "TIEMPO", "MANUAL", "FUGA", "APAGADO", "BLOQUEO", "SIN_MONITOR",
    "CAIDA_ENGINE", "AVERIA", "DESCONEXION", "REVOCACION", "OTHER",
})
_AUDIT_UNSET = object()


def _ip_origen(addr):
    if not isinstance(addr, tuple) or not addr:
        return None
    raw_ip = addr[0]
    if not isinstance(raw_ip, str):
        return None
    try:
        return str(ipaddress.ip_address(raw_ip.split("%", 1)[0]))
    except ValueError:
        return None


def _detalles_auditoria(details):
    if not isinstance(details, dict):
        return {}
    safe = {}
    for key, value in details.items():
        if key not in AUDIT_DETAIL_KEYS:
            continue
        if value is None or isinstance(value, (bool, int, float)):
            safe[key] = value
        elif isinstance(value, str):
            if key == "reason":
                normalized = value.strip().upper()
                safe[key] = normalized if normalized in AUDIT_SAFE_REASONS else "OTHER"
            else:
                safe[key] = _limpiar(value, 160)
    return safe


def auditar(accion, resultado, id_estacion=None, addr=None, detalle="",
            *, actor_type=None, source_ip=_AUDIT_UNSET,
            source_ip_status=None, source_ip_source=None, details=None):
    actor_id = _limpiar(id_estacion)
    if actor_type is None:
        if actor_id and actor_id.startswith("WS_"):
            actor_type = "WS"
        elif actor_id and actor_id.startswith("FO_"):
            actor_type = "FO"
        elif actor_id == OPERARIO_CENTRAL:
            actor_type = "CENTRAL"
        else:
            actor_type = "UNKNOWN"

    if source_ip is _AUDIT_UNSET:
        source_ip = _ip_origen(addr)
        source_ip_source = source_ip_source or ("tcp_peer" if source_ip else "unavailable")
    elif source_ip is not None:
        try:
            source_ip = str(ipaddress.ip_address(str(source_ip)))
        except ValueError:
            source_ip = None

    if source_ip_status is None:
        source_ip_status = "available" if source_ip else "unavailable"
    if source_ip_source is None:
        source_ip_source = "provided" if source_ip else "not_exposed_by_transport"

    timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    event_type = _limpiar(accion, 64)
    action = _limpiar(resultado, 64)
    description = _limpiar(detalle, 240) or ""
    event = {
        "timestamp": timestamp,
        "actor": {"type": _limpiar(actor_type, 24), "id": actor_id},
        "source_ip": source_ip,
        "source_ip_status": _limpiar(source_ip_status, 80),
        "source_ip_source": _limpiar(source_ip_source, 100),
        "event_type": event_type,
        "action": action,
        "description": description,
        "details": _detalles_auditoria(details),
    }
    payload = json.dumps(event, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
    legacy_origin = _origen(addr) if addr is not None else source_ip
    try:
        with audit_lock:
            con = sqlite3.connect(DB_PATH, timeout=5)
            try:
                con.execute("PRAGMA busy_timeout = 5000")
                with con:
                    con.execute(
                        """INSERT INTO auditoria
                           (Fecha, Estacion, Origen, Accion, Resultado, Detalle)
                           VALUES (?, ?, ?, ?, ?, ?)""",
                        (timestamp, actor_id, legacy_origin, event_type, action, payload))
            finally:
                con.close()
    except sqlite3.Error as e:
        log(f"[AUDIT] ERROR: no se pudo persistir {event_type} ({type(e).__name__})")
        return False
    log(f"[AUDIT] {payload}")
    return True


def _addr_estacion(id_estacion):
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        return estacion.get("addr") if estacion is not None else None


# Última actividad de cada operario (FO). Los FO hablan por Kafka y no tienen una
# conexión que vigilar: se consideran activos si han hecho algo en los últimos minutos.
actividad_operarios = {}
lock_operarios = threading.Lock()
OPERARIO_ACTIVO_SEGUNDOS = 300


def _auditar_accion_fo(
    id_operario, accion, descripcion, details=None, record=None, attestation=None,
):
    with lock_operarios:
        actividad_operarios[_limpiar(id_operario)] = {
            "instante": time.time(),
            "fecha": ahora(),
            "accion": _limpiar(descripcion, 120),
        }
    parametros = dict(details or {})
    if record is not None:
        parametros.update({
            "topic": getattr(record, "topic", None),
            "partition": getattr(record, "partition", None),
            "offset": getattr(record, "offset", None),
        })
    source_ip = None
    source_ip_status = "unavailable"
    source_ip_source = "Kafka ConsumerRecord does not expose producer IP"
    if attestation is not None and attestation.get("source_ip_status") == "verified":
        source_ip = attestation["source_ip"]
        source_ip_status = "available"
        source_ip_source = "gateway_" + attestation["source_ip_source"]
    elif attestation is not None:
        source_ip_source = "gateway_source_ip_unverified"
    return auditar(
        "FO_ACTION", accion, id_operario, detalle=descripcion,
        actor_type="FO", source_ip=source_ip,
        source_ip_status=source_ip_status,
        source_ip_source=source_ip_source,
        details=parametros,
    )


def _validar_atestacion_gateway(record, now=None):
    if getattr(record, "topic", None) != TOPIC_PETICIONES:
        raise fo_gateway.GatewayAttestationError("UNEXPECTED_TOPIC")
    headers = [
        value for name, value in (getattr(record, "headers", None) or [])
        if name == fo_gateway.ATTESTATION_HEADER
    ]
    if len(headers) != 1:
        raise fo_gateway.GatewayAttestationError("MISSING_OR_DUPLICATE_ATTESTATION")
    key = getattr(record, "key", None)
    value = getattr(record, "value", None)
    if not isinstance(key, bytes) or not isinstance(value, bytes):
        raise fo_gateway.GatewayAttestationError("INVALID_RECORD_BYTES")
    metadata = fo_gateway.verify_attestation(
        headers[0], fo_gateway.load_hmac_key(),
        getattr(record, "topic", None), key, value, now=now,
    )
    try:
        with transaccion() as c:
            c.execute(
                "DELETE FROM wm_fo_gateway_nonces WHERE IssuedAt < ?",
                ((int(time.time()) if now is None else int(now))
                 - 2 * fo_gateway.MAX_ATTESTATION_AGE_SECONDS,),
            )
            c.execute(
                "INSERT INTO wm_fo_gateway_nonces (Nonce, IssuedAt) VALUES (?, ?)",
                (metadata["nonce"], metadata["timestamp"]),
            )
    except sqlite3.IntegrityError:
        raise fo_gateway.GatewayAttestationError("NONCE_REUSED") from None
    return metadata


def _auditar_evento_ws(id_estacion, event_type, action, description,
                       *, addr=_AUDIT_UNSET, details=None, transport="TCP"):
    if addr is _AUDIT_UNSET:
        addr = _addr_estacion(id_estacion)
    source_ip = _ip_origen(addr)
    source_ip_source = (
        "authenticated_monitor_tcp_peer; Kafka producer IP unavailable"
        if transport == "Kafka" and source_ip
        else "accepted_tcp_peer" if source_ip
        else "Kafka record does not expose producer IP" if transport == "Kafka"
        else "no authenticated TCP peer"
    )
    parametros = dict(details or {})
    parametros["transport"] = transport
    return auditar(
        event_type, action, id_estacion, addr if source_ip else None, description,
        actor_type="WS", source_ip=source_ip,
        source_ip_status="available" if source_ip else "unavailable",
        source_ip_source=source_ip_source,
        details=parametros,
    )


def _parsear_sector(sector_raw):
    if not sector_raw:
        return None
    try:
        partes = sector_raw.split(",")
        return (int(partes[0]), int(partes[1]))
    except (IndexError, ValueError):
        return None

def obtener_sectores_ocupados():
    ocupados = set()
    for e in estaciones.values():
        if e.get("sector") is not None and e.get("estado") != "OFFLINE":
            ocupados.add(e["sector"])
    return ocupados

def asignar_sector(id_estacion, ubicacion, sector_idx=None):
    if ubicacion not in ZONAS_SECTORES:
        return None
    lista = ZONAS_SECTORES[ubicacion]
    ocupados = obtener_sectores_ocupados()
    if id_estacion in estaciones and estaciones[id_estacion].get("sector") in lista:
        ocupados.discard(estaciones[id_estacion]["sector"])
    if sector_idx is not None and isinstance(sector_idx, int) and 0 <= sector_idx < len(lista):
        cand = lista[sector_idx]
        if cand not in ocupados:
            return cand
        return None
    for cand in lista:
        if cand not in ocupados:
            return cand
    return None

def cargar_estaciones_bd():
    # Al arrancar no sabemos el estado real de ninguna estación hasta que se
    # conecte, salvo una revocación pendiente: STOPPED y sin clave es su marca durable.
    conexion = sqlite3.connect(DB_PATH)
    cursor = conexion.cursor()

    cursor.execute("""
        UPDATE estaciones
        SET Status = CASE
                WHEN Status = 'STOPPED' AND NOT EXISTS (
                    SELECT 1 FROM station_keys WHERE StationID = estaciones.ID
                ) THEN 'STOPPED'
                ELSE 'OFFLINE'
            END,
            Flow = NULL, Accum = NULL, Operator = NULL
    """)
    # Los riegos que quedaron abiertos NO se cierran aquí: su RIEGO_FIN sigue en
    # Kafka esperando a la central (grupo WM_Central) y los cerrará con los datos reales
    conexion.commit()

    cursor.execute("""
        SELECT e.ID, e.Location, e.Sector, e.Status,
               NOT EXISTS (
                   SELECT 1 FROM station_keys k WHERE k.StationID = e.ID
               ),
               (SELECT SessionID FROM wm_station_crypto_sessions s
                WHERE s.StationID = e.ID)
        FROM estaciones e
    """)
    for id_estacion, ubicacion, sector_raw, estado, sin_clave, session_id in cursor.fetchall():
        sector = None
        if sector_raw:
            try:
                p = sector_raw.split(',')
                sector = (int(p[0]), int(p[1]))
            except Exception:
                sector = None
        estaciones[id_estacion] = {
            "id": id_estacion,
            "ubicacion": ubicacion,
            "sector": sector,
            "estado": estado,
            "bloqueada": False,
            "clave_revocada": estado == "STOPPED" and bool(sin_clave),
            "crypto_session_id": session_id,
            "addr": None,
            "conn": None
        }

    conexion.close()

def guardar_estacion_bd(estaciones, id):
    conexion = sqlite3.connect(DB_PATH)
    cursor = conexion.cursor()

    estacion = estaciones[id]

    id_estacion = estacion["id"]
    ubicacion = estacion["ubicacion"]
    sector = estacion.get("sector")
    sector_str = f"{sector[0]},{sector[1]}" if sector else None
    estado = estacion["estado"]

    cursor.execute("SELECT * FROM estaciones WHERE ID = ?", (id_estacion,))

    if cursor.fetchone() is not None:
        cursor.execute("""
            UPDATE estaciones
            SET Status = ?, Location = ?, Sector = ?
            WHERE ID = ?
        """, (estado, ubicacion, sector_str, id_estacion))
    else:
        cursor.execute("""
            INSERT INTO estaciones (ID, Location, Sector, Status)
            VALUES (?,?,?,?)
            """, (id_estacion, ubicacion, sector_str, estado)
        )
    conexion.commit()
    conexion.close()

def mostrar_bd():
    conexion = sqlite3.connect(DB_PATH)
    cursor = conexion.cursor()

    cursor.execute("""
        SELECT ID, Location, Sector, Status, Flow, Accum, Operator
        FROM estaciones
    """)

    estaciones_bd = cursor.fetchall()

    for estacion in estaciones_bd:
        print(estacion)

    conexion.close()

def modificar_estado(id, estado):
    conexion = sqlite3.connect(DB_PATH)
    cursor = conexion.cursor()

    cursor.execute("""
        UPDATE estaciones
        SET Status = ?
        WHERE ID = ?
    """, (estado, id))

    conexion.commit()
    conexion.close()

########## OPERARIOS Y RIEGOS (BD) ##########

def operario_existe(id_operario):
    conexion = sqlite3.connect(DB_PATH)
    cursor = conexion.cursor()
    cursor.execute("SELECT ID FROM operarios WHERE ID = ?", (id_operario,))
    existe = cursor.fetchone() is not None
    conexion.close()
    return existe

@contextmanager
def transaccion():
    # Transacción de escritura en su propia conexión: o se guarda todo o no se guarda nada.
    # Así un evento que falla a medias se puede reintentar sin duplicar nada.
    conexion = sqlite3.connect(DB_PATH)
    try:
        conexion.execute("BEGIN IMMEDIATE")
        yield conexion
        conexion.commit()
    except BaseException:
        conexion.rollback()
        raise
    finally:
        conexion.close()


def _alerta_climatica_activa(conexion, id_estacion):
    return conexion.execute(
        "SELECT 1 FROM wm_weather_alerts WHERE StationID = ?",
        (id_estacion,),
    ).fetchone() is not None


def _aplicar_bloqueo_alerta_climatica(id_estacion):
    aplicar_bloqueo = False
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        if estacion is None:
            return False
        with transaccion() as c:
            if (
                _alerta_climatica_activa(c, id_estacion)
                and estacion["estado"] == "AVAILABLE"
                and not estacion["bloqueada"]
                and not estacion.get("riego_pendiente", False)
                and c.execute(
                    "SELECT 1 FROM riegos WHERE Estacion = ? AND Fin IS NULL",
                    (id_estacion,),
                ).fetchone() is None
            ):
                c.execute(
                    "UPDATE estaciones SET Status = 'STOPPED' WHERE ID = ?",
                    (id_estacion,),
                )
                c.execute(
                    "UPDATE wm_weather_alerts SET BlockApplied = 1 WHERE StationID = ?",
                    (id_estacion,),
                )
                estacion["estado"] = "STOPPED"
                aplicar_bloqueo = True
    if aplicar_bloqueo:
        return enviar_orden(id_estacion, f"BLOQUEAR#{id_estacion}")
    return False


def _cancelar_alerta_climatica(id_estacion):
    alerta_encontrada = False
    reactivar = False
    orden_entregada = None
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        with transaccion() as c:
            alerta = c.execute(
                "SELECT BlockApplied FROM wm_weather_alerts WHERE StationID = ?",
                (id_estacion,),
            ).fetchone()
            if alerta is not None:
                alerta_encontrada = True
                c.execute("DELETE FROM wm_weather_alerts WHERE StationID = ?", (id_estacion,))
                if (
                    alerta[0]
                    and estacion is not None
                    and not estacion["bloqueada"]
                    and estacion["estado"] == "STOPPED"
                    and not estacion.get("riego_pendiente", False)
                    and c.execute(
                        "SELECT 1 FROM riegos WHERE Estacion = ? AND Fin IS NULL",
                        (id_estacion,),
                    ).fetchone() is None
                    and estacion_registrada_en(c, id_estacion)
                ):
                    c.execute(
                        "UPDATE estaciones SET Status = 'AVAILABLE' WHERE ID = ?",
                        (id_estacion,),
                    )
                    estacion["estado"] = "AVAILABLE"
                    reactivar = True
    if reactivar:
        orden_entregada = enviar_orden(id_estacion, f"ACTIVAR#{id_estacion}")
    return alerta_encontrada, reactivar, orden_entregada


def activar_alerta_climatica(id_estacion, descripcion, severidad):
    # Activa (o actualiza) la alerta climática de una WS. Si la WS está disponible y no
    # riega, se para ya (BLOQUEAR); si está regando, el riego acaba con normalidad y el
    # bloqueo se aplica al terminar (riego_finalizado / cambiar_estado_monitor).
    # Devuelve (alerta_nueva, bloqueo_aplicado, orden_entregada). LookupError si la WS no existe.
    orden_entregada = None
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        with transaccion() as c:
            if c.execute("SELECT 1 FROM estaciones WHERE ID = ?", (id_estacion,)).fetchone() is None:
                raise LookupError(id_estacion)
            nueva = not _alerta_climatica_activa(c, id_estacion)
            # AlertAt se conserva: es cuándo empezó la alerta, no el último aviso
            c.execute("""
                INSERT INTO wm_weather_alerts (StationID, AlertAt, Description, Severity)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(StationID) DO UPDATE SET
                    Description = excluded.Description,
                    Severity = excluded.Severity
            """, (id_estacion, ahora(), descripcion, severidad))
            bloqueo_pendiente = (
                estacion is not None
                and estacion["estado"] == "AVAILABLE"
                and not estacion["bloqueada"]
                and not estacion.get("riego_pendiente", False)
                and c.execute(
                    "SELECT 1 FROM riegos WHERE Estacion = ? AND Fin IS NULL",
                    (id_estacion,),
                ).fetchone() is None
            )
            if bloqueo_pendiente:
                c.execute("UPDATE estaciones SET Status = 'STOPPED' WHERE ID = ?", (id_estacion,))
                c.execute(
                    "UPDATE wm_weather_alerts SET BlockApplied = 1 WHERE StationID = ?",
                    (id_estacion,),
                )
                estacion["estado"] = "STOPPED"
            bloqueo_aplicado = bool(c.execute(
                "SELECT BlockApplied FROM wm_weather_alerts WHERE StationID = ?",
                (id_estacion,),
            ).fetchone()[0])
    if bloqueo_pendiente:
        orden_entregada = enviar_orden(id_estacion, f"BLOQUEAR#{id_estacion}")
    return nueva, bloqueo_aplicado, orden_entregada


def _texto_clima(datos):
    return f"{datos['ciudad']}, {datos['temp']:.1f} ºC, {datos['descripcion']}"


def validar_clima(datos):
    # Cuerpo de PUT /api/clima/<id> (contrato del README):
    #   {"ciudad", "temp", "descripcion", "alerta", "motivo", "hora"}
    textos = {"ciudad": 100, "descripcion": 200, "motivo": 100}
    for campo, maximo in textos.items():
        valor = datos.get(campo)
        if not isinstance(valor, str) or len(valor) > maximo or (campo == "ciudad" and not valor.strip()):
            raise ValueError(f"'{campo}' debe ser un texto de como mucho {maximo} caracteres")
    temp = datos.get("temp")
    if isinstance(temp, bool) or not isinstance(temp, (int, float)) or not -100 <= temp <= 100:
        raise ValueError("'temp' debe ser un número (ºC)")
    if not isinstance(datos.get("alerta"), bool):
        raise ValueError("'alerta' debe ser true o false")
    hora = datos.get("hora")
    if hora is not None and (not isinstance(hora, str) or len(hora) > 40):
        raise ValueError("'hora' no válida")
    return {
        "ciudad": _limpiar(datos["ciudad"].strip(), 100),
        "temp": float(temp),
        "descripcion": _limpiar(datos["descripcion"].strip(), 200),
        "alerta": datos["alerta"],
        "motivo": _limpiar(datos["motivo"].strip(), 100),
        "hora": _limpiar(hora, 40),
    }


def recibir_clima(id_estacion, datos, addr):
    # WM_W manda el clima de cada WS cada 4 s. Se guarda siempre (para el Front) y
    # solo se actúa en los cambios: alerta=true activa la alerta, alerta=false la cancela.
    # Devuelve el JSON de respuesta. LookupError si la WS no existe.
    with transaccion() as c:
        if c.execute("SELECT 1 FROM estaciones WHERE ID = ?", (id_estacion,)).fetchone() is None:
            raise LookupError(id_estacion)
        c.execute("""
            INSERT INTO wm_weather (StationID, Ciudad, Temp, Descripcion, Alerta, Motivo, Hora, RecibidoAt)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(StationID) DO UPDATE SET
                Ciudad = excluded.Ciudad, Temp = excluded.Temp,
                Descripcion = excluded.Descripcion, Alerta = excluded.Alerta,
                Motivo = excluded.Motivo, Hora = excluded.Hora, RecibidoAt = excluded.RecibidoAt
        """, (id_estacion, datos["ciudad"], datos["temp"], datos["descripcion"],
              int(datos["alerta"]), datos["motivo"], datos["hora"], ahora()))
        alerta_previa = _alerta_climatica_activa(c, id_estacion)

    detalles = {"station_id": id_estacion, "location": datos["ciudad"], "temperature_c": datos["temp"]}
    if datos["alerta"]:
        descripcion = f"Alerta de WM_W: {datos['motivo'] or 'clima adverso'} ({_texto_clima(datos)})"
        nueva, bloqueo_aplicado, orden_entregada = activar_alerta_climatica(id_estacion, descripcion, "WARNING")
        if nueva:
            log(f"[CLIMA] ALERTA en '{id_estacion}': {datos['motivo']} ({_texto_clima(datos)})."
                + (" Estación parada" if bloqueo_aplicado else " Se parará al terminar el riego en curso"))
            auditar("WEATHER_ALERT", "ACTIVATED", id_estacion, addr, descripcion,
                    actor_type="WM_W", details=detalles)
        return {"ok": True, "estacion": id_estacion, "alerta_climatica": "activa",
                "bloqueo_aplicado": bloqueo_aplicado, "orden_entregada": orden_entregada}

    reactivada = orden_entregada = None
    if alerta_previa:
        _, reactivada, orden_entregada = _cancelar_alerta_climatica(id_estacion)
        log(f"[CLIMA] FIN DE ALERTA en '{id_estacion}' ({_texto_clima(datos)})."
            + (" Estación restaurada" if reactivada else ""))
        auditar("WEATHER_ALERT", "CANCELLED", id_estacion, addr,
                f"Fin de alerta de WM_W ({_texto_clima(datos)})", actor_type="WM_W", details=detalles)
    return {"ok": True, "estacion": id_estacion, "alerta_climatica": "inactiva",
            "estacion_reactivada": reactivada, "orden_entregada": orden_entregada}


def dejar_de_vigilar_clima(id_estacion, addr):
    # DELETE /api/clima/<id>: WM_W ya no vigila la WS. Se borra su clima y se cancela su alerta.
    with transaccion() as c:
        if c.execute("SELECT 1 FROM estaciones WHERE ID = ?", (id_estacion,)).fetchone() is None:
            raise LookupError(id_estacion)
        c.execute("DELETE FROM wm_weather WHERE StationID = ?", (id_estacion,))
    encontrada, reactivada, orden_entregada = _cancelar_alerta_climatica(id_estacion)
    if encontrada:
        log(f"[CLIMA] WM_W deja de vigilar '{id_estacion}': alerta cancelada")
        auditar("WEATHER_ALERT", "CANCELLED", id_estacion, addr,
                "WM_W deja de vigilar la estación", actor_type="WM_W",
                details={"station_id": id_estacion})
    return {"ok": True, "estacion": id_estacion,
            "alerta_climatica": "cancelada" if encontrada else "inexistente",
            "estacion_reactivada": reactivada, "orden_entregada": orden_entregada}


def climas_actuales():
    with closing(sqlite3.connect(DB_PATH)) as c:
        filas = c.execute("""
            SELECT w.StationID, w.Ciudad, w.Temp, w.Descripcion, w.Alerta, w.Motivo, w.Hora,
                   w.RecibidoAt, a.AlertAt
            FROM wm_weather w LEFT JOIN wm_weather_alerts a ON a.StationID = w.StationID
            ORDER BY w.StationID
        """).fetchall()
    return [{"estacion": f[0], "ciudad": f[1], "temp": f[2], "descripcion": f[3],
             "alerta": bool(f[4]), "motivo": f[5], "hora": f[6], "recibido": f[7],
             "alerta_desde": f[8]} for f in filas]


@contextmanager
def _transaccion_de(conexion):
    # Usa la transacción que ya está abierta o crea una nueva
    if conexion is not None:
        yield conexion
    else:
        with transaccion() as nueva:
            yield nueva

def iniciar_riego_bd(id_estacion, id_operario, limite, estacion_conectada=True, conexion=None):
    # Se llama cuando el engine confirma que ha abierto la electroválvula (RIEGO_INICIO).
    # Si la estación está OFFLINE el riego se guarda, pero su fila no pasa a WATERING
    # (el panel la muestra Desconectada y la BD tiene que decir lo mismo).
    with _transaccion_de(conexion) as c:
        # Un riego anterior de esta estación que nunca recibió su fin ya no va a llegar
        c.execute("""
            UPDATE riegos
            SET Fin = ?, Motivo = 'SIN_CIERRE'
            WHERE Estacion = ? AND Fin IS NULL
        """, (ahora(), id_estacion))
        c.execute("""
            INSERT INTO riegos (Estacion, Operario, Inicio, Limite)
            VALUES (?, ?, ?, ?)
        """, (id_estacion, id_operario, ahora(), limite))
        if estacion_conectada:
            c.execute("""
                UPDATE estaciones
                SET Status = 'WATERING', Flow = 0, Accum = 0, Operator = ?
                WHERE ID = ?
            """, (id_operario, id_estacion))

def actualizar_telemetria_bd(id_estacion, caudal, volumen, estado=None, operario=None, conexion=None):
    # Se llama cada segundo durante el riego (TELEMETRIA). Con `estado` también se cambia
    # el Status en la misma transacción (estación que seguía regando al volver a conectar)
    # y con `operario` se guarda quién riega, para que la BD diga lo mismo que el panel.
    with _transaccion_de(conexion) as c:
        if estado is None:
            c.execute("UPDATE estaciones SET Flow = ?, Accum = ? WHERE ID = ?", (caudal, volumen, id_estacion))
        else:
            c.execute("UPDATE estaciones SET Flow = ?, Accum = ?, Status = ?, Operator = ? WHERE ID = ?",
                      (caudal, volumen, estado, operario, id_estacion))

def finalizar_riego_bd(id_estacion, volumen, duracion, motivo, id_riego=None, conexion=None):
    # Cierra el riego abierto de la estación y devuelve su resumen (o None si no había).
    # Con id_riego solo cierra ESE riego (el cierre provisional no puede llevarse por delante
    # un riego nuevo). Los datos de la fila de la estación solo se limpian cuando ya no
    # queda ningún riego abierto: si no, se borrarían los del riego que esté en marcha.
    with _transaccion_de(conexion) as c:
        if id_riego is None:
            fila = c.execute("""
                SELECT ID, Operario, Inicio, Limite FROM riegos
                WHERE Estacion = ? AND Fin IS NULL
                ORDER BY ID DESC
            """, (id_estacion,)).fetchone()
        else:
            fila = c.execute("""
                SELECT ID, Operario, Inicio, Limite FROM riegos
                WHERE ID = ? AND Estacion = ? AND Fin IS NULL
            """, (id_riego, id_estacion)).fetchone()

        resumen = None
        if fila is not None:
            id_riego, id_operario, inicio, limite = fila
            c.execute("""
                UPDATE riegos
                SET Fin = ?, Volumen = ?, Duracion = ?, Motivo = ?
                WHERE ID = ?
            """, (ahora(), volumen, duracion, motivo, id_riego))
            resumen = {
                "riego": id_riego,
                "estacion": id_estacion,
                "operario": id_operario,
                "inicio": inicio,
                "limite": limite,
                "volumen": volumen,
                "duracion": duracion,
                "motivo": motivo
            }

        if c.execute("SELECT 1 FROM riegos WHERE Estacion = ? AND Fin IS NULL", (id_estacion,)).fetchone() is None:
            c.execute("""
                UPDATE estaciones
                SET Flow = NULL, Accum = NULL, Operator = NULL
                WHERE ID = ?
            """, (id_estacion,))
    return resumen

def corregir_riego_bd(id_estacion, volumen, duracion, motivo, conexion=None):
    # El último riego de la estación lo cerró la central sin datos del engine
    # (AVERIA o DESCONEXION) y ahora llega el RIEGO_FIN real: se guardan sus datos.
    # Devuelve True si había un riego que corregir.
    with _transaccion_de(conexion) as c:
        fila = c.execute("SELECT ID, Motivo FROM riegos WHERE Estacion = ? ORDER BY ID DESC", (id_estacion,)).fetchone()
        corregido = fila is not None and fila[1] in CIERRES_PROVISIONALES
        if corregido:
            c.execute("""
                UPDATE riegos
                SET Volumen = ?, Duracion = ?, Motivo = ?
                WHERE ID = ?
            """, (volumen, duracion, f"{fila[1]}/{motivo}", fila[0]))
    return corregido

def operario_riego_abierto(id_estacion, conexion=None):
    # Operario del riego que la BD tiene abierto en la estación (o None)
    if conexion is not None:
        fila = conexion.execute(
            "SELECT Operario FROM riegos WHERE Estacion = ? AND Fin IS NULL ORDER BY ID DESC",
            (id_estacion,)).fetchone()
        return fila[0] if fila else None
    conexion = sqlite3.connect(DB_PATH)
    try:
        fila = conexion.execute("SELECT Operario FROM riegos WHERE Estacion = ? AND Fin IS NULL ORDER BY ID DESC", (id_estacion,)).fetchone()
    finally:
        conexion.close()
    return fila[0] if fila else None

def id_riego_abierto(id_estacion):
    # ID del riego que la BD tiene abierto en la estación (o None)
    conexion = sqlite3.connect(DB_PATH)
    try:
        fila = conexion.execute("SELECT ID FROM riegos WHERE Estacion = ? AND Fin IS NULL ORDER BY ID DESC", (id_estacion,)).fetchone()
    finally:
        conexion.close()
    return fila[0] if fila else None

def estado_registro(id_estacion):
    # Estado de la estación en Registry (REGISTERED, DEREGISTERED...) o None si no existe
    conexion = sqlite3.connect(DB_PATH)
    try:
        fila = conexion.execute("SELECT RegistryStatus FROM estaciones WHERE ID = ?", (id_estacion,)).fetchone()
    finally:
        conexion.close()
    return fila[0] if fila else None

def estacion_registrada_en(conexion, id_estacion):
    fila = conexion.execute(
        "SELECT RegistryStatus FROM estaciones WHERE ID = ?", (id_estacion,)).fetchone()
    return fila is not None and fila[0] == "REGISTERED"

def estacion_tiene_clave(conexion, id_estacion):
    return conexion.execute(
        "SELECT 1 FROM station_keys WHERE StationID = ?", (id_estacion,)).fetchone() is not None

def marcar_evento_criptografico(conexion, datos_replay):
    if datos_replay is None:
        return True
    return wm_security.mark_message_seen_in(conexion, *datos_replay)

def riego_legitimo(conexion, id_estacion, id_operario):
    # Un RIEGO_FIN solo vale si esa estación tiene un riego que cerrar (abierto) o corregir
    # (cerrado por la central sin datos) y el operario es el de ese riego.
    # Devuelve ("ABIERTO" | "CORREGIBLE" | None, motivo del rechazo).
    abierto = conexion.execute(
        "SELECT Operario FROM riegos WHERE Estacion = ? AND Fin IS NULL ORDER BY ID DESC", (id_estacion,)).fetchone()
    if abierto is not None:
        if abierto[0] == id_operario:
            return "ABIERTO", ""
        return None, "el operario no es el del riego en curso"
    ultimo = conexion.execute(
        "SELECT Operario, Motivo FROM riegos WHERE Estacion = ? ORDER BY ID DESC", (id_estacion,)).fetchone()
    if ultimo is not None and ultimo[1] in CIERRES_PROVISIONALES:
        if ultimo[0] == id_operario:
            return "CORREGIBLE", ""
        return None, "el operario no es el del último riego"
    return None, "la estación no tiene ningún riego que cerrar o corregir"

def asegurar_estacion_en_memoria(id_estacion):
    # Una estación dada de alta en Registry mientras la central estaba en marcha no está en el
    # diccionario hasta que su monitor se conecta, pero su engine ya puede publicar eventos.
    # Devuelve False si no existe en la BD.
    with lock_estaciones:
        if id_estacion in estaciones:
            return True
        conexion = sqlite3.connect(DB_PATH)
        try:
            fila = conexion.execute("""
                SELECT e.Location, e.Sector, e.Status,
                       NOT EXISTS (
                           SELECT 1 FROM station_keys k WHERE k.StationID = e.ID
                       )
                FROM estaciones e WHERE e.ID = ?
            """, (id_estacion,)).fetchone()
        finally:
            conexion.close()
        if fila is None:
            return False
        estaciones[id_estacion] = {
            "id": id_estacion,
            "ubicacion": fila[0],
            "sector": _parsear_sector(fila[1]),
            "estado": fila[2] if fila[2] == "STOPPED" and fila[3] else "OFFLINE",
            "bloqueada": False,
            "clave_revocada": fila[2] == "STOPPED" and bool(fila[3]),
            "addr": None,
            "conn": None
        }
        return True

def estacion_activa(id_estacion):
    # Registrada y activa (no dada de baja) en Registry. Ya NO depende de que su monitor
    # tenga ahora una conexión TCP con la central.
    if estado_registro(id_estacion) != "REGISTERED":
        return False
    return asegurar_estacion_en_memoria(id_estacion)

########## EVENTOS DE RIEGO QUE ENVÍA EL ENGINE POR KAFKA ##########
# Las llama escuchar_eventos al recibir RIEGO_INICIO, TELEMETRIA y RIEGO_FIN de WM_WS_E.
# Además de la BD actualizan el diccionario, que es lo que pinta el panel.

def riego_iniciado(id_estacion, id_operario, limite, crypto_session_id=None,
                   replay_info=None):
    if not asegurar_estacion_en_memoria(id_estacion):
        log(f"[KAFKA] RIEGO_INICIO de la estación desconocida '{_limpiar(id_estacion)}' rechazado")
        _auditar_evento_ws(
            id_estacion, "IRRIGATION_START", "REJECTED",
            "Inicio de riego rechazado para estación desconocida",
            details={"operator_id": id_operario, "limit_seconds": limite},
            transport="Kafka",
        )
        return
    with lock_estaciones:
        estacion = estaciones[id_estacion]
        if estacion.get("clave_revocada", False):
            log(f"[AUTH] RIEGO_INICIO de '{_limpiar(id_estacion)}' rechazado: clave revocada")
            return
        estado_anterior = estacion["estado"]
        addr = estacion.get("addr")
        # Si el monitor no está conectado (evento atrasado tras reiniciar la central) el riego
        # se guarda, pero la estación sigue Desconectada en memoria, panel y BD
        conectada = estacion["estado"] != "OFFLINE"
        # La baja de Registry y el inicio quedan serializados por la transacción inmediata.
        with transaccion() as c:
            if not marcar_evento_criptografico(c, replay_info):
                return
            if not estacion_registrada_en(c, id_estacion):
                log(f"[AUTH] RIEGO_INICIO de '{_limpiar(id_estacion)}' rechazado: no está registrada")
                return
            if (
                crypto_session_id is not None
                and not _sesion_criptografica_vigente(c, id_estacion, crypto_session_id)
            ):
                log(f"[AUTH] RIEGO_INICIO de '{_limpiar(id_estacion)}' rechazado: sesión obsoleta")
                return
            iniciar_riego_bd(id_estacion, id_operario, limite, conectada, conexion=c)
        if conectada:
            estacion["estado"] = "WATERING"
            estacion["flow"] = 0.0
            estacion["accum"] = 0.0
            estacion["operator"] = id_operario
        estacion["riego_pendiente"] = False
        estacion["inicio"] = time.time()
        bloqueada = estacion["bloqueada"]
    log(f"[RIEGO] '{id_estacion}' empieza a regar. Operario: {id_operario}, límite {limite} s")
    _auditar_evento_ws(
        id_estacion, "IRRIGATION_START", "ACCEPTED",
        "La estación inició un riego",
        addr=addr,
        details={
            "operator_id": id_operario,
            "limit_seconds": limite,
            "previous_state": estado_anterior,
            "new_state": "WATERING" if conectada else estado_anterior,
        },
        transport="Kafka",
    )
    notificar_operario(id_operario, f"INICIO#{id_operario}#{id_estacion}#{limite}")
    # Un engine reiniciado no sabe que estaba bloqueado y puede regar a mano: se le recuerda
    if bloqueada:
        log(f"[BLOQUEO] '{id_estacion}' está bloqueada: se repite la orden")
        enviar_orden(id_estacion, f"BLOQUEAR#{id_estacion}")

def telemetria_recibida(id_estacion, caudal, volumen, crypto_session_id=None,
                        replay_info=None):
    if not asegurar_estacion_en_memoria(id_estacion):
        log(f"[KAFKA] TELEMETRIA de la estación desconocida '{_limpiar(id_estacion)}' rechazada")
        return
    with lock_estaciones:
        estacion = estaciones[id_estacion]
        if estacion.get("clave_revocada", False):
            log(f"[AUTH] TELEMETRIA de '{_limpiar(id_estacion)}' rechazada: clave revocada")
            return
        offline = estacion["estado"] == "OFFLINE"
        estado_anterior = estacion["estado"]
        addr = estacion.get("addr")
        vuelve_a_regar = False
        with transaccion() as c:
            if not marcar_evento_criptografico(c, replay_info):
                return
            if not estacion_registrada_en(c, id_estacion):
                log(f"[AUTH] TELEMETRIA de '{_limpiar(id_estacion)}' rechazada: no está registrada")
                return
            if (
                crypto_session_id is not None
                and not _sesion_criptografica_vigente(c, id_estacion, crypto_session_id)
            ):
                log(f"[AUTH] TELEMETRIA de '{_limpiar(id_estacion)}' rechazada: sesión obsoleta")
                return
            operario_bd = operario_riego_abierto(id_estacion, conexion=c)
            if operario_bd is None:
                # La telemetría solo existe dentro de un riego: sin riego abierto no se toca nada
                log(f"[KAFKA] TELEMETRIA de '{id_estacion}' ignorada: no hay ningún riego abierto")
                return
            if offline:
                # La telemetría atrasada se reenvía sin cambiar el estado desconectado.
                id_operario = operario_bd
            else:
                vuelve_a_regar = estacion["estado"] == "AVAILABLE"
                id_operario = estacion.get("operator") or operario_bd
                actualizar_telemetria_bd(id_estacion, caudal, volumen,
                                         "WATERING" if vuelve_a_regar else None,
                                         id_operario, conexion=c)
        if not offline:
            estacion["flow"] = caudal
            estacion["accum"] = volumen
            estacion["operator"] = id_operario
            if vuelve_a_regar:
                estacion["estado"] = "WATERING"
    if vuelve_a_regar:
        _auditar_evento_ws(
            id_estacion, "WS_STATE_CHANGED", "CHANGED",
            "La estación reanudó el estado de riego",
            addr=addr,
            details={"previous_state": estado_anterior, "new_state": "WATERING"},
            transport="Kafka",
        )
    # Cada operario solo recibe los datos de la estación que le está regando (punto 10)
    if id_operario:
        notificar_operario(id_operario, f"TELEMETRIA#{id_operario}#{id_estacion}#{caudal}#{volumen}")

def riego_finalizado(id_estacion, id_operario, volumen, duracion, motivo,
                     crypto_session_id=None, replay_info=None):
    # Un RIEGO_FIN se acepta aunque la estación esté dada de baja (el engine puede estar
    # terminando un riego legítimo), pero solo si esa estación tiene un riego que cerrar o
    # corregir. Todo se hace en una sola transacción y solo sobre la estación del evento.
    if not asegurar_estacion_en_memoria(id_estacion):
        log(f"[KAFKA] RIEGO_FIN de la estación desconocida '{_limpiar(id_estacion)}' rechazado")
        _auditar_evento_ws(
            id_estacion, "IRRIGATION_FINISH", "REJECTED",
            "Fin de riego rechazado para estación desconocida",
            details={"operator_id": id_operario, "reason": motivo},
            transport="Kafka",
        )
        return None
    resumen = None
    corregido = False
    addr = None
    estado_anterior = None
    aplicar_bloqueo_climatico = False
    with lock_estaciones:
        estacion = estaciones[id_estacion]
        addr = estacion.get("addr")
        estado_anterior = estacion["estado"]
        tipo, rechazo = None, ""
        quedan_abiertos = False
        nuevo_estado = None
        with transaccion() as c:
            if not marcar_evento_criptografico(c, replay_info):
                return None
            if (
                crypto_session_id is not None
                and not _sesion_criptografica_vigente(
                    c, id_estacion, crypto_session_id, permitir_deregistrada=True)
            ):
                rechazo = "sesión obsoleta o clave revocada"
            registro = c.execute("SELECT RegistryStatus FROM estaciones WHERE ID = ?", (id_estacion,)).fetchone()
            if rechazo:
                pass
            elif registro is None or registro[0] not in ("REGISTERED", "DEREGISTERED"):
                rechazo = "la estación no está registrada"
            else:
                tipo, rechazo = riego_legitimo(c, id_estacion, id_operario)
            if tipo == "ABIERTO":
                resumen = finalizar_riego_bd(id_estacion, volumen, duracion, motivo, conexion=c)
            elif tipo == "CORREGIBLE":
                corregido = corregir_riego_bd(id_estacion, volumen, duracion, motivo, conexion=c)
            if tipo is not None:
                quedan_abiertos = c.execute(
                    "SELECT 1 FROM riegos WHERE Estacion = ? AND Fin IS NULL", (id_estacion,)).fetchone() is not None
                if not quedan_abiertos:
                    c.execute("UPDATE estaciones SET Flow = NULL, Accum = NULL, Operator = NULL WHERE ID = ?", (id_estacion,))
                    # Vuelve a reposo salvo que la haya cambiado otro evento (fuga, bloqueo, desconexión)
                    if estacion["estado"] == "WATERING":
                        alerta_activa = _alerta_climatica_activa(c, id_estacion)
                        nuevo_estado = (
                            "STOPPED"
                            if estacion["bloqueada"] or alerta_activa
                            else "AVAILABLE"
                        )
                        c.execute("UPDATE estaciones SET Status = ? WHERE ID = ?", (nuevo_estado, id_estacion))
                        if alerta_activa and not estacion["bloqueada"]:
                            c.execute(
                                "UPDATE wm_weather_alerts SET BlockApplied = 1 WHERE StationID = ?",
                                (id_estacion,),
                            )
                            aplicar_bloqueo_climatico = True
        # La BD ya está confirmada: ahora la memoria. Si queda otro riego abierto (uno nuevo
        # mientras llegaba el fin de uno cerrado por la central) sus datos no se tocan.
        if tipo is not None and not quedan_abiertos:
            estacion["flow"] = estacion["accum"] = estacion["operator"] = estacion["inicio"] = None
            estacion["riego_pendiente"] = False
            if nuevo_estado is not None:
                estacion["estado"] = nuevo_estado
    if tipo is None:
        log(f"[KAFKA] RIEGO_FIN de '{_limpiar(id_estacion)}' rechazado: {rechazo}")
        _auditar_evento_ws(
            id_estacion, "IRRIGATION_FINISH", "REJECTED",
            "Fin de riego rechazado",
            addr=addr,
            details={
                "operator_id": id_operario,
                "reason": rechazo,
                "result_code": "INVALID_IRRIGATION_FINISH",
            },
            transport="Kafka",
        )
        return None
    if corregido:
        log(f"[RIEGO] '{id_estacion}': llega el fin real de un riego que la central había cerrado sin datos")
    log(f"[RIEGO] '{id_estacion}' termina ({motivo}): {volumen} l en {duracion} s")
    if aplicar_bloqueo_climatico:
        enviar_orden(id_estacion, f"BLOQUEAR#{id_estacion}")
    _auditar_evento_ws(
        id_estacion, "IRRIGATION_FINISH", "ACCEPTED",
        "La estación finalizó un riego",
        addr=addr,
        details={
            "operator_id": id_operario,
            "volume_l": volumen,
            "duration_seconds": duracion,
            "reason": motivo,
            "previous_state": estado_anterior,
            "new_state": nuevo_estado or estado_anterior,
        },
        transport="Kafka",
    )
    # Resumen final para el operario que pidió el riego (punto 8)
    notificar_operario(id_operario, f"RESUMEN#{id_operario}#{id_estacion}#{volumen}#{duracion}#{motivo}")
    return resumen

def riego_interrumpido(estacion, motivo):
    # La estación deja de regar sin que lo haya dicho el engine (fuga o desconexión).
    # Se llama con lock_estaciones cogido. Se limpia la telemetría del panel y se
    # programa el cierre provisional por si el engine no llega a mandar su RIEGO_FIN.
    inicio = estacion.get("inicio")
    duracion = int(time.time() - inicio) if inicio else None    # hasta ahora, no hasta el cierre
    datos = (estacion["id"], estacion.get("operator"), estacion.get("accum"), duracion, motivo)
    estacion["flow"] = estacion["accum"] = estacion["operator"] = estacion["inicio"] = None
    # El cierre provisional se limita a ESTE riego: si en esos segundos empieza otro, no se toca
    try:
        id_riego = id_riego_abierto(estacion["id"])
    except sqlite3.Error:
        id_riego = None         # no se sabe cuál es: al vencer se cierra el que esté abierto
    else:
        if id_riego is None:
            return              # no hay riego abierto que cerrar
    temporizador = threading.Timer(ESPERA_RIEGO_FIN, cierre_provisional, args=datos, kwargs={"id_riego": id_riego})
    temporizador.daemon = True
    temporizador.start()

def cierre_provisional(id_estacion, id_operario, volumen, duracion, motivo, id_riego=None):
    try:
        resumen = finalizar_riego_bd(id_estacion, volumen, duracion, motivo, id_riego=id_riego)
    except sqlite3.Error as e:
        log(f"[RIEGO] ERROR de BD al cerrar el riego de '{id_estacion}' ({type(e).__name__}); queda abierto hasta su RIEGO_FIN")
        _auditar_evento_ws(
            id_estacion, "DATABASE_ERROR", "FAILED",
            "No se pudo cerrar el riego provisional",
            details={
                "error_type": type(e).__name__,
                "database_persisted": False,
            },
        )
        return
    if resumen is None:
        return      # el RIEGO_FIN del engine ya ha cerrado el riego
    volumen_txt = f"{volumen:.2f}" if volumen is not None else "-"
    log(f"[RIEGO] '{id_estacion}' sin noticias del engine: riego cerrado por la central ({motivo}), {volumen_txt} l")
    id_operario = id_operario or resumen["operario"]
    notificar_operario(id_operario, f"RESUMEN#{id_operario}#{id_estacion}#{volumen_txt}#{duracion if duracion is not None else '-'}#{motivo}")

########## KAFKA ##########

def crear_topics(bootstrap):
    # Se crean al arrancar para que los consumidores no esperen a que alguien
    # publique por primera vez (y por si el broker no los crea solo)
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    for topic in TOPICS:
        try:
            admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
    admin.close()

def conectar_kafka(bootstrap):
    # La central arranca aunque Kafka no esté: los sockets y el panel funcionan igual
    # y se reintenta hasta que el broker conteste.
    global productor
    while productor is None:
        try:
            crear_topics(bootstrap)
            productor = KafkaProducer(bootstrap_servers=bootstrap, max_block_ms=2000)
        except Exception:
            log(f"[KAFKA] ERROR: no se puede conectar con el broker {bootstrap}, reintentando en {REINTENTO_KAFKA}s")
            time.sleep(REINTENTO_KAFKA)
    log(f"[KAFKA] Conectado al broker {bootstrap}")
    threading.Thread(target=escuchar_eventos, args=(bootstrap,), daemon=True).start()
    threading.Thread(target=escuchar_peticiones, args=(bootstrap,), daemon=True).start()

def publicar(topic, clave, mensaje):
    if topic == TOPIC_ORDENES:
        return enviar_orden(clave, mensaje)
    if topic == TOPIC_EVENTOS:
        log("[KAFKA] Se rechaza publicar directamente en el topic de eventos")
        return False
    if productor is None:
        log(f"[KAFKA] ERROR: sin conexión con el broker para el topic '{topic}'")
        return
    try:
        productor.send(topic, key=clave.encode(FORMAT), value=mensaje.encode(FORMAT))
    except Exception as e:
        log(f"[KAFKA] ERROR al publicar en '{topic}' ({type(e).__name__})")


def _es_sobre_cifrado(mensaje):
    if isinstance(mensaje, bytes):
        encoded = mensaje
    elif isinstance(mensaje, str):
        try:
            encoded = mensaje.encode("ascii")
        except UnicodeEncodeError:
            return False
    else:
        return False
    try:
        wm_security.peek_envelope(encoded)
    except wm_security.MessageSecurityError:
        return False
    return True


def enviar_orden(id_estacion, orden):
    # La orden y la revocación se serializan con lock_estaciones. Solo se conserva la
    # clave en memoria local durante el cifrado; nunca se publica contenido en claro.
    try:
        if _es_sobre_cifrado(orden):
            raise wm_security.MessageSecurityError(
                "refusing to encrypt an already-encrypted order")
        with lock_estaciones:
            estacion = estaciones.get(id_estacion)
            if estacion is not None and estacion.get("clave_revocada", False):
                log(f"[ORDEN] No se envía a '{_limpiar(id_estacion)}': clave revocada")
                return False
            if orden.startswith("REGAR#") and (
                    estacion is None
                    or estacion.get("estado") != "AVAILABLE"
                    or estacion.get("bloqueada", False)
                    or estacion.get("riego_pendiente", False)):
                log(f"[ORDEN] No se envía riego a '{_limpiar(id_estacion)}': estación fuera de servicio")
                return False
            with transaccion() as c:
                if not estacion_registrada_en(c, id_estacion):
                    log(f"[ORDEN] No se envía a '{_limpiar(id_estacion)}': no está registrada")
                    return False
                if orden.startswith("REGAR#") and _alerta_climatica_activa(c, id_estacion):
                    log(f"[ORDEN] No se envía riego a '{_limpiar(id_estacion)}': alerta climática activa")
                    return False
                if not estacion_tiene_clave(c, id_estacion):
                    log(f"[ORDEN] No se envía a '{_limpiar(id_estacion)}': no tiene clave vigente")
                    return False
                clave = _obtener_clave_estacion(c, id_estacion)
                session_row = c.execute(
                    "SELECT SessionID FROM wm_station_crypto_sessions WHERE StationID = ?",
                    (id_estacion,),
                ).fetchone()
                if session_row is None:
                    session_id = _obtener_sesion_criptografica(c, id_estacion)
                else:
                    session_id = session_row[0]
            if productor is None:
                log(f"[KAFKA] ERROR: sin conexión con el broker, no se envía orden a '{id_estacion}'")
                return False
            channel = f"kafka:{TOPIC_ORDENES}"
            direction = "central->engine"
            sequence = wm_security.next_sequence(
                DB_PATH, id_estacion, str(session_id), channel, direction)
            encrypted = wm_security.seal_message(
                clave, id_estacion, str(session_id), channel, direction,
                sequence, orden,
            )
            productor.send(
                TOPIC_ORDENES, key=id_estacion.encode(FORMAT), value=encrypted)
            if orden.startswith("REGAR#") and estacion is not None:
                estacion["riego_pendiente"] = True
                marca = uuid.uuid4().hex
                estacion["riego_pendiente_marca"] = marca
                vigilante = threading.Timer(
                    ESPERA_INICIO_RIEGO, _riego_sin_inicio, args=(id_estacion, orden, marca))
                vigilante.daemon = True
                vigilante.start()
    except sqlite3.Error as e:
        log(f"[ORDEN] No se pudo verificar el registro de '{_limpiar(id_estacion)}' ({type(e).__name__})")
        return False
    except Exception as e:
        log(f"[KAFKA] ERROR al enviar orden a '{_limpiar(id_estacion)}' ({type(e).__name__})")
        return False
    log(f"[ORDEN -> {_limpiar(id_estacion)}] mensaje operativo cifrado enviado")
    return True

def _riego_sin_inicio(id_estacion, orden, marca):
    # Vigilante de un REGAR: si la estación sigue con el riego pendiente de esta misma
    # orden, no ha llegado ni el RIEGO_INICIO ni el RECHAZADO. Sin esto la estación se
    # quedaría para siempre "fuera de servicio" para nuevos riegos.
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        if (estacion is None or not estacion.get("riego_pendiente", False)
                or estacion.get("riego_pendiente_marca") != marca):
            return
        estacion["riego_pendiente"] = False
    partes = orden.split("#")
    id_operario = partes[2] if len(partes) > 2 else OPERARIO_CENTRAL
    log(f"[RIEGO] ERROR: '{_limpiar(id_estacion)}' no ha empezado el riego en {ESPERA_INICIO_RIEGO} s:"
        " la orden se da por perdida y la estación vuelve a aceptar riegos")
    _auditar_evento_ws(
        id_estacion, "IRRIGATION_ORDER_LOST", "FAILED",
        "La estación no confirmó el inicio de un riego autorizado",
        details={"operator_id": id_operario, "timeout_seconds": ESPERA_INICIO_RIEGO},
        transport="Kafka",
    )
    notificar_operario(id_operario, f"DENEGADO#{id_operario}#{id_estacion}#la estación no ha"
                                    " respondido a la orden de riego, vuelve a pedirlo")


def notificar_operario(id_operario, mensaje):
    # Mensajes para WM_FO. Los riegos de la central o del menú del engine no tienen FO.
    if id_operario not in (OPERARIO_CENTRAL, OPERARIO_LOCAL):
        publicar(TOPIC_RESPUESTAS, id_operario, mensaje)

def crear_consumidor(topic, bootstrap):
    # Consumidor del grupo de la central (WM_Central_<topic>). Cada mensaje se
    # confirma (commit) después de procesarlo: lo que se publique con la central
    # caída se queda en Kafka y se procesa al volver, no se pierde ninguna transacción.
    # "latest" solo se usa la primera vez que arranca el grupo.
    return KafkaConsumer(topic, bootstrap_servers=bootstrap, group_id=f"WM_Central_{topic}",
                         auto_offset_reset="latest", enable_auto_commit=False,
                         session_timeout_ms=SESION_KAFKA_MS, heartbeat_interval_ms=SESION_KAFKA_MS // 3)

def escuchar_eventos(bootstrap):
    # El hilo no muere: si el broker o el consumidor fallan se vuelve a crear tras una pausa.
    # Los eventos solo los valida procesar_evento (Registry), no una conexión TCP del monitor.
    while not parar_hilos.is_set():
        consumidor = None
        try:
            consumidor = crear_consumidor(TOPIC_EVENTOS, bootstrap)
            consumir_eventos(consumidor)
        except Exception as e:
            log(f"[KAFKA] ERROR en el consumidor de eventos ({type(e).__name__}): se reintenta en {REINTENTO_KAFKA}s")
        finally:
            if consumidor is not None:
                try:
                    consumidor.close(autocommit=False)   # nada se confirma al cerrar
                except Exception:
                    pass
        parar_hilos.wait(REINTENTO_KAFKA)

def consumir_eventos(consumidor):
    # Solo se confirma (commit) un evento ya procesado. Si no se puede procesar se vuelve a
    # leer el MISMO evento (seek) tras una pausa creciente: confirmar uno posterior habría
    # confirmado también el pendiente y se perdería.
    espera = ESPERA_EVENTO_PENDIENTE
    for registro in consumidor:
        if parar_hilos.is_set():
            return
        if procesar_con_reintentos(registro):
            consumidor.commit()
            espera = ESPERA_EVENTO_PENDIENTE
            continue
        log(f"[KAFKA] Evento pendiente (offset {registro.offset}): no se confirma, se vuelve a leer en {espera}s")
        consumidor.seek(TopicPartition(registro.topic, registro.partition), registro.offset)
        parar_hilos.wait(espera)
        espera = min(espera * 2, ESPERA_MAX_EVENTO_PENDIENTE)

def procesar_con_reintentos(registro):
    # True si el evento se procesó o se descartó por formato. Los errores de persistencia
    # y los inesperados devuelven False para que el offset quede pendiente.
    espera = ESPERA_REINTENTO_EVENTO
    for intento in range(1, REINTENTOS_EVENTO + 1):
        try:
            procesar_evento(registro)
            return True
        except wm_security.MessageSecurityError as e:
            try:
                origen = _limpiar(registro.key.decode(FORMAT))
            except Exception:
                origen = "desconocida"
            log(f"[SECURITY] ERROR: evento de la estación '{origen}' rechazado, no se puede"
                f" descifrar con su clave (clave distinta, sesión antigua o mensaje manipulado)")
            auditar(
                "SECURITY_REJECTION", "REJECTED",
                detalle="Evento de estación inválido o no autenticado",
                actor_type="CENTRAL", source_ip=None,
                source_ip_status="unavailable",
                source_ip_source="Kafka ConsumerRecord does not expose producer IP",
                details={
                    "topic": getattr(registro, "topic", None),
                    "partition": getattr(registro, "partition", None),
                    "offset": getattr(registro, "offset", None),
                    "error_type": type(e).__name__,
                    "result_code": "INVALID_STATION_EVENT",
                },
            )
            return True
        except sqlite3.Error as e:
            log(f"[KAFKA] ERROR de BD con el evento del offset {registro.offset} (intento {intento}/{REINTENTOS_EVENTO}): {type(e).__name__}")
            if intento < REINTENTOS_EVENTO:
                parar_hilos.wait(espera)
                espera *= 2
            else:
                auditar(
                    "DATABASE_ERROR", "FAILED",
                    detalle="Error persistente de base de datos procesando un evento Kafka",
                    actor_type="CENTRAL", source_ip=None,
                    source_ip_status="unavailable",
                    source_ip_source="Kafka ConsumerRecord does not expose producer IP",
                    details={
                        "topic": getattr(registro, "topic", None),
                        "partition": getattr(registro, "partition", None),
                        "offset": getattr(registro, "offset", None),
                        "error_type": type(e).__name__,
                        "database_persisted": False,
                    },
                )
        except Exception as e:
            # Un error inesperado no es un descarte válido: se deja pendiente y se reintenta.
            log(f"[KAFKA] ERROR inesperado en offset {registro.offset} ({type(e).__name__}); queda pendiente")
            if intento == REINTENTOS_EVENTO:
                auditar(
                    "PROCESSING_ERROR", "FAILED",
                    detalle="Error inesperado procesando un evento Kafka",
                    actor_type="CENTRAL", source_ip=None,
                    source_ip_status="unavailable",
                    source_ip_source="Kafka ConsumerRecord does not expose producer IP",
                    details={
                        "topic": getattr(registro, "topic", None),
                        "partition": getattr(registro, "partition", None),
                        "offset": getattr(registro, "offset", None),
                        "error_type": type(e).__name__,
                    },
                )
            return False
    return False

def _datos_evento(tipo, partes):
    # Convierte los campos del evento; ValueError si no son válidos
    if tipo == "RIEGO_INICIO":
        return (partes[2], int(partes[3]))
    if tipo == "TELEMETRIA":
        return (float(partes[2]), float(partes[3]))
    if tipo == "RIEGO_FIN":
        return (partes[2], float(partes[3]), int(partes[4]), partes[5])
    return (partes[2], partes[3])       # RECHAZADO

CAMPOS_EVENTO = {"RIEGO_INICIO": 4, "TELEMETRIA": 4, "RIEGO_FIN": 6, "RECHAZADO": 4}

def procesar_evento(registro):
    # Kafka puede volver a entregar el mismo registro, incluso en paralelo durante
    # rebalances. Serializar la comprobación, el efecto y el registro de replay
    # evita que dos hilos apliquen simultáneamente el mismo evento.
    with lock_eventos_criptograficos:
        return _procesar_evento_criptografico(registro)


def _procesar_evento_criptografico(registro):
    # La estación solo se usa como selector de clave; el AAD y el contenido cifrado
    # vuelven a vincular criptográficamente la identidad, topic y sesión.
    if not isinstance(registro.value, bytes) or not isinstance(registro.key, bytes):
        raise wm_security.MessageSecurityError("invalid Kafka envelope")
    envelope = wm_security.peek_envelope(registro.value)
    try:
        station_key = registro.key.decode(FORMAT)
    except UnicodeDecodeError:
        raise wm_security.MessageSecurityError("invalid Kafka routing key") from None
    id_estacion = envelope["station"]
    if station_key != id_estacion:
        raise wm_security.MessageSecurityError("Kafka key does not match envelope")

    with lock_estaciones:
        with transaccion() as c:
            row = c.execute(
                """SELECT SessionID FROM wm_station_crypto_sessions
                   WHERE StationID = ?""",
                (id_estacion,),
            ).fetchone()
            if (
                row is None
                or not estacion_tiene_clave(c, id_estacion)
                or str(row[0]) != envelope["session"]
            ):
                raise wm_security.MessageSecurityError("station session is no longer valid")
            clave = _obtener_clave_estacion(c, id_estacion)

        msg, envelope = wm_security.open_message(
            clave, registro.value, id_estacion, envelope["session"],
            f"kafka:{TOPIC_EVENTOS}", "engine->central",
        )
        if _es_sobre_cifrado(msg):
            raise wm_security.MessageSecurityError(
                "nested encrypted Kafka payload")

    session_id = envelope["session"]
    channel = f"kafka:{TOPIC_EVENTOS}"
    direction = "engine->central"
    replay_info = (
        id_estacion, session_id, channel, direction,
        envelope["message_id"], envelope["sequence"],
    )
    if wm_security.message_seen(
            DB_PATH, id_estacion, session_id, channel, direction,
            envelope["message_id"], envelope["sequence"]):
        return

    partes = msg.split('#')
    tipo = partes[0]
    if tipo not in CAMPOS_EVENTO or len(partes) != CAMPOS_EVENTO[tipo]:
        log(f"[KAFKA] Evento no válido: {_limpiar(tipo)}")
        _auditar_evento_ws(
            id_estacion, "INVALID_STATION_EVENT", "REJECTED",
            "Evento de estación con formato no válido",
            details={"result_code": "INVALID_EVENT_FORMAT"},
            transport="Kafka",
        )
        wm_security.mark_message_seen(
            DB_PATH, id_estacion, session_id, channel, direction,
            envelope["message_id"], envelope["sequence"],
        )
        return
    try:
        datos = _datos_evento(tipo, partes)
    except ValueError:
        log(f"[KAFKA] Evento con datos no válidos: {tipo}")
        _auditar_evento_ws(
            id_estacion, "INVALID_STATION_EVENT", "REJECTED",
            "Evento de estación con parámetros no válidos",
            details={"result_code": "INVALID_EVENT_PARAMETERS"},
            transport="Kafka",
        )
        wm_security.mark_message_seen(
            DB_PATH, id_estacion, session_id, channel, direction,
            envelope["message_id"], envelope["sequence"],
        )
        return

    if partes[1] != id_estacion:
        raise wm_security.MessageSecurityError("inner station does not match envelope")
    if tipo == "RIEGO_FIN":
        # Se acepta aunque la estación esté dada de baja; riego_finalizado exige un riego
        # previo de esa estación que cerrar o corregir
        riego_finalizado(
            id_estacion, *datos, crypto_session_id=session_id,
            replay_info=replay_info)
        return

    # RIEGO_INICIO, TELEMETRIA y RECHAZADO: solo de estaciones registradas y activas en Registry
    with transaccion() as c:
        activa = _sesion_criptografica_vigente(c, id_estacion, session_id)
    if not activa or not estacion_activa(id_estacion):
        log(f"[AUTH] Evento {tipo} de '{_limpiar(id_estacion)}' rechazado: no está registrada y activa en Registry")
        _auditar_evento_ws(
            id_estacion, "UNAUTHORIZED_SESSION", "REJECTED",
            "Evento de estación rechazado por sesión o estado no autorizado",
            details={"result_code": "SESSION_NOT_AUTHORIZED"},
            transport="Kafka",
        )
        wm_security.mark_message_seen(
            DB_PATH, id_estacion, session_id, channel, direction,
            envelope["message_id"], envelope["sequence"],
        )
        return
    if tipo == "RIEGO_INICIO":
        riego_iniciado(
            id_estacion, *datos, crypto_session_id=session_id,
            replay_info=replay_info)
    elif tipo == "TELEMETRIA":
        telemetria_recibida(
            id_estacion, *datos, crypto_session_id=session_id,
            replay_info=replay_info)
    else:
        with transaccion() as c:
            if not _sesion_criptografica_vigente(c, id_estacion, session_id):
                return
            if not marcar_evento_criptografico(c, replay_info):
                return
        id_operario, motivo = datos
        log(f"[RIEGO] '{id_estacion}' NO AUTORIZA el riego de {id_operario}: {motivo}")
        _auditar_evento_ws(
            id_estacion, "IRRIGATION_REJECTED", "REJECTED",
            "La estación rechazó una solicitud de riego",
            details={"operator_id": id_operario, "reason": motivo},
            transport="Kafka",
        )
        notificar_operario(id_operario, f"DENEGADO#{id_operario}#{id_estacion}#la estación lo rechaza: {motivo}")
        with lock_estaciones:
            estacion = estaciones.get(id_estacion)
            if estacion is not None:
                estacion["riego_pendiente"] = False
        _aplicar_bloqueo_alerta_climatica(id_estacion)

def escuchar_peticiones(bootstrap):
    # Peticiones de los operarios:
    #   SOLICITUD#id_operario#id_ws#limite_segundos -> RECIBIDA y luego AUTORIZADO o DENEGADO
    #   LISTA#id_operario                            -> LISTA#id_operario#WS_01=Disponible;...
    consumidor = crear_consumidor(TOPIC_PETICIONES, bootstrap)

    # Las peticiones que ya estaban en el topic al arrancar se hicieron con la central
    # caída: el FO ya mostró "Imposible conectar con WM_Central" y no espera ese riego.
    # No se pierden: se contestan con DENEGADO para que el operario sepa qué pasó.
    particiones = consumidor.partitions_for_topic(TOPIC_PETICIONES) or {0}
    fin_atrasadas = consumidor.end_offsets([TopicPartition(TOPIC_PETICIONES, p) for p in particiones])

    for registro in consumidor:
        try:
            attestation = _validar_atestacion_gateway(registro)
        except fo_gateway.GatewayAttestationError as error:
            auditar(
                "FO_GATEWAY_ATTESTATION", "REJECTED",
                detalle="Petición FO rechazada por metadatos de origen no válidos",
                actor_type="UNKNOWN", source_ip=None,
                source_ip_status="unavailable",
                source_ip_source="gateway_attestation_rejected",
                details={
                    "topic": getattr(registro, "topic", None),
                    "partition": getattr(registro, "partition", None),
                    "offset": getattr(registro, "offset", None),
                    "result_code": error.code,
                },
            )
            consumidor.commit()
            continue
        except (RuntimeError, sqlite3.Error) as error:
            auditar(
                "FO_GATEWAY_ATTESTATION", "REJECTED",
                detalle="Petición FO rechazada por fallo de validación de origen",
                actor_type="UNKNOWN", source_ip=None,
                source_ip_status="unavailable",
                source_ip_source="gateway_attestation_unavailable",
                details={
                    "topic": getattr(registro, "topic", None),
                    "partition": getattr(registro, "partition", None),
                    "offset": getattr(registro, "offset", None),
                    "error_type": type(error).__name__,
                    "result_code": "ATTESTATION_VALIDATION_UNAVAILABLE",
                },
            )
            consumidor.commit()
            continue
        try:
            msg = registro.value.decode(FORMAT)
        except (AttributeError, UnicodeDecodeError) as error:
            auditar(
                "INVALID_FO_MESSAGE", "REJECTED",
                detalle="Mensaje de operario no válido",
                actor_type="UNKNOWN",
                source_ip=attestation["source_ip"],
                source_ip_status=(
                    "available" if attestation["source_ip_status"] == "verified"
                    else "unavailable"
                ),
                source_ip_source=(
                    "gateway_" + attestation["source_ip_source"]
                    if attestation["source_ip_status"] == "verified"
                    else "gateway_source_ip_unverified"
                ),
                details={
                    "topic": getattr(registro, "topic", None),
                    "partition": getattr(registro, "partition", None),
                    "offset": getattr(registro, "offset", None),
                    "error_type": type(error).__name__,
                    "result_code": "INVALID_MESSAGE_ENCODING",
                },
            )
            consumidor.commit()
            continue
        partes = msg.split('#')
        atrasada = registro.offset < fin_atrasadas.get(TopicPartition(registro.topic, registro.partition), 0)
        try:
            id_operario_atestado = fo_gateway.validate_request_message(msg)
        except ValueError:
            id_operario_atestado = None
        if (
            id_operario_atestado is not None
            and registro.key == id_operario_atestado.encode(FORMAT)
            and partes[0] == "SOLICITUD"
            and len(partes) == 4
        ):
            _auditar_accion_fo(
                partes[1], "IRRIGATION_REQUEST_RECEIVED",
                "Operario FO solicitó un riego",
                details={
                    "station_id": partes[2],
                    "limit_seconds": int(partes[3]),
                    "request_kind": "IRRIGATION",
                },
                record=registro,
                attestation=attestation,
            )
            if atrasada:
                log(f"[PETICIÓN] {partes[1]} pidió regar '{partes[2]}' con la central caída: se deniega")
                _auditar_accion_fo(
                    partes[1], "IRRIGATION_REQUEST_REJECTED",
                    "Solicitud de riego antigua rechazada",
                    details={
                        "station_id": partes[2],
                        "limit_seconds": int(partes[3]),
                        "reason": "CENTRAL_UNAVAILABLE_AT_REQUEST",
                        "request_kind": "IRRIGATION",
                    },
                    record=registro,
                    attestation=attestation,
                )
                notificar_operario(partes[1], f"DENEGADO#{partes[1]}#{partes[2]}#la central estaba caída cuando se pidió, hay que volver a pedirlo")
            else:
                atender_solicitud(
                    partes[1], partes[2], int(partes[3]), registro,
                    attestation=attestation,
                )
        elif (
            id_operario_atestado is not None
            and registro.key == id_operario_atestado.encode(FORMAT)
            and partes[0] == "LISTA"
            and len(partes) == 2
        ):
            _auditar_accion_fo(
                partes[1], "STATION_LIST_REQUESTED",
                "Operario FO solicitó la lista de estaciones",
                details={"request_kind": "STATION_LIST"},
                record=registro,
                attestation=attestation,
            )
            notificar_operario(partes[1], f"LISTA#{partes[1]}#{lista_estaciones()}")
        else:
            log("[KAFKA] Petición FO no válida")
            auditar(
                "INVALID_FO_MESSAGE", "REJECTED",
                detalle="Petición FO con formato no válido",
                actor_type="UNKNOWN",
                source_ip=attestation["source_ip"],
                source_ip_status=(
                    "available" if attestation["source_ip_status"] == "verified"
                    else "unavailable"
                ),
                source_ip_source=(
                    "gateway_" + attestation["source_ip_source"]
                    if attestation["source_ip_status"] == "verified"
                    else "gateway_source_ip_unverified"
                ),
                details={
                    "topic": getattr(registro, "topic", None),
                    "partition": getattr(registro, "partition", None),
                    "offset": getattr(registro, "offset", None),
                    "result_code": "INVALID_MESSAGE_FORMAT",
                },
            )
        consumidor.commit()

def atender_solicitud(id_operario, id_estacion, limite, record=None, attestation=None):
    # Cada paso se notifica al operario y se muestra en el panel (punto 4)
    log(f"[PETICIÓN] {id_operario} pide regar '{id_estacion}' durante {limite} s")
    notificar_operario(id_operario, f"RECIBIDA#{id_operario}#{id_estacion}")
    ok, motivo = autorizar_riego(id_estacion, id_operario)
    if ok:
        ok = enviar_orden(id_estacion, f"REGAR#{id_estacion}#{id_operario}#{limite}")
        if not ok:
            motivo = "la estación dejó de estar registrada o no se pudo enviar la orden"
    if ok:
        log(f"[RIEGO] Autorizado en '{id_estacion}' para {id_operario} ({limite} s)")
        _auditar_accion_fo(
            id_operario, "IRRIGATION_REQUEST_AUTHORIZED",
            "Solicitud de riego autorizada",
            details={
                "station_id": id_estacion,
                "limit_seconds": limite,
                "request_kind": "IRRIGATION",
                "order_delivered": True,
            },
            record=record,
            attestation=attestation,
        )
        notificar_operario(id_operario, f"AUTORIZADO#{id_operario}#{id_estacion}#{limite}")
    else:
        log(f"[RIEGO] Denegado en '{id_estacion}' a {id_operario}: {motivo}")
        _auditar_accion_fo(
            id_operario, "IRRIGATION_REQUEST_DENIED",
            "Solicitud de riego denegada",
            details={
                "station_id": id_estacion,
                "limit_seconds": limite,
                "reason": motivo,
                "request_kind": "IRRIGATION",
                "order_delivered": False,
            },
            record=record,
            attestation=attestation,
        )
        notificar_operario(id_operario, f"DENEGADO#{id_operario}#{id_estacion}#{motivo}")

def lista_estaciones():
    # Para que los operarios vean qué estaciones hay y cuáles están disponibles
    with lock_estaciones:
        return ";".join(f"{e['id']}={TEXTO_ESTADO[e['estado']]}" for e in sorted(estaciones.values(), key=lambda e: e["id"]))

########## ÓRDENES DE LA CENTRAL (punto 11) ##########

def autorizar_riego(id_estacion, id_operario):
    # Comprobaciones antes de autorizar un riego (punto 4 de la mecánica).
    # La comprobación de Registry se serializa con la baja y nunca falla abierta.
    try:
        with lock_estaciones:
            if id_estacion not in estaciones:
                return False, f"la estación '{id_estacion}' no existe"
            with transaccion() as c:
                if not estacion_registrada_en(c, id_estacion):
                    return False, "la estación no está registrada"
                if c.execute("SELECT ID FROM operarios WHERE ID = ?", (id_operario,)).fetchone() is None:
                    return False, f"el operario '{id_operario}' no está dado de alta"

                estacion = estaciones[id_estacion]
                if estacion.get("clave_revocada", False):
                    return False, "la clave de la estación está revocada; debe autenticarse de nuevo"
                estado = estacion["estado"]
                if estado == "OFFLINE":
                    return False, "la estación está desconectada"
                if estado == "LEAK":
                    return False, "la estación tiene una fuga"
                if _alerta_climatica_activa(c, id_estacion):
                    return False, "la estación tiene una alerta climática activa"
                if estado == "STOPPED" or estacion["bloqueada"]:
                    return False, "la estación está fuera de servicio"
                if estado == "WATERING":
                    return False, "la estación ya está regando"
    except sqlite3.Error as e:
        log(f"[AUTH] No se pudo verificar el registro de '{_limpiar(id_estacion)}' ({type(e).__name__})")
        return False, "no se pudo verificar el registro de la estación"
    return True, ""

def orden_iniciar_riego(id_estacion, limite, id_operario=OPERARIO_CENTRAL):
    ok, motivo = autorizar_riego(id_estacion, id_operario)
    if ok:
        ok = enviar_orden(id_estacion, f"REGAR#{id_estacion}#{id_operario}#{limite}")
        if not ok:
            motivo = "la estación dejó de estar registrada o no se pudo enviar la orden"
    if ok:
        log(f"[RIEGO] Autorizado en '{id_estacion}' para {id_operario} ({limite} s)")
    else:
        log(f"[RIEGO] Denegado en '{id_estacion}': {motivo}")
    auditar(
        "IRRIGATION_REQUEST", "AUTHORIZED" if ok else "DENIED",
        id_estacion, detalle="Solicitud de riego iniciada desde Central",
        actor_type="CENTRAL", source_ip=None,
        source_ip_status="not_applicable",
        source_ip_source="Central local action",
        details={
            "station_id": id_estacion,
            "operator_id": id_operario,
            "limit_seconds": limite,
            "reason": motivo if not ok else None,
            "order_delivered": bool(ok),
        },
    )
    return ok

def orden_bloquear(id_estacion):
    # La WS termina cualquier riego y pasa a Out of Service (naranja)
    estado_anterior = None
    try:
        with lock_estaciones:
            estacion = estaciones.get(id_estacion)
            if estacion is None:
                return False
            estado_anterior = estacion["estado"]
            with transaccion() as c:
                if not estacion_registrada_en(c, id_estacion):
                    log(f"[BLOQUEO] '{id_estacion}' no está registrada")
                    return False
                if estacion["estado"] == "OFFLINE":
                    log(f"[BLOQUEO] '{id_estacion}' está desconectada, no se puede bloquear")
                    return False
                nuevo_estado = "STOPPED" if estacion["estado"] in ("AVAILABLE", "WATERING") else estacion["estado"]
                if nuevo_estado != estacion["estado"]:
                    c.execute("UPDATE estaciones SET Status = ? WHERE ID = ?", (nuevo_estado, id_estacion))
            estacion["bloqueada"] = True
            estacion["estado"] = nuevo_estado
    except sqlite3.Error as e:
        log(f"[BLOQUEO] No se pudo verificar el registro de '{_limpiar(id_estacion)}' ({type(e).__name__})")
        auditar(
            "DATABASE_ERROR", "FAILED", id_estacion,
            detalle="No se pudo persistir el bloqueo de la estación",
            actor_type="CENTRAL", source_ip=None,
            source_ip_status="not_applicable",
            source_ip_source="Central local action",
            details={"error_type": type(e).__name__, "database_persisted": False},
        )
        return False
    log(f"[BLOQUEO] '{id_estacion}' bloqueada (Out of Service)")
    entregada = enviar_orden(id_estacion, f"BLOQUEAR#{id_estacion}")
    auditar(
        "WS_BLOCKED", "BLOCKED",
        id_estacion, detalle="Central bloqueó la estación",
        actor_type="CENTRAL", source_ip=None,
        source_ip_status="not_applicable",
        source_ip_source="Central local action",
        details={
            "previous_state": estado_anterior,
            "new_state": nuevo_estado,
            "order_delivered": bool(entregada),
        },
    )
    return entregada

def orden_activar(id_estacion):
    # La WS vuelve a estar ACTIVADA (verde)
    estado_anterior = None
    try:
        with lock_estaciones:
            estacion = estaciones.get(id_estacion)
            if estacion is None:
                return False
            estado_anterior = estacion["estado"]
            if estacion.get("clave_revocada", False):
                log(f"[ACTIVAR] '{id_estacion}' requiere una nueva autenticación tras la revocación")
                return False
            with transaccion() as c:
                if not estacion_registrada_en(c, id_estacion):
                    log(f"[ACTIVAR] '{id_estacion}' no está registrada")
                    return False
                if _alerta_climatica_activa(c, id_estacion):
                    log(f"[ACTIVAR] '{id_estacion}' mantiene una alerta climática activa")
                    return False
                if estacion["estado"] == "OFFLINE":
                    log(f"[ACTIVAR] '{id_estacion}' está desconectada, no se puede activar")
                    return False
                nuevo_estado = "AVAILABLE" if estacion["estado"] == "STOPPED" else estacion["estado"]
                if nuevo_estado != estacion["estado"]:
                    c.execute("UPDATE estaciones SET Status = ? WHERE ID = ?", (nuevo_estado, id_estacion))
            estacion["bloqueada"] = False
            estacion["estado"] = nuevo_estado
    except sqlite3.Error as e:
        log(f"[ACTIVAR] No se pudo verificar el registro de '{_limpiar(id_estacion)}' ({type(e).__name__})")
        auditar(
            "DATABASE_ERROR", "FAILED", id_estacion,
            detalle="No se pudo persistir la activación de la estación",
            actor_type="CENTRAL", source_ip=None,
            source_ip_status="not_applicable",
            source_ip_source="Central local action",
            details={"error_type": type(e).__name__, "database_persisted": False},
        )
        return False
    log(f"[ACTIVAR] '{id_estacion}' activada")
    entregada = enviar_orden(id_estacion, f"ACTIVAR#{id_estacion}")
    auditar(
        "WS_ACTIVATED", "ACTIVATED",
        id_estacion, detalle="Central activó la estación",
        actor_type="CENTRAL", source_ip=None,
        source_ip_status="not_applicable",
        source_ip_source="Central local action",
        details={
            "previous_state": estado_anterior,
            "new_state": "AVAILABLE" if estado_anterior == "STOPPED" else estado_anterior,
            "order_delivered": bool(entregada),
        },
    )
    return entregada

def aplicar_orden(id_estacion, funcion, *args):
    # Ejecuta la orden sobre una estación o sobre todas las conectadas
    if id_estacion == TODAS:
        with lock_estaciones:
            destino = [id for id, e in estaciones.items() if e["estado"] != "OFFLINE"]
        if not destino:
            log("[ORDEN] No hay ninguna estación conectada")
        for id in destino:
            funcion(id, *args)
    else:
        funcion(id_estacion, *args)

########## SOCKETS ##########

def dar_alta_estacion(id_estacion, ubicacion):
    # Alta de una WS nueva (desde el panel). Es independiente de la autenticación:
    # dar de alta solo la guarda en la BD; se conectará cuando arranque su monitor.
    # Devuelve (True, "") o (False, motivo).
    id_estacion = id_estacion.strip()
    if not id_estacion or '#' in id_estacion or ' ' in id_estacion:
        return False, "el ID no puede estar vacío ni tener espacios o '#'"
    if ubicacion not in ZONAS_SECTORES:
        return False, f"ubicación desconocida '{ubicacion}'"
    with lock_estaciones:
        if id_estacion in estaciones:
            return False, f"'{id_estacion}' ya está dada de alta ({estaciones[id_estacion]['ubicacion']})"
        estaciones[id_estacion] = {
            "id": id_estacion,
            "ubicacion": ubicacion,
            "sector": None,
            "estado": "OFFLINE",
            "bloqueada": False,
            "clave_revocada": False,
            "addr": None,
            "conn": None
        }
        guardar_estacion_bd(estaciones, id_estacion)
    log(f"[ALTA] Estación '{id_estacion}' dada de alta en {ubicacion}")
    return True, ""

class StationKeyError(Exception):
    """Error seguro de configuración o integridad al recuperar una clave de WS."""


def _material_claves_maestras():
    encoded = os.environ.get("WM_KEY_ENCRYPTION_KEY", "")
    try:
        master = base64.b64decode(encoded.encode("ascii"), altchars=b"-_", validate=True)
    except (UnicodeEncodeError, ValueError):
        raise StationKeyError("WM_KEY_ENCRYPTION_KEY no es Base64 válido") from None
    if len(master) != 32:
        raise StationKeyError("WM_KEY_ENCRYPTION_KEY debe codificar exactamente 32 bytes")

    salt = b"WaterManagement station key storage v1"
    encryption_key = HKDF(
        algorithm=SHA256(), length=32, salt=salt,
        info=b"station-key-encryption").derive(master)
    fingerprint_key = HKDF(
        algorithm=SHA256(), length=32, salt=salt,
        info=b"station-key-fingerprint").derive(master)
    return encryption_key, fingerprint_key


def _obtener_clave_estacion(conexion, id_estacion):
    encryption_key, fingerprint_key = _material_claves_maestras()
    aad = f"WM-STATION-KEY-V1#{id_estacion}".encode(FORMAT)
    fila = conexion.execute(
        "SELECT Nonce, Ciphertext, KeyFingerprint FROM station_keys WHERE StationID = ?",
        (id_estacion,)).fetchone()

    if fila is not None:
        try:
            nonce = bytes(fila[0])
            cifrada = bytes(fila[1])
            huella_guardada = bytes(fila[2])
            clave = AESGCM(encryption_key).decrypt(nonce, cifrada, aad)
        except (InvalidTag, TypeError, ValueError):
            raise StationKeyError("no se pudo verificar la clave persistida") from None
        huella = hmac.new(fingerprint_key, clave, hashlib.sha256).digest()
        if len(clave) != 32 or not hmac.compare_digest(huella, huella_guardada):
            raise StationKeyError("la clave persistida no es íntegra")
        return clave

    while True:
        clave = secrets.token_bytes(32)
        huella = hmac.new(fingerprint_key, clave, hashlib.sha256).digest()
        repetida = conexion.execute(
            "SELECT 1 FROM station_keys WHERE KeyFingerprint = ?", (huella,)).fetchone()
        if repetida is None:
            break

    nonce = secrets.token_bytes(12)
    cifrada = AESGCM(encryption_key).encrypt(nonce, clave, aad)
    conexion.execute(
        """INSERT INTO station_keys (StationID, Nonce, Ciphertext, KeyFingerprint)
           VALUES (?, ?, ?, ?)""",
        (id_estacion, nonce, cifrada, huella))
    return clave


def _obtener_sesion_criptografica(conexion, id_estacion, rotar=False):
        fila = conexion.execute(
            "SELECT SessionID FROM wm_station_crypto_sessions WHERE StationID = ?",
            (id_estacion,),
        ).fetchone()
        if fila is None:
            conexion.execute(
                "INSERT INTO wm_station_crypto_sessions (StationID, SessionID) VALUES (?, 1)",
                (id_estacion,),
            )
            return 1
        session_id = fila[0] + (1 if rotar else 0)
        if rotar:
            conexion.execute(
                "UPDATE wm_station_crypto_sessions SET SessionID = ? WHERE StationID = ?",
                (session_id, id_estacion),
            )
        return session_id


def _sesion_criptografica_vigente(conexion, id_estacion, session_id,
                                      permitir_deregistrada=False):
        fila = conexion.execute(
            """SELECT e.RegistryStatus, s.SessionID
               FROM estaciones e
               JOIN wm_station_crypto_sessions s ON s.StationID = e.ID
               WHERE e.ID = ?""",
            (id_estacion,),
        ).fetchone()
        if fila is None or str(fila[1]) != str(session_id) or not estacion_tiene_clave(
                conexion, id_estacion):
            return False
        estados_permitidos = ("REGISTERED", "DEREGISTERED") if permitir_deregistrada else ("REGISTERED",)
        return fila[0] in estados_permitidos


def _activar_socket_cifrado(conn, id_estacion, clave, session_id):
        with secure_sockets_lock:
            secure_sockets[conn] = {
                "station": id_estacion,
                "key": clave,
                "session": str(session_id),
                "channel": "tcp:central-monitor",
                "send_direction": "central->monitor",
                "receive_direction": "monitor->central",
            }


def _socket_cifrado(conn):
        with secure_sockets_lock:
            return secure_sockets.get(conn)


def _desactivar_socket_cifrado(conn):
        with secure_sockets_lock:
            secure_sockets.pop(conn, None)


def estaciones_con_clave():
    conexion = sqlite3.connect(DB_PATH)
    try:
        filas = conexion.execute("""
            SELECT e.ID
            FROM estaciones e
            JOIN station_keys k ON k.StationID = e.ID
            WHERE e.RegistryStatus = 'REGISTERED'
            ORDER BY e.ID
        """).fetchall()
        return [fila[0] for fila in filas]
    finally:
        conexion.close()


def _cerrar_socket_revocado(conn):
    # Solo se corta la conexión (shutdown): el hilo de handle_client, que es el dueño del
    # socket, ve el fin de la conexión y lo cierra él en su finally. Si se cerrara aquí
    # (close desde otro hilo), el sistema reutiliza el descriptor para el siguiente fichero
    # que se abre (la BD) y el hilo de la estación, que sigue usando "su" socket TLS,
    # escribiría dentro de la base de datos ("file is not a database").
    # socket.socket.shutdown actúa sobre el descriptor sin tocar el estado TLS del objeto.
    if conn is None:
        return
    try:
        socket.socket.shutdown(conn, socket.SHUT_RDWR)
    except OSError:
        pass


def revocar_clave_estacion(id_estacion):
    id_estacion = id_estacion.strip() if isinstance(id_estacion, str) else ""
    if not id_estacion:
        auditar(
            "KEY_REVOCATION", "FAILED", detalle="Identificador de estación no válido",
            actor_type="CENTRAL", source_ip=None,
            source_ip_status="not_applicable",
            source_ip_source="Central local action",
            details={"result_code": "INVALID_STATION_ID"},
        )
        return False, "Selecciona un identificador de estación válido."

    socket_a_cerrar = None
    error_bd = None
    rechazo = None
    fila = None
    estacion_ip = None
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        if estacion is not None:
            estacion_ip = _ip_origen(estacion.get("addr"))
        try:
            with transaccion() as c:
                fila = c.execute(
                    """SELECT RegistryStatus, Location, Sector, Status
                       FROM estaciones WHERE ID = ?""",
                    (id_estacion,)).fetchone()
                if fila is None:
                    rechazo = "NOT_FOUND"
                elif fila[0] != "REGISTERED":
                    rechazo = "NOT_REGISTERED"
                elif not estacion_tiene_clave(c, id_estacion):
                    rechazo = "NO_ACTIVE_KEY"
                else:
                    borrada = c.execute(
                        "DELETE FROM station_keys WHERE StationID = ?", (id_estacion,))
                    if borrada.rowcount != 1:
                        raise sqlite3.DatabaseError("No se pudo eliminar la clave")
                    actualizada = c.execute(
                        """UPDATE estaciones
                           SET Status = 'STOPPED', Flow = NULL, Accum = NULL, Operator = NULL
                           WHERE ID = ? AND RegistryStatus = 'REGISTERED'""",
                        (id_estacion,))
                    if actualizada.rowcount != 1:
                        raise sqlite3.DatabaseError("No se pudo dejar la estación fuera de servicio")

            if rechazo is None:
                if estacion is None:
                    estacion = {
                        "id": id_estacion,
                        "ubicacion": fila[1],
                        "sector": _parsear_sector(fila[2]),
                        "estado": "STOPPED",
                        "bloqueada": False,
                        "clave_revocada": True,
                        "addr": None,
                        "conn": None,
                        "flow": None,
                        "accum": None,
                        "operator": None,
                        "inicio": None,
                    }
                    estaciones[id_estacion] = estacion
                else:
                    socket_a_cerrar = estacion.get("conn")
                    estaba_regando = estacion.get("estado") == "WATERING"
                    estacion["estado"] = "STOPPED"
                    estacion["bloqueada"] = False
                    estacion["clave_revocada"] = True
                    estacion["conn"] = None
                    estacion["addr"] = None
                    if estaba_regando:
                        riego_interrumpido(estacion, "REVOCACION")
                    else:
                        estacion["flow"] = estacion["accum"] = None
                        estacion["operator"] = estacion["inicio"] = None
        except sqlite3.Error as error:
            error_bd = error
            if estacion is not None:
                socket_a_cerrar = estacion.get("conn")
                estaba_regando = estacion.get("estado") == "WATERING"
                estacion["estado"] = "STOPPED"
                estacion["bloqueada"] = False
                estacion["clave_revocada"] = True
                estacion["conn"] = None
                estacion["addr"] = None
                if estaba_regando:
                    riego_interrumpido(estacion, "REVOCACION")
                else:
                    estacion["flow"] = estacion["accum"] = None
                    estacion["operator"] = estacion["inicio"] = None

    _cerrar_socket_revocado(socket_a_cerrar)
    if error_bd is not None:
        log(f"[REVOCACION] No se pudo completar para '{_limpiar(id_estacion)}' ({type(error_bd).__name__}); sesión invalidada localmente")
        auditar(
            "KEY_REVOCATION", "ERROR", id_estacion,
            detalle="Error de base de datos durante la revocación",
            actor_type="CENTRAL", source_ip=None,
            source_ip_status="not_applicable",
            source_ip_source="Central local action",
            details={"error_type": type(error_bd).__name__},
        )
        return False, "Error de base de datos. Se ha cerrado la sesión activa; inténtalo de nuevo."
    if rechazo is not None:
        mensaje, codigo = {
            "NOT_FOUND": ("No existe una estación con ese identificador.", "NOT_FOUND"),
            "NOT_REGISTERED": ("La estación no está registrada actualmente.", "NOT_REGISTERED"),
            "NO_ACTIVE_KEY": ("La estación no tiene una clave simétrica que revocar.", "NO_ACTIVE_KEY"),
        }[rechazo]
        auditar(
            "KEY_REVOCATION", "REJECTED", id_estacion,
            detalle=mensaje, actor_type="CENTRAL", source_ip=None,
            source_ip_status="not_applicable",
            source_ip_source="Central local action",
            details={"result_code": codigo},
        )
        return False, mensaje

    log(f"[REVOCACION] Clave de '{_limpiar(id_estacion)}' revocada; estación fuera de servicio")
    auditar(
        "KEY_REVOCATION", "SUCCEEDED", id_estacion,
        detalle="Clave revocada y estación puesta fuera de servicio",
        actor_type="CENTRAL", source_ip=None,
        source_ip_status="not_applicable",
        source_ip_source="Central local action",
        details={
            "previous_state": fila[3],
            "new_state": "STOPPED",
            "station_ip": estacion_ip,
        },
    )
    return True, "Clave revocada y estación puesta fuera de servicio."


CONSULTA_REGISTRO = "SELECT Location, Sector, RegistryStatus, CredentialHash FROM estaciones WHERE ID = ?"

def _comprobar_identidad(fila, ubicacion, credencial):
    # Devuelve (ok, código para la auditoría, motivo que ve el monitor).
    # Al monitor nunca se le dice si la estación no existe, está de baja o falló la credencial.
    if fila is None:
        return False, "ESTACION_DESCONOCIDA", "autenticación no válida"
    if fila[2] == "DEREGISTERED":
        return False, "ESTACION_DE_BAJA", "autenticación no válida"
    if fila[2] != "REGISTERED" or not isinstance(fila[3], str) or not fila[3]:
        return False, "ESTACION_NO_REGISTRADA", "autenticación no válida"
    credential_hash = hashlib.sha256(credencial.encode(FORMAT)).hexdigest()
    if not hmac.compare_digest(credential_hash, fila[3]):
        return False, "CREDENCIAL_INCORRECTA", "autenticación no válida"
    if ubicacion != fila[0]:
        return False, "UBICACION_INCORRECTA", "ubicación no válida"
    return True, "", ""

MOTIVO_CLAVE_REVOCADA = "CLAVE_REVOCADA"


def registrar_estacion(
        id_estacion, ubicacion, credencial, conn, addr, sector_idx=None, devolver_clave=False,
        renovar=False):
    # La identidad se valida contra Registry antes de marcar la estación conectada.
    # Cada intento, correcto o fallido, queda en la auditoría (sin credenciales).
    # renovar=True (comando RENOVAR, opción 3 del monitor) es lo único que restaura
    # una clave revocada: un REGISTER normal se rechaza con CLAVE_REVOCADA.
    with lock_estaciones:
        estacion_previa = estaciones.get(id_estacion)
        clave_restaurada = bool(
            estacion_previa is not None
            and estacion_previa.get("clave_revocada", False))
    ok, motivo, codigo, clave = _registrar_estacion(
        id_estacion, ubicacion, credencial, conn, addr, sector_idx, renovar)
    # La auditoría se escribe fuera de la transacción y del lock de estaciones
    auditar(
        "WS_AUTHENTICATION",
        "SUCCEEDED" if ok else "FAILED",
        id_estacion,
        addr,
        "Autenticación de estación completada" if ok else "Autenticación rechazada",
        actor_type="WS",
        details={
            "key_restored": bool(ok and clave_restaurada),
            "result_code": "OK" if ok else codigo,
            "request_kind": "RENOVAR" if renovar else "REGISTER",
        },
    )
    if devolver_clave:
        return ok, motivo, clave
    return ok, motivo

def _registrar_estacion(id_estacion, ubicacion, credencial, conn, addr, sector_idx, renovar=False):
    # Primera comprobación, sin bloquear nada: descarta rápido a quien no está registrado
    conexion = sqlite3.connect(DB_PATH)
    try:
        fila = conexion.execute(CONSULTA_REGISTRO, (id_estacion,)).fetchone()
    finally:
        conexion.close()
    ok, codigo, motivo = _comprobar_identidad(fila, ubicacion, credencial)
    if not ok:
        return False, motivo, codigo, None

    # Comprobación definitiva: la validación, el alta de la sesión en memoria y el cambio de
    # estado en la BD ocurren con la escritura de SQLite cogida (BEGIN IMMEDIATE). Una baja de
    # Registry usa la misma escritura, así que o se confirma antes de esta comprobación (y se
    # rechaza) o después de que la sesión ya exista (y la revalidación de handle_client la corta).
    with lock_estaciones:
        conexion = sqlite3.connect(DB_PATH)
        cargada_ahora = False
        anterior = None
        try:
            conexion.execute("BEGIN IMMEDIATE")
            fila = conexion.execute(CONSULTA_REGISTRO, (id_estacion,)).fetchone()
            ok, codigo, motivo = _comprobar_identidad(fila, ubicacion, credencial)
            if not ok:
                conexion.rollback()
                return False, motivo, codigo, None

            ubicacion_registrada, sector_raw = fila[0], fila[1]
            estacion_previa = estaciones.get(id_estacion)
            clave_existente = estacion_tiene_clave(conexion, id_estacion)
            session_existente = conexion.execute(
                "SELECT 1 FROM wm_station_crypto_sessions WHERE StationID = ?",
                (id_estacion,),
            ).fetchone() is not None
            # Revocada = tiene sesión criptográfica pero se le borró la clave. Si el Registry
            # le ha dado un alta nueva, borra su sesión y deja de contar como revocada.
            rotar_sesion = session_existente and (
                (estacion_previa is not None
                 and estacion_previa.get("clave_revocada", False))
                or not clave_existente
            )
            if rotar_sesion and not renovar:
                # Clave revocada: la WS sigue fuera de servicio hasta que su monitor
                # pida expresamente una clave nueva (RENOVAR, opción 3 del menú)
                conexion.rollback()
                return False, MOTIVO_CLAVE_REVOCADA, MOTIVO_CLAVE_REVOCADA, None
            if estacion_previa is not None and estacion_previa.get("clave_revocada", False):
                conexion.execute("DELETE FROM station_keys WHERE StationID = ?", (id_estacion,))
            session_id = _obtener_sesion_criptografica(
                conexion, id_estacion, rotar=rotar_sesion)
            clave = _obtener_clave_estacion(conexion, id_estacion)
            cargada_ahora = id_estacion not in estaciones
            if cargada_ahora:
                estaciones[id_estacion] = {
                    "id": id_estacion,
                    "ubicacion": ubicacion_registrada,
                    "sector": _parsear_sector(sector_raw),
                    "estado": "OFFLINE",
                    "bloqueada": False,
                    "clave_revocada": False,
                    "crypto_session_id": session_id,
                    "addr": None,
                    "conn": None,
                }

            estacion_actual = estaciones[id_estacion]
            rechazo = None
            sec = None
            if estacion_actual["conn"] is not None:
                rechazo = ("la WS ya está conectada", "YA_CONECTADA")
            else:
                # Manda el Registry: si se dio de alta de nuevo en otra ubicación, la
                # memoria de la Central se pone al día en vez de rechazarla
                if estacion_actual["ubicacion"] != ubicacion_registrada:
                    estacion_actual["ubicacion"] = ubicacion_registrada
                    estacion_actual["sector"] = None
                sec = asignar_sector(id_estacion, ubicacion, sector_idx)
                if sec is None:
                    rechazo = (f"no quedan sectores libres en {ubicacion}", "SIN_SECTORES")
            if rechazo is not None:
                if cargada_ahora:
                    del estaciones[id_estacion]
                conexion.rollback()
                return False, rechazo[0], rechazo[1], None

            # Si la central la había bloqueado, sigue bloqueada al reconectarse
            bloqueada = estacion_actual["bloqueada"]
            alerta_climatica = conexion.execute(
                "SELECT 1 FROM wm_weather_alerts WHERE StationID = ?",
                (id_estacion,),
            ).fetchone() is not None
            anterior = estacion_actual
            estaciones[id_estacion] = {
                "id": id_estacion,
                "ubicacion": ubicacion,
                "sector": sec,
                "estado": "STOPPED" if bloqueada or alerta_climatica else "AVAILABLE",
                "bloqueada": bloqueada,
                "clave_revocada": False,
                "crypto_session_id": session_id,
                "addr": addr,
                "conn": conn,
                "riego_pendiente": False,
            }
            conexion.execute(
                "UPDATE estaciones SET Status = ?, Location = ?, Sector = ? WHERE ID = ?",
                (estaciones[id_estacion]["estado"], ubicacion, f"{sec[0]},{sec[1]}", id_estacion))
            conexion.commit()
            return True, "", "", clave
        except BaseException:
            # Si algo falla antes de confirmar, la memoria vuelve a como estaba
            if cargada_ahora:
                estaciones.pop(id_estacion, None)
            elif anterior is not None:
                estaciones[id_estacion] = anterior
            conexion.rollback()
            raise
        finally:
            conexion.close()

def cambiar_estado_monitor(id_estacion, nuevo_estado, conn):
    # La identidad del socket y Registry se comprueban dentro de la misma sección
    # serializada que persiste el cambio de estado.
    rechazo = None
    error_bd = None
    estado_anterior = None
    addr = None
    aplicar_bloqueo_climatico = False
    requested_state = nuevo_estado
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        if estacion is None or estacion.get("conn") is not conn:
            rechazo = "SESION_NO_PROPIETARIA"
        elif estacion.get("clave_revocada", False):
            rechazo = "CLAVE_REVOCADA"
        else:
            addr = estacion.get("addr")
            try:
                with transaccion() as c:
                    if not estacion_registrada_en(c, id_estacion):
                        rechazo = "ESTACION_DE_BAJA"
                    elif not estacion_tiene_clave(c, id_estacion):
                        rechazo = "CLAVE_REVOCADA"
                    else:
                        if nuevo_estado == "AVAILABLE" and estacion["bloqueada"]:
                            nuevo_estado = "STOPPED"
                        if (
                            nuevo_estado == "AVAILABLE"
                            and _alerta_climatica_activa(c, id_estacion)
                            and not estacion.get("riego_pendiente", False)
                            and c.execute(
                                "SELECT 1 FROM riegos WHERE Estacion = ? AND Fin IS NULL",
                                (id_estacion,),
                            ).fetchone() is None
                        ):
                            nuevo_estado = "STOPPED"
                            if not estacion["bloqueada"]:
                                c.execute(
                                    "UPDATE wm_weather_alerts SET BlockApplied = 1 WHERE StationID = ?",
                                    (id_estacion,),
                                )
                                aplicar_bloqueo_climatico = True
                        estado_anterior = estacion["estado"]
                        c.execute(
                            "UPDATE estaciones SET Status = ? WHERE ID = ?",
                            (nuevo_estado, id_estacion))
                if rechazo is None:
                    estacion["estado"] = nuevo_estado
                    if estado_anterior == "WATERING" and nuevo_estado == "LEAK":
                        riego_interrumpido(estacion, "AVERIA")
            except sqlite3.Error as e:
                error_bd = e

    if rechazo is not None:
        log(f"[AUTH] ESTADO de '{_limpiar(id_estacion)}' rechazado ({rechazo})")
        auditar(
            "SECURITY_REJECTION", "REJECTED", id_estacion, addr,
            "Cambio de estado rechazado",
            actor_type="WS",
            details={"result_code": rechazo, "new_state": requested_state},
        )
        return None
    if error_bd is not None:
        log(f"[AUTH] No se pudo aplicar ESTADO de '{_limpiar(id_estacion)}' ({type(error_bd).__name__})")
        auditar(
            "DATABASE_ERROR", "FAILED", id_estacion, addr,
            "No se pudo persistir el cambio de estado de la estación",
            actor_type="WS",
            details={
                "error_type": type(error_bd).__name__,
                "new_state": requested_state,
                "database_persisted": False,
            },
        )
        return None

    event_type = "WS_INCIDENT" if nuevo_estado == "LEAK" else "WS_STATE_CHANGED"
    _auditar_evento_ws(
        id_estacion, event_type, "CHANGED",
        "La estación notificó un cambio de estado" if event_type == "WS_STATE_CHANGED"
        else "La estación notificó una incidencia de fuga",
        addr=addr,
        details={"previous_state": estado_anterior, "new_state": nuevo_estado},
    )
    if estado_anterior == "WATERING" and nuevo_estado == "LEAK":
        log(f"[AVERÍA] Fuga o engine caído en '{id_estacion}' durante un riego: se espera su RIEGO_FIN")
    # Fuga resuelta en una estación bloqueada: el engine puede haberse reiniciado
    # (se pierde el bloqueo que tenía en memoria), así que se repite la orden después del commit.
    if estado_anterior == "LEAK" and nuevo_estado == "STOPPED":
        enviar_orden(id_estacion, f"BLOQUEAR#{id_estacion}")
    elif aplicar_bloqueo_climatico:
        enviar_orden(id_estacion, f"BLOQUEAR#{id_estacion}")
    return nuevo_estado

def desconectar_estacion(id_estacion, conn):
    # Solo desconecta la sesión de ESTA conexión. Es idempotente y una conexión antigua
    # (o una que ya se limpió) nunca puede desconectar a la sesión nueva de la estación.
    # Devuelve True si ha desconectado algo.
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        if conn is None or estacion is None or estacion.get("conn") is not conn:
            return False
        estado_anterior = estacion["estado"]
        addr = estacion.get("addr")
        estacion["estado"] = "OFFLINE"
        estacion["conn"] = None
        estacion["addr"] = None
        # Si estaba regando ya no se puede monitorizar: el engine, al perder el
        # monitor, corta el riego y manda su RIEGO_FIN; si no llega, lo cierra la central
        if estado_anterior == "WATERING":
            riego_interrumpido(estacion, "DESCONEXION")
        else:
            estacion["flow"] = estacion["accum"] = estacion["operator"] = estacion["inicio"] = None
        database_persisted = True
        error_bd = None
        try:
            modificar_estado(id_estacion, "OFFLINE")
        except sqlite3.Error as e:
            database_persisted = False
            error_bd = e
            log(f"[BD] ERROR: no se pudo guardar OFFLINE de '{id_estacion}' ({type(e).__name__})")
    _auditar_evento_ws(
        id_estacion,
        "DATABASE_ERROR" if error_bd else "WS_DISCONNECTED",
        "FAILED" if error_bd else "DISCONNECTED",
        "No se pudo persistir la desconexión de la estación" if error_bd
        else "La estación se desconectó",
        addr=addr,
        details={
            "previous_state": estado_anterior,
            "new_state": "OFFLINE",
            "database_persisted": database_persisted,
            "error_type": type(error_bd).__name__ if error_bd else None,
        },
    )
    return True

def sesion_vigente(id_estacion, conn):
    # La baja de Registry, la revocación y esta validación se serializan con BEGIN IMMEDIATE.
    # Las mutaciones vuelven a verificar propiedad y clave en su transacción.
    error_bd = None
    registrada = False
    tiene_clave = False
    clave_revocada = False
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        propia = estacion is not None and estacion.get("conn") is conn
        addr = estacion.get("addr") if estacion is not None else None
        clave_revocada = estacion.get("clave_revocada", False) if estacion is not None else True
        if not propia:
            return False
        try:
            with transaccion() as c:
                registrada = estacion_registrada_en(c, id_estacion)
                tiene_clave = estacion_tiene_clave(c, id_estacion)
        except sqlite3.Error as e:
            error_bd = e

    if error_bd is not None:
        # No se mantiene una sesión autenticada si no se puede volver a verificar Registry.
        log(f"[AUTH] No se pudo revalidar a '{_limpiar(id_estacion)}' ({type(error_bd).__name__}); se cierra la sesión")
        auditar("SESION_REVOCADA", "ERROR", id_estacion, addr, "ERROR_BD")
        return False
    if not registrada or not tiene_clave or clave_revocada:
        motivo = "CLAVE_REVOCADA" if not tiene_clave or clave_revocada else "ESTACION_DE_BAJA"
        log(f"[AUTH] Sesión de '{_limpiar(id_estacion)}' invalidada ({motivo})")
        auditar("SESION_REVOCADA", "BLOQUEADA", id_estacion, addr, motivo)
        return False
    return True

def mostrar_bd_seguro():
    try:
        mostrar_bd()
    except sqlite3.Error:
        print("[BD] No se pudo mostrar el estado de las estaciones")


def enviar_ack_registro(conn, id_estacion, clave):
    # La revisión y el envío se serializan con la revocación. La transacción termina
    # antes de la escritura de red; el lock evita que la clave se revoque antes del ACK.
    with lock_estaciones:
        estacion = estaciones.get(id_estacion)
        if (
            estacion is None
            or estacion.get("conn") is not conn
            or estacion.get("clave_revocada", False)
        ):
            return False
        try:
            with transaccion() as c:
                if (
                    not estacion_registrada_en(c, id_estacion)
                    or not estacion_tiene_clave(c, id_estacion)
                ):
                    return False
        except sqlite3.Error:
            return False

        session_id = estacion.get("crypto_session_id")
        if session_id is None:
            with transaccion() as c:
                fila = c.execute(
                    "SELECT SessionID FROM wm_station_crypto_sessions WHERE StationID = ?",
                    (id_estacion,),
                ).fetchone()
            if fila is None:
                return False
            session_id = fila[0]
        clave_codificada = base64.urlsafe_b64encode(clave).decode("ascii")
        send_msg(
            conn,
            f"ACK#REGISTER_OK#{id_estacion}#{clave_codificada}#{session_id}",
        )
        _activar_socket_cifrado(conn, id_estacion, clave, session_id)
        return True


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


def send_msg(sock, msg):
    # Los mensajes iniciales de autenticación viajan dentro de TLS. Tras el ACK
    # cada trama de aplicación lleva un sobre AEAD además del framing existente.
    secure = _socket_cifrado(sock)
    if secure is not None:
        if _es_sobre_cifrado(msg):
            raise wm_security.MessageSecurityError(
                "refusing to encrypt an already-encrypted TCP message")
        sequence = wm_security.next_sequence(
            DB_PATH, secure["station"], secure["session"],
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


def receive_msg(sock):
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
                    if _es_sobre_cifrado(msg):
                        raise wm_security.MessageSecurityError(
                            "nested encrypted TCP payload")
                    if not wm_security.mark_message_seen(
                            DB_PATH, secure["station"], secure["session"],
                            secure["channel"], secure["receive_direction"],
                            envelope["message_id"], envelope["sequence"]):
                        raise wm_security.MessageSecurityError(
                            "replayed encrypted message")
                return msg
            except UnicodeDecodeError:
                pass
        sock.sendall(NACK)
    raise ConnectionError(f"{MAX_REINTENTOS} tramas corruptas seguidas")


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


def atender_mensaje(conn, addr, msg, id_estacion_actual):
    # Procesa un mensaje del monitor y le responde.
    # Devuelve (id de la estación de esta conexión, si la conexión sigue abierta)
    partes = msg.split('#')
    comando = partes[0]

    if id_estacion_actual is None:
        # REGISTER#id#ubicacion#credencial: autenticación normal.
        # RENOVAR#id#ubicacion#credencial: igual, pero pide clave nueva si estaba revocada.
        if (
            comando not in ("REGISTER", "RENOVAR")
            or len(partes) not in (4, 5)
            or not all(partes[1:4])
            or (len(partes) == 5 and not partes[4].isdigit())
        ):
            print("[AUTH] Solicitud de autenticación no válida; conexión rechazada")
            auditar("AUTENTICACION", "FALLIDA", None, addr, "SOLICITUD_NO_VALIDA")
            send_msg(conn, "NACK#AUTH_KO")
            return None, False

        id_estacion, ubicacion, credencial = partes[1:4]
        sector_idx = int(partes[4]) if len(partes) == 5 else None
        try:
            ok, motivo, clave = registrar_estacion(
                id_estacion, ubicacion, credencial, conn, addr, sector_idx,
                devolver_clave=True, renovar=comando == "RENOVAR"
            )
        except (sqlite3.Error, StationKeyError) as e:
            print("[AUTH] No se pudo completar la autenticación; conexión rechazada")
            detalle = "ERROR_BD" if isinstance(e, sqlite3.Error) else "ERROR_CLAVE"
            auditar("AUTENTICACION", "FALLIDA", id_estacion, addr, detalle)
            send_msg(conn, "NACK#AUTH_KO")
            return None, False

        if ok:
            log(f"[AUTH] Estación '{id_estacion}' autenticada desde {addr}")
            # La sesión ya está registrada pero handle_client todavía no conoce el ID: si algo
            # falla a partir de aquí (por ejemplo no se puede entregar el ACK) se limpia aquí
            try:
                if not enviar_ack_registro(conn, id_estacion, clave):
                    desconectar_estacion(id_estacion, conn)
                    send_msg(conn, "NACK#AUTH_KO")
                    return None, False
                mostrar_bd_seguro()
                # El engine reiniciado debe recuperar bloqueos manuales y climáticos.
                with lock_estaciones:
                    estacion_actual = estaciones[id_estacion]
                    bloqueada = estacion_actual["bloqueada"]
                    with transaccion() as c:
                        alerta_activa = _alerta_climatica_activa(c, id_estacion)
                        riego_abierto = c.execute(
                            "SELECT 1 FROM riegos WHERE Estacion = ? AND Fin IS NULL",
                            (id_estacion,),
                        ).fetchone() is not None
                        if alerta_activa and not bloqueada and not riego_abierto:
                            c.execute(
                                "UPDATE wm_weather_alerts SET BlockApplied = 1 WHERE StationID = ?",
                                (id_estacion,),
                            )
                if bloqueada or (alerta_activa and not riego_abierto):
                    enviar_orden(id_estacion, f"BLOQUEAR#{id_estacion}")
            except BaseException:
                if desconectar_estacion(id_estacion, conn):
                    auditar("SESION_ABORTADA", "ERROR", id_estacion, addr, "ACK_NO_ENTREGADO")
                raise
            return id_estacion, True

        if motivo == MOTIVO_CLAVE_REVOCADA:
            # La credencial es buena (ya se ha comprobado): se le puede decir el motivo
            log(f"[AUTH] '{_limpiar(id_estacion)}' tiene la clave revocada: sigue fuera de servicio hasta que pida una nueva")
            send_msg(conn, f"NACK#AUTH_KO#{MOTIVO_CLAVE_REVOCADA}")
            return None, False
        print("[AUTH] Estación rechazada")
        send_msg(conn, "NACK#AUTH_KO")
        return None, False

    if comando == "PING":
        # Latido del monitor: solo sirve para saber que la conexión sigue viva
        send_msg(conn, f"ACK#PONG#{id_estacion_actual}")

    elif comando == "ESTADO" and len(partes) >= 3:
        id_estacion = partes[1]
        nuevo_estado = partes[2]

        # Un monitor solo puede cambiar el estado de su propia estación
        if id_estacion == id_estacion_actual and nuevo_estado in ESTADOS_WS:
            estado_final = cambiar_estado_monitor(id_estacion, nuevo_estado, conn)
            if estado_final is None:
                send_msg(conn, f"NACK#ESTADO_KO#{id_estacion}")
                return id_estacion_actual, False
            log(f"[ESTADO] Estación '{id_estacion}' -> {estado_final}")
            send_msg(conn, f"ACK#ESTADO_OK#{id_estacion}#{estado_final}")
            mostrar_bd_seguro()
        else:
            print("[ESTADO] Mensaje de estado no válido")
            auditar(
                "SECURITY_REJECTION", "REJECTED", id_estacion_actual, addr,
                "Mensaje de cambio de estado no válido",
                actor_type="WS" if id_estacion_actual else "UNKNOWN",
                details={"result_code": "INVALID_STATE_MESSAGE"},
            )
            send_msg(conn, f"NACK#ESTADO_KO#{id_estacion}")

    elif comando == "REGISTER":
        send_msg(conn, f"NACK#REGISTER_KO#{id_estacion_actual}#Esta conexión ya está registrada")

    else:
        print(f"[CENTRAL] Mensaje recibido de [{id_estacion_actual}]")
        send_msg(conn, f"ACK#OK#Recibido: {msg}")

    return id_estacion_actual, True

def cerrar_conexion(conn, id_estacion):
    # Limpieza de una conexión, pase lo que pase: la estación se desconecta SOLO si la sesión
    # sigue siendo la de esta conexión y el socket se cierra aunque la limpieza falle.
    try:
        if id_estacion is not None and desconectar_estacion(id_estacion, conn):
            log(f"[DESCONEXION] Estación '{id_estacion}' marcada como OFFLINE")
            mostrar_bd_seguro()
    except Exception as e:
        log(f"[CONEXION] ERROR al limpiar la sesión de '{id_estacion}' ({type(e).__name__})")
    finally:
        _desactivar_socket_cifrado(conn)
        despedirse(conn)

def handle_client(conn, addr):
    print(f"[NUEVA CONEXION] {addr} connected.")

    raw_conn = conn
    try:
        conn.settimeout(5)
        conn = wm_security.tls_server_context(
            "WM_CENTRAL_TLS_CERTFILE", "WM_CENTRAL_TLS_KEYFILE"
        ).wrap_socket(conn, server_side=True)
    except (OSError, RuntimeError, ssl.SSLError) as error:
        try:
            raw_conn.close()
        except OSError:
            pass
        log(f"[TLS] Handshake de Central rechazado ({type(error).__name__})")
        auditar(
            "SECURITY_ERROR", "TLS_HANDSHAKE_REJECTED", detalle="Handshake TLS rechazado",
            actor_type="UNKNOWN", addr=addr,
            details={"error_type": type(error).__name__},
        )
        return

    # Con el timeout, una estación que deja de enviar PING (red caída, PC apagado
    # sin cerrar el socket...) se detecta y pasa a OFFLINE
    conn.settimeout(TIMEOUT_MONITOR)
    id_estacion_actual = None
    connected = True

    # try/finally: pase lo que pase (FIN, corte, excepción) la estación queda OFFLINE
    try:
        if not aceptar_saludo(conn):
            print(f"[HANDSHAKE] {addr} no ha empezado con ENQ, se cierra la conexión")
            auditar("AUTENTICACION", "FALLIDA", None, addr, "HANDSHAKE_NO_VALIDO")
            connected = False

        while connected:
            try:
                msg = receive_msg(conn)
            except socket.timeout:
                log(f"[LATIDO] Sin noticias de '{id_estacion_actual or addr}' en {TIMEOUT_MONITOR}s")
                msg = None

            if msg is None:
                connected = False
            elif msg == FIN:
                connected = False
                print(f"[FIN] La estación '{id_estacion_actual}' ha enviado FIN")
            elif id_estacion_actual is not None and not sesion_vigente(id_estacion_actual, conn):
                # Puerta de entrada; las operaciones que mutan estado revalidan también
                # dentro de su transacción para cerrar la carrera con Registry.
                connected = False
            else:
                id_estacion_actual, connected = atender_mensaje(conn, addr, msg, id_estacion_actual)
    except OSError as e:  # conexión cortada, reseteada o demasiadas tramas corruptas
        print(f"[CONEXION] Error con {id_estacion_actual or addr}: {e}")
        auditar(
            "COMMUNICATION_ERROR", "FAILED", id_estacion_actual, addr,
            "Error de comunicación con la estación",
            actor_type="WS" if id_estacion_actual else "UNKNOWN",
            details={"error_type": type(e).__name__},
        )
    except sqlite3.Error as e:
        print("[BD] Error al procesar una conexión de estación")
        auditar(
            "DATABASE_ERROR", "FAILED", id_estacion_actual, addr,
            "Error de base de datos al procesar la conexión de estación",
            actor_type="WS" if id_estacion_actual else "UNKNOWN",
            details={
                "error_type": type(e).__name__,
                "database_persisted": False,
            },
        )
    except Exception as e:  # cualquier otro fallo: la sesión se limpia igual en el finally
        log(f"[CONEXION] ERROR inesperado con {id_estacion_actual or addr} ({type(e).__name__})")
        auditar(
            "PROCESSING_ERROR", "FAILED", id_estacion_actual, addr,
            "Error inesperado procesando mensajes de la estación",
            actor_type="WS" if id_estacion_actual else "UNKNOWN",
            details={"error_type": type(e).__name__},
        )
    finally:
        cerrar_conexion(conn, id_estacion_actual)


def start(server, ip, port):
    server.listen()
    print(f"[LISTENING] Servidor a la escucha en {ip}:{port}")
    while True:
        conn, addr = server.accept()
        thread = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
        thread.start()
        print(f"[CONEXIONES ACTIVAS] {threading.active_count() - 2}")

########## PANEL ##########

# Paleta del panel
C_FONDO = "#eef1f5"         # fondo de la ventana
C_TARJETA = "#ffffff"       # fondo de las tarjetas
C_BORDE = "#d9dee5"
C_CABECERA = "#1b2a3a"      # barra superior
C_TEXTO = "#1f2933"
C_TEXTO_SUAVE = "#6b7785"
C_ACENTO = "#1e88e5"
FUENTE = "Segoe UI"

# Color del texto de cada estado en la tabla (el fondo sale de COLOR_ESTADO)
TEXTO_COLOR_ESTADO = {
    "AVAILABLE": "#1b5e20",
    "WATERING": "#ffffff",
    "WATERING_OFF": "#1b5e20",
    "LEAK": "#ffffff",
    "STOPPED": "#4e2a00",
    "OFFLINE": "#5f6b76"
}

# Color de cada línea del registro según la etiqueta con la que empieza el mensaje
COLOR_LOG = {
    "error": "#ff6b6b",
    "aviso": "#ffb454",
    "ok": "#7ed491",
    "info": "#7fb8ff",
    "normal": "#d8dee9",
    "hora": "#6c7a89"
}


def tipo_log(linea):
    # Decide el color de una línea del registro mirando sus palabras clave
    texto = linea.upper()
    if texto.startswith("[BD]"):
        return "info"
    if any(p in texto for p in ("KO]", "AVERÍA", "FUGA", "ERROR", "DENEG", "NO SE PUEDE", "NO AUTORIZ")):
        return "error"
    if any(p in texto for p in ("[BLOQUEO]", "[DESCONEXION]", "[LATIDO]", "OFFLINE")):
        return "aviso"
    if any(p in texto for p in ("[RIEGO]", "[ACTIVAR]", "[ALTA]", "REGISTRO OK")):
        return "ok"
    if any(p in texto for p in ("[ORDEN", "[ESTADO]")):
        return "info"
    return "normal"


def crear_tarjeta(padre, titulo=None):
    # Marco blanco con borde fino y título opcional. Devuelve el frame interior.
    borde = tk.Frame(padre, bg=C_BORDE)
    interior = tk.Frame(borde, bg=C_TARJETA)
    interior.pack(fill=tk.BOTH, expand=True, padx=1, pady=1)
    if titulo:
        tk.Label(interior, text=titulo.upper(), font=(FUENTE, 9, "bold"), fg=C_TEXTO_SUAVE,
                 bg=C_TARJETA, anchor="w").pack(fill=tk.X, padx=14, pady=(12, 6))
    return borde, interior


def configurar_estilos(ventana):
    estilo = ttk.Style(ventana)
    # El tema por defecto de Windows ignora el color de fondo de las filas; "clam" sí lo respeta
    estilo.theme_use("clam")

    estilo.configure(".", font=(FUENTE, 10), background=C_TARJETA, foreground=C_TEXTO)

    estilo.configure("Treeview", rowheight=30, font=(FUENTE, 10), background=C_TARJETA,
                     fieldbackground=C_TARJETA, borderwidth=0, relief="flat")
    estilo.configure("Treeview.Heading", font=(FUENTE, 9, "bold"), background="#f5f7fa",
                     foreground=C_TEXTO_SUAVE, relief="flat", borderwidth=0, padding=(6, 8))
    estilo.map("Treeview.Heading", background=[("active", "#e8ecf1")])
    estilo.layout("Treeview", [("Treeview.treearea", {"sticky": "nswe"})])

    estilo.configure("Vertical.TScrollbar", background="#d5dbe3", troughcolor=C_TARJETA,
                     bordercolor=C_TARJETA, arrowcolor=C_TEXTO_SUAVE, relief="flat")

    estilo.configure("TCombobox", padding=5, arrowcolor=C_TEXTO_SUAVE, bordercolor=C_BORDE,
                     lightcolor=C_BORDE, darkcolor=C_BORDE)
    estilo.map("TCombobox", fieldbackground=[("readonly", C_TARJETA)],
               bordercolor=[("focus", C_ACENTO)])
    estilo.configure("TSpinbox", padding=5, arrowcolor=C_TEXTO_SUAVE, bordercolor=C_BORDE,
                     lightcolor=C_BORDE, darkcolor=C_BORDE)
    estilo.map("TSpinbox", bordercolor=[("focus", C_ACENTO)])

    # Botones: (fondo, fondo al pasar el ratón, texto)
    botones = {
        "Regar.TButton": ("#2e7d32", "#256b29", "#ffffff"),
        "Bloquear.TButton": ("#ef6c00", "#d45f00", "#ffffff"),
        "Activar.TButton": ("#1e88e5", "#1873c4", "#ffffff"),
        "Revocar.TButton": ("#c62828", "#ad2020", "#ffffff"),
    }
    for nombre, (fondo, hover, texto) in botones.items():
        estilo.configure(nombre, font=(FUENTE, 10, "bold"), background=fondo, foreground=texto,
                         borderwidth=0, focusthickness=0, padding=(14, 7), relief="flat")
        estilo.map(nombre, background=[("pressed", hover), ("active", hover)])


def Pantalla_Monitor():
    ventana = tk.Tk()
    ventana.title("WM_Central - Monitor de Estaciones de Riego")
    ventana.geometry("1280x720")
    ventana.minsize(1100, 640)
    try:
        ventana.state("zoomed")     # maximizada en Windows
    except tk.TclError:
        pass
    ventana.configure(bg=C_FONDO)
    configurar_estilos(ventana)

    # ---------- Barra superior ----------
    cabecera = tk.Frame(ventana, bg=C_CABECERA, height=64)
    cabecera.pack(side=tk.TOP, fill=tk.X)
    cabecera.pack_propagate(False)

    tk.Label(cabecera, text="💧", font=(FUENTE, 20), bg=C_CABECERA, fg="#4fc3f7").pack(side=tk.LEFT, padx=(20, 8))
    titulos = tk.Frame(cabecera, bg=C_CABECERA)
    titulos.pack(side=tk.LEFT)
    tk.Label(titulos, text="WM Central", font=(FUENTE, 15, "bold"), bg=C_CABECERA, fg="white").pack(anchor="w")
    tk.Label(titulos, text="Monitor de Estaciones de Riego · Invernalia", font=(FUENTE, 9),
             bg=C_CABECERA, fg="#9fb3c8").pack(anchor="w")

    lbl_reloj = tk.Label(cabecera, font=(FUENTE, 13, "bold"), bg=C_CABECERA, fg="white")
    lbl_reloj.pack(side=tk.RIGHT, padx=20)
    puerto = globals().get("PORT", 5050)
    tk.Label(cabecera, text=f"●  En servicio · puerto {puerto}", font=(FUENTE, 9, "bold"),
             bg=C_CABECERA, fg="#7ed491").pack(side=tk.RIGHT, padx=10)

    # ---------- Barra de estado inferior ----------
    pie = tk.Frame(ventana, bg="#dfe4ea", height=26)
    pie.pack(side=tk.BOTTOM, fill=tk.X)
    pie.pack_propagate(False)
    lbl_pie = tk.Label(pie, font=(FUENTE, 8), bg="#dfe4ea", fg=C_TEXTO_SUAVE, anchor="w")
    lbl_pie.pack(side=tk.LEFT, padx=12)
    tk.Label(pie, text="Sistemas Distribuidos 2026-27 · WaterManagement", font=(FUENTE, 8),
             bg="#dfe4ea", fg=C_TEXTO_SUAVE).pack(side=tk.RIGHT, padx=12)

    # ---------- Cuerpo ----------
    cuerpo = tk.Frame(ventana, bg=C_FONDO)
    cuerpo.pack(fill=tk.BOTH, expand=True, padx=16, pady=12)
    cuerpo.columnconfigure(0, weight=1, uniform="col")
    cuerpo.columnconfigure(1, weight=1, uniform="col")
    cuerpo.rowconfigure(1, weight=1)

    # Fila de indicadores: número de estaciones en cada estado
    frame_kpis = tk.Frame(cuerpo, bg=C_FONDO)
    frame_kpis.grid(row=0, column=0, columnspan=2, sticky="ew", pady=(0, 14))
    indicadores = [
        ("TOTAL", "Estaciones", C_ACENTO),
        ("AVAILABLE", TEXTO_ESTADO["AVAILABLE"], "#43a047"),
        ("WATERING", TEXTO_ESTADO["WATERING"], "#2e7d32"),
        ("LEAK", TEXTO_ESTADO["LEAK"], "#e53935"),
        ("STOPPED", TEXTO_ESTADO["STOPPED"], "#fb8c00"),
        ("OFFLINE", TEXTO_ESTADO["OFFLINE"], "#9e9e9e")
    ]
    lbl_kpis = {}
    for i, (clave, texto, color) in enumerate(indicadores):
        frame_kpis.columnconfigure(i, weight=1, uniform="kpi")
        borde, tarjeta = crear_tarjeta(frame_kpis)
        borde.grid(row=0, column=i, sticky="ew", padx=(0 if i == 0 else 10, 0))
        tk.Frame(tarjeta, bg=color, width=4).pack(side=tk.LEFT, fill=tk.Y)
        contenido = tk.Frame(tarjeta, bg=C_TARJETA)
        contenido.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=12, pady=8)
        lbl_kpis[clave] = tk.Label(contenido, text="0", font=(FUENTE, 20, "bold"), bg=C_TARJETA, fg=C_TEXTO)
        lbl_kpis[clave].pack(anchor="w")
        tk.Label(contenido, text=texto, font=(FUENTE, 9), bg=C_TARJETA, fg=C_TEXTO_SUAVE).pack(anchor="w")

    # ---------- Columna izquierda: tabla, órdenes y registro ----------
    frame_izq = tk.Frame(cuerpo, bg=C_FONDO)
    frame_izq.grid(row=1, column=0, sticky="nsew", padx=(0, 14))
    frame_izq.rowconfigure(0, weight=3)
    frame_izq.rowconfigure(1, weight=0)
    frame_izq.rowconfigure(2, weight=2)
    frame_izq.columnconfigure(0, weight=1)

    borde_tabla, tarjeta_tabla = crear_tarjeta(frame_izq, "Estado de las estaciones")
    borde_tabla.grid(row=0, column=0, sticky="nsew", pady=(0, 10))

    frame_tabla = tk.Frame(tarjeta_tabla, bg=C_TARJETA)
    frame_tabla.pack(fill=tk.BOTH, expand=True, padx=14, pady=(0, 14))

    columnas = ("ID", "Location", "Sector", "Status", "Flow", "Accum", "Operator")
    cabeceras = {"ID": "ID", "Location": "Ubicación", "Sector": "Sector", "Status": "Estado", "Flow": "Caudal",
                 "Accum": "Acumulado", "Operator": "Operario"}
    anchos = {"ID": 60, "Location": 110, "Sector": 90, "Status": 120, "Flow": 80, "Accum": 80, "Operator": 80}
    tabla = ttk.Treeview(frame_tabla, columns=columnas, show="headings", height=8)
    for col in columnas:
        tabla.heading(col, text=cabeceras[col].upper())
        tabla.column(col, width=anchos[col], anchor=tk.CENTER)
    tabla.column("Location", anchor=tk.W)
    tabla.heading("Location", anchor=tk.W)

    for estado, color in COLOR_ESTADO.items():
        tabla.tag_configure(estado, background=color, foreground=TEXTO_COLOR_ESTADO.get(estado, C_TEXTO))

    scrollbar = ttk.Scrollbar(frame_tabla, orient=tk.VERTICAL, command=tabla.yview)
    tabla.configure(yscrollcommand=scrollbar.set)
    tabla.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
    scrollbar.pack(side=tk.RIGHT, fill=tk.Y)

    borde_ordenes, tarjeta_ordenes = crear_tarjeta(frame_izq, "Acciones de control")
    borde_ordenes.grid(row=1, column=0, sticky="ew", pady=(0, 10))

    f_ctrl = tk.Frame(tarjeta_ordenes, bg=C_TARJETA)
    f_ctrl.pack(fill=tk.X, padx=14, pady=(0, 14))

    tk.Label(f_ctrl, text="Estación:", font=(FUENTE, 9, "bold"), bg=C_TARJETA).grid(row=0, column=0, sticky="w", padx=(0, 5))
    combo_estaciones = ttk.Combobox(f_ctrl, values=[TODAS], state="readonly", width=12)
    combo_estaciones.set(TODAS)
    combo_estaciones.grid(row=0, column=1, sticky="w", padx=(0, 15))

    tk.Label(f_ctrl, text="Límite (s):", font=(FUENTE, 9, "bold"), bg=C_TARJETA).grid(row=0, column=2, sticky="w", padx=(0, 5))
    spin_limite = ttk.Spinbox(f_ctrl, from_=10, to=3600, increment=10, width=6)
    spin_limite.set(60)
    spin_limite.grid(row=0, column=3, sticky="w", padx=(0, 15))

    def cmd_regar():
        target = combo_estaciones.get()
        lim = int(spin_limite.get())
        aplicar_orden(target, orden_iniciar_riego, lim)

    def cmd_bloquear():
        target = combo_estaciones.get()
        aplicar_orden(target, orden_bloquear)

    def cmd_activar():
        target = combo_estaciones.get()
        aplicar_orden(target, orden_activar)

    btn_regar = ttk.Button(f_ctrl, text="REGAR", style="Regar.TButton", command=cmd_regar)
    btn_regar.grid(row=0, column=4, padx=5)

    btn_bloquear = ttk.Button(f_ctrl, text="BLOQUEAR", style="Bloquear.TButton", command=cmd_bloquear)
    btn_bloquear.grid(row=0, column=5, padx=5)

    btn_activar = ttk.Button(f_ctrl, text="ACTIVAR", style="Activar.TButton", command=cmd_activar)
    btn_activar.grid(row=0, column=6, padx=5)

    # Alta de una WS nueva: solo las dadas de alta se pueden autenticar
    tk.Label(f_ctrl, text="Alta WS:", font=(FUENTE, 9, "bold"), bg=C_TARJETA).grid(row=1, column=0, sticky="w", padx=(0, 5), pady=(10, 0))
    entry_alta = ttk.Entry(f_ctrl, width=12)
    entry_alta.grid(row=1, column=1, sticky="w", padx=(0, 15), pady=(10, 0))
    tk.Label(f_ctrl, text="Ubicación:", font=(FUENTE, 9, "bold"), bg=C_TARJETA).grid(row=1, column=2, sticky="w", padx=(0, 5), pady=(10, 0))
    combo_ubicacion = ttk.Combobox(f_ctrl, values=list(ZONAS_SECTORES), state="readonly", width=14)
    combo_ubicacion.set(next(iter(ZONAS_SECTORES)))
    combo_ubicacion.grid(row=1, column=3, columnspan=2, sticky="w", padx=(0, 15), pady=(10, 0))

    def cmd_alta():
        ok, motivo = dar_alta_estacion(entry_alta.get(), combo_ubicacion.get())
        if ok:
            entry_alta.delete(0, tk.END)
        else:
            log(f"[ALTA] ERROR: {motivo}")

    btn_alta = ttk.Button(f_ctrl, text="DAR DE ALTA", style="Activar.TButton", command=cmd_alta)
    btn_alta.grid(row=1, column=5, columnspan=2, sticky="w", padx=5, pady=(10, 0))

    tk.Label(f_ctrl, text="Revocar clave:", font=(FUENTE, 9, "bold"),
             bg=C_TARJETA).grid(row=2, column=0, sticky="w", padx=(0, 5), pady=(10, 0))
    combo_revocar = ttk.Combobox(f_ctrl, values=[], state="readonly", width=18)
    combo_revocar.grid(row=2, column=1, columnspan=3, sticky="w", padx=(0, 15), pady=(10, 0))

    def actualizar_estaciones_revocables(event=None):
        try:
            ids_revocables = estaciones_con_clave()
        except sqlite3.Error as error:
            log(f"[REVOCACION] No se pudo cargar la lista ({type(error).__name__})")
            ids_revocables = []
        combo_revocar["values"] = ids_revocables
        if combo_revocar.get() not in ids_revocables:
            combo_revocar.set(ids_revocables[0] if ids_revocables else "")

    def cmd_revocar_clave():
        id_estacion = combo_revocar.get()
        if not id_estacion:
            messagebox.showwarning(
                "Revocación de clave",
                "No hay estaciones registradas con una clave para revocar.",
                parent=ventana,
            )
            return
        if not messagebox.askyesno(
                "Confirmar revocación",
                f"¿Revocar la clave de {id_estacion} y dejar la estación fuera de servicio?",
                parent=ventana):
            return
        ok, mensaje = revocar_clave_estacion(id_estacion)
        if ok:
            messagebox.showinfo("Revocación realizada", mensaje, parent=ventana)
        else:
            messagebox.showerror("Revocación no realizada", mensaje, parent=ventana)
        actualizar_estaciones_revocables()

    combo_revocar.bind("<FocusIn>", actualizar_estaciones_revocables)
    combo_revocar.bind("<Button-1>", actualizar_estaciones_revocables)
    btn_revocar = ttk.Button(
        f_ctrl, text="REVOCAR CLAVE", style="Revocar.TButton",
        command=cmd_revocar_clave)
    btn_revocar.grid(row=2, column=4, columnspan=3, sticky="w", padx=5, pady=(10, 0))
    actualizar_estaciones_revocables()

    borde_log, tarjeta_log = crear_tarjeta(frame_izq, "Registro de eventos")
    borde_log.grid(row=2, column=0, sticky="nsew")

    f_log = tk.Frame(tarjeta_log, bg=C_TARJETA)
    f_log.pack(fill=tk.BOTH, expand=True, padx=14, pady=(0, 14))

    txt_log = tk.Text(f_log, bg="#1e2836", fg="#d8dee9", font=("Consolas", 9), relief="flat", wrap="word")
    scroll_log = ttk.Scrollbar(f_log, orient=tk.VERTICAL, command=txt_log.yview)
    txt_log.configure(yscrollcommand=scroll_log.set)
    txt_log.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
    scroll_log.pack(side=tk.RIGHT, fill=tk.Y)

    for k, v in COLOR_LOG.items():
        txt_log.tag_config(k, foreground=v)

    frame_der = tk.Frame(cuerpo, bg=C_FONDO)
    frame_der.grid(row=1, column=1, sticky="nsew")
    frame_der.rowconfigure(0, weight=1)
    frame_der.columnconfigure(0, weight=1)

    borde_mapa, tarjeta_mapa = crear_tarjeta(frame_der, "Mapa de Sectores")
    borde_mapa.grid(row=0, column=0, sticky="nsew")

    f_mapa = tk.Frame(tarjeta_mapa, bg=C_TARJETA)
    f_mapa.pack(fill=tk.BOTH, expand=True, padx=14, pady=(0, 14))

    canvas_mapa = tk.Canvas(f_mapa, width=500, height=400, bg="#f5f7fa", highlightthickness=1, highlightbackground=C_BORDE)
    canvas_mapa.pack()

    mapa_img_tk = None
    for _nmap in ["InvernaliaZonas.jpg", "InvernaliaZonas.png", "mapa.jpg", "mapa.png", "Invernalia.jpg", "Invernalia.png", "mapa.jpeg"]:
        try:
            _pil_m = Image.open(os.path.join(CARPETA, _nmap))
            _pil_m = _pil_m.resize((500, 400))
            mapa_img_tk = ImageTk.PhotoImage(_pil_m)
            break
        except Exception:
            pass

    def color_parpadeo(estado):
        # El riego parpadea: el panel se refresca cada 500 ms y en medio segundo de
        # cada segundo se pinta con el color apagado
        if estado == "WATERING" and int(time.time() * 2) % 2:
            return "WATERING_OFF"
        return estado

    def redibujar_mapa():
        canvas_mapa.delete("all")
        if mapa_img_tk:
            canvas_mapa.create_image(0, 0, image=mapa_img_tk, anchor="nw")

        with lock_estaciones:
            for id_est, data in estaciones.items():
                sec = data.get("sector")
                est = color_parpadeo(data.get("estado", "OFFLINE"))
                if sec:
                    cx, cy = sec
                    bg_col = COLOR_ESTADO.get(est, "#eceff1")
                    fg_col = TEXTO_COLOR_ESTADO.get(est, "#1f2933")
                    canvas_mapa.create_oval(cx - 9, cy - 9, cx + 9, cy + 9, fill=bg_col, outline="#1b2a3a", width=1)
                    canvas_mapa.create_text(cx, cy, text=id_est, fill=fg_col, font=(FUENTE, 6, "bold"))

    def refrescar_panel():
        lbl_reloj.config(text=time.strftime("%H:%M:%S"))

        while not cola_log.empty():
            linea = cola_log.get_nowait()
            tag = tipo_log(linea)
            txt_log.insert(tk.END, linea + "\n", tag)
            txt_log.see(tk.END)

        counts = {"TOTAL": 0, "AVAILABLE": 0, "WATERING": 0, "LEAK": 0, "STOPPED": 0, "OFFLINE": 0}
        with lock_estaciones:
            items_est = list(estaciones.values())

        for e in items_est:
            counts["TOTAL"] += 1
            st = e["estado"]
            if st in counts:
                counts[st] += 1

        for k, v in counts.items():
            if k in lbl_kpis:
                lbl_kpis[k].config(text=str(v))

        for item in tabla.get_children():
            tabla.delete(item)

        ids_conectados = []
        for e in items_est:
            sec_str = f"({e['sector'][0]},{e['sector'][1]})" if e.get("sector") else "-"
            fl = f"{e.get('flow'):.1f} L/min" if e.get('flow') is not None else "-"
            ac = f"{e.get('accum'):.2f} L" if e.get('accum') is not None else "-"
            op = e.get('operator') or "-"
            st = e["estado"]
            tabla.insert("", tk.END, values=(e["id"], e["ubicacion"], sec_str, TEXTO_ESTADO.get(st, st), fl, ac, op), tags=(color_parpadeo(st),))
            if st != "OFFLINE":
                ids_conectados.append(e["id"])

        combo_estaciones["values"] = [TODAS] + sorted(ids_conectados)

        redibujar_mapa()
        ventana.after(500, refrescar_panel)

    lbl_pie.config(text="Sistema iniciado correctamente.")
    refrescar_panel()
    ventana.mainloop()


########## PANEL WEB ##########
# En Railway no hay pantalla, así que el panel se sirve también por HTTP.
# La página pide /api/estado cada segundo y manda las órdenes a /api/orden.

PAGINA_WEB = """<!doctype html>
<html lang="es"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>WM Central</title>
<style>
  * { box-sizing: border-box; }
  body { margin: 0; font-family: "Segoe UI", system-ui, sans-serif; background: #eef1f5; color: #1f2933; }
  header { background: #1b2a3a; color: #fff; padding: 12px 20px; display: flex; align-items: center; gap: 14px; flex-wrap: wrap; }
  header h1 { font-size: 18px; margin: 0; }
  header small { color: #9fb3c8; display: block; font-size: 12px; }
  header .estado { margin-left: auto; font-size: 13px; font-weight: 600; }
  main { padding: 14px; display: grid; gap: 14px; grid-template-columns: minmax(0, 1fr) minmax(0, 520px); }
  @media (max-width: 1000px) { main { grid-template-columns: minmax(0, 1fr); } }
  .kpis { grid-column: 1 / -1; display: grid; grid-template-columns: repeat(auto-fit, minmax(120px, 1fr)); gap: 10px; }
  .kpi, .tarjeta { background: #fff; border: 1px solid #d9dee5; border-radius: 6px; }
  .kpi { padding: 8px 12px; border-left: 4px solid var(--c); }
  .kpi b { font-size: 24px; display: block; }
  .kpi span { font-size: 12px; color: #6b7785; }
  .tarjeta { padding: 12px 14px; overflow: hidden; }
  .tarjeta h2 { font-size: 12px; color: #6b7785; margin: 0 0 8px; letter-spacing: .05em; }
  .columna { display: grid; gap: 14px; align-content: start; min-width: 0; }
  .tabla { overflow-x: auto; }
  table { width: 100%; border-collapse: collapse; font-size: 14px; }
  th { text-align: left; font-size: 11px; color: #6b7785; padding: 8px; background: #f5f7fa; }
  td { padding: 8px; border-top: 1px solid #fff; white-space: nowrap; }
  .AVAILABLE { background: #c8e6c9; color: #1b5e20; }
  .WATERING { background: #43a047; color: #fff; animation: parpadeo 1s steps(1) infinite; }
  .LEAK { background: #e53935; color: #fff; }
  .STOPPED { background: #ffcc80; color: #4e2a00; }
  .OFFLINE { background: #eceff1; color: #5f6b76; }
  @keyframes parpadeo { 50% { background: #e8f5e9; color: #1b5e20; } }
  .controles { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
  select, input, button { font: inherit; padding: 6px 10px; border: 1px solid #d9dee5; border-radius: 4px; }
  input { width: 90px; }
  button { color: #fff; border: 0; font-weight: 600; cursor: pointer; }
  .regar { background: #2e7d32; } .bloquear { background: #ef6c00; } .activar { background: #1e88e5; } .revocar { background: #c62828; }
  #log { background: #1e2836; color: #d8dee9; font: 12px Consolas, monospace; height: 260px; overflow-y: auto; padding: 8px; white-space: pre-wrap; margin: 0; }
  .error { color: #ff6b6b; } .aviso { color: #ffb454; } .ok { color: #7ed491; } .info { color: #7fb8ff; }
  #mapa { position: relative; width: 500px; max-width: 100%; aspect-ratio: 5 / 4; background: #f5f7fa url(/mapa) 0 0 / 100% 100%; border: 1px solid #d9dee5; }
  .punto { position: absolute; width: 20px; height: 20px; margin: -10px 0 0 -10px; border-radius: 50%; border: 1px solid #1b2a3a; font: bold 6px sans-serif; display: flex; align-items: center; justify-content: center; }
</style></head>
<body>
<header><span style="font-size:24px">&#128167;</span>
  <div><h1>WM Central</h1><small>Monitor de Estaciones de Riego &middot; Invernalia</small></div>
  <span class="estado" id="estado">Conectando...</span></header>
<main>
  <section class="kpis" id="kpis"></section>
  <div class="columna">
    <div class="tarjeta"><h2>ESTADO DE LAS ESTACIONES</h2><div class="tabla"><table>
      <thead><tr><th>ID</th><th>UBICACIÓN</th><th>SECTOR</th><th>ESTADO</th><th>CAUDAL</th><th>ACUMULADO</th><th>OPERARIO</th></tr></thead>
      <tbody id="filas"></tbody></table></div></div>
    <div class="tarjeta"><h2>ACCIONES DE CONTROL</h2><div class="controles">
      <label>Estación <select id="destino"><option>TODAS</option></select></label>
      <label>Límite (s) <input id="limite" type="number" min="1" value="60"></label>
      <button class="regar" onclick="orden('REGAR')">REGAR</button>
      <button class="bloquear" onclick="orden('BLOQUEAR')">BLOQUEAR</button>
      <button class="activar" onclick="orden('ACTIVAR')">ACTIVAR</button></div>
      <div class="controles" style="margin-top:10px">
      <label>Alta WS <input id="alta_id" placeholder="WS_06"></label>
      <label>Ubicación <select id="alta_ubicacion"></select></label>
      <button class="activar" onclick="alta()">DAR DE ALTA</button></div>
      <div class="controles" style="margin-top:10px">
      <label>Revocar clave <select id="revocar"></select></label>
      <button class="revocar" onclick="revocar()">REVOCAR CLAVE</button></div></div>
    <div class="tarjeta"><h2>REGISTRO DE EVENTOS</h2><pre id="log"></pre></div>
  </div>
  <div class="columna"><div class="tarjeta"><h2>MAPA DE SECTORES</h2><div id="mapa"></div></div></div>
</main>
<script>
const KPIS = [["TOTAL", "Estaciones", "#1e88e5"], ["AVAILABLE", "Disponible", "#43a047"], ["WATERING", "Regando", "#2e7d32"],
              ["LEAK", "Fuga", "#e53935"], ["STOPPED", "Out of Service", "#fb8c00"], ["OFFLINE", "Desconectada", "#9e9e9e"]];

function celda(fila, texto) { const td = document.createElement("td"); td.textContent = texto; fila.appendChild(td); }

function tipoLog(l) {
  const t = l.toUpperCase();
  if (["KO]", "AVERÍA", "FUGA", "ERROR", "DENEG", "NO SE PUEDE", "NO AUTORIZ"].some(p => t.includes(p))) return "error";
  if (["[BLOQUEO]", "[DESCONEXION]", "[LATIDO]", "OFFLINE"].some(p => t.includes(p))) return "aviso";
  if (["[RIEGO]", "[ACTIVAR]", "[ALTA]", "REGISTRO OK"].some(p => t.includes(p))) return "ok";
  if (["[ORDEN", "[ESTADO]", "[KAFKA]", "[PETICIÓN]"].some(p => t.includes(p))) return "info";
  return "";
}

let ultimoLog = "";
async function refrescar() {
  try {
    const d = await (await fetch("/api/estado")).json();
    document.getElementById("estado").textContent = "● En servicio · sockets " + d.puerto + (d.kafka ? " · Kafka OK" : " · Kafka sin conexión");
    const ubic = document.getElementById("alta_ubicacion");
    if (!ubic.length) d.ubicaciones.forEach(u => ubic.add(new Option(u)));
    const cuenta = {TOTAL: d.estaciones.length};
    d.estaciones.forEach(e => cuenta[e.estado] = (cuenta[e.estado] || 0) + 1);
    document.getElementById("kpis").innerHTML = KPIS.map(([k, t, c]) =>
      `<div class="kpi" style="--c:${c}"><b>${cuenta[k] || 0}</b><span>${t}</span></div>`).join("");

    const filas = document.getElementById("filas"), mapa = document.getElementById("mapa");
    filas.textContent = ""; mapa.textContent = "";
    const destino = document.getElementById("destino"), elegido = destino.value;
    destino.length = 1;
    d.estaciones.forEach(e => {
      const tr = document.createElement("tr"); tr.className = e.estado;
      celda(tr, e.id); celda(tr, e.ubicacion); celda(tr, e.sector ? "(" + e.sector + ")" : "-"); celda(tr, e.texto);
      celda(tr, e.flow == null ? "-" : e.flow.toFixed(1) + " L/min");
      celda(tr, e.accum == null ? "-" : e.accum.toFixed(2) + " L");
      celda(tr, e.operator || "-");
      filas.appendChild(tr);
      if (e.estado != "OFFLINE") destino.add(new Option(e.id));
      if (e.sector) {
        const p = document.createElement("div"); p.className = "punto " + e.estado; p.textContent = e.id;
        p.style.left = e.sector[0] / 5 + "%"; p.style.top = e.sector[1] / 4 + "%";
        mapa.appendChild(p);
      }
    });
    destino.value = [...destino.options].some(o => o.value == elegido) ? elegido : "TODAS";

    // Solo se pueden revocar las WS dadas de alta en el Registry que tienen clave
    const rev = document.getElementById("revocar"), revElegida = rev.value;
    rev.length = 0;
    d.revocables.forEach(id => rev.add(new Option(id)));
    if (d.revocables.includes(revElegida)) rev.value = revElegida;

    const log = document.getElementById("log"), texto = d.log.join("\\n");
    if (texto != ultimoLog) {
      ultimoLog = texto; log.textContent = "";
      d.log.forEach(l => { const s = document.createElement("span"); s.className = tipoLog(l); s.textContent = l + "\\n"; log.appendChild(s); });
      log.scrollTop = log.scrollHeight;
    }
  } catch (err) {
    document.getElementById("estado").textContent = "Sin conexión con la central";
  }
}

// Las acciones exigen el token del panel (WM_PANEL_TOKEN). Se pide la primera vez
// y se guarda solo mientras dure la pestaña (sessionStorage).
let token = sessionStorage.getItem("wm_panel_token") || "";

async function enviar(url, cuerpo) {
  for (let intento = 0; intento < 2; intento++) {
    const r = await fetch(url, {method: "POST",
      headers: {"Content-Type": "application/json", "Authorization": "Bearer " + token},
      body: JSON.stringify(cuerpo)});
    if (r.status == 401) {
      token = prompt("Token del panel de la Central (WM_PANEL_TOKEN):") || "";
      sessionStorage.setItem("wm_panel_token", token);
      if (!token) return;
      continue;
    }
    const d = await r.json().catch(() => ({}));
    if (!r.ok) {
      const e = d.error || {};
      alert(typeof e == "string" ? e : (e.message || ("Error HTTP " + r.status)));
    }
    refrescar();
    return d;
  }
}

function orden(accion) {
  enviar("/api/orden", {accion: accion, estacion: document.getElementById("destino").value,
                        limite: parseInt(document.getElementById("limite").value)});
}

function alta() {
  enviar("/api/alta", {estacion: document.getElementById("alta_id").value,
                       ubicacion: document.getElementById("alta_ubicacion").value});
  document.getElementById("alta_id").value = "";
}

function revocar() {
  const id = document.getElementById("revocar").value;
  if (!id) { alert("No hay estaciones con una clave que revocar"); return; }
  if (confirm("¿Revocar la clave de " + id + " y dejar la estación fuera de servicio?"))
    enviar("/api/revocar", {estacion: id});
}

refrescar();
setInterval(refrescar, 1000);
</script>
</body></html>
"""

def tipo_evento(linea):
    # Clasificación de una línea del registro para el Front
    t = linea.upper()
    if "[CLIMA]" in t:
        return "clima"
    if any(p in t for p in ("ERROR", "KO", "AVERÍA", "FUGA", "DENEG", "RECHAZ", "REVOC", "NO SE PUEDE")):
        return "error"
    if any(p in t for p in ("[BLOQUEO]", "[DESCONEXION]", "[LATIDO]", "OFFLINE")):
        return "aviso"
    return "info"


def buscar_mapa():
    # Mismos nombres que el panel de escritorio; el PNG va primero porque pesa menos
    for nombre in ("InvernaliaZonas.png", "InvernaliaZonas.jpg"):
        ruta = os.path.join(CARPETA, nombre)
        if os.path.exists(ruta):
            return ruta
    return None

class PanelWeb(BaseHTTPRequestHandler):
    def responder(self, codigo, tipo, cuerpo):
        self.send_response(codigo)
        self.send_header("Content-Type", tipo)
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def responder_json(self, codigo, datos):
        cuerpo = json.dumps(datos, ensure_ascii=False).encode(FORMAT)
        self.responder(codigo, "application/json; charset=utf-8", cuerpo)

    def error_json(self, codigo, code, message):
        self.responder_json(codigo, {"ok": False, "error": {"code": code, "message": message}})

    def autorizar_servicio(self):
        token_configurado = os.environ.get("WM_API_SERVICE_TOKEN")
        if not token_configurado:
            self.error_json(503, "service_auth_unconfigured", "La API de escritura no está configurada")
            return False
        autorizacion = self.headers.get("Authorization", "")
        esquema, separador, token = autorizacion.partition(" ")
        if (
            not separador
            or esquema.lower() != "bearer"
            or not token
            or not hmac.compare_digest(token, token_configurado)
        ):
            self.error_json(401, "unauthorized", "Se requiere un token de servicio válido")
            return False
        return True

    def leer_json(self):
        try:
            longitud = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            raise ValueError("Content-Length no válido")
        if longitud <= 0 or longitud > 16384:
            raise ValueError("el cuerpo JSON está vacío o supera el tamaño permitido")
        try:
            datos = json.loads(self.rfile.read(longitud).decode(FORMAT))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ValueError("el cuerpo debe ser JSON válido")
        if not isinstance(datos, dict):
            raise ValueError("el cuerpo JSON debe ser un objeto")
        return datos

    def es_ruta_registry(self):
        path = self.path.split("?", 1)[0]
        return path == "/registry" or path.startswith("/registry/")

    def proxy_registry(self):
        # Railway solo da un dominio HTTPS por servicio y los volúmenes no se comparten
        # entre servicios. Por eso, en la nube, WM_Registry corre en este mismo contenedor
        # (misma BD, WM_DB) escuchando solo en 127.0.0.1, y aquí se le reenvía
        # https://<central>/registry/... El TLS lo pone Railway en su dominio público.
        destino = os.environ.get("WM_REGISTRY_INTERNAL_URL", "").strip().rstrip("/")
        if not destino:
            self.error_json(404, "not_found", "Recurso no encontrado")
            return
        ruta = self.path[len("/registry"):] or "/"
        if not ruta.startswith("/"):
            ruta = "/" + ruta
        try:
            longitud = int(self.headers.get("Content-Length", "0") or 0)
        except ValueError:
            self.error_json(400, "invalid_request", "Content-Length no válido")
            return
        if longitud < 0 or longitud > 16384:
            self.error_json(413, "payload_too_large", "El cuerpo supera el tamaño permitido")
            return
        cuerpo = self.rfile.read(longitud) if longitud else None
        cabeceras = {}
        for nombre in ("Authorization", "Content-Type"):
            if self.headers.get(nombre):
                cabeceras[nombre] = self.headers[nombre]
        # IP real del cliente para la auditoría del Registry (Railway la pone en X-Forwarded-For)
        reenviada = self.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        cabeceras["X-Forwarded-For"] = reenviada or self.client_address[0]
        peticion = urllib.request.Request(destino + ruta, data=cuerpo, headers=cabeceras,
                                          method=self.command)
        try:
            with urllib.request.urlopen(peticion, timeout=5) as respuesta:
                codigo, tipo, datos = respuesta.status, respuesta.headers.get("Content-Type"), respuesta.read()
        except urllib.error.HTTPError as error:
            codigo, tipo, datos = error.code, error.headers.get("Content-Type"), error.read()
        except (urllib.error.URLError, OSError):
            self.error_json(502, "registry_unavailable", "WM_Registry no responde")
            return
        self.send_response(codigo)
        self.send_header("Content-Type", tipo or "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(datos)))
        self.send_header("Cache-Control", "no-store")   # el alta devuelve la credencial
        self.end_headers()
        self.wfile.write(datos)

    def obtener_alerta_path(self):
        # /api/v1/estaciones/<id>/alerta-climatica o /api/clima/<id> (contrato de WM_W)
        path = self.path.split("?", 1)[0]
        if path.startswith("/api/clima/"):
            id_estacion = path[len("/api/clima/"):]
        elif path.startswith("/api/v1/estaciones/") and path.endswith("/alerta-climatica"):
            id_estacion = path[len("/api/v1/estaciones/"):-len("/alerta-climatica")]
        else:
            return None
        if (
            not id_estacion
            or "/" in id_estacion
            or len(id_estacion) > 64
            or any(not (c.isascii() and (c.isalnum() or c in "_-")) for c in id_estacion)
        ):
            return ""
        return id_estacion

    def do_GET(self):
        if self.es_ruta_registry():
            self.proxy_registry()
            return
        path = self.path.split("?", 1)[0]
        if path == "/":
            self.responder(200, "text/html; charset=utf-8", PAGINA_WEB.encode(FORMAT))
        elif path == "/api/estado":
            with lock_estaciones:
                lista = [{
                    "id": e["id"], "ubicacion": e["ubicacion"], "sector": e.get("sector"),
                    "estado": e["estado"], "texto": TEXTO_ESTADO.get(e["estado"], e["estado"]),
                    "flow": e.get("flow"), "accum": e.get("accum"), "operator": e.get("operator")
                } for e in sorted(estaciones.values(), key=lambda e: e["id"])]
            try:
                revocables = estaciones_con_clave()
            except sqlite3.Error:
                revocables = []
            datos = {"puerto": PORT, "kafka": productor is not None, "estaciones": lista,
                     "ubicaciones": list(ZONAS_SECTORES), "revocables": revocables,
                     "log": list(historial_log)}
            self.responder_json(200, datos)
        elif path == "/api/v1/operarios":
            # Estado de cada FO según su última actividad, y sus riegos en curso
            try:
                with closing(sqlite3.connect(DB_PATH)) as c:
                    filas = c.execute("SELECT ID, Nombre FROM operarios ORDER BY ID").fetchall()
                    riegos = dict(c.execute(
                        "SELECT Operario, COUNT(*) FROM riegos WHERE Fin IS NULL GROUP BY Operario"
                    ).fetchall())
                with lock_operarios:
                    actividad = dict(actividad_operarios)
                elementos = []
                for id_operario, nombre in filas:
                    act = actividad.get(id_operario)
                    if id_operario == OPERARIO_CENTRAL:
                        estado = "CENTRAL"
                    elif act is None:
                        estado = "SIN_ACTIVIDAD"
                    elif time.time() - act["instante"] <= OPERARIO_ACTIVO_SEGUNDOS:
                        estado = "ACTIVO"
                    else:
                        estado = "INACTIVO"
                    elementos.append({
                        "id": id_operario,
                        "nombre": nombre,
                        "estado": estado,
                        "ultima_actividad": act["fecha"] if act else None,
                        "ultima_accion": act["accion"] if act else None,
                        "riegos_en_curso": riegos.get(id_operario, 0),
                    })
                self.responder_json(200, {"items": elementos})
            except sqlite3.Error:
                self.error_json(500, "database_error", "No se pudieron consultar los operarios")
        elif path == "/api/v1/estaciones":
            # Estado de cada WS: registro (Registry), conexión, clave (nunca la clave en sí),
            # estado operativo, riego en curso y alerta climática
            try:
                with closing(sqlite3.connect(DB_PATH)) as c:
                    filas = c.execute("""
                        SELECT e.ID, e.Location, e.Sector, e.Status, e.RegistryStatus, e.RegistryAt,
                               EXISTS (SELECT 1 FROM station_keys k WHERE k.StationID = e.ID),
                               (SELECT s.SessionID FROM wm_station_crypto_sessions s WHERE s.StationID = e.ID)
                        FROM estaciones e ORDER BY e.ID
                    """).fetchall()
                    alertas = {
                        fila[0]: {
                            "descripcion": fila[1],
                            "severidad": fila[2],
                            "fecha": fila[3],
                        }
                        for fila in c.execute(
                            "SELECT StationID, Description, Severity, AlertAt FROM wm_weather_alerts"
                        ).fetchall()
                    }
                with lock_estaciones:
                    estados_memoria = {
                        id_estacion: {
                            "estado": estacion["estado"],
                            "sector": estacion.get("sector"),
                            "flow": estacion.get("flow"),
                            "accum": estacion.get("accum"),
                            "operator": estacion.get("operator"),
                            "conectada": estacion.get("conn") is not None,
                            "clave_revocada": estacion.get("clave_revocada", False),
                        }
                        for id_estacion, estacion in estaciones.items()
                    }
                elementos = []
                for (id_estacion, ubicacion, sector, estado_bd, registro, fecha_alta,
                     tiene_clave, sesion) in filas:
                    estado = estados_memoria.get(id_estacion, {})
                    if tiene_clave and not estado.get("clave_revocada"):
                        clave = "VIGENTE"
                    elif sesion is not None:
                        clave = "REVOCADA"
                    else:
                        clave = "SIN_CLAVE"
                    elementos.append({
                        "id": id_estacion,
                        "ubicacion": ubicacion,
                        "sector": estado.get("sector", sector),
                        "estado": estado.get("estado", estado_bd),
                        "registry_status": registro,
                        "fecha_alta": fecha_alta,
                        "conectada": estado.get("conectada", False),
                        "clave": clave,
                        "sesion": sesion,
                        "flow": estado.get("flow"),
                        "accum": estado.get("accum"),
                        "operator": estado.get("operator"),
                        "alerta_climatica": (
                            {"activa": True, **alertas[id_estacion]}
                            if id_estacion in alertas else {"activa": False}
                        ),
                    })
                self.responder_json(200, {"items": elementos})
            except sqlite3.Error:
                self.error_json(500, "database_error", "No se pudieron consultar las estaciones")
        elif path == "/api/v1/eventos":
            # Últimos mensajes del registro de eventos, sin las líneas de auditoría (JSON)
            lineas = [l for l in list(historial_log) if "[AUDIT]" not in l]
            self.responder_json(200, {
                "central": {"puerto_sockets": PORT, "kafka": productor is not None},
                "items": [{"texto": l, "tipo": tipo_evento(l)} for l in lineas[-150:]],
            })
        elif path in ("/api/v1/clima", "/api/clima"):
            try:
                self.responder_json(200, {"items": climas_actuales()})
            except sqlite3.Error:
                self.error_json(500, "database_error", "No se pudo consultar el clima")
        elif path == "/api/v1/riegos/activos":
            try:
                with closing(sqlite3.connect(DB_PATH)) as c:
                    filas = c.execute("""
                        SELECT ID, Estacion, Operario, Inicio, Limite
                        FROM riegos WHERE Fin IS NULL ORDER BY ID
                    """).fetchall()
                self.responder_json(200, {
                    "items": [
                        {
                            "id": fila[0], "estacion": fila[1], "operario": fila[2],
                            "inicio": fila[3], "limite": fila[4],
                        }
                        for fila in filas
                    ]
                })
            except sqlite3.Error:
                self.error_json(500, "database_error", "No se pudieron consultar los riegos activos")
        elif path == "/mapa" and buscar_mapa():
            ruta = buscar_mapa()
            with open(ruta, "rb") as f:
                tipo = "image/png" if ruta.endswith(".png") else "image/jpeg"
                self.responder(200, tipo, f.read())
        else:
            self.error_json(404, "not_found", "Recurso no encontrado")

    def autorizar_panel(self, ruta):
        # Las acciones del panel web (órdenes, alta, revocación) exigen el token
        # WM_PANEL_TOKEN: sin él, cualquiera con la URL pública podría bloquear todo.
        token_configurado = os.environ.get("WM_PANEL_TOKEN")
        if not token_configurado:
            self.error_json(503, "panel_auth_unconfigured",
                            "Configura WM_PANEL_TOKEN en la Central para usar los controles web")
            return False
        esquema, separador, token = self.headers.get("Authorization", "").partition(" ")
        if (not separador or esquema.lower() != "bearer" or not token
                or not hmac.compare_digest(token.encode(FORMAT), token_configurado.encode(FORMAT))):
            auditar("PANEL_AUTHENTICATION", "FAILED", None, self.client_address,
                    "Acción del panel web con token incorrecto",
                    actor_type="OPERADOR_PANEL", details={"request_kind": ruta})
            self.error_json(401, "unauthorized", "Token del panel incorrecto")
            return False
        return True

    def auditar_panel(self, ruta, ok, descripcion, estacion=None):
        auditar("PANEL_ACTION", "SUCCEEDED" if ok else "REJECTED", None, self.client_address,
                descripcion, actor_type="OPERADOR_PANEL",
                details={"request_kind": ruta, "station_id": estacion})

    def do_POST(self):
        if self.es_ruta_registry():
            self.proxy_registry()
            return
        ruta = self.path.split("?", 1)[0]
        if ruta not in ("/api/alta", "/api/orden", "/api/revocar"):
            self.error_json(404, "not_found", "Recurso no encontrado")
            return
        if not self.autorizar_panel(ruta):
            return
        if ruta == "/api/alta":
            datos = {}
            try:
                datos = self.leer_json()
                ok, motivo = dar_alta_estacion(str(datos["estacion"]), str(datos["ubicacion"]))
            except (ValueError, KeyError, TypeError) as e:
                ok, motivo = False, f"petición no válida: {e}"
            if not ok:
                log(f"[ALTA] ERROR: {motivo}")
            self.auditar_panel(ruta, ok, motivo or "Alta de estación desde el panel web",
                               datos.get("estacion") if isinstance(datos, dict) else None)
            self.responder_json(200 if ok else 400, {"ok": ok, "error": motivo})
            return
        if ruta == "/api/revocar":
            destino = None
            try:
                destino = str(self.leer_json()["estacion"])
                ok, mensaje = revocar_clave_estacion(destino)
            except (ValueError, KeyError, TypeError) as e:
                ok, mensaje = False, f"petición no válida: {e}"
            self.auditar_panel(ruta, ok, mensaje, destino)
            self.responder_json(200 if ok else 400, {"ok": ok, "error": "" if ok else mensaje})
            return
        try:
            datos = self.leer_json()
            accion, destino = datos["accion"], datos["estacion"]
            with lock_estaciones:
                existe = destino == TODAS or destino in estaciones
            if not existe:
                raise ValueError(f"estación desconocida {destino}")
            if accion == "REGAR":
                limite = int(datos["limite"])
                if limite <= 0:
                    raise ValueError("el límite tiene que ser positivo")
                aplicar_orden(destino, orden_iniciar_riego, limite)
            elif accion == "BLOQUEAR":
                aplicar_orden(destino, orden_bloquear)
            elif accion == "ACTIVAR":
                aplicar_orden(destino, orden_activar)
            else:
                raise ValueError(f"acción desconocida {accion}")
            self.auditar_panel(ruta, True, f"Orden {accion} desde el panel web", destino)
            self.responder_json(200, {"ok": True})
        except (ValueError, KeyError, TypeError) as e:
            self.auditar_panel(ruta, False, f"Orden rechazada: {e}")
            self.responder_json(400, {"ok": False, "error": str(e)})

    def es_ruta_clima(self):
        return self.path.split("?", 1)[0].startswith("/api/clima/")

    def do_PUT(self):
        if self.es_ruta_registry():
            self.proxy_registry()
            return
        # PUT /api/clima/<id>: clima de la WS que envía WM_W cada 4 s (contrato del README).
        # PUT /api/v1/estaciones/<id>/alerta-climatica: activa una alerta directamente.
        # Los dos exigen el token de servicio (WM_API_SERVICE_TOKEN), que solo tiene WM_W.
        id_estacion = self.obtener_alerta_path()
        if id_estacion is None:
            self.error_json(404, "not_found", "Recurso no encontrado")
            return
        if not id_estacion:
            self.error_json(400, "invalid_station_id", "El identificador de estación no es válido")
            return
        if not self.autorizar_servicio():
            return
        try:
            datos = self.leer_json()
            if self.es_ruta_clima():
                self.responder_json(200, recibir_clima(id_estacion, validar_clima(datos), self.client_address))
                return
            descripcion = datos.get("descripcion")
            severidad = datos.get("severidad", "WARNING")
            if (
                not isinstance(descripcion, str)
                or not descripcion.strip()
                or len(descripcion.strip()) > 500
                or not isinstance(severidad, str)
                or not severidad.strip()
                or len(severidad.strip()) > 32
            ):
                raise ValueError("descripcion y severidad deben ser textos válidos")
            _, bloqueo_aplicado, orden_entregada = activar_alerta_climatica(
                id_estacion, descripcion.strip(), severidad.strip().upper())
            self.responder_json(200, {
                "ok": True,
                "estacion": id_estacion,
                "alerta_climatica": "activa",
                "bloqueo_aplicado": bloqueo_aplicado,
                "orden_entregada": orden_entregada,
            })
        except LookupError:
            self.error_json(404, "station_not_found", "La estación no existe")
        except ValueError as e:
            self.error_json(400, "invalid_request", str(e))
        except sqlite3.Error:
            self.error_json(500, "database_error", "No se pudo guardar la alerta climática")

    def do_DELETE(self):
        if self.es_ruta_registry():
            self.proxy_registry()
            return
        # DELETE /api/clima/<id>: WM_W deja de vigilar la WS (se borra su clima y su alerta).
        # DELETE /api/v1/estaciones/<id>/alerta-climatica: cancela la alerta.
        id_estacion = self.obtener_alerta_path()
        if id_estacion is None:
            self.error_json(404, "not_found", "Recurso no encontrado")
            return
        if not id_estacion:
            self.error_json(400, "invalid_station_id", "El identificador de estación no es válido")
            return
        if not self.autorizar_servicio():
            return
        try:
            if self.es_ruta_clima():
                self.responder_json(200, dejar_de_vigilar_clima(id_estacion, self.client_address))
                return
            with closing(sqlite3.connect(DB_PATH)) as c:
                existe = c.execute(
                    "SELECT 1 FROM estaciones WHERE ID = ?",
                    (id_estacion,),
                ).fetchone() is not None
            if not existe:
                self.error_json(404, "station_not_found", "La estación no existe")
                return
            alerta_encontrada, reactivada, orden_entregada = _cancelar_alerta_climatica(id_estacion)
            self.responder_json(200, {
                "ok": True,
                "estacion": id_estacion,
                "alerta_climatica": "cancelada" if alerta_encontrada else "inexistente",
                "estacion_reactivada": reactivada,
                "orden_entregada": orden_entregada,
            })
        except LookupError:
            self.error_json(404, "station_not_found", "La estación no existe")
        except sqlite3.Error:
            self.error_json(500, "database_error", "No se pudo cancelar la alerta climática")

    def do_PATCH(self):
        if self.es_ruta_registry():
            self.proxy_registry()
            return
        self.error_json(405, "method_not_allowed", "Método no permitido")

    def log_message(self, *args):
        pass    # sin una línea por cada petición (la página refresca cada segundo)


if __name__ == "__main__":
    if len(sys.argv) != 4 or not sys.argv[1].isdigit() or not sys.argv[3].isdigit():
        print("Uso: python WM_Central.py <puerto_sockets> <ip_broker> <puerto_broker>")
        print("Ejemplo: python WM_Central.py 5050 127.0.0.1 9092")
        print("El panel web escucha en la variable de entorno PORT (8080 si no existe)")
        sys.exit(1)

    # 0.0.0.0: se aceptan conexiones por cualquier interfaz (necesario en Docker/Railway)
    SERVER = "0.0.0.0"
    PORT = int(sys.argv[1])
    bootstrap = f"{sys.argv[2]}:{sys.argv[3]}"
    PUERTO_WEB = int(os.environ.get("PORT", 8080))

    try:
        wm_security.tls_server_context(
            "WM_CENTRAL_TLS_CERTFILE", "WM_CENTRAL_TLS_KEYFILE"
        )
    except (OSError, RuntimeError, ssl.SSLError) as error:
        print(f"[TLS] Configuración de servidor incompleta ({type(error).__name__})")
        sys.exit(1)

    # Panel de escritorio solo si hay Tkinter y pantalla (WM_GUI=0 lo desactiva)
    if tk is not None and os.environ.get("WM_GUI", "1") != "0":
        try:
            tk.Tk().destroy()
            hay_gui = True
        except tk.TclError:
            pass

    cargar_estaciones_bd()
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((SERVER, PORT))
    t_server = threading.Thread(target=start, args=(server_sock, SERVER, PORT), daemon=True)
    t_server.start()
    threading.Thread(target=conectar_kafka, args=(bootstrap,), daemon=True).start()

    panel_web = ThreadingHTTPServer(("0.0.0.0", PUERTO_WEB), PanelWeb)
    log(f"[PANEL] Panel web en http://localhost:{PUERTO_WEB}")
    if hay_gui:
        threading.Thread(target=panel_web.serve_forever, daemon=True).start()
        Pantalla_Monitor()
    else:
        panel_web.serve_forever()