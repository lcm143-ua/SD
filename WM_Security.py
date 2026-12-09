import base64
import hashlib
import json
import os
import secrets
import sqlite3
import ssl
import time
import uuid

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.kdf.hkdf import HKDF


PROTOCOL_VERSION = 1
MAX_ENVELOPE_BYTES = 16 * 1024


class MessageSecurityError(ConnectionError):
    """Malformed or unauthenticated encrypted message."""


def _session_key(key, station_id, session_id, channel, direction):
    if not isinstance(key, bytes) or len(key) != 32:
        raise MessageSecurityError("invalid station key")
    if not all(isinstance(value, str) and value for value in (
            station_id, session_id, channel, direction)):
        raise MessageSecurityError("invalid message context")
    salt = hashlib.sha256(
        f"WM-SESSION-V1#{station_id}#{session_id}".encode("utf-8")
    ).digest()
    info = f"WM-AEAD-V1#{channel}#{direction}".encode("utf-8")
    return HKDF(algorithm=SHA256(), length=32, salt=salt, info=info).derive(key)


def _aad(station_id, session_id, channel, direction, sequence, message_id):
    return (
        f"WM-AEAD-V{PROTOCOL_VERSION}#{station_id}#{session_id}#"
        f"{channel}#{direction}#{sequence}#{message_id}"
    ).encode("utf-8")


def seal_message(key, station_id, session_id, channel, direction,
                 sequence, plaintext, message_id=None):
    if isinstance(plaintext, str):
        plaintext = plaintext.encode("utf-8")
    if not isinstance(plaintext, bytes):
        raise MessageSecurityError("invalid plaintext")
    message_id = message_id or uuid.uuid4().hex
    if not isinstance(message_id, str) or not message_id or len(message_id) > 128:
        raise MessageSecurityError("invalid message identifier")

    if not isinstance(sequence, int) or not 0 <= sequence < 2 ** 64:
        raise MessageSecurityError("invalid message sequence")
    nonce = secrets.token_bytes(12)
    aad = _aad(station_id, session_id, channel, direction, sequence, message_id)
    ciphertext = AESGCM(_session_key(
        key, station_id, session_id, channel, direction
    )).encrypt(nonce, plaintext, aad)
    envelope = {
        "v": PROTOCOL_VERSION,
        "station": station_id,
        "session": session_id,
        "channel": channel,
        "direction": direction,
        "sequence": sequence,
        "message_id": message_id,
        "nonce": base64.urlsafe_b64encode(nonce).decode("ascii"),
        "ciphertext": base64.urlsafe_b64encode(ciphertext).decode("ascii"),
    }
    return json.dumps(envelope, separators=(",", ":"), sort_keys=True).encode("ascii")


def peek_envelope(encoded):
    try:
        if not isinstance(encoded, bytes) or len(encoded) > MAX_ENVELOPE_BYTES:
            raise ValueError
        envelope = json.loads(encoded.decode("ascii"))
        expected = {
            "v", "station", "session", "channel", "direction", "sequence",
            "message_id", "nonce", "ciphertext",
        }
        if not isinstance(envelope, dict) or set(envelope) != expected:
            raise ValueError
        if envelope["v"] != PROTOCOL_VERSION:
            raise ValueError
        if not all(isinstance(envelope[name], str) and envelope[name] for name in (
                "station", "session", "channel", "direction", "message_id",
                "nonce", "ciphertext")):
            raise ValueError
        if len(envelope["message_id"]) > 128:
            raise ValueError
        if type(envelope["sequence"]) is not int or not 0 <= envelope["sequence"] < 2 ** 64:
            raise ValueError
        return envelope
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError):
        raise MessageSecurityError("malformed encrypted message") from None


def open_message(key, encoded, station_id, session_id, channel, direction):
    envelope = peek_envelope(encoded)
    try:
        if (
            envelope["station"] != station_id
            or envelope["session"] != str(session_id)
            or envelope["channel"] != channel
            or envelope["direction"] != direction
        ):
            raise ValueError
        nonce = base64.b64decode(
            envelope["nonce"].encode("ascii"), altchars=b"-_", validate=True)
        ciphertext = base64.b64decode(
            envelope["ciphertext"].encode("ascii"), altchars=b"-_", validate=True)
        if len(nonce) != 12:
            raise ValueError
        plaintext = AESGCM(_session_key(
            key, station_id, str(session_id), channel, direction
        )).decrypt(
            nonce,
            ciphertext,
            _aad(
                station_id, str(session_id), channel, direction,
                envelope["sequence"], envelope["message_id"],
            ),
        )
        return plaintext.decode("utf-8"), envelope
    except (InvalidTag, UnicodeDecodeError, TypeError, ValueError):
        raise MessageSecurityError("message authentication failed") from None


def _open_state_db(path):
    if not isinstance(path, str) or not path:
        raise ValueError("state database path is required")
    if path != ":memory:":
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
    connection = sqlite3.connect(path, timeout=10)
    connection.execute("PRAGMA busy_timeout = 10000")
    return connection


def station_state_db_path(station_id):
    configured = os.environ.get("WM_WS_STATE_DB", "").strip()
    if configured:
        return os.path.abspath(configured)
    directory = os.environ.get(
        "WM_WS_STATE_DIR", os.path.join(os.path.expanduser("~"), ".watermanagement"))
    suffix = hashlib.sha256(station_id.encode("utf-8")).hexdigest()[:16]
    return os.path.join(directory, f"ws_state_{suffix}.db")


def next_sequence(db_path, station_id, session_id, channel, direction):
    connection = _open_state_db(db_path)
    try:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS wm_crypto_sequences(
                StationID TEXT NOT NULL,
                SessionID TEXT NOT NULL,
                Channel TEXT NOT NULL,
                Direction TEXT NOT NULL,
                NextSequence INTEGER NOT NULL,
                PRIMARY KEY (StationID, SessionID, Channel, Direction)
            )
        """)
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute(
            """SELECT NextSequence FROM wm_crypto_sequences
               WHERE StationID = ? AND SessionID = ? AND Channel = ? AND Direction = ?""",
            (station_id, str(session_id), channel, direction),
        ).fetchone()
        # Un contador nuevo (otro PC, estado borrado) empieza en la hora actual en
        # microsegundos y no en 0: si no, repetiría números ya vistos por el otro
        # extremo en la misma sesión y sus mensajes se rechazarían como repetidos.
        sequence = row[0] if row is not None else time.time_ns() // 1000
        if not 0 <= sequence < 2 ** 64:
            raise OverflowError("message sequence exhausted")
        if row is None:
            connection.execute(
                """INSERT INTO wm_crypto_sequences
                   (StationID, SessionID, Channel, Direction, NextSequence)
                   VALUES (?, ?, ?, ?, ?)""",
                (station_id, str(session_id), channel, direction, sequence + 1),
            )
        else:
            connection.execute(
                """UPDATE wm_crypto_sequences SET NextSequence = ?
                   WHERE StationID = ? AND SessionID = ? AND Channel = ? AND Direction = ?""",
                (sequence + 1, station_id, str(session_id), channel, direction),
            )
        connection.commit()
        return sequence
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def message_seen(db_path, station_id, session_id, channel, direction,
                 message_id, sequence):
    connection = _open_state_db(db_path)
    try:
        connection.execute("""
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
        return message_seen_in(
            connection, station_id, session_id, channel, direction,
            message_id, sequence)
    finally:
        connection.close()


def message_seen_in(connection, station_id, session_id, channel, direction,
                    message_id, sequence):
    return connection.execute(
        """SELECT 1 FROM wm_crypto_received
           WHERE StationID = ? AND SessionID = ? AND Channel = ?
             AND Direction = ? AND (MessageID = ? OR Sequence = ?)""",
        (station_id, str(session_id), channel, direction, message_id, sequence),
    ).fetchone() is not None


def mark_message_seen_in(connection, station_id, session_id, channel, direction,
                         message_id, sequence):
    cursor = connection.execute(
        """INSERT OR IGNORE INTO wm_crypto_received
           (StationID, SessionID, Channel, Direction, MessageID, Sequence)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (station_id, str(session_id), channel, direction, message_id, sequence),
    )
    return cursor.rowcount == 1


def mark_message_seen(db_path, station_id, session_id, channel, direction,
                      message_id, sequence):
    connection = _open_state_db(db_path)
    try:
        connection.execute("""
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
        connection.execute("BEGIN IMMEDIATE")
        inserted = mark_message_seen_in(
            connection, station_id, session_id, channel, direction,
            message_id, sequence)
        connection.commit()
        return inserted
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


# Si no se define la variable, se busca el fichero en certs/ (carpeta actual o la del
# proyecto). servidor.* es el de la Central y el Registry (generar_certificado.py) y ws.* el
# del canal Monitor<->Engine (generar_certificado.py --ws): así las WS no llevan la clave
# privada de la Central.
CARPETA_CERTS = "certs"
TLS_POR_DEFECTO = {
    "WM_CENTRAL_TLS_CERTFILE": "servidor.crt",
    "WM_CENTRAL_TLS_KEYFILE": "servidor.key",
    "WM_CENTRAL_TLS_CA": "servidor.crt",
    "WM_REGISTRY_TLS_CA": "servidor.crt",
    "WM_WS_TLS_CERTFILE": "ws.crt",
    "WM_WS_TLS_KEYFILE": "ws.key",
    "WM_WS_TLS_CLIENT_CA": "ws.crt",
    "WM_WS_TLS_CA": "ws.crt",
    "WM_WS_TLS_CLIENT_CERTFILE": "ws.crt",
    "WM_WS_TLS_CLIENT_KEYFILE": "ws.key",
}


def tls_path(env_name):
    configured = os.environ.get(env_name, "").strip()
    if configured:
        return configured
    filename = TLS_POR_DEFECTO.get(env_name)
    if not filename:
        return ""
    for base in (os.getcwd(), os.path.dirname(os.path.abspath(__file__))):
        candidate = os.path.join(base, CARPETA_CERTS, filename)
        if os.path.isfile(candidate):
            return candidate
    return ""


def tls_server_context(cert_env, key_env, client_ca_env=None):
    certfile = tls_path(cert_env)
    keyfile = tls_path(key_env)
    if not certfile or not keyfile:
        raise RuntimeError(f"{cert_env} and {key_env} are required")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(certfile, keyfile)
    if client_ca_env is not None:
        client_cafile = tls_path(client_ca_env)
        if not client_cafile:
            raise RuntimeError(f"{client_ca_env} is required")
        context.load_verify_locations(cafile=client_cafile)
        context.verify_mode = ssl.CERT_REQUIRED
    return context


def tls_client_context(ca_env, cert_env=None, key_env=None):
    cafile = tls_path(ca_env)
    if not cafile:
        raise RuntimeError(f"{ca_env} is required")
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=cafile)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.verify_mode = ssl.CERT_REQUIRED
    context.check_hostname = True
    if cert_env is not None or key_env is not None:
        certfile = tls_path(cert_env or "")
        keyfile = tls_path(key_env or "")
        if not certfile or not keyfile:
            raise RuntimeError("client certificate and private key are required")
        context.load_cert_chain(certfile, keyfile)
    return context
