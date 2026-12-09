# WM_Registry: alta y baja de las estaciones de riego (WS) mediante una API REST.
#
#   POST   /api/v1/estaciones            {"id", "ubicacion"} -> 201 {"estacion", "credencial"}
#   GET    /api/v1/estaciones/<id>       estado de registro (sin datos secretos)
#   DELETE /api/v1/estaciones/<id>       baja; exige "Authorization: Bearer <credencial>"
#                                        (o el token de administración WM_REGISTRY_ADMIN_TOKEN)
#   GET    /health
#
# La credencial solo se entrega una vez, en la respuesta del alta. En la BD se guarda
# su SHA-256, que es lo que comprueba WM_Central al autenticar a la WS.
# Comparte la BD SQLite con WM_Central (variable WM_DB).
import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import ssl
import sys
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

PUERTO_POR_DEFECTO = 8443      # 8081 es el del WM_FO_Gateway: no pueden coincidir en el mismo PC

# Mismas ubicaciones que ZONAS_SECTORES en WM_Central: con otra, la Central no podría
# asignarle sector y la WS nunca llegaría a autenticarse.
UBICACIONES = ("Invernadero", "Cripta", "Bosque_Dioses", "Patio_Este",
               "Patio_Armas", "Establos", "Septo")

MAX_CUERPO = 4096


def cert_por_defecto(nombre):
    # certs/ en la carpeta actual, junto al script o en la raíz del proyecto (WM_Registry/..)
    carpeta = Path(__file__).resolve().parent
    for base in (Path.cwd(), carpeta, carpeta.parent):
        ruta = base / "certs" / nombre
        if ruta.is_file():
            return str(ruta)
    return None


class RegistryConfig:
    def __init__(self, host, port, https_enabled, certfile, keyfile):
        self.host = host
        self.port = port
        self.https_enabled = https_enabled
        self.certfile = certfile
        self.keyfile = keyfile

    @classmethod
    def from_environment(cls):
        host = os.environ.get("WM_REGISTRY_HOST", "0.0.0.0")

        try:
            # No se usa PORT: en Railway esa variable es la del panel web de la Central
            port = int(os.environ.get("WM_REGISTRY_PORT", PUERTO_POR_DEFECTO))
        except ValueError as error:
            raise ValueError("WM_REGISTRY_PORT debe ser un número entero") from error
        if not 1 <= port <= 65535:
            raise ValueError("WM_REGISTRY_PORT debe estar entre 1 y 65535")

        # Sin variables, el certificado de generar_certificado.py (certs/servidor.*)
        certfile = os.environ.get("WM_REGISTRY_CERTFILE") or cert_por_defecto("servidor.crt")
        keyfile = os.environ.get("WM_REGISTRY_KEYFILE") or cert_por_defecto("servidor.key")
        # Por defecto HTTPS: el enunciado exige canal seguro con el Registry.
        # Solo se puede desactivar a propósito (WM_REGISTRY_HTTPS=false) cuando el TLS
        # lo pone otro delante, como el dominio https://... de Railway.
        https_value = os.environ.get("WM_REGISTRY_HTTPS", "true").strip().lower()
        if https_value not in ("true", "false", "1", "0", "yes", "no"):
            raise ValueError("WM_REGISTRY_HTTPS debe ser true/false, 1/0 o yes/no")
        https_enabled = https_value in ("true", "1", "yes")

        return cls(host=host, port=port, https_enabled=https_enabled,
                   certfile=certfile, keyfile=keyfile)


class StationAlreadyRegisteredError(Exception):
    pass


class StationNotFoundError(Exception):
    pass


class InvalidCredentialError(Exception):
    pass


def hash_credencial(credencial):
    return hashlib.sha256(credencial.encode("utf-8")).hexdigest()


class RegistryService:
    def __init__(self):
        default_db_path = Path(__file__).resolve().parent.parent / "database.db"
        self.db_path = os.environ.get("WM_DB", str(default_db_path))
        self.admin_token = os.environ.get("WM_REGISTRY_ADMIN_TOKEN") or None
        self._ensure_schema()

    def _connect(self):
        connection = sqlite3.connect(self.db_path, timeout=10)
        connection.execute("PRAGMA busy_timeout = 10000")
        return connection

    def _ensure_schema(self):
        # Da igual quién arranque primero, Central o Registry: los dos dejan la tabla
        # estaciones con las columnas que necesitan.
        connection = self._connect()
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.execute("""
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
                columns = {row[1] for row in connection.execute("PRAGMA table_info(estaciones)")}
                if "RegistryStatus" not in columns:
                    connection.execute(
                        "ALTER TABLE estaciones ADD COLUMN RegistryStatus TEXT NOT NULL DEFAULT 'NOT_REGISTERED'")
                if "RegistryAt" not in columns:
                    connection.execute("ALTER TABLE estaciones ADD COLUMN RegistryAt TEXT")
                if "CredentialHash" not in columns:
                    connection.execute("ALTER TABLE estaciones ADD COLUMN CredentialHash TEXT")
                connection.execute("""
                    CREATE UNIQUE INDEX IF NOT EXISTS idx_estaciones_credential_hash
                    ON estaciones (CredentialHash)
                """)
        finally:
            connection.close()

    def health(self):
        return {"status": "ok", "service": "WM_Registry"}

    def _tabla_existe(self, connection, tabla):
        return connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (tabla,)
        ).fetchone() is not None

    def register_station(self, station_id, location):
        # Alta de una WS. Vale para:
        #   - un ID nuevo,
        #   - una WS que ya estaba en la BD sin registrar (las iniciales de la Central
        #     o las del botón "dar de alta" del panel),
        #   - una WS dada de baja que vuelve (se le da una credencial nueva).
        # Solo se rechaza (409) si ya está REGISTERED.
        connection = self._connect()
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                row = connection.execute(
                    "SELECT RegistryStatus, Location FROM estaciones WHERE ID = ?",
                    (station_id,),
                ).fetchone()
                if row is not None and row[0] == "REGISTERED":
                    raise StationAlreadyRegisteredError

                credential = secrets.token_urlsafe(32)
                credential_hash = hash_credencial(credential)

                if row is None:
                    connection.execute(
                        """INSERT INTO estaciones
                               (ID, Location, Status, RegistryStatus, RegistryAt, CredentialHash)
                           VALUES (?, ?, 'OFFLINE', 'REGISTERED', CURRENT_TIMESTAMP, ?)""",
                        (station_id, location, credential_hash),
                    )
                    reactivada = False
                else:
                    connection.execute(
                        """UPDATE estaciones
                           SET Location = ?,
                               Sector = CASE WHEN Location = ? THEN Sector ELSE NULL END,
                               RegistryStatus = 'REGISTERED',
                               RegistryAt = CURRENT_TIMESTAMP,
                               CredentialHash = ?
                           WHERE ID = ?""",
                        (location, location, credential_hash, station_id),
                    )
                    # Identidad nueva: la clave simétrica y la sesión criptográfica de la
                    # identidad anterior (si las había) dejan de valer.
                    for tabla in ("station_keys", "wm_station_crypto_sessions"):
                        if self._tabla_existe(connection, tabla):
                            connection.execute(f"DELETE FROM {tabla} WHERE StationID = ?", (station_id,))
                    reactivada = row[0] == "DEREGISTERED"

                fila = connection.execute(
                    "SELECT ID, Location, RegistryStatus, RegistryAt FROM estaciones WHERE ID = ?",
                    (station_id,),
                ).fetchone()
            station = {
                "id": fila[0],
                "ubicacion": fila[1],
                "estado_registro": fila[2],
                "fecha_alta": fila[3],
            }
            return station, credential, reactivada
        finally:
            connection.close()

    def get_station(self, station_id):
        connection = self._connect()
        try:
            fila = connection.execute(
                "SELECT ID, Location, RegistryStatus, RegistryAt FROM estaciones WHERE ID = ?",
                (station_id,),
            ).fetchone()
        finally:
            connection.close()
        if fila is None:
            raise StationNotFoundError
        return {"id": fila[0], "ubicacion": fila[1], "estado_registro": fila[2], "fecha_alta": fila[3]}

    def deregister_station(self, station_id, token):
        # Baja: solo la propia WS (con su credencial) o el administrador del Registry.
        connection = self._connect()
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                row = connection.execute(
                    "SELECT RegistryStatus, CredentialHash FROM estaciones WHERE ID = ?",
                    (station_id,),
                ).fetchone()
                if row is None or row[0] not in ("REGISTERED", "DEREGISTERED"):
                    raise StationNotFoundError

                credencial_ok = (
                    token is not None and isinstance(row[1], str) and row[1]
                    and hmac.compare_digest(hash_credencial(token), row[1])
                )
                admin_ok = (
                    token is not None and self.admin_token is not None
                    and hmac.compare_digest(token.encode("utf-8"), self.admin_token.encode("utf-8"))
                )
                if not credencial_ok and not admin_ok:
                    raise InvalidCredentialError

                already_deregistered = row[0] == "DEREGISTERED"
                if not already_deregistered:
                    connection.execute(
                        "UPDATE estaciones SET RegistryStatus = 'DEREGISTERED' WHERE ID = ?",
                        (station_id,),
                    )
            return {"id": station_id, "estado_registro": "DEREGISTERED"}, already_deregistered, admin_ok
        finally:
            connection.close()

    def audit(self, event_type, action, station_id, source_ip, description):
        # Mismo formato que la auditoría de WM_Central (tabla auditoria, si existe)
        timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        event = {
            "timestamp": timestamp,
            "actor": {"type": "WS", "id": station_id},
            "source_ip": source_ip,
            "source_ip_status": "available" if source_ip else "unavailable",
            "source_ip_source": "registry_http_peer",
            "event_type": event_type,
            "action": action,
            "description": description,
            "details": {"transport": "HTTPS"},
        }
        payload = json.dumps(event, ensure_ascii=True, separators=(",", ":"), sort_keys=True)
        print(f"[AUDIT] {payload}", flush=True)
        try:
            connection = self._connect()
            try:
                with connection:
                    if self._tabla_existe(connection, "auditoria"):
                        connection.execute(
                            """INSERT INTO auditoria (Fecha, Estacion, Origen, Accion, Resultado, Detalle)
                               VALUES (?, ?, ?, ?, ?, ?)""",
                            (timestamp, station_id, source_ip, event_type, action, payload),
                        )
            finally:
                connection.close()
        except sqlite3.Error:
            print("[AUDIT] ERROR: no se pudo guardar el evento en la BD", file=sys.stderr)


def id_valido(station_id):
    # Mismas reglas que el protocolo de la Central (sin '#', sin espacios, sin control)
    return (0 < len(station_id) <= 64
            and all(c.isascii() and (c.isalnum() or c in "_-") for c in station_id))


class RegistryRequestHandler(BaseHTTPRequestHandler):
    server_version = "WM_Registry/1.0"
    sys_version = ""

    def send_json(self, status_code, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")   # la respuesta del alta lleva la credencial
        self.end_headers()
        self.wfile.write(body)

    def send_error(self, code, message=None, explain=None):
        self.send_json(code, {"error": {
            "code": code,
            "message": message or self.responses.get(code, ("Error",))[0],
        }})

    def ip_cliente(self):
        ip = self.client_address[0] if self.client_address else None
        # Detrás del proxy /registry de WM_Central (mismo contenedor, en Railway) la petición
        # llega desde 127.0.0.1: solo en ese caso se usa la IP que reenvía la Central.
        if ip in ("127.0.0.1", "::1"):
            reenviada = self.headers.get("X-Forwarded-For", "").split(",")[0].strip()
            if reenviada and len(reenviada) <= 64:
                return reenviada
        return ip

    def station_id_from_path(self):
        # Devuelve el ID de /api/v1/estaciones/<id>, "" si no es válido o None si la ruta es otra
        path = urlsplit(self.path).path
        prefix = "/api/v1/estaciones/"
        if not path.startswith(prefix):
            return None
        try:
            station_id = unquote(path[len(prefix):], errors="strict").strip()
        except UnicodeDecodeError:
            return ""
        return station_id if id_valido(station_id) else ""

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/health":
            self.send_json(200, self.server.service.health())
            return
        station_id = self.station_id_from_path()
        if station_id is None:
            self.send_error(404, "Ruta no encontrada")
        elif not station_id:
            self.send_error(400, "El identificador de la estación no es válido")
        else:
            try:
                self.send_json(200, {"estacion": self.server.service.get_station(station_id)})
            except StationNotFoundError:
                self.send_error(404, "No existe una estación con ese identificador")
            except sqlite3.Error:
                self.send_error(500, "Error interno al consultar la estación")

    def do_POST(self):
        if urlsplit(self.path).path != "/api/v1/estaciones":
            self.send_error(404, "Ruta no encontrada")
            return

        try:
            content_length = int(self.headers.get("Content-Length", "0"))
            if not 0 < content_length <= MAX_CUERPO:
                raise ValueError
            payload = json.loads(self.rfile.read(content_length).decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            self.send_error(400, "El cuerpo debe contener un JSON válido")
            return

        if not isinstance(payload, dict) or not isinstance(payload.get("id"), str) \
                or not isinstance(payload.get("ubicacion"), str):
            self.send_error(400, "Los campos id y ubicacion son obligatorios y deben ser texto")
            return

        station_id = payload["id"].strip()
        location = payload["ubicacion"].strip()
        if not id_valido(station_id):
            self.send_error(400, "El id solo puede tener letras, números, '_' y '-' (máx. 64)")
            return
        if location not in UBICACIONES:
            self.send_error(400, f"Ubicación desconocida. Válidas: {', '.join(UBICACIONES)}")
            return

        try:
            station, credential, reactivada = self.server.service.register_station(station_id, location)
        except StationAlreadyRegisteredError:
            self.server.service.audit("REGISTRY_ALTA", "REJECTED", station_id, self.ip_cliente(),
                                      "Alta rechazada: la estación ya está registrada")
            self.send_error(409, "Ya existe una estación registrada con ese identificador")
            return
        except sqlite3.Error:
            self.send_error(500, "Error interno al guardar la estación")
            return

        self.server.service.audit("REGISTRY_ALTA", "SUCCEEDED", station_id, self.ip_cliente(),
                                  "Alta de nuevo tras una baja" if reactivada else "Alta en el Registry")
        self.send_json(201, {
            "message": "Estación registrada correctamente",
            "estacion": station,
            "credencial": credential,
        })

    def do_DELETE(self):
        station_id = self.station_id_from_path()
        if station_id is None:
            self.send_error(404, "Ruta no encontrada")
            return
        if not station_id:
            self.send_error(400, "El identificador de la estación no es válido")
            return

        esquema, separador, token = self.headers.get("Authorization", "").partition(" ")
        token = token.strip() if separador and esquema.lower() == "bearer" and token.strip() else None

        try:
            station, already_deregistered, por_admin = self.server.service.deregister_station(station_id, token)
        except StationNotFoundError:
            self.send_error(404, "No existe una estación registrada con ese identificador")
            return
        except InvalidCredentialError:
            self.server.service.audit("REGISTRY_BAJA", "REJECTED", station_id, self.ip_cliente(),
                                      "Baja rechazada: credencial ausente o incorrecta")
            self.send_error(401, "La baja exige la credencial de la estación (Authorization: Bearer)")
            return
        except sqlite3.Error:
            self.send_error(500, "Error interno al dar de baja la estación")
            return

        if not already_deregistered:
            self.server.service.audit("REGISTRY_BAJA", "SUCCEEDED", station_id, self.ip_cliente(),
                                      "Baja hecha por el administrador" if por_admin else "Baja en el Registry")
        self.send_json(200, {
            "message": "La estación ya estaba dada de baja" if already_deregistered
            else "Estación dada de baja correctamente",
            "estacion": station,
        })

    def log_message(self, formato, *args):
        # Una línea por petición, sin la cabecera Authorization ni cuerpos
        sys.stderr.write(f"[REGISTRY] {self.address_string()} {formato % args}\n")


class RegistryHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, request_handler_class, service):
        super().__init__(server_address, request_handler_class)
        self.service = service


def create_server(config):
    if config.https_enabled and (not config.certfile or not config.keyfile):
        raise ValueError(
            "HTTPS requiere WM_REGISTRY_CERTFILE y WM_REGISTRY_KEYFILE "
            "(o WM_REGISTRY_HTTPS=false si el TLS lo pone Railway)")

    server = RegistryHTTPServer((config.host, config.port), RegistryRequestHandler, RegistryService())
    if config.https_enabled:
        try:
            tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls_context.minimum_version = ssl.TLSVersion.TLSv1_2
            tls_context.load_cert_chain(config.certfile, config.keyfile)
            server.socket = tls_context.wrap_socket(server.socket, server_side=True)
        except (OSError, ssl.SSLError):
            server.server_close()
            raise
    return server


def main():
    try:
        config = RegistryConfig.from_environment()
        server = create_server(config)
    except (OSError, ValueError, sqlite3.Error) as error:
        print(f"[ERROR] No se pudo iniciar WM_Registry: {error}", file=sys.stderr)
        return 1

    protocol = "https" if config.https_enabled else "http (TLS externo)"
    print(f"WM_Registry escuchando en {protocol}://{config.host}:{config.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nCerrando WM_Registry...")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
