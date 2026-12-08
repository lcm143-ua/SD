import hashlib
import json
import os
import secrets
import sqlite3
import ssl
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit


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
            port = int(os.environ.get("WM_REGISTRY_PORT", "8081"))
        except ValueError as error:
            raise ValueError("WM_REGISTRY_PORT debe ser un número entero") from error
        if not 1 <= port <= 65535:
            raise ValueError("WM_REGISTRY_PORT debe estar entre 1 y 65535")

        https_value = os.environ.get("WM_REGISTRY_HTTPS", "false").strip().lower()
        if https_value not in ("true", "false", "1", "0", "yes", "no"):
            raise ValueError(
                "WM_REGISTRY_HTTPS debe ser true/false, 1/0 o yes/no"
            )
        https_enabled = https_value in ("true", "1", "yes")

        return cls(
            host=host,
            port=port,
            https_enabled=https_enabled,
            certfile=os.environ.get("WM_REGISTRY_CERTFILE"),
            keyfile=os.environ.get("WM_REGISTRY_KEYFILE"),
        )


class StationAlreadyRegisteredError(Exception):
    pass


class StationNotFoundError(Exception):
    pass


class StationNotRegisteredError(Exception):
    pass


class RegistryService:
    def __init__(self):
        default_db_path = Path(__file__).resolve().parent.parent / "database.db"
        self.db_path = os.environ.get("WM_DB", str(default_db_path))
        self._ensure_registry_columns()

    def _ensure_registry_columns(self):
        connection = sqlite3.connect(self.db_path)
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                columns = {
                    row[1]
                    for row in connection.execute("PRAGMA table_info(estaciones)")
                }
                if not columns:
                    raise sqlite3.OperationalError(
                        "La tabla estaciones no existe en la base de datos"
                    )

                if "RegistryStatus" not in columns:
                    connection.execute(
                        """
                        ALTER TABLE estaciones
                        ADD COLUMN RegistryStatus TEXT NOT NULL
                        DEFAULT 'NOT_REGISTERED'
                        """
                    )
                if "RegistryAt" not in columns:
                    connection.execute(
                        "ALTER TABLE estaciones ADD COLUMN RegistryAt TEXT"
                    )
                if "CredentialHash" not in columns:
                    connection.execute(
                        "ALTER TABLE estaciones ADD COLUMN CredentialHash TEXT"
                    )
                connection.execute(
                    """
                    CREATE UNIQUE INDEX IF NOT EXISTS
                        idx_estaciones_credential_hash
                    ON estaciones (CredentialHash)
                    """
                )
        finally:
            connection.close()

    def health(self):
        return {"status": "ok", "service": "WM_Registry"}

    def register_station(self, station_id, location):
        connection = sqlite3.connect(self.db_path)
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                existing = connection.execute(
                    "SELECT 1 FROM estaciones WHERE ID = ?",
                    (station_id,),
                ).fetchone()
                if existing is not None:
                    raise StationAlreadyRegisteredError

                credential = secrets.token_urlsafe(32)
                credential_hash = hashlib.sha256(
                    credential.encode("utf-8")
                ).hexdigest()
                while connection.execute(
                    "SELECT 1 FROM estaciones WHERE CredentialHash = ?",
                    (credential_hash,),
                ).fetchone() is not None:
                    credential = secrets.token_urlsafe(32)
                    credential_hash = hashlib.sha256(
                        credential.encode("utf-8")
                    ).hexdigest()

                connection.execute(
                    """
                    INSERT INTO estaciones
                        (
                            ID, Location, Status, RegistryStatus,
                            RegistryAt, CredentialHash
                        )
                    VALUES (?, ?, 'OFFLINE', 'REGISTERED', CURRENT_TIMESTAMP, ?)
                    """,
                    (station_id, location, credential_hash),
                )
                row = connection.execute(
                    """
                    SELECT ID, Location, RegistryStatus, RegistryAt
                    FROM estaciones
                    WHERE ID = ?
                    """,
                    (station_id,),
                ).fetchone()
                if row is None:
                    raise sqlite3.DatabaseError(
                        "No se pudo recuperar la estación recién registrada"
                    )
                station = {
                    "id": row[0],
                    "ubicacion": row[1],
                    "estado_registro": row[2],
                    "fecha_alta": row[3],
                }
            return station, credential
        finally:
            connection.close()

    def deregister_station(self, station_id):
        connection = sqlite3.connect(self.db_path)
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                row = connection.execute(
                    "SELECT RegistryStatus FROM estaciones WHERE ID = ?",
                    (station_id,),
                ).fetchone()
                if row is None:
                    raise StationNotFoundError

                if row[0] == "DEREGISTERED":
                    already_deregistered = True
                elif row[0] == "REGISTERED":
                    result = connection.execute(
                        """
                        UPDATE estaciones
                        SET RegistryStatus = 'DEREGISTERED'
                        WHERE ID = ? AND RegistryStatus = 'REGISTERED'
                        """,
                        (station_id,),
                    )
                    if result.rowcount != 1:
                        raise sqlite3.DatabaseError(
                            "No se pudo actualizar el estado de registro"
                        )
                    already_deregistered = False
                else:
                    raise StationNotRegisteredError

            return {
                "id": station_id,
                "estado_registro": "DEREGISTERED",
            }, already_deregistered
        finally:
            connection.close()


class RegistryRequestHandler(BaseHTTPRequestHandler):
    server_version = "WM_Registry/1.0"
    sys_version = ""

    def send_json(self, status_code, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_error(self, code, message=None, explain=None):
        self.send_json(
            code,
            {
                "error": {
                    "code": code,
                    "message": message or self.responses.get(code, ("Error",))[0],
                }
            },
        )

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/health":
            self.send_json(200, self.server.service.health())
            return

        self.send_error(404, "Ruta no encontrada")

    def do_POST(self):
        path = urlsplit(self.path).path
        if path != "/api/v1/estaciones":
            self.send_error(404, "Ruta no encontrada")
            return

        try:
            content_length = int(self.headers.get("Content-Length", "0"))
            if content_length < 0:
                raise ValueError
            payload = json.loads(self.rfile.read(content_length).decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            self.send_error(400, "El cuerpo debe contener un JSON válido")
            return

        if not isinstance(payload, dict):
            self.send_error(400, "El cuerpo JSON debe ser un objeto")
            return
        if "id" not in payload or "ubicacion" not in payload:
            self.send_error(400, "Los campos id y ubicacion son obligatorios")
            return
        if not isinstance(payload["id"], str) or not isinstance(
            payload["ubicacion"], str
        ):
            self.send_error(400, "Los campos id y ubicacion deben ser texto")
            return

        station_id = payload["id"].strip()
        location = payload["ubicacion"].strip()
        if not station_id or not location:
            self.send_error(400, "Los campos id y ubicacion no pueden estar vacíos")
            return

        try:
            station, credential = self.server.service.register_station(
                station_id, location
            )
        except StationAlreadyRegisteredError:
            self.send_error(409, "Ya existe una estación con ese identificador")
            return
        except sqlite3.Error:
            self.send_error(500, "Error interno al guardar la estación")
            return

        self.send_json(
            201,
            {
                "message": "Estación registrada correctamente",
                "estacion": station,
                "credencial": credential,
            },
        )

    def do_DELETE(self):
        path = urlsplit(self.path).path
        prefix = "/api/v1/estaciones/"
        if not path.startswith(prefix):
            self.send_error(404, "Ruta no encontrada")
            return

        encoded_station_id = path[len(prefix):]
        if not encoded_station_id or "/" in encoded_station_id:
            self.send_error(400, "El identificador de la estación no es válido")
            return

        try:
            station_id = unquote(encoded_station_id, errors="strict").strip()
        except UnicodeDecodeError:
            self.send_error(400, "El identificador de la estación no es válido")
            return
        if not station_id:
            self.send_error(400, "El identificador de la estación no puede estar vacío")
            return

        try:
            station, already_deregistered = (
                self.server.service.deregister_station(station_id)
            )
        except StationNotFoundError:
            self.send_error(404, "No existe una estación con ese identificador")
            return
        except StationNotRegisteredError:
            self.send_error(409, "La estación no está registrada")
            return
        except sqlite3.Error:
            self.send_error(500, "Error interno al dar de baja la estación")
            return

        message = (
            "La estación ya estaba dada de baja"
            if already_deregistered
            else "Estación dada de baja correctamente"
        )
        self.send_json(
            200,
            {
                "message": message,
                "estacion": station,
            },
        )


class RegistryHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, request_handler_class, service):
        super().__init__(server_address, request_handler_class)
        self.service = service


def create_server(config):
    server = RegistryHTTPServer(
        (config.host, config.port),
        RegistryRequestHandler,
        RegistryService(),
    )

    if config.https_enabled:
        if not config.certfile or not config.keyfile:
            server.server_close()
            raise ValueError(
                "HTTPS requiere WM_REGISTRY_CERTFILE y WM_REGISTRY_KEYFILE"
            )

        try:
            tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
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

    protocol = "https" if config.https_enabled else "http"
    print(f"WM_Registry escuchando en {protocol}://{config.host}:{config.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nCerrando WM_Registry...")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
