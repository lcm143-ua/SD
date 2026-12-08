import base64
import hashlib
import hmac
import ipaddress
import json
import os
import secrets
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from kafka import KafkaProducer


TOPIC_PETICIONES = "WM_peticiones"
ATTESTATION_HEADER = "wm-fo-attestation"
ATTESTATION_VERSION = 1
MAX_ATTESTATION_AGE_SECONDS = 300
MAX_REQUEST_BYTES = 8192


class GatewayAttestationError(ValueError):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def load_hmac_key(value=None):
    encoded = value if value is not None else os.environ.get("WM_FO_GATEWAY_HMAC_KEY")
    if not encoded:
        raise RuntimeError("WM_FO_GATEWAY_HMAC_KEY is required")
    if not all(c.isalnum() or c in "-_=" for c in encoded):
        raise RuntimeError("WM_FO_GATEWAY_HMAC_KEY must be URL-safe Base64")
    try:
        key = base64.b64decode(
            encoded + "=" * (-len(encoded) % 4), altchars=b"-_", validate=True,
        )
    except (ValueError, TypeError) as error:
        raise RuntimeError("WM_FO_GATEWAY_HMAC_KEY must be URL-safe Base64") from error
    if len(key) < 32:
        raise RuntimeError("WM_FO_GATEWAY_HMAC_KEY must decode to at least 32 bytes")
    return key


def _canonical_payload(topic, message_key, message_value, metadata):
    payload = {
        "metadata": metadata,
        "key": base64.b64encode(message_key).decode("ascii"),
        "topic": topic,
        "value": base64.b64encode(message_value).decode("ascii"),
    }
    return json.dumps(
        payload, ensure_ascii=True, separators=(",", ":"), sort_keys=True
    ).encode("ascii")


def create_attestation(
    signing_key, topic, message_key, message_value, source_ip,
    source_ip_status, source_ip_source, timestamp=None, nonce=None,
):
    metadata = {
        "version": ATTESTATION_VERSION,
        "timestamp": int(time.time()) if timestamp is None else int(timestamp),
        "nonce": secrets.token_urlsafe(24) if nonce is None else nonce,
        "source_ip": source_ip,
        "source_ip_status": source_ip_status,
        "source_ip_source": source_ip_source,
    }
    signature = hmac.new(
        signing_key,
        _canonical_payload(topic, message_key, message_value, metadata),
        hashlib.sha256,
    ).hexdigest()
    return json.dumps(
        {"metadata": metadata, "signature": signature},
        ensure_ascii=True, separators=(",", ":"), sort_keys=True,
    ).encode("ascii")


def verify_attestation(
    encoded_header, signing_key, topic, message_key, message_value,
    now=None, max_age=MAX_ATTESTATION_AGE_SECONDS,
):
    try:
        envelope = json.loads(encoded_header.decode("ascii"))
        metadata = envelope["metadata"]
        signature = envelope["signature"]
        if not isinstance(metadata, dict) or not isinstance(signature, str):
            raise ValueError
        if set(metadata) != {
            "version", "timestamp", "nonce", "source_ip",
            "source_ip_status", "source_ip_source",
        }:
            raise ValueError
        if metadata["version"] != ATTESTATION_VERSION:
            raise ValueError
        timestamp = metadata["timestamp"]
        nonce = metadata["nonce"]
        if not isinstance(timestamp, int) or isinstance(timestamp, bool):
            raise ValueError
        if not isinstance(nonce, str) or not 20 <= len(nonce) <= 128:
            raise ValueError
        if not all(c.isalnum() or c in "-_" for c in nonce):
            raise ValueError
        if not isinstance(metadata["source_ip_source"], str):
            raise ValueError
        status = metadata["source_ip_status"]
        source_ip = metadata["source_ip"]
        if status == "verified":
            if not isinstance(source_ip, str):
                raise ValueError
            if str(ipaddress.ip_address(source_ip)) != source_ip:
                raise ValueError
            if metadata["source_ip_source"] not in ("direct_peer", "trusted_proxy"):
                raise ValueError
        elif status == "unavailable":
            if source_ip is not None:
                raise ValueError
            if metadata["source_ip_source"] not in (
                "proxy_unverified", "peer_unavailable",
            ):
                raise ValueError
        else:
            raise ValueError
        current_time = int(time.time()) if now is None else int(now)
        if abs(current_time - timestamp) > max_age:
            raise GatewayAttestationError("ATTESTATION_EXPIRED")
        expected = hmac.new(
            signing_key,
            _canonical_payload(topic, message_key, message_value, metadata),
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(signature, expected):
            raise GatewayAttestationError("INVALID_SIGNATURE")
    except GatewayAttestationError:
        raise
    except (
        AttributeError, UnicodeDecodeError, json.JSONDecodeError,
        KeyError, TypeError, ValueError,
    ):
        raise GatewayAttestationError("INVALID_ATTESTATION") from None
    return metadata


def validate_request_message(message):
    if not isinstance(message, str) or len(message.encode("utf-8")) > MAX_REQUEST_BYTES:
        raise ValueError("invalid message")
    parts = message.split("#")
    if parts[0] == "SOLICITUD":
        if (
            len(parts) != 4 or not parts[1] or not parts[2]
            or not parts[3].isdigit() or int(parts[3]) <= 0
        ):
            raise ValueError("invalid message")
        return parts[1]
    if parts[0] == "LISTA" and len(parts) == 2 and parts[1]:
        return parts[1]
    raise ValueError("invalid message")


def _trusted_networks(cidr_values):
    try:
        return tuple(ipaddress.ip_network(value.strip(), strict=False)
                     for value in cidr_values if value.strip())
    except ValueError as error:
        raise RuntimeError("invalid trusted proxy CIDR") from error


def resolve_source_ip(peer_ip, headers, *, behind_proxy=False, trusted_proxy_cidrs=()):
    try:
        peer = ipaddress.ip_address(peer_ip)
    except ValueError:
        return None, "unavailable", "peer_unavailable"

    networks = _trusted_networks(trusted_proxy_cidrs)
    if not behind_proxy:
        return str(peer), "verified", "direct_peer"
    if not any(peer in network for network in networks):
        return None, "unavailable", "proxy_unverified"

    forwarded_values = headers.get_all("X-Forwarded-For", [])
    forwarded = []
    for value in forwarded_values:
        forwarded.extend(item.strip() for item in value.split(","))
    if forwarded:
        if len(forwarded) > 16:
            return None, "unavailable", "proxy_unverified"
        try:
            hops = [ipaddress.ip_address(item) for item in forwarded]
        except ValueError:
            return None, "unavailable", "proxy_unverified"
        current = peer
        for hop in reversed(hops):
            if not any(current in network for network in networks):
                break
            current = hop
        return str(current), "verified", "trusted_proxy"

    real_ip_values = headers.get_all("X-Real-IP", [])
    if len(real_ip_values) == 1:
        try:
            return str(ipaddress.ip_address(real_ip_values[0].strip())), "verified", "trusted_proxy"
        except ValueError:
            pass
    return None, "unavailable", "proxy_unverified"


def publish_fo_request(
    producer, signing_key, message, source_ip, source_ip_status, source_ip_source,
    timeout=10,
):
    message_key = validate_request_message(message).encode("utf-8")
    message_value = message.encode("utf-8")
    header = create_attestation(
        signing_key, TOPIC_PETICIONES, message_key, message_value,
        source_ip, source_ip_status, source_ip_source,
    )
    producer.send(
        TOPIC_PETICIONES,
        key=message_key,
        value=message_value,
        headers=[(ATTESTATION_HEADER, header)],
    ).get(timeout=timeout)


def make_handler(producer, signing_key, behind_proxy, trusted_proxy_cidrs):
    class GatewayHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/api/v1/peticiones":
                self._respond(404, {"ok": False})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > MAX_REQUEST_BYTES:
                    raise ValueError("invalid request")
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(body, dict) or set(body) != {"message"}:
                    raise ValueError("invalid request")
                message = body["message"]
                validate_request_message(message)
                source_ip, status, source = resolve_source_ip(
                    self.client_address[0],
                    self.headers,
                    behind_proxy=behind_proxy,
                    trusted_proxy_cidrs=trusted_proxy_cidrs,
                )
                publish_fo_request(
                    producer, signing_key, message, source_ip, status, source
                )
            except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
                self._respond(400, {"ok": False})
                return
            except Exception as error:
                print(f"[FO_GATEWAY] Request processing failed ({type(error).__name__})")
                self._respond(503, {"ok": False})
                return
            self._respond(202, {"ok": True})

        def _respond(self, code, payload):
            content = json.dumps(payload, separators=(",", ":")).encode("ascii")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def log_message(self, *_args):
            return

    return GatewayHandler


def main():
    key = load_hmac_key()
    bootstrap = f"{os.environ.get('KAFKA_HOST', 'localhost')}:{os.environ.get('KAFKA_PORT', '9092')}"
    port = int(os.environ.get(
        "WM_FO_GATEWAY_PORT", os.environ.get("PORT", "8081")
    ))
    proxy_mode = os.environ.get("WM_FO_GATEWAY_PROXY_MODE", "trusted").lower()
    if proxy_mode not in ("direct", "trusted"):
        raise RuntimeError("WM_FO_GATEWAY_PROXY_MODE must be 'direct' or 'trusted'")
    behind_proxy = proxy_mode == "trusted"
    trusted_proxy_cidrs = tuple(
        item.strip() for item in os.environ.get(
            "WM_FO_GATEWAY_TRUSTED_PROXY_CIDRS", ""
        ).split(",") if item.strip()
    )
    _trusted_networks(trusted_proxy_cidrs)
    producer = KafkaProducer(bootstrap_servers=bootstrap, max_block_ms=5000)
    server = ThreadingHTTPServer(
        ("0.0.0.0", port),
        make_handler(producer, key, behind_proxy, trusted_proxy_cidrs),
    )
    print(f"[FO_GATEWAY] Listening on port {port}; source proxy verification configured={behind_proxy and bool(trusted_proxy_cidrs)}")
    try:
        server.serve_forever()
    finally:
        server.server_close()
        producer.close()


if __name__ == "__main__":
    main()
