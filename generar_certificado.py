"""
Genera un certificado autofirmado para las pruebas de la Release 2:
HTTPS del WM_Registry y TLS del socket de WM_Central.

  python generar_certificado.py [nombre_o_ip ...]

Crea certs/servidor.crt (público: se copia a los PCs de las WS) y
certs/servidor.key (privado: solo en la máquina del servidor, NUNCA al repo).
"""
import datetime
import ipaddress
import os
import sys
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

CARPETA = "certs"

nombres = ["localhost", "127.0.0.1"] + sys.argv[1:]
san = []
for n in nombres:
    try:
        san.append(x509.IPAddress(ipaddress.ip_address(n)))
    except ValueError:
        san.append(x509.DNSName(n))

clave = rsa.generate_private_key(public_exponent=65537, key_size=2048)
nombre = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "WaterManagement SD")])
ahora = datetime.datetime.now(datetime.timezone.utc)
ski = x509.SubjectKeyIdentifier.from_public_key(clave.public_key())
cert = (x509.CertificateBuilder()
        .subject_name(nombre).issuer_name(nombre)
        .public_key(clave.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(ahora - datetime.timedelta(minutes=5))
        .not_valid_after(ahora + datetime.timedelta(days=365))
        .add_extension(x509.SubjectAlternativeName(san), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(ski, critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_subject_key_identifier(ski), critical=False)
        .sign(clave, hashes.SHA256()))

os.makedirs(CARPETA, exist_ok=True)
with open(os.path.join(CARPETA, "servidor.key"), "wb") as f:
    f.write(clave.private_bytes(serialization.Encoding.PEM,
                                serialization.PrivateFormat.TraditionalOpenSSL,
                                serialization.NoEncryption()))
with open(os.path.join(CARPETA, "servidor.crt"), "wb") as f:
    f.write(cert.public_bytes(serialization.Encoding.PEM))
print(f"Creados {CARPETA}/servidor.crt y {CARPETA}/servidor.key para: {', '.join(nombres)}")
