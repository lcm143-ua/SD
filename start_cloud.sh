#!/bin/sh
# Arranque del contenedor de la Central (Railway o docker run).
#   1. Escribe en certs/ el certificado TLS de la Central si llega en variables de entorno
#      (Railway no monta ficheros): WM_CENTRAL_TLS_CERT_PEM y WM_CENTRAL_TLS_KEY_PEM,
#      cada una con el PEM tal cual o codificado en Base64 (más cómodo de pegar).
#   2. Lanza WM_Registry en segundo plano, solo en 127.0.0.1: desde fuera se llega a él
#      por https://<dominio-de-la-central>/registry/... (proxy del panel web). Comparte
#      la BD con la Central (WM_DB).
#   3. Lanza WM_Central en primer plano.
set -e
cd /app
mkdir -p certs

escribir_pem() {   # $1 = contenido de la variable, $2 = fichero destino
    case "$1" in
        "") return 0 ;;
        -----BEGIN*) printf '%s\n' "$1" > "$2" ;;
        *) printf '%s' "$1" | base64 -d > "$2" ;;
    esac
    chmod 600 "$2"
}
escribir_pem "${WM_CENTRAL_TLS_CERT_PEM:-}" certs/servidor.crt
escribir_pem "${WM_CENTRAL_TLS_KEY_PEM:-}" certs/servidor.key

if [ "${WM_REGISTRY_EMBEBIDO:-1}" = "1" ]; then
    # Si el Registry se cae, se vuelve a lanzar; la Central sigue funcionando
    ( while true; do
          python WM_Registry.py || true
          echo "[ARRANQUE] WM_Registry terminado; se relanza en 3 s"
          sleep 3
      done ) &
    sleep 1   # que cree sus columnas en la BD antes de que arranque la Central
fi

exec python WM_Central.py "${PUERTO_SOCKETS:-5050}" "${KAFKA_HOST:-localhost}" "${KAFKA_PORT:-9092}"
