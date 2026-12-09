# WM_Central + WM_Registry (es el que despliega Railway: usa el Dockerfile de la raíz del repo)
#   docker build -t wm-central .
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY WM_Central/WM_Central.py WM_Central/InvernaliaZonas.png ./
COPY WM_Registry/WM_Registry.py WM_Security.py WM_Central/WM_FO_Gateway.py WM_Central/start_cloud.sh ./
# Por si el .sh llega con finales de línea de Windows (CRLF)
RUN sed -i 's/\r$//' start_cloud.sh

# Sin pantalla: solo panel web. La salida sin buffer para verla en los logs de Railway.
# El Registry va dentro del contenedor, solo en 127.0.0.1 (sin TLS propio): fuera se usa
# https://<dominio>/registry/..., y el TLS lo pone el dominio público de Railway.
ENV PYTHONUNBUFFERED=1 WM_GUI=0 \
    WM_REGISTRY_HOST=127.0.0.1 WM_REGISTRY_PORT=8443 WM_REGISTRY_HTTPS=false \
    WM_REGISTRY_INTERNAL_URL=http://127.0.0.1:8443

# 5050: sockets TLS para los WM_WS_M (TCP Proxy en Railway)
# 8080: panel web, API REST y /registry (dominio público en Railway; Railway pasa PORT)
EXPOSE 5050 8080

CMD ["sh", "start_cloud.sh"]
