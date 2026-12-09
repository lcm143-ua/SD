# Guía de despliegue – WaterManagement (Release 2)

Escenario de la corrección:

| Dónde | Qué |
|---|---|
| Railway (cloud) | Kafka · WM_Central + WM_Registry (mismo servicio, misma BD) · WM_FO_Gateway · Front |
| PC de laboratorio 1 | Varios WM_FO (Docker) y WM_W |
| PC de laboratorio 2 | Varias WS: WM_WS_M + WM_WS_E (Docker) |

Ubicaciones válidas: `Invernadero`, `Cripta`, `Bosque_Dioses`, `Patio_Este`, `Patio_Armas`,
`Establos`, `Septo`. Operarios dados de alta: `FO_01`, `FO_02`, `FO_03`.

## 0. Resumen de comunicaciones

| De → A | Tecnología | Mensajes |
|---|---|---|
| WM_WS_M → WM_Registry | HTTPS (API REST) | `POST /api/v1/estaciones` alta → credencial · `DELETE /api/v1/estaciones/<id>` baja con `Authorization: Bearer <credencial>` |
| WM_WS_M → WM_Central | TLS + sockets `<STX><DATA><ETX><LRC>`; tras autenticar, sobres AES-256-GCM | `REGISTER#id#ubicacion#credencial` (o `RENOVAR#...` para pedir clave nueva) → `ACK#REGISTER_OK#id#clave#sesion`; después `ESTADO`, `PING`, `FIN` cifrados |
| WM_WS_E ↔ WM_WS_M | TLS mutuo + sockets; sobres AES-256-GCM | `ID#id#clave#sesion#sesion.N` (o `SIN_CLAVE` si la WS no está autenticada o su clave fue revocada), luego `CENTRAL#OK/KO`, `HEALTH` |
| WM_WS_E → WM_Central | Kafka `WM_eventos` (valor cifrado AES-256-GCM) | `RIEGO_INICIO`, `TELEMETRIA`, `RIEGO_FIN`, `RECHAZADO` |
| WM_Central → WM_WS_E | Kafka `WM_ordenes` (valor cifrado AES-256-GCM) | `REGAR`, `BLOQUEAR`, `ACTIVAR` |
| WM_FO → WM_FO_Gateway → WM_Central | HTTP al gateway; Kafka `WM_peticiones` con atestación HMAC | `SOLICITUD#op#ws#limite`, `LISTA#op` |
| WM_Central → WM_FO | Kafka `WM_respuestas` | `RECIBIDA`, `AUTORIZADO`, `DENEGADO`, `INICIO`, `TELEMETRIA`, `RESUMEN`, `LISTA` |
| WM_W → API_Central | HTTPS REST con `Authorization: Bearer <WM_API_SERVICE_TOKEN>` | `PUT /api/clima/<id>` (clima cada 4 s), `DELETE /api/clima/<id>` |
| Front → API_Central | HTTP(S) REST, solo lectura | `GET /api/v1/estaciones`, `operarios`, `clima`, `riegos/activos`, `eventos` |

El broker Kafka usa PLAINTEXT: lo que protege `WM_eventos` y `WM_ordenes` es el cifrado
de la aplicación (el broker sí ve topics, IDs y tamaños). `WM_peticiones` y `WM_respuestas`
no van cifrados.

## 1. Secretos y certificados (se generan una vez)

### 1.1 Tokens y claves

Para cada uno, generar un valor con:

```
py -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode('ascii'))"
```

| Variable | Dónde se define | Para qué |
|---|---|---|
| `WM_KEY_ENCRYPTION_KEY` | Central | Clave maestra que cifra en la BD las claves de las WS. **No cambiarla nunca**: con otra, las claves guardadas no se pueden leer |
| `WM_FO_GATEWAY_HMAC_KEY` | Central y Gateway (el mismo valor) | Firma de las peticiones de los FO |
| `WM_API_SERVICE_TOKEN` | Central y WM_W (el mismo valor) | Escrituras de WM_W en la API_Central (clima y alertas) |
| `WM_PANEL_TOKEN` | Central | Acciones del panel web: alta de estaciones, órdenes y revocar clave. Se pide en el navegador al pulsar el botón |
| `WM_REGISTRY_ADMIN_TOKEN` | Central (lo lee el Registry embebido) | Opcional: baja de una WS desde fuera sin su credencial (administración) |

Ninguno va al repositorio. Sin `WM_API_SERVICE_TOKEN` / `WM_PANEL_TOKEN` las escrituras
correspondientes responden 503 (fallan cerradas); con un token incorrecto, 401 auditado.

### 1.2 Certificados TLS

```
python generar_certificado.py NOMBRE_O_IP_DE_LA_CENTRAL     # certs/servidor.crt + servidor.key
python generar_certificado.py --ws                          # certs/ws.crt + ws.key
```

- `servidor.*`: TLS del socket de la Central y HTTPS del Registry cuando no está en Railway.
  El `.key` se queda en la máquina de la Central. El `.crt` se copia a los PCs de las WS.
- `ws.*`: TLS mutuo Monitor ↔ Engine. Se copia solo al PC de las WS, así las estaciones
  no llevan la clave privada de la Central.
- Ambos incluyen siempre `localhost` y `127.0.0.1`. El Monitor comprueba que el nombre al que
  se conecta está en el certificado: hay que pasar como argumento el nombre o IP real de la
  Central (p. ej. `xxxxx.proxy.rlwy.net` en Railway o `IP_A` en el aula) **o** definir en los
  Monitores `WM_CENTRAL_TLS_SERVER_NAME=localhost`. La confianza sigue anclada al
  `servidor.crt` concreto, por lo que no se pierde seguridad.

**Rutas por defecto.** Si no se definen las variables `WM_*_TLS_*`, cada programa busca los
ficheros en `certs/` (de la carpeta actual o la del proyecto):

| Programa | Usa por defecto | Variable para cambiarlo |
|---|---|---|
| WM_Central | `certs/servidor.crt`, `certs/servidor.key` | `WM_CENTRAL_TLS_CERTFILE`, `WM_CENTRAL_TLS_KEYFILE` |
| WM_Registry | `certs/servidor.crt`, `certs/servidor.key` | `WM_REGISTRY_CERTFILE`, `WM_REGISTRY_KEYFILE` |
| WM_WS_M → Central | confía en `certs/servidor.crt` | `WM_CENTRAL_TLS_CA`, `WM_CENTRAL_TLS_SERVER_NAME` |
| WM_WS_M → Registry | Railway (`*.railway.app`): CA públicas · otro: `certs/servidor.crt` | `WM_REGISTRY_TLS_CA` |
| WM_WS_M ← Engine | `certs/ws.crt`, `certs/ws.key`; exige cert de cliente firmado por `ws.crt` | `WM_WS_TLS_CERTFILE`, `WM_WS_TLS_KEYFILE`, `WM_WS_TLS_CLIENT_CA` |
| WM_WS_E → Monitor | confía en `certs/ws.crt` y se presenta con `ws.crt`/`ws.key` | `WM_WS_TLS_CA`, `WM_WS_TLS_CLIENT_CERTFILE`, `WM_WS_TLS_CLIENT_KEYFILE`, `WM_WS_TLS_SERVER_NAME` |

Si falta un certificado, el programa no arranca: nunca se cae a sockets en claro.

## 2. Railway

Todo en el mismo proyecto de Railway.

### 2.1 Kafka
1. **+ New → Template → Kafka** (apache/kafka, KRaft) → Deploy.
2. Servicio Kafka → **Settings → Networking → TCP Proxy** → puerto `9092`.
   Apuntar `KAFKA_HOST` = `xxxxx.proxy.rlwy.net` y `KAFKA_PORT` = `NNNNN`.
3. En **Variables**, comprobar que `KAFKA_ADVERTISED_LISTENERS` anuncia ese host:puerto público
   (si anuncia `*.railway.internal`, los clientes de fuera conectan y luego dan timeout).
4. Prueba desde el PC: `python ParteKafka/prueba_kafka.py KAFKA_HOST KAFKA_PORT`.

### 2.2 WM_Central + WM_Registry
Railway solo da un dominio HTTPS por servicio y un volumen no se puede compartir entre
servicios, pero Central y Registry tienen que usar la **misma BD**. Por eso van en el mismo
contenedor (`Dockerfile` de la raíz + `WM_Central/start_cloud.sh`):

- El Registry escucha solo en `127.0.0.1:8443`, dentro del contenedor.
- El panel web de la Central le reenvía todo lo que llega a `/registry/...`. Desde fuera,
  la URL del Registry es **`https://<dominio-de-la-central>/registry`** y el HTTPS lo pone
  el dominio de Railway (certificado público válido).

Pasos:

1. **+ New → GitHub Repo →** este repositorio. Railway usa el `Dockerfile` de la raíz.
   En **Settings → Source**, elegir la rama que se despliega.
2. Certificado de la Central en variables (Railway no monta ficheros). Con el TCP Proxy del
   paso 4 ya creado, generar el certificado con ese nombre y pasarlo a Base64:
   ```
   python generar_certificado.py xxxxx.proxy.rlwy.net
   [Convert]::ToBase64String([IO.File]::ReadAllBytes("$PWD\certs\servidor.crt"))
   [Convert]::ToBase64String([IO.File]::ReadAllBytes("$PWD\certs\servidor.key"))
   ```
   `WM_Central/start_cloud.sh` los escribe en `certs/` al arrancar el contenedor.
3. **Variables** del servicio:

   | Variable | Valor |
   |---|---|
   | `KAFKA_HOST` / `KAFKA_PORT` | TCP Proxy de Kafka |
   | `PUERTO_SOCKETS` | `5050` |
   | `WM_DB` | `/data/database.db` (la usan Central y Registry) |
   | `WM_CENTRAL_TLS_CERT_PEM` | Base64 (o PEM) de `certs/servidor.crt` |
   | `WM_CENTRAL_TLS_KEY_PEM` | Base64 (o PEM) de `certs/servidor.key` |
   | `WM_KEY_ENCRYPTION_KEY` | ver 1.1 |
   | `WM_FO_GATEWAY_HMAC_KEY` | ver 1.1 (igual que el Gateway) |
   | `WM_API_SERVICE_TOKEN` | ver 1.1 (igual que WM_W) |
   | `WM_PANEL_TOKEN` | ver 1.1 |
   | `WM_REGISTRY_ADMIN_TOKEN` | opcional, ver 1.1 |

   El `Dockerfile` ya fija `WM_GUI=0`, `WM_REGISTRY_HOST=127.0.0.1`,
   `WM_REGISTRY_PORT=8443`, `WM_REGISTRY_HTTPS=false` y
   `WM_REGISTRY_INTERNAL_URL=http://127.0.0.1:8443`. No hay que tocarlos.
4. **Volumen**, para que la BD sobreviva a los despliegues: **Attach Volume** → mount path `/data`.
5. **Settings → Networking**:
   - **TCP Proxy** → puerto `5050`: `CENTRAL_HOST:CENTRAL_PORT` para los Monitores.
   - **Generate Domain** → puerto `8080`: panel web, API_Central y `/registry`.
6. En los logs deben salir `WM_Registry escuchando en http (TLS externo)://127.0.0.1:8443`,
   `[PANEL] Panel web en ...` y `[KAFKA] Conectado al broker ...`.
   Comprobación: `https://<dominio-de-la-central>/registry/health` → `{"status": "ok", ...}`.

Cada `git push` a la rama configurada vuelve a desplegar (CI/CD).

### 2.3 WM_FO_Gateway
1. Otro servicio desde el mismo repositorio con la variable
   `RAILWAY_DOCKERFILE_PATH=Dockerfile.gateway`. **Generate Domain** al puerto que indica `PORT`.
2. Variables:

   | Variable | Valor |
   |---|---|
   | `KAFKA_HOST` / `KAFKA_PORT` | TCP Proxy de Kafka |
   | `WM_FO_GATEWAY_HMAC_KEY` | el mismo que en la Central |
   | `WM_FO_GATEWAY_PROXY_MODE` | `trusted` |
   | `WM_FO_GATEWAY_TRUSTED_PROXY_CIDRS` | vacío salvo que se hayan verificado los rangos del proxy de Railway |

   Con la lista vacía, el gateway funciona pero firma la IP del FO como no disponible. No
   se usa `direct` en Railway: el peer TCP sería el proxy, no el operario.

### 2.4 Front
1. Otro servicio desde el mismo repositorio con `RAILWAY_DOCKERFILE_PATH=Dockerfile.front`.
2. Variable `API_CENTRAL_URL=https://<dominio-de-la-central>`. **Generate Domain** al puerto
   de `PORT`.
3. El Front solo hace GET a la API_Central (estaciones, operarios, clima, riegos activos y
   eventos). No tiene tokens ni puede modificar nada. Se refresca cada 2 s.

## 3. WM_W (Weather Control Office)

En cualquier PC con Internet:

```
$env:OPENWEATHER_KEY = "<api key de OpenWeather>"
$env:WM_API_SERVICE_TOKEN = "<el mismo que en la Central>"
python WM_W/WM_W.py https://<dominio-de-la-central>
```

`WM_W/ciudades.json` asocia cada WS a una ciudad y se puede editar en caliente. Si hay helada
(menos de 0 °C) o precipitación (lluvia, nieve, tormenta), la Central bloquea la WS
(`ALERTA_CLIMA`) hasta que el clima vuelva a ser normal. Ver el contrato completo en el `README.md`.

## 4. Estaciones (WM_WS_M + WM_WS_E)

```
python WM_WS/WM_WS_M.py <puerto_engine> <ip_central> <puerto_central> <url_registry> <id_ws> <ubicacion>
python WM_WS/WM_WS_E.py <ip_kafka> <puerto_kafka> <ip_monitor> <puerto_monitor>
```

Menú del Monitor:

| Opción | Acción |
|---|---|
| `1` | Alta en el Registry. La credencial se guarda en `credenciales_<id>.json` (o se toma de `WM_WS_CREDENTIAL`) y la WS se autentica sola en la Central |
| `2` | Baja en el Registry (con su credencial). Corta la conexión con la Central |
| `3` | Autenticarse de nuevo pidiendo **clave nueva** (`RENOVAR`). Es lo que se hace tras una revocación |
| `4` | Ver estado: Registry, Central, huella de la clave (nunca la clave) y estado de la WS |
| `5` | Enviar un comando a la Central |
| `0` | Salir |

Menú del Engine: `R <segundos>` riego manual, `P` parar, `K` provocar fuga, `O` resolver fuga, `FIN`.
Mientras el Monitor no tiene clave, el Engine avisa `[SEGURIDAD] ... FUERA DE SERVICIO` y no riega.

**Revocación.** En el panel web de la Central, en **Revocar clave**, se elige la estación
(pide `WM_PANEL_TOKEN`). La Central borra su clave, la deja `STOPPED` y corta su sesión. El
Monitor muestra `[SEGURIDAD] La Central ha REVOCADO la clave` y no vuelve a entrar solo. Con
la opción `3` pide una clave nueva y la WS vuelve a funcionar.

### 4.1 Con Docker (laboratorio, Central en Railway)

Copiar al PC la carpeta `certs/` con `servidor.crt`, `ws.crt` y `ws.key` (**sin** `servidor.key`).
Monitor y Engine van en contenedores distintos de una misma red. El Engine se conecta al
Monitor por su nombre de contenedor, así que se le indica `WM_WS_TLS_SERVER_NAME=localhost`
(nombre incluido en `ws.crt`):

```
docker build -f Dockerfile.ws -t wm-ws .
docker network create wm

docker run -it --rm --network wm -v "${PWD}/certs:/app/certs:ro" -v ws01:/data -e WM_WS_STATE_DIR=/data --name ws01-m wm-ws python WM_WS_M.py 8000 CENTRAL_HOST CENTRAL_PORT https://<dominio-de-la-central>/registry WS_01 Bosque_Dioses
docker run -it --rm --network wm -v "${PWD}/certs:/app/certs:ro" -v ws01:/data -e WM_WS_STATE_DIR=/data -e WM_WS_TLS_SERVER_NAME=localhost --name ws01-e wm-ws python WM_WS_E.py KAFKA_HOST KAFKA_PORT ws01-m 8000
```

Para WS_02, lo mismo con `ws02`, `ws02-m`, `ws02-e` y otra ubicación. El volumen `/data`
guarda los contadores anti-repetición de la WS. La credencial del alta queda en el
contenedor del Monitor (`credenciales_WS_01.json`). Para conservarla entre ejecuciones con
`--rm`, se le puede pasar con `-e WM_WS_CREDENTIAL=...`.

Si el certificado de la Central no se generó con el nombre del TCP Proxy, añadir al Monitor
`-e WM_CENTRAL_TLS_SERVER_NAME=localhost`.

### 4.2 Operarios
```
docker build -f Dockerfile.fo -t wm-fo .
docker run -it --rm -e WM_FO_GATEWAY_URL=https://<dominio-del-gateway> wm-fo python WM_FO.py KAFKA_HOST KAFKA_PORT FO_01 peticiones.txt
docker run -it --rm -e WM_FO_GATEWAY_URL=https://<dominio-del-gateway> wm-fo python WM_FO.py KAFKA_HOST KAFKA_PORT FO_02
```
Menú: `R <estacion> <segundos>`, `L` (estado de las estaciones), `F <fichero>`, `FIN`.
`WM_FO/peticiones.txt` (dentro de la imagen, `peticiones.txt`): una línea `id_estacion#segundos`.
Las líneas con `//` se ignoran y entre peticiones hay 4 s.

## 5. Prueba en el aula (sin Railway): 1 PC central + 2 PCs

| PC | Qué arranca |
|---|---|
| PC A | Kafka + WM_Central + WM_Registry + WM_FO_Gateway (+ Front) |
| PC B | WS_01 y WS_02 (monitor + engine) y FO_01 |
| PC C | WS_03 y WS_04, FO_02 (con `WM_FO/peticiones.txt`) y WM_W |

En todos: `pip install -r requirements.txt` y el repositorio actualizado (`git pull`).
Todos los comandos se lanzan **desde la raíz del repositorio** (ahí están `certs/` y `database.db`).
`IP_A` es la IPv4 del PC A en la red del aula (`ipconfig`).

### 5.1 PC A
1. Certificados: `python generar_certificado.py IP_A` y `python generar_certificado.py --ws`.
   Copiar `certs/servidor.crt`, `certs/ws.crt` y `certs/ws.key` a `certs/` en los PCs B y C.
2. Firewall (PowerShell de administrador, una vez):
   ```
   netsh advfirewall firewall add rule name="WM" dir=in action=allow protocol=TCP localport=9092,5050,8080,8081,8443,3000
   ```
3. Kafka (ventana abierta): `ParteKafka\arrancar_kafka.bat IP_A`. Anuncia `IP_A:9092`. **No
   borrar topics** con Kafka en Windows: tumba el broker.
4. En cada ventana, las variables de la sección 1.1 que le tocan (`$env:NOMBRE = "valor"`).
   Central y Registry, además, con el mismo `WM_DB` (por defecto los dos usan `database.db`
   de la raíz del repo):
   ```
   python WM_Central/WM_Central.py 5050 IP_A 9092
   python WM_Registry/WM_Registry.py            # https://IP_A:8443 con certs/servidor.*
   $env:KAFKA_HOST="IP_A"; $env:KAFKA_PORT="9092"; $env:WM_FO_GATEWAY_PROXY_MODE="direct"
   python WM_Central/WM_FO_Gateway.py
   $env:API_CENTRAL_URL="http://127.0.0.1:8080"; node Front/server.js    # http://IP_A:3000
   ```

### 5.2 PCs B y C
1. Comprobar Kafka: `python ParteKafka/prueba_kafka.py IP_A 9092` (tiene que terminar en `[OK]`).
2. Un terminal por proceso. El Engine va en el mismo PC que su Monitor (`127.0.0.1`) y cada WS
   usa un puerto de Engine distinto:
   ```
   python WM_WS/WM_WS_M.py 8001 IP_A 5050 https://IP_A:8443 WS_01 Bosque_Dioses
   python WM_WS/WM_WS_E.py IP_A 9092 127.0.0.1 8001
   python WM_WS/WM_WS_M.py 8002 IP_A 5050 https://IP_A:8443 WS_02 Patio_Armas
   python WM_WS/WM_WS_E.py IP_A 9092 127.0.0.1 8002
   $env:WM_FO_GATEWAY_URL = "http://IP_A:8081"
   python WM_FO/WM_FO.py IP_A 9092 FO_01
   python WM_W/WM_W.py http://IP_A:8080          # en el PC C, con OPENWEATHER_KEY y WM_API_SERVICE_TOKEN
   ```
   Cada Engine guarda su riego en curso en `riego_WS_xx.json` en la carpeta desde la que se
   lanza. Para probar la caída del Engine, hay que volver a lanzarlo desde la misma carpeta.

## 6. Pruebas en local (un solo PC)

Desde la raíz del repositorio:

```
ParteKafka\arrancar_kafka.bat localhost
python generar_certificado.py ; python generar_certificado.py --ws
python WM_Central/WM_Central.py 5050 localhost 9092
python WM_Registry/WM_Registry.py
python WM_Central/WM_FO_Gateway.py                     # con WM_FO_GATEWAY_PROXY_MODE=direct
python WM_WS/WM_WS_M.py 8000 127.0.0.1 5050 https://127.0.0.1:8443 WS_01 Bosque_Dioses
python WM_WS/WM_WS_E.py localhost 9092 127.0.0.1 8000
python WM_FO/WM_FO.py localhost 9092 FO_01 WM_FO/peticiones.txt
```

En local se abre el panel de escritorio (Tkinter) y además el panel web en http://localhost:8080.

## 7. API_Central

| Método | Ruta | Auth | Función |
|---|---|---|---|
| `GET` | `/api/v1/estaciones` | — | Estado operativo, registro, conexión, clave (`VIGENTE`/`REVOCADA`/`SIN_CLAVE`), alerta climática |
| `GET` | `/api/v1/operarios` | — | `ACTIVO` (actividad en los últimos 5 min), `INACTIVO`, `SIN_ACTIVIDAD`; riegos en curso |
| `GET` | `/api/v1/riegos/activos` | — | Riegos sin terminar |
| `GET` | `/api/v1/clima` | — | Último clima recibido de WM_W por estación |
| `GET` | `/api/v1/eventos` | — | Últimos mensajes de la Central (para el Front) |
| `PUT` / `DELETE` | `/api/clima/<id>` | servicio | Clima enviado por WM_W / dejar de vigilar una WS |
| `PUT` / `DELETE` | `/api/v1/estaciones/<id>/alerta-climatica` | servicio | Activar / cancelar una alerta a mano |
| `POST` | `/api/alta`, `/api/orden`, `/api/revocar` | panel | Acciones del panel web |
| cualquiera | `/registry/...` | (las del Registry) | Proxy al WM_Registry embebido (solo si existe `WM_REGISTRY_INTERNAL_URL`) |

"servicio" = `Authorization: Bearer <WM_API_SERVICE_TOKEN>`; "panel" = `Bearer <WM_PANEL_TOKEN>`.

## 8. Auditoría

Todos los eventos (altas y bajas del Registry, autenticaciones, revocaciones, órdenes,
peticiones FO, alertas climáticas, accesos rechazados al panel) se guardan como filas en
la tabla `auditoria` de `WM_DB`, con fecha, IP de origen, acción y el evento JSON. La IP
de una WS es la del peer TCP. La del Registry en Railway es la que reenvía la Central en
`X-Forwarded-For`, que el Registry solo acepta si la petición le llega desde 127.0.0.1. La
de un FO la firma el gateway y nunca sale del cuerpo del mensaje. Las claves, credenciales
y tokens no se escriben en los logs.
