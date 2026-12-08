# Guía de despliegue – WaterManagement

Escenario de la corrección:

| Dónde | Qué |
|---|---|
| Railway (cloud) | Kafka, WM_Central y su BD SQLite |
| PC de laboratorio 1 | Varios WM_FO (Docker) |
| PC de laboratorio 2 | Varias WS: WM_WS_M + WM_WS_E (Docker) |

## Comunicaciones

| De → A | Tecnología | Mensajes |
|---|---|---|
| WM_WS_E ↔ WM_WS_M | TLS + sockets `<STX><DATA><ETX><LRC>` y sobres AES-256-GCM | Identidad inicial `ID#id_ws#clave_base64#sesion#sesion_engine`, seguida de mensajes cifrados |
| WM_WS_M → WM_Central | TLS + sockets `<STX><DATA><ETX><LRC>` y sobres AES-256-GCM tras autenticar | `REGISTER#id#ubicacion#credencial`; ACK inicial con la clave; después `ESTADO#id#estado`, `PING#id`, `FIN` cifrados |
| WM_WS_E → WM_Central | Kafka `WM_eventos` (payload cifrado con AES-256-GCM) | `RIEGO_INICIO`, `TELEMETRIA`, `RIEGO_FIN`, `RECHAZADO` |
| WM_Central → WM_WS_E | Kafka `WM_ordenes` (payload cifrado con AES-256-GCM) | `REGAR`, `BLOQUEAR`, `ACTIVAR` |
| WM_FO → WM_FO_Gateway → WM_Central | HTTP al gateway; Kafka `WM_peticiones` para negocio | `SOLICITUD#op#ws#limite`, `LISTA#op` |
| WM_Central → WM_FO | Kafka `WM_respuestas` | `RECIBIDA`, `AUTORIZADO`, `DENEGADO`, `INICIO`, `TELEMETRIA`, `RESUMEN`, `LISTA` (todos con `#op#ws#...`) |

Cada mensaje de Kafka lleva como clave el ID de la estación o del operario; cada
engine y cada FO lee el topic completo y se queda solo con los mensajes que llevan su ID.
El gateway conserva sin cambios el valor y la clave Kafka de las peticiones FO; añade
una cabecera de atestación HMAC que Central valida antes de procesarlas.

## Cifrado de canales WS (Fase 15)

La autenticación inicial Central↔Monitor y la entrega de la clave usan TLS. El canal
Monitor↔Engine también usa TLS. Tras autenticar, los mensajes operativos de ambos canales
de socket se protegen adicionalmente con AES-256-GCM. El sobre AEAD versionado vincula
estación, sesión, canal, dirección y secuencia; los contadores/replay IDs se conservan en
SQLite para rechazar mensajes repetidos. TLS verifica el nombre del servidor: el SAN del
certificado debe coincidir con `WM_CENTRAL_TLS_SERVER_NAME` o
`WM_WS_TLS_SERVER_NAME` (si no se configura, se usa el host de conexión).

Central necesita:

| Variable | Uso |
|---|---|
| `WM_CENTRAL_TLS_CERTFILE` | Certificado TLS de Central |
| `WM_CENTRAL_TLS_KEYFILE` | Clave privada de ese certificado |

Cada Monitor debe confiar en la CA que firmó el certificado de Central mediante
`WM_CENTRAL_TLS_CA`. El Monitor también sirve el canal TLS local: configura
`WM_WS_TLS_CERTFILE` y `WM_WS_TLS_KEYFILE`; el Engine debe confiar en su CA mediante
`WM_WS_TLS_CA`. El canal local usa TLS mutuo: el Monitor exige el certificado cliente del
Engine y lo valida con `WM_WS_TLS_CLIENT_CA`; el Engine carga su certificado y clave privada
desde `WM_WS_TLS_CLIENT_CERTFILE` y `WM_WS_TLS_CLIENT_KEYFILE`. Usa una CA/identidad de
cliente específica por estación para que otra WS no pueda conectarse y obtener esta clave.
Las aplicaciones fallan cerradas si faltan certificados o CA; no hay fallback a sockets en
claro. Protege las claves privadas de los certificados como secretos de despliegue y no las
incluyas en Git.

`WM_WS_STATE_DB` puede fijar la ruta del SQLite local que conserva contadores y deduplicación.
Debe estar en almacenamiento persistente para que una reconexión no reinicie los contadores
de secuencia. Monitor y Engine de una WS pueden compartir el volumen de esa estación; no
compartas sus ficheros de estado con otros tenants. Central crea sus tablas criptográficas
en la misma base configurada por `WM_DB`, que también debe ser persistente.

## Auditoría estructurada (Fase 17)

Central conserva cada evento como una fila independiente en `auditoria` de la base `WM_DB`;
el campo `Detalle` contiene el evento JSON estructurado. `WM_DB` debe apuntar al almacenamiento
persistente ya usado por Central. La IP de una WS procede del peer de su conexión TCP. Las
peticiones FO pasan por `WM_FO_Gateway`: este obtiene el peer TCP directamente o, únicamente
si el peer pertenece a un CIDR de proxy configurado como confiable, obtiene la dirección de
la cabecera reenviada. Nunca usa una IP incluida en el cuerpo FO. Si el proxy no se puede
verificar, firma la petición con IP nula y Central la registra como no disponible.

La cabecera HMAC cubre topic, key, value, timestamp, nonce e IP observada. Central comprueba
la firma, la antigüedad y el uso único del nonce mediante `wm_fo_gateway_nonces` en `WM_DB`;
rechaza y audita las peticiones Kafka sin una atestación válida o con nonce repetido. No se
registran la clave HMAC ni el contenido de la cabecera. La key Kafka y los valores de negocio
se mantienen: `WM_peticiones` y `WM_respuestas` conservan sus topics y formatos.

En Railway, no se debe asumir que `X-Real-IP` identifica al FO solo porque exista. El gateway
debe arrancar con `WM_FO_GATEWAY_PROXY_MODE=trusted` y
`WM_FO_GATEWAY_TRUSTED_PROXY_CIDRS` solo puede contener rangos confirmados por Railway y
validados mediante una petición de prueba que incluya headers falsificados. Hasta completar
esa verificación, el gateway acepta la petición pero firma `source_ip: null`; no atribuye la
IP del proxy como si fuera la del operario. La dirección que se pueda verificar en Internet
es la IP pública observada (posiblemente la salida NAT), no la IP privada del PC.

## API_Central (Fase 18)

El servidor HTTP del panel expone también la API para consumidores de servicio:

| Método | Ruta | Función |
|---|---|---|
| `GET` | `/api/v1/operarios` | Lista operarios; `estado` será `UNKNOWN` y `conectado` `null` mientras FO no envíe heartbeats |
| `GET` | `/api/v1/estaciones` | Consulta estados operativos, estado Registry y alerta climática |
| `GET` | `/api/v1/riegos/activos` | Lista riegos cuyo campo `Fin` aún es `NULL` |
| `PUT` | `/api/v1/estaciones/{id}/alerta-climatica` | Crea o actualiza una alerta. JSON: `{"descripcion":"...","severidad":"WARNING"}` |
| `DELETE` | `/api/v1/estaciones/{id}/alerta-climatica` | Cancela la alerta de una estación |

Las rutas de consulta no requieren token. Las escrituras requieren
`Authorization: Bearer <WM_API_SERVICE_TOKEN>`; configura `WM_API_SERVICE_TOKEN` como
secreto en el servicio de Central y comparte el valor únicamente con WM_W. Si la variable
no está configurada, las escrituras fallan cerradas con HTTP 503; un token ausente o
incorrecto devuelve HTTP 401. No se habilita CORS porque WM_W es un consumidor servidor a
servidor, no un navegador.

La API no mantiene presencia ficticia de FO: hasta incorporar heartbeats, el estado del
operario se expresa explícitamente como desconocido. Una alerta climática no modifica el
bloqueo manual. Si hay un riego en curso o una orden de riego pendiente, Central aplaza el
bloqueo hasta que ese riego termine o la estación rechace la orden. Al cancelar, Central
solo reactiva una estación que hubiera bloqueado por esa alerta y que no esté bloqueada
manualmente.

Los valores de `WM_eventos` y `WM_ordenes` se cifran en la aplicación. **El broker Kafka
sigue usando PLAINTEXT en `ParteKafka/compose.yml`: esto no es TLS de Kafka.** El broker y
la red aún pueden observar topics, claves de enrutamiento (IDs), tamaños y metadatos de
mensajes. Los topics `WM_peticiones` y `WM_respuestas` de FO no forman parte del canal WS
cifrado y continúan sin cifrar.

## Revocación de claves (Fase 14)

En el panel de WM_Central, selecciona una estación registrada con clave en
**Revocar clave** y confirma la operación. Central elimina su fila de `station_keys`,
la deja en `STOPPED` e invalida su sesión TCP activa; conserva `CredentialHash`,
`RegistryStatus` y el historial de riegos. La próxima autenticación correcta genera
y almacena una nueva clave cifrada en reposo.

WM_WS_M conserva la credencial original en `WM_WS_CREDENTIAL`. Después de la revocación,
la conexión con Central se reautentica y la clave vigente se entrega al Engine al abrir
de nuevo el canal local. También se puede solicitar manualmente desde el menú de texto
con `A` (o `REAUTH`). Para arrancar el Monitor sin la variable configurada, completa
primero el alta existente en WM_Registry y configura la credencial que devuelve. El
Registry actual no reemite credenciales para un ID ya existente.

## 1. Railway

Todo en el mismo proyecto de Railway.

### 1.1 Kafka
1. **+ New → Template → Kafka** (apache/kafka, KRaft) → Deploy.
2. Servicio Kafka → **Settings → Networking → TCP Proxy** → puerto `9092`.
   Apuntar el host y puerto: `KAFKA_HOST` = `xxxxx.proxy.rlwy.net`, `KAFKA_PORT` = `NNNNN`.
3. En **Variables**, comprobar que `KAFKA_ADVERTISED_LISTENERS` anuncia ese host:puerto público
   (si anuncia `*.railway.internal`, los clientes de fuera conectan pero luego dan timeout).
4. Prueba desde el PC: `python test_kafka.py KAFKA_HOST:KAFKA_PORT` (repo railway-hello-world).

### 1.2 WM_Central
1. **+ New → GitHub Repo →** este repositorio. Railway usa el `Dockerfile` de la raíz.
   En **Settings → Source** elegir la rama que se despliega (main).
2. **Variables** del servicio:

   | Variable | Valor |
   |---|---|
   | `KAFKA_HOST` | host del TCP Proxy de Kafka |
   | `KAFKA_PORT` | puerto del TCP Proxy de Kafka |
   | `PUERTO_SOCKETS` | `5050` |
   | `WM_DB` | `/data/database.db` |
   | `WM_KEY_ENCRYPTION_KEY` | Clave maestra de 32 bytes codificada en Base64 URL-safe |
   | `WM_FO_GATEWAY_HMAC_KEY` | Mismo secreto Base64 URL-safe de 32 bytes que el gateway |
   | `WM_API_SERVICE_TOKEN` | Token aleatorio compartido únicamente con consumidores de escritura, como WM_W |
   | `WM_CENTRAL_TLS_CERTFILE` | Ruta montada del certificado TLS de Central |
   | `WM_CENTRAL_TLS_KEYFILE` | Ruta montada de la clave privada TLS de Central |

`WM_KEY_ENCRYPTION_KEY` debe generarse una sola vez y guardarse como secreto del servicio
Central (no en el repositorio). Para generar un valor:

```
py -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode('ascii'))"
```

La Central usa esta clave maestra para cifrar en SQLite las claves individuales de las
estaciones. Conserva el mismo valor en reinicios y despliegues: cambiarlo o perderlo impide
recuperar las claves ya almacenadas. La tabla `station_keys` se crea automáticamente sin
alterar las filas existentes de `estaciones`.

El certificado y la clave privada TLS se deben proporcionar desde el mecanismo de secretos
del despliegue y montar en las rutas indicadas por las dos variables `WM_CENTRAL_TLS_*`.
El certificado debe incluir el SAN correspondiente al nombre que usarán los Monitores.

3. **Volumen** para que la BD sobreviva a los despliegues: clic derecho en el servicio
   (o Settings) → **Attach Volume** → mount path `/data`.
4. **Settings → Networking**:
   - **TCP Proxy** → puerto `5050`. Es la dirección que usarán los monitores: `CENTRAL_HOST:CENTRAL_PORT`.
   - **Generate Domain** → puerto `8080` (o el que salga en el log `[PANEL] Panel web en ...`).
     Es la URL del panel web de la central.
5. En los logs del despliegue debe aparecer `[KAFKA] Conectado al broker ...`.

Cada `git push` a la rama configurada vuelve a desplegar la central (CI/CD).

### 1.3 WM_FO_Gateway
1. Crear otro servicio Railway desde el mismo repositorio y configurar el Dockerfile
   `Dockerfile.gateway`; generar un dominio público para el puerto que Railway indique
   mediante `PORT` (localmente el gateway usa `8081` por defecto).
2. Configurar estas variables:

   | Variable | Valor |
   |---|---|
   | `KAFKA_HOST` | Host TCP Proxy del broker |
   | `KAFKA_PORT` | Puerto TCP Proxy del broker |
   | `PORT` | Puerto HTTP asignado por Railway |
   | `WM_FO_GATEWAY_HMAC_KEY` | El mismo secreto Base64 URL-safe de 32 bytes en gateway y Central |
   | `WM_FO_GATEWAY_PROXY_MODE` | `trusted` |
   | `WM_FO_GATEWAY_TRUSTED_PROXY_CIDRS` | CIDR de proxy solo después de confirmarlo y probarlo; vacío significa IP no disponible |

Genera el secreto una sola vez y cópialo como secreto en ambos servicios, sin incluirlo en
el repositorio:

```
py -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode('ascii'))"
```

En Central, define también `WM_FO_GATEWAY_HMAC_KEY` con el mismo valor. No declares
`WM_FO_GATEWAY_PROXY_MODE=direct` en Railway: si el servicio está detrás de un proxy y no se
ha verificado su dirección, el peer local del gateway no es prueba de la IP del FO. Antes de
considerar cubierta la IP FO, prueba el dominio Railway enviando `X-Real-IP` y
`X-Forwarded-For` falsos, observa qué peer/header llega a la aplicación y confirma con Railway
qué rangos de proxy deben confiarse. Mientras esa prueba esté pendiente, la funcionalidad
Kafka continúa pero los eventos FO mostrarán la IP como no disponible.

## 2. Laboratorio (Docker)

En cada PC, desde la carpeta del repositorio:

```
docker build -f Dockerfile.ws -t wm-ws .     # PC de las estaciones
docker build -f Dockerfile.fo -t wm-fo .     # PC de los operarios
```

En el PC que ejecuta Kafka, arranca además el gateway (Docker o Python). Para Docker:

```
$env:WM_FO_GATEWAY_HMAC_KEY = "<secreto Base64 URL-safe compartido con Central>"
$env:WM_FO_GATEWAY_PROXY_MODE = "direct"
docker compose -f ParteKafka/compose.yml --profile fo-gateway up -d --build
```

Expón el puerto `8081` del PC del gateway. Si el gateway está desplegado en Railway, configura
en cada FO `WM_FO_GATEWAY_URL=https://<dominio-del-gateway>`; para la prueba local, usa
`WM_FO_GATEWAY_URL=http://IP_GATEWAY:8081`. Si existe un proxy entre FO y gateway, configura
`WM_FO_GATEWAY_PROXY_MODE=trusted` y sus CIDR verificados; de lo contrario usa `direct`.
El mismo `WM_FO_GATEWAY_HMAC_KEY` debe estar definido en Central. No uses `direct` para
atribuir la IP de un FO si el gateway recibe conexiones desde un proxy.

### 2.1 Estaciones (PC 2)

Al arrancar WM_WS_M, si no está definida `WM_WS_CREDENTIAL`, el Monitor ofrece la opción
`R` para solicitar el alta mediante `POST /api/v1/estaciones` en WM_Registry. Configura
`WM_REGISTRY_URL` con la URL base accesible desde el PC de la estación, por ejemplo
`https://<dominio-registry>`; solo se permite HTTP para direcciones de loopback de
desarrollo. La credencial de la respuesta se conserva únicamente en memoria y no se
escribe en logs. Para una estación que ya tiene su credencial provisionada, configura
`WM_WS_CREDENTIAL` como secreto del despliegue. Registry no vuelve a entregar la credencial
de un ID ya registrado; la persistencia segura de la credencial obtenida durante el alta
inicial queda pendiente.

Monitor y engine van en contenedores distintos dentro de una red de Docker, para que el
engine encuentre al monitor por su nombre. Un terminal por contenedor:

```
docker network create wm
docker volume create ws01-state
docker volume create ws02-state

# WS_01
docker run -it --rm --network wm --mount source=ws01-state,target=/data --mount type=bind,source=HOST_CERTS,target=/certs,readonly -e WM_WS_STATE_DB=/data/ws_state.db -e WM_CENTRAL_TLS_CA=/certs/central-ca.pem -e WM_WS_TLS_CERTFILE=/certs/ws01-monitor.pem -e WM_WS_TLS_KEYFILE=/certs/ws01-monitor.key -e WM_WS_TLS_CLIENT_CA=/certs/ws01-engine-ca.pem --name ws01-m wm-ws python WM_WS_M.py 8000 CENTRAL_HOST CENTRAL_PORT WS_01 Bosque_Dioses
docker run -it --rm --network wm --mount source=ws01-state,target=/data --mount type=bind,source=HOST_CERTS,target=/certs,readonly -e WM_WS_STATE_DB=/data/ws_state.db -e WM_WS_TLS_CA=/certs/ws01-monitor-ca.pem -e WM_WS_TLS_CLIENT_CERTFILE=/certs/ws01-engine.pem -e WM_WS_TLS_CLIENT_KEYFILE=/certs/ws01-engine.key --name ws01-e wm-ws python WM_WS_E.py KAFKA_HOST KAFKA_PORT ws01-m 8000

# WS_02
docker run -it --rm --network wm --mount source=ws02-state,target=/data --mount type=bind,source=HOST_CERTS,target=/certs,readonly -e WM_WS_STATE_DB=/data/ws_state.db -e WM_CENTRAL_TLS_CA=/certs/central-ca.pem -e WM_WS_TLS_CERTFILE=/certs/ws02-monitor.pem -e WM_WS_TLS_KEYFILE=/certs/ws02-monitor.key -e WM_WS_TLS_CLIENT_CA=/certs/ws02-engine-ca.pem --name ws02-m wm-ws python WM_WS_M.py 8000 CENTRAL_HOST CENTRAL_PORT WS_02 Patio_Armas
docker run -it --rm --network wm --mount source=ws02-state,target=/data --mount type=bind,source=HOST_CERTS,target=/certs,readonly -e WM_WS_STATE_DB=/data/ws_state.db -e WM_WS_TLS_CA=/certs/ws02-monitor-ca.pem -e WM_WS_TLS_CLIENT_CERTFILE=/certs/ws02-engine.pem -e WM_WS_TLS_CLIENT_KEYFILE=/certs/ws02-engine.key --name ws02-e wm-ws python WM_WS_E.py KAFKA_HOST KAFKA_PORT ws02-m 8000
```

`HOST_CERTS` representa el directorio del host con certificados y CA apropiados; sustituye
ese marcador por una ruta real. Cada pareja Monitor/Engine comparte solo el volumen de
estado de su WS. En despliegues fuera de Docker, define las mismas variables con rutas
locales persistentes y rutas de certificados existentes.

Ubicaciones válidas: `Invernadero`, `Cripta`, `Bosque_Dioses`, `Patio_Este`, `Patio_Armas`, `Establos`, `Septo`.

Menú del engine: `R <segundos>` riego manual, `P` parar, `K` provocar fuga, `O` resolver fuga, `FIN`.

### 2.2 Operarios (PC 1)
```
docker run -it --rm -e WM_FO_GATEWAY_URL=http://IP_GATEWAY:8081 wm-fo python WM_FO.py KAFKA_HOST KAFKA_PORT FO_01 peticiones.txt
docker run -it --rm -e WM_FO_GATEWAY_URL=http://IP_GATEWAY:8081 wm-fo python WM_FO.py KAFKA_HOST KAFKA_PORT FO_02
```

Operarios dados de alta: `FO_01`, `FO_02`, `FO_03`.
Menú: `R <estacion> <segundos>`, `L` (estado de las estaciones), `F <fichero>`, `FIN`.

Fichero de peticiones (`peticiones.txt`): una por línea con el formato `id_estacion#segundos`;
las líneas que empiezan por `//` se ignoran. Tras cada petición (con éxito o no) espera 4 s.

## 3. Prueba en el aula (sin Railway): 1 PC central + 2 PCs

| PC | Qué arranca |
|---|---|
| PC A (el nuestro) | Kafka + WM_Central + WM_FO_Gateway (panel Tkinter y web) |
| PC B | WS_01 y WS_02 (monitor + engine de cada una) y FO_01 |
| PC C | WS_03 y WS_04 y FO_02 (con `peticiones.txt`) |

En todos: `pip install -r requirements.txt` y el repositorio actualizado (`git pull`).
`IP_A` es la IPv4 del PC A en la red del aula (`ipconfig`).

### 3.1 PC A
Antes de arrancar la Central, define en PowerShell un secreto persistente para esta
instalación (conserva el mismo valor en sus reinicios):

```
$env:WM_KEY_ENCRYPTION_KEY = "<valor Base64 URL-safe generado>"
```

1. Abrir el firewall de Windows (PowerShell como administrador, una sola vez):
   ```
   netsh advfirewall firewall add rule name="WM Kafka" dir=in action=allow protocol=TCP localport=9092
   netsh advfirewall firewall add rule name="WM Central" dir=in action=allow protocol=TCP localport=5050,8080,8081
   ```
2. Kafka (deja la ventana abierta):
   ```
   ParteKafka\arrancar_kafka.bat IP_A
   ```
   El script anuncia `IP_A:9092` a los clientes. Con el `localhost` de `server.properties` los otros
   PCs conectan pero luego dan timeout. Además evita los dos fallos de Kafka en Windows 11
   (el `wmic` que ya no existe y el cierre del broker al borrar segmentos viejos).
   **No borrar topics** con Kafka en Windows: también tumba el broker.
3. En las ventanas de Central y gateway, define el mismo secreto
   `WM_FO_GATEWAY_HMAC_KEY` generado como Base64 URL-safe. Central:
   `python Central/WM_Central.py 5050 IP_A 9092`.
4. Gateway: configura `KAFKA_HOST=IP_A`, `KAFKA_PORT=9092`,
   `WM_FO_GATEWAY_PROXY_MODE=direct` y ejecuta `python WM_FO_Gateway.py`.

### 3.2 PCs B y C
1. Comprobar Kafka antes de nada: `python ParteKafka/prueba_kafka.py IP_A 9092` (tiene que terminar en `[OK]`).
2. Un terminal por proceso. El engine va en el mismo PC que su monitor (`127.0.0.1`) y cada WS usa
   un puerto de engine distinto:
   ```
   python WM_WS_M.py 8001 IP_A 5050 WS_01 Bosque_Dioses
   python WM_WS_E.py IP_A 9092 127.0.0.1 8001
   python WM_WS_M.py 8002 IP_A 5050 WS_02 Patio_Armas
   python WM_WS_E.py IP_A 9092 127.0.0.1 8002
   $env:WM_FO_GATEWAY_URL = "http://IP_A:8081"
   python WM_FO.py IP_A 9092 FO_01
   ```
   Cada engine guarda su riego en curso en `riego_WS_xx.json` en la carpeta desde la que se lanza:
   para probar la caída del engine hay que volver a lanzarlo desde la misma carpeta.

## 4. Pruebas en local (sin Railway ni Docker)

Kafka local con `ParteKafka\arrancar_kafka.bat localhost`, Central y gateway en terminales
separados. Define el mismo `WM_FO_GATEWAY_HMAC_KEY` en ambos procesos; para el gateway usa
`WM_FO_GATEWAY_PROXY_MODE=direct`. Para cada FO, define
`WM_FO_GATEWAY_URL=http://127.0.0.1:8081`:

```
python Central/WM_Central.py 5050 localhost 9092
python WM_FO_Gateway.py
python WM_WS_M.py 8000 127.0.0.1 5050 WS_01 Bosque_Dioses
python WM_WS_E.py localhost 9092 127.0.0.1 8000
python WM_FO.py localhost 9092 FO_01 peticiones.txt
```

En local se abre el panel de escritorio (Tkinter) y además el panel web en http://localhost:8080.
