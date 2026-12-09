# SD - Práctica WaterManagement (Release 2)
### Laura Caturla Martín
### Borja Lara Zarco

Sistemas Distribuidos, curso 2026/27. Gestión de estaciones de riego (WS) con una Central en
Railway, Kafka, sockets TLS, API REST, cifrado simétrico y auditoría.

## Estructura del repositorio

| Carpeta / fichero | Contenido |
|---|---|
| `WM_Central/` | `WM_Central.py` (Central, panel web y API_Central), `WM_FO_Gateway.py` (entrada HTTP de los FO a Kafka; lo usa la Central y también se despliega solo), `start_cloud.sh` (arranque del contenedor en Railway) y el mapa |
| `WM_Registry/` | `WM_Registry.py`: alta y baja de las WS por HTTPS |
| `WM_WS/` | `WM_WS_M.py` (Monitor) y `WM_WS_E.py` (Engine) de la estación de riego |
| `WM_FO/` | `WM_FO.py` (Field Operator) y ficheros de peticiones de ejemplo |
| `WM_W/` | `WM_W.py` (Weather Control Office), `ciudades.json` y `central_prueba.py` (Central falsa para probar WM_W) |
| `Front/` | Panel web en Node.js que consume la API_Central |
| `ParteKafka/` | Broker Kafka en local (`compose.yml`, `arrancar_kafka.bat`) y prueba de conexión |
| `prompts/` | Prompts usados con asistentes de IA |
| `WM_Security.py` | Cifrado AES-256-GCM y TLS compartidos por Central y WS (en la raíz para que lo importen ambos) |
| `generar_certificado.py` | Genera `certs/servidor.*` y `certs/ws.*` |
| `Dockerfile*` | Imágenes: `Dockerfile` (Central + Registry, el que usa Railway), `.ws`, `.fo`, `.gateway`, `.front` |
| `DESPLIEGUE.md` | Guía de despliegue paso a paso (Railway, aula y local) |
| `Nombres.txt` | Integrantes del grupo |
| `Memoria/`, `P3/` | Memoria y enunciados |

Los Dockerfiles se construyen desde la raíz (`docker build -f Dockerfile.ws -t wm-ws .`).
En local, todos los programas se lanzan **desde la raíz del repositorio**, por ejemplo
`python WM_WS/WM_WS_M.py ...`, para que encuentren `certs/` y `database.db`.
Ver [DESPLIEGUE.md](DESPLIEGUE.md).

## WM_W - Weather Control Office

Consulta cada 4 s el clima de la ciudad de cada WS en OpenWeather (*Current weather data*)
y avisa a WM_Central a través de API_Central. Hay alerta si la temperatura baja de 0 ºC
o si hay precipitación (tormenta, llovizna, lluvia o nieve).

### Arranque (PC de laboratorio 1)

```powershell
pip install -r requirements.txt
$env:OPENWEATHER_KEY = "tu_api_key"          # la clave no está en el código
$env:WM_API_SERVICE_TOKEN = "token"          # el mismo valor que en la Central
python WM_W/WM_W.py https://<central>.up.railway.app
```

Las ciudades están en `WM_W/ciudades.json` (`{"WS_01": "Alicante,ES"}`). Se cambian **en caliente**,
sin reiniciar nada, desde el menú (`2 WS_01 Oslo,NO`, `3 WS_01`) o editando el fichero
(WM_W lo relee solo al detectar el cambio). Al añadir una ciudad se comprueba en OpenWeather
que existe.

### Contrato con API_Central

Todas las peticiones llevan `Authorization: Bearer <WM_API_SERVICE_TOKEN>`. La Central responde
401 si el token no coincide y 503 si no lo tiene configurado (WM_W lo avisa una sola vez).

| Método | Ruta | Cuerpo | Significado |
|---|---|---|---|
| `PUT` | `/api/clima/<id_ws>` | `{"ciudad": "Oslo,NO", "temp": -3.2, "descripcion": "nieve", "alerta": true, "motivo": "helada y precipitación", "hora": "2026-12-01T15:20:06"}` | Clima actual de la WS. Se envía **cada 4 s** para todas las WS. `alerta: true` → la central para la WS (si está regando, el riego acaba con normalidad y luego pasa a fuera de servicio). `alerta: false` después de una alerta → la central restaura la WS. |
| `DELETE` | `/api/clima/<id_ws>` | — | WM_W deja de vigilar la WS: la central cancela su alerta si la tenía. 404 se acepta. |

Respuestas: `2xx` = recibido. `4xx` = rechazado, por ejemplo 404 si la WS no existe en la
Central (se avisa una vez en la consola de WM_W).
`5xx` o sin conexión = se reintenta en el siguiente ciclo y WM_W muestra
"Imposible conectar con WM_Central". Como el PUT se repite en cada ciclo, una central
reiniciada recupera el clima de todas las WS en 4 s.

La Central guarda el último clima de cada WS y lo expone en `GET /api/v1/clima` (para el Front).
Solo actúa en los cambios: registra en el log y en la auditoría el inicio y el fin de cada alerta.

Para probar sin la central real: `python WM_W/central_prueba.py 8080` y
`python WM_W/WM_W.py http://127.0.0.1:8080` (`GET /api/clima` en la central de prueba devuelve lo recibido).
