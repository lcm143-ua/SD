# SD - Alumnos 
### Laura Caturla Martín 
### Borja Lara Zarco

## WM_W - Weather Control Office (Release 2)

Consulta cada 4 s el clima de la ciudad de cada WS en OpenWeather (*Current weather data*)
y avisa a WM_Central a través de API_Central. Hay alerta si la temperatura baja de 0 ºC
o si hay precipitación (tormenta, llovizna, lluvia o nieve).

### Arranque (PC de laboratorio 1)

```powershell
pip install -r requirements.txt
$env:OPENWEATHER_KEY = "tu_api_key"          # la clave no está en el código
$env:WM_API_SERVICE_TOKEN = "token"          # el mismo valor que en la Central
python WM_W.py https://<central>.up.railway.app
```

Las ciudades están en `ciudades.json` (`{"WS_01": "Alicante,ES"}`). Se cambian **en caliente**,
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

Para probar sin la central real: `python central_prueba.py 8080` y
`python WM_W.py http://127.0.0.1:8080` (`GET /api/clima` en la central de prueba devuelve lo recibido).
