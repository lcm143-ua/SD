"""
WM_W - Weather Control Office (Release 2)

Cada INTERVALO segundos consulta en OpenWeather el clima de la ciudad de cada WS
y se lo comunica a WM_Central a través de API_Central:

  PUT    /api/clima/<id_ws>   JSON {"ciudad", "temp", "descripcion", "alerta", "motivo", "hora"}
         Se manda en cada ciclo para todas las WS. alerta=true es helada o
         precipitación; alerta=false es clima favorable (cancela la alerta si la había).
         Mandarlo siempre, y no solo al cambiar, hace que una central recién
         reiniciada recupere el clima en 4 s y que el Front pueda mostrarlo.
  DELETE /api/clima/<id_ws>   WM_W deja de vigilar esa WS: la central cancela su alerta.

Las ciudades se cambian en caliente desde el menú o editando ciudades.json
(se relee solo al detectar el cambio), sin reiniciar nada.

Uso: python WM_W.py <url_central>     con la API key en la variable OPENWEATHER_KEY
"""
import json
import os
import sys
import threading
import time
from urllib.parse import quote
import requests

URL = "https://api.openweathermap.org/data/2.5/weather"
API_KEY = os.environ.get("OPENWEATHER_KEY")     # la clave no va en el código
# Token de servicio de API_Central: sin él la Central no acepta los avisos (401)
TOKEN_CENTRAL = os.environ.get("WM_API_SERVICE_TOKEN")
FICHERO = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ciudades.json")
INTERVALO = 4           # segundos entre consultas
TIMEOUT = 3             # segundos máximos de espera por petición HTTP

ciudades = {}           # id_ws -> ciudad
climas = {}             # id_ws -> último clima conocido
quitadas = set()        # WS quitadas cuya alerta falta por cancelar en la central
lock = threading.Lock() # protege ciudades, climas y quitadas

saliendo = threading.Event()
despertar = threading.Event()   # adelanta el siguiente ciclo tras un cambio en el menú

url_central = None      # p. ej. http://127.0.0.1:8080 (llega por argumento)
central_ok = True       # para avisar una sola vez de que la central no responde
rechazos = {}           # id_ws -> último código de rechazo avisado (evita repetirlo cada 4 s)
aviso_token = None      # 401/503 ya avisado (token de servicio mal configurado)
mtime_fichero = None    # última versión de ciudades.json que se ha leído

# ---------------------------------------------------------------- consola

lock_print = threading.Lock()
prompt_actual = ""
BORRAR_LINEA = "\r\033[K" if sys.stdout.isatty() else ""


def log(texto):
    # Los avisos del hilo del clima borran la línea del prompt, se escriben
    # y vuelven a pintar el prompt, para no mezclarse con lo que se teclea.
    with lock_print:
        sys.stdout.write(f"{BORRAR_LINEA}[{time.strftime('%H:%M:%S')}] {texto}\n{prompt_actual}")
        sys.stdout.flush()


def preguntar(texto):
    global prompt_actual
    prompt_actual = texto
    try:
        return input(texto).strip()
    finally:
        prompt_actual = ""


MENU = """
================ WM_W - Weather Control Office ================
  1. Ver WS, ciudades y clima
  2. Añadir una WS o cambiar su ciudad   (atajo: 2 WS_01 Oslo,NO)
  3. Quitar una WS                       (atajo: 3 WS_01)
  4. Releer ciudades.json
  M. Mostrar este menú
  0. Salir
==============================================================="""

# ---------------------------------------------------------------- OpenWeather


def consultar_clima(ciudad):
    r = requests.get(URL, params={"q": ciudad, "units": "metric", "lang": "es", "appid": API_KEY},
                     timeout=TIMEOUT)
    r.raise_for_status()
    datos = r.json()
    temp = datos["main"]["temp"]
    # Códigos de OpenWeather: 2xx tormenta, 3xx llovizna, 5xx lluvia, 6xx nieve
    precipita = any(200 <= w["id"] < 700 for w in datos["weather"])
    motivos = []
    if temp < 0:
        motivos.append("helada")
    if precipita:
        motivos.append("precipitación")
    return {"ciudad": ciudad,
            "temp": temp,
            "descripcion": datos["weather"][0]["description"],
            "alerta": bool(motivos),
            "motivo": " y ".join(motivos),
            "hora": time.strftime("%Y-%m-%dT%H:%M:%S")}


def texto_error(e):
    # No se imprime la excepción entera: lleva la URL con la API key
    if isinstance(e, requests.HTTPError):
        codigo = e.response.status_code
        motivos = {401: "API key no válida", 404: "la ciudad no existe", 429: "límite de llamadas superado"}
        return motivos.get(codigo, f"error HTTP {codigo}")
    if isinstance(e, requests.RequestException):
        return f"sin conexión con OpenWeather ({type(e).__name__})"
    return f"respuesta inesperada de OpenWeather ({type(e).__name__})"


def describir(clima):
    estado = f"ALERTA ({clima['motivo']})" if clima["alerta"] else "OK"
    return f"{clima['temp']:.1f} ºC, {clima['descripcion']} -> {estado}"


def guardar_clima(id_ws, clima):
    # Guarda el clima de una WS y avisa por consola si cambia su situación de alerta
    with lock:
        if id_ws not in ciudades or ciudades[id_ws] != clima["ciudad"]:
            return      # la han quitado o cambiado mientras se consultaba
        anterior = climas.get(id_ws)
        climas[id_ws] = clima
    alerta_antes = anterior is not None and anterior["alerta"]
    if clima["alerta"] and not alerta_antes:
        log(f"[ALERTA] {id_ws} ({clima['ciudad']}): {describir(clima)}")
    elif alerta_antes and not clima["alerta"]:
        log(f"[FIN DE ALERTA] {id_ws} ({clima['ciudad']}): {describir(clima)}")

# ---------------------------------------------------------------- ciudades.json


def leer_fichero():
    with open(FICHERO, encoding="utf-8") as f:
        datos = json.load(f)
    if not isinstance(datos, dict) or not all(
            isinstance(k, str) and isinstance(v, str) and k.strip() and v.strip() for k, v in datos.items()):
        raise ValueError('debe ser un objeto {"WS_01": "Ciudad,PAIS", ...}')
    return {k.strip(): v.strip() for k, v in datos.items()}


def guardar_ciudades():
    # Se llama siempre con el lock cogido
    global mtime_fichero
    with open(FICHERO, "w", encoding="utf-8") as f:
        json.dump(ciudades, f, indent=4, ensure_ascii=False)
    mtime_fichero = os.path.getmtime(FICHERO)


def recargar_si_cambia(forzar=False, avisar=True):
    # Si alguien ha editado ciudades.json a mano, se aplican los cambios en caliente
    global mtime_fichero
    try:
        mtime = os.path.getmtime(FICHERO)
    except OSError:
        return
    if mtime == mtime_fichero and not forzar:
        return
    mtime_fichero = mtime
    try:
        nuevas = leer_fichero()
    except (OSError, ValueError) as e:     # json.JSONDecodeError es un ValueError
        log(f"[ERROR] ciudades.json no válido, se mantienen las ciudades actuales: {e}")
        return
    cambios = []
    with lock:
        for id_ws in set(ciudades) - set(nuevas):
            climas.pop(id_ws, None)
            quitadas.add(id_ws)
            cambios.append(f"{id_ws} quitada")
        for id_ws, ciudad in nuevas.items():
            if ciudades.get(id_ws) != ciudad:
                # El clima de la ciudad anterior se conserva hasta tener el nuevo:
                # así se ve el paso de alerta a fin de alerta (o al revés)
                quitadas.discard(id_ws)
                cambios.append(f"{id_ws} -> {ciudad}")
        ciudades.clear()
        ciudades.update(nuevas)
    if cambios and avisar:
        log("[FICHERO] " + ", ".join(cambios))

# ---------------------------------------------------------------- API_Central


def hablar_central(metodo, id_ws, datos=None):
    # Devuelve True si la central ha respondido (aunque sea con un rechazo)
    global central_ok, aviso_token
    try:
        cabeceras = {"Authorization": f"Bearer {TOKEN_CENTRAL}"} if TOKEN_CENTRAL else {}
        r = requests.request(metodo, f"{url_central}/api/clima/{quote(id_ws, safe='')}",
                             json=datos, headers=cabeceras, timeout=TIMEOUT)
    except requests.RequestException as e:
        if central_ok:
            log(f"[CENTRAL] Imposible conectar con WM_Central ({type(e).__name__}), se reintenta en cada ciclo")
        central_ok = False
        return False
    if not central_ok:
        log("[CENTRAL] Conexión recuperada")
    central_ok = True
    if r.status_code in (401, 503):
        # Problema de configuración, no de una WS concreta: se avisa una sola vez
        if aviso_token != r.status_code:
            log("[CENTRAL] La Central no tiene configurado WM_API_SERVICE_TOKEN: no acepta avisos de clima"
                if r.status_code == 503 else
                "[CENTRAL] Token rechazado: WM_API_SERVICE_TOKEN no coincide con el de la Central")
        aviso_token = r.status_code
        return False
    aviso_token = None
    if r.status_code >= 500:
        log(f"[CENTRAL] Error interno {r.status_code} con {id_ws}")
        return False
    if r.status_code >= 400 and not (metodo == "DELETE" and r.status_code == 404):
        if rechazos.get(id_ws) != r.status_code:
            log(f"[CENTRAL] Rechaza el aviso de {id_ws}: HTTP {r.status_code} {r.text[:80]}")
        rechazos[id_ws] = r.status_code
    else:
        rechazos.pop(id_ws, None)
    return True


def avisar_central():
    # Solo la llama el hilo del clima, así los avisos salen siempre en orden
    with lock:
        # Solo climas de la ciudad actual: si se acaba de cambiar y aún no se ha
        # podido consultar la nueva, la central se queda con el último aviso válido
        avisos = {k: v for k, v in climas.items() if ciudades.get(k) == v["ciudad"]}
        bajas = set(quitadas)
    for id_ws in bajas:
        if not hablar_central("DELETE", id_ws):
            return      # sin central no se sigue; se reintenta en el próximo ciclo
        with lock:
            quitadas.discard(id_ws)
    for id_ws, clima in avisos.items():
        if not hablar_central("PUT", id_ws, clima):
            return

# ---------------------------------------------------------------- hilo del clima


def ciclo():
    recargar_si_cambia()
    # Copia: no se tiene el lock cogido mientras se espera a internet
    with lock:
        copia = dict(ciudades)
    # Una sola consulta por ciudad, aunque la compartan varias WS.
    # Si una falla, sus WS conservan el último clima conocido.
    resultados = {}
    for ciudad in set(copia.values()):
        try:
            resultados[ciudad] = consultar_clima(ciudad)
        except (requests.RequestException, KeyError, ValueError, TypeError) as e:
            log(f"[ERROR] {ciudad}: {texto_error(e)}")
    for id_ws, ciudad in copia.items():
        if ciudad in resultados:
            guardar_clima(id_ws, dict(resultados[ciudad]))


def vigilar_clima():
    while not saliendo.is_set():
        inicio = time.time()
        despertar.clear()
        ciclo()
        avisar_central()
        despertar.wait(max(0, INTERVALO - (time.time() - inicio)))

# ---------------------------------------------------------------- opciones del menú


def mostrar():
    with lock:
        filas = [(id_ws, ciudad, climas.get(id_ws)) for id_ws, ciudad in sorted(ciudades.items())]
    if not filas:
        print("  No hay WS. Añade una con la opción 2.")
        return
    print(f"  {'WS':<8} {'Ciudad':<22} {'Clima'}")
    for id_ws, ciudad, clima in filas:
        texto = describir(clima) if clima and clima["ciudad"] == ciudad else "(sin datos todavía)"
        print(f"  {id_ws:<8} {ciudad:<22} {texto}")
    print(f"  Central: {url_central} ({'conectada' if central_ok else 'SIN CONEXIÓN'})")


def poner_ciudad(id_ws, ciudad):
    # Sirve para añadir una WS y para cambiarle la ciudad.
    # Antes se comprueba en OpenWeather que la ciudad existe.
    try:
        clima = consultar_clima(ciudad)
    except requests.HTTPError as e:
        if e.response.status_code == 404:
            print(f"[ERROR] OpenWeather no conoce '{ciudad}'. Prueba con el formato Ciudad,PAIS (p. ej. Oslo,NO)")
            return
        print(f"[AVISO] No se ha podido comprobar la ciudad ({texto_error(e)}); se guarda igualmente")
        clima = None
    except (requests.RequestException, KeyError, ValueError, TypeError) as e:
        print(f"[AVISO] No se ha podido comprobar la ciudad ({texto_error(e)}); se guarda igualmente")
        clima = None
    with lock:
        ciudades[id_ws] = ciudad
        quitadas.discard(id_ws)
        guardar_ciudades()
    print(f"[OK] {id_ws} -> {ciudad}" + (f": {describir(clima)}" if clima else ""))
    if clima:
        guardar_clima(id_ws, clima)
    despertar.set()     # que la central se entere ya, sin esperar al ciclo


def quitar(id_ws):
    with lock:
        existe = ciudades.pop(id_ws, None) is not None
        climas.pop(id_ws, None)
        if existe:
            quitadas.add(id_ws)
            guardar_ciudades()
    if existe:
        print(f"[OK] {id_ws} quitada; se cancela su alerta en la central")
        despertar.set()
    else:
        print(f"[ERROR] {id_ws} no existe")


def main():
    global url_central
    if len(sys.argv) != 2:
        print("Uso: python WM_W.py <url_central>")
        print("Ejemplos: python WM_W.py http://127.0.0.1:8080")
        print("          python WM_W.py https://wm-central.up.railway.app")
        sys.exit(1)
    url_central = sys.argv[1].rstrip("/")
    if not url_central.startswith(("http://", "https://")):
        url_central = "http://" + url_central
    if not API_KEY:
        print("Falta la variable de entorno OPENWEATHER_KEY con la API key de OpenWeather")
        print("  PowerShell: $env:OPENWEATHER_KEY = \"tu_clave\"")
        print("  cmd:        set OPENWEATHER_KEY=tu_clave")
        sys.exit(1)
    if not TOKEN_CENTRAL:
        print("[AVISO] Falta WM_API_SERVICE_TOKEN (el mismo que en la Central): la Central rechazará los avisos")
        print("  PowerShell: $env:WM_API_SERVICE_TOKEN = \"token\"")

    os.system("")       # activa los códigos de color/cursor en la consola de Windows
    if not os.path.exists(FICHERO):
        with lock:
            guardar_ciudades()
    recargar_si_cambia(forzar=True, avisar=False)
    print(f"Central: {url_central} | consulta cada {INTERVALO} s | {len(ciudades)} WS en {os.path.basename(FICHERO)}")
    print(MENU)
    threading.Thread(target=vigilar_clima, daemon=True).start()

    while not saliendo.is_set():
        try:
            partes = preguntar("WM_W> ").split(maxsplit=2)
        except (EOFError, KeyboardInterrupt):
            partes = ["0"]
        if not partes:
            continue
        opcion = partes[0].upper()
        try:
            if opcion == "1":
                mostrar()
            elif opcion == "2":
                id_ws = partes[1] if len(partes) > 1 else preguntar("  ID de la WS (p. ej. WS_01): ")
                ciudad = partes[2] if len(partes) > 2 else preguntar("  Ciudad (p. ej. Oslo,NO): ")
                if id_ws and ciudad:
                    poner_ciudad(id_ws, ciudad)
                else:
                    print("[ERROR] Hacen falta el ID y la ciudad")
            elif opcion == "3":
                id_ws = partes[1] if len(partes) > 1 else preguntar("  ID de la WS a quitar: ")
                if id_ws:
                    quitar(id_ws)
            elif opcion == "4":
                recargar_si_cambia(forzar=True)
                print(f"[OK] Releído: {len(ciudades)} WS")
            elif opcion == "M":
                print(MENU)
            elif opcion in ("0", "FIN"):
                saliendo.set()
                despertar.set()
            else:
                print("Opción no válida (M para ver el menú)")
        except (EOFError, KeyboardInterrupt):
            print()     # Ctrl+C dentro de una pregunta solo la cancela
    # Al salir no se cancelan las alertas: si la oficina cae, es más seguro
    # que la central mantenga la última situación conocida.
    print("[WM_W] Cerrando")


if __name__ == "__main__":
    main()
