import json
import os
import sys
import threading
import time
from urllib.parse import quote
import requests

URL = "https://api.openweathermap.org/data/2.5/weather"
API_KEY = os.environ.get("OPENWEATHER_KEY")     # la clave no va en el código
FICHERO = "ciudades.json"
INTERVALO = 4           # segundos entre consultas

ciudades = {}           # id_ws -> ciudad
climas = {}             # id_ws -> último clima conocido
lock = threading.Lock() # protege ciudades y climas
saliendo = threading.Event()

url_central = None      # p. ej. http://127.0.0.1:8080 (llega por argumento)
central_ok = True       # para avisar una sola vez de que la central no responde
quitadas = set()        # WS quitadas cuya alerta falta por cancelar en la central


def consultar_clima(ciudad):
    r = requests.get(URL, params={"q": ciudad, "units": "metric", "appid": API_KEY}, timeout=3)
    r.raise_for_status()
    datos = r.json()
    temp = datos["main"]["temp"]
    # 2xx tormenta, 3xx llovizna, 5xx lluvia, 6xx nieve
    precipita = any(200 <= w["id"] < 700 for w in datos["weather"])
    return {"ciudad": ciudad, "temp": temp,
            "descripcion": datos["weather"][0]["description"],
            "alerta": temp < 0 or precipita}


def texto_error(e):
    # No se imprime la excepción entera: lleva la URL con la API key
    if isinstance(e, requests.HTTPError):
        codigo = e.response.status_code
        motivos = {401: "API key no válida", 404: "la ciudad no existe", 429: "límite de llamadas superado"}
        return motivos.get(codigo, f"error HTTP {codigo}")
    return f"sin conexión con OpenWeather ({type(e).__name__})"


def cargar_ciudades():
    if os.path.exists(FICHERO):
        with open(FICHERO, encoding="utf-8") as f:
            ciudades.update(json.load(f))


def guardar_ciudades():
    # Se llama siempre con el lock cogido
    with open(FICHERO, "w", encoding="utf-8") as f:
        json.dump(ciudades, f, indent=4, ensure_ascii=False)


def hablar_central(metodo, id_ws, datos=None):
    # Devuelve True si la central ha respondido (aunque sea con un rechazo)
    global central_ok
    try:
        r = requests.request(metodo, f"{url_central}/api/clima/{quote(id_ws, safe='')}", json=datos, timeout=3)
    except requests.RequestException as e:
        if central_ok:
            print(f"\n[CENTRAL] No responde ({type(e).__name__}), se reintenta en cada ciclo")
        central_ok = False
        return False
    if not central_ok:
        print("\n[CENTRAL] Conexión recuperada")
    central_ok = True
    if r.status_code >= 500:
        print(f"\n[CENTRAL] Error interno {r.status_code} con {id_ws}")
        return False
    if r.status_code >= 400 and not (metodo == "DELETE" and r.status_code == 404):
        print(f"\n[CENTRAL] Rechaza el aviso de {id_ws}: HTTP {r.status_code}")
    return True


def avisar_central():
    # Solo la llama el hilo del clima, así los avisos salen siempre en orden
    with lock:
        avisos = dict(climas)
        bajas = set(quitadas)
    for id_ws in bajas:
        if not hablar_central("DELETE", id_ws):
            return      # sin central no se sigue; se reintenta en el próximo ciclo
        with lock:
            quitadas.discard(id_ws)
    for id_ws, clima in avisos.items():
        if not hablar_central("PUT", id_ws, clima):
            return


def ciclo():
    # 1. Copia: no se tiene el lock cogido mientras se espera a internet
    with lock:
        copia = dict(ciudades)

    # 2. Una sola consulta por ciudad, aunque la compartan varias WS
    resultados = {}
    for ciudad in set(copia.values()):
        try:
            resultados[ciudad] = consultar_clima(ciudad)
        except (requests.RequestException, KeyError, ValueError) as e:
            print(f"\n[ERROR] {ciudad}: {texto_error(e)}")

    # 3. Se guarda el resultado. Si falló, la WS conserva su clima anterior
    for id_ws, ciudad in copia.items():
        if ciudad not in resultados:
            continue
        clima = resultados[ciudad]
        with lock:
            if ciudades.get(id_ws) != ciudad:
                continue    # la han cambiado por el menú mientras se consultaba
            anterior = climas.get(id_ws)
            climas[id_ws] = clima
        alerta_antes = anterior is not None and anterior["alerta"]
        if clima["alerta"] != alerta_antes:
            tipo = "ALERTA" if clima["alerta"] else "FIN DE ALERTA"
            print(f"\n[{tipo}] {id_ws} ({ciudad}): {clima['temp']} ºC, {clima['descripcion']}")


def vigilar_clima():
    while not saliendo.is_set():
        inicio = time.time()
        ciclo()
        avisar_central()
        saliendo.wait(max(0, INTERVALO - (time.time() - inicio)))


def mostrar():
    with lock:
        for id_ws, ciudad in sorted(ciudades.items()):
            clima = climas.get(id_ws)
            if clima is None:
                print(f"  {id_ws}  {ciudad}  (sin datos todavía)")
            else:
                estado = "ALERTA" if clima["alerta"] else "OK"
                print(f"  {id_ws}  {ciudad}  {clima['temp']} ºC  {clima['descripcion']}  {estado}")


def poner_ciudad(id_ws, ciudad):
    # Sirve para añadir una WS y para cambiarle la ciudad
    with lock:
        ciudades[id_ws] = ciudad
        quitadas.discard(id_ws)
        guardar_ciudades()
    print(f"[OK] {id_ws} -> {ciudad}")


def quitar(id_ws):
    with lock:
        existe = ciudades.pop(id_ws, None) is not None
        climas.pop(id_ws, None)
        if existe:
            quitadas.add(id_ws)
        guardar_ciudades()
    print(f"[OK] {id_ws} quitada" if existe else f"[ERROR] {id_ws} no existe")


def main():
    global url_central
    if len(sys.argv) != 2:
        print("Uso: python WM_W.py <url_central>")
        print("Ejemplo: python WM_W.py http://127.0.0.1:8080")
        sys.exit(1)
    url_central = sys.argv[1].rstrip("/")
    if not API_KEY:
        print("Falta la variable de entorno OPENWEATHER_KEY")
        sys.exit(1)
    cargar_ciudades()
    threading.Thread(target=vigilar_clima, daemon=True).start()

    print("V = ver | C <ws> <ciudad> = añadir/cambiar | Q <ws> = quitar | FIN = salir")
    while not saliendo.is_set():
        try:
            partes = input("> ").strip().split(maxsplit=2)
        except (EOFError, KeyboardInterrupt):
            partes = ["FIN"]
        if not partes:
            continue
        opcion = partes[0].upper()
        if opcion == "V":
            mostrar()
        elif opcion == "C" and len(partes) == 3:
            poner_ciudad(partes[1], partes[2])
        elif opcion == "Q" and len(partes) == 2:
            quitar(partes[1])
        elif opcion == "FIN":
            saliendo.set()
        else:
            print("Opción no válida")


if __name__ == "__main__":
    main()
