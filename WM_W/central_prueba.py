"""
Central de prueba para WM_W: imita solo la parte de API_Central que usa WM_W.

  PUT    /api/clima/<id_ws>   guarda el clima de la WS (alerta true/false)
  DELETE /api/clima/<id_ws>   WM_W deja de vigilar la WS: se cancela su alerta
  GET    /api/clima           devuelve el clima de todas las WS (para comprobar)

Solo imprime los cambios de alerta, no cada PUT (llegan cada 4 s por WS).
Con -v imprime todas las peticiones.

Uso: python central_prueba.py [puerto] [-v]     (por defecto 8080)
"""
import json
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

PREFIJO = "/api/clima"
verbose = "-v" in sys.argv
climas = {}     # id_ws -> último clima recibido


def log(texto):
    print(f"[{time.strftime('%H:%M:%S')}] {texto}", flush=True)


class CentralPrueba(BaseHTTPRequestHandler):
    def id_ws(self):
        if not self.path.startswith(PREFIJO + "/"):
            return None
        return unquote(self.path[len(PREFIJO) + 1:]) or None

    def do_PUT(self):
        id_ws = self.id_ws()
        try:
            datos = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            alerta = bool(datos["alerta"])
        except (ValueError, KeyError, TypeError):
            return self.responder(400, {"error": "JSON no válido"})
        if id_ws is None:
            return self.responder(404, {"error": "ruta no válida"})
        anterior = climas.get(id_ws)
        climas[id_ws] = datos
        if verbose:
            log(f"PUT    {id_ws} {datos}")
        if anterior is None:
            log(f"{id_ws}: primer aviso -> {'ALERTA ' + datos.get('motivo', '') if alerta else 'clima OK'} "
                f"({datos.get('ciudad')}, {datos.get('temp')} ºC)")
        elif alerta and not anterior["alerta"]:
            log(f"{id_ws}: ALERTA ({datos.get('motivo')}) -> la central pararía la WS")
        elif not alerta and anterior["alerta"]:
            log(f"{id_ws}: FIN DE ALERTA -> la central restauraría la WS")
        elif anterior.get("ciudad") != datos.get("ciudad"):
            log(f"{id_ws}: cambia de ciudad a {datos.get('ciudad')}")
        self.responder(200, {"ok": True})

    def do_DELETE(self):
        id_ws = self.id_ws()
        if id_ws is None:
            return self.responder(404, {"error": "ruta no válida"})
        if climas.pop(id_ws, None) is None:
            return self.responder(404, {"error": f"{id_ws} no tiene clima"})
        log(f"DELETE {id_ws}: WM_W deja de vigilarla, se cancela su alerta")
        self.responder(200, {"ok": True})

    def do_GET(self):
        if self.path.rstrip("/") != PREFIJO:
            return self.responder(404, {"error": "ruta no válida"})
        self.responder(200, climas)

    def responder(self, codigo, datos):
        cuerpo = json.dumps(datos, ensure_ascii=False).encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(cuerpo)))
        self.end_headers()
        self.wfile.write(cuerpo)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    numeros = [a for a in sys.argv[1:] if a.isdigit()]
    puerto = int(numeros[0]) if numeros else 8080
    log(f"Central de prueba en http://127.0.0.1:{puerto}{PREFIJO}  (Ctrl+C para salir)")
    try:
        ThreadingHTTPServer(("0.0.0.0", puerto), CentralPrueba).serve_forever()
    except KeyboardInterrupt:
        pass
