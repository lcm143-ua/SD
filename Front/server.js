// WM Front: panel público de monitorización de WM_Central (Release 2).
//
// Sirve index.html y reenvía a API_Central SOLO las consultas GET que usa la página.
// El navegador nunca habla directamente con la Central: así no hace falta CORS y
// el Front no puede dar órdenes (no reenvía POST/PUT/DELETE).
//
//   API_CENTRAL_URL=https://<central>.up.railway.app  PORT=3000  node server.js
//
// Sin dependencias: solo módulos de Node (18 o posterior, por fetch).
const http = require("http");
const fs = require("fs");
const path = require("path");

const API = (process.env.API_CENTRAL_URL || "http://127.0.0.1:8080").replace(/\/+$/, "");
const PORT = Number(process.env.PORT || 3000);
const TIMEOUT_MS = 4000;

// Endpoints de API_Central que consume la página
const PERMITIDAS = new Set([
  "/api/v1/estaciones",
  "/api/v1/operarios",
  "/api/v1/clima",
  "/api/v1/riegos/activos",
  "/api/v1/eventos",
]);

const PAGINA = fs.readFileSync(path.join(__dirname, "index.html"));

function responder(res, codigo, tipo, cuerpo) {
  res.writeHead(codigo, {
    "Content-Type": tipo,
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  res.end(cuerpo);
}

async function reenviar(ruta, res) {
  try {
    const r = await fetch(API + ruta, { signal: AbortSignal.timeout(TIMEOUT_MS) });
    const cuerpo = Buffer.from(await r.arrayBuffer());
    responder(res, r.status, r.headers.get("content-type") || "application/json", cuerpo);
  } catch (e) {
    // La página lo muestra como "Sin conexión con WM_Central"
    responder(res, 502, "application/json; charset=utf-8",
      JSON.stringify({ ok: false, error: { code: "central_unreachable", message: "Sin conexión con WM_Central" } }));
  }
}

const servidor = http.createServer((req, res) => {
  const ruta = new URL(req.url, "http://front").pathname;
  if (req.method !== "GET") {
    responder(res, 405, "application/json; charset=utf-8",
      JSON.stringify({ ok: false, error: { code: "method_not_allowed", message: "El Front es de solo lectura" } }));
  } else if (ruta === "/" || ruta === "/index.html") {
    responder(res, 200, "text/html; charset=utf-8", PAGINA);
  } else if (ruta === "/config") {
    responder(res, 200, "application/json; charset=utf-8", JSON.stringify({ api: API }));
  } else if (PERMITIDAS.has(ruta)) {
    reenviar(ruta, res);
  } else {
    responder(res, 404, "application/json; charset=utf-8",
      JSON.stringify({ ok: false, error: { code: "not_found", message: "Recurso no encontrado" } }));
  }
});

servidor.listen(PORT, "0.0.0.0", () => {
  console.log(`[FRONT] Panel en http://localhost:${PORT} -> API_Central ${API}`);
});
