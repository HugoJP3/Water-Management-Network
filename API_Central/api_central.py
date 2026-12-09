"""
api_central.py  (API_Central) - API REST de WM_Central (Release 2).

La consumen:
  - el Front (navegador): consulta el estado de las WS, operarios, riegos,
    clima, alertas y auditoría; y puede PARAR un riego (con login de admin).
  - WM_W (oficina meteorológica): notifica alertas climáticas y su cancelación.

Es un proceso aparte de WM_Central y se comunica con él a través de la BD
SQLite compartida (ver api_db.py). Si API_Central se cae, el riego sigue.

Uso:
    python api_central.py [--port 8444] [--cert certs/cert.pem] [--key certs/key.pem]

Variables de entorno:
    WEATHER_API_KEY   clave que debe enviar WM_W en la cabecera X-API-Key
    PANEL_USER / PANEL_PASSWORD   login de administrador (mismo que el panel)
    WM_DB_PATH        fichero SQLite compartido con WM_Central

Seguridad:
  - HTTPS (TLS >= 1.2) con el certificado autofirmado del proyecto.
  - Consultas (GET): públicas, el Front es una web pública. Nunca devuelven
    claves ni hashes de tokens.
  - Parar un riego: login de administrador (HTTP Basic sobre TLS).
  - Avisos de WM_W: cabecera X-API-Key.
  - Comparaciones en tiempo constante (hmac.compare_digest) y auditoría de
    los accesos rechazados y de las acciones.

Endpoints (JSON):
    GET  /api/status                  CENTRAL y WM_W vivos, resumen de estados
    GET  /api/stations                WS: registro, activación (token, claves),
                                      riego en curso, clima y alertas
    GET  /api/stations/<id>
    GET  /api/operators               operarios y dónde está regando cada uno
    GET  /api/waterings               riegos en curso
    GET  /api/weather                 clima / alertas por WS
    GET  /api/audit?limit=&level=     registro de auditoría (lo más reciente primero)
    POST /api/login                   [admin] comprobar credenciales del Front
    POST /api/stations/<id>/stop      [admin] parar el riego en curso
    PUT  /api/weather/<id>            [WM_W]  {"city","alert","reason","temp"}
    PUT  /api/weather-office          [WM_W]  {"ok","message"} latido de WM_W
"""
import argparse
import hmac
import os
import re
import ssl
import sys
import time
from datetime import datetime

from flask import Flask, jsonify, request

import api_db as db

WEATHER_API_KEY = os.environ.get("WEATHER_API_KEY", "")
ADMIN_USER = os.environ.get("PANEL_USER", "admin")
ADMIN_PASSWORD = os.environ.get("PANEL_PASSWORD", "")
ID_RE = re.compile(r"^WS-\d{1,3}$")
ESPERA_CENTRAL = 5      # segundos esperando a que CENTRAL ejecute una orden

app = Flask(__name__)
app.json.ensure_ascii = False
app.json.sort_keys = False


def log(texto):
    print(f"[{datetime.now():%H:%M:%S}] {texto}", flush=True)


def ip_cliente():
    return request.remote_addr or ""


def audit(action, actor="", detail="", level="INFO"):
    log(f"AUDIT {level:<7} {action:<20} {actor or '-'}@{ip_cliente()} | {detail}")
    try:
        db.add_audit(action, actor, ip_cliente(), detail, level)
    except Exception as e:
        log(f"No se pudo guardar la auditoría: {e}")


def error(status, mensaje):
    return jsonify({"error": mensaje}), status


def iguales(a, b):
    """Comparación en tiempo constante (evita ataques por tiempo)."""
    return hmac.compare_digest(str(a).encode(), str(b).encode())


def es_admin():
    auth = request.authorization          # cabecera Authorization: Basic ...
    return bool(auth and ADMIN_PASSWORD
                and iguales(auth.username or "", ADMIN_USER)
                and iguales(auth.password or "", ADMIN_PASSWORD))


def es_wm_w():
    return bool(WEATHER_API_KEY) and iguales(request.headers.get("X-API-Key", ""), WEATHER_API_KEY)


def no_autorizado(quien):
    audit("API_AUTH_FAIL", quien, f"{request.method} {request.path}: credenciales incorrectas",
          "WARNING")
    time.sleep(0.5)        # frena los intentos por fuerza bruta
    # Sin cabecera WWW-Authenticate: así el navegador no abre su ventana de login
    return error(401, "No autorizado")


def leer_json():
    d = request.get_json(silent=True)
    return d if isinstance(d, dict) else {}


# ------------------------------------------------------------------- CORS
# El Front se sirve desde otro puerto (otro "origen"), así que el navegador
# pide permiso (CORS) antes de llamar a esta API.
@app.before_request
def preflight():
    if request.method == "OPTIONS":
        return "", 204
    return None


@app.after_request
def cabeceras(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Authorization, Content-Type, X-API-Key"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, PUT, OPTIONS"
    resp.headers["Cache-Control"] = "no-store"
    return resp


# ------------------------------------------------------------ consultas
@app.get("/api/status")
def estado():
    stations = db.list_stations()
    resumen = {}
    for s in stations:
        resumen[s["status"]] = resumen.get(s["status"], 0) + 1
    return jsonify({"time": datetime.now().isoformat(timespec="seconds"),
                    **db.services(),
                    "stations": len(stations),
                    "watering": sum(1 for s in stations if s["watering"]),
                    "summary": resumen})


@app.get("/api/stations")
def estaciones():
    return jsonify(db.list_stations())


@app.get("/api/stations/<ws_id>")
def estacion(ws_id):
    st = db.get_station(ws_id.upper())
    return jsonify(st) if st else error(404, f"La estación {ws_id} no está registrada")


@app.get("/api/operators")
def operarios():
    return jsonify(db.list_operators())


@app.get("/api/waterings")
def riegos():
    return jsonify([{"ws": s["id"], "location": s["location"], **s["watering"]}
                    for s in db.list_stations() if s["watering"]])


@app.get("/api/weather")
def clima():
    return jsonify(db.list_weather())


@app.get("/api/audit")
def auditoria():
    try:
        limite = max(1, min(int(request.args.get("limit", 100)), 500))
    except ValueError:
        return error(400, "limit debe ser un número")
    nivel = request.args.get("level")
    return jsonify(db.list_audit(limite, nivel.upper() if nivel else None))


# --------------------------------------------------------- admin (Front)
@app.post("/api/login")
def login():
    if not es_admin():
        return no_autorizado(request.authorization.username if request.authorization else "")
    audit("API_LOGIN", ADMIN_USER, "Acceso de administrador desde el Front")
    return jsonify({"ok": True, "user": ADMIN_USER})


@app.post("/api/stations/<ws_id>/stop")
def parar(ws_id):
    if not es_admin():
        return no_autorizado(request.authorization.username if request.authorization else "")
    ws_id = ws_id.upper()
    if not ID_RE.match(ws_id) or not db.station_exists(ws_id):
        return error(404, f"La estación {ws_id} no está registrada")
    if not db.services()["central"]["online"]:
        return error(503, "WM_Central no disponible: no se puede parar el riego ahora")

    actor = f"FRONT:{ADMIN_USER}"
    audit("FRONT_STOP_REQUEST", actor, f"{ws_id}: parada pedida desde el Front")
    # La orden se deja en la BD; CENTRAL la ejecuta en menos de un segundo
    cmd_id = db.queue_command("stop", ws_id, actor, ip_cliente())
    limite = time.time() + ESPERA_CENTRAL
    while time.time() < limite:
        cmd = db.get_command(cmd_id)
        if cmd["status"] == "DONE":
            return jsonify({"ok": True, "ws": ws_id, "result": cmd["result"]})
        if cmd["status"] in ("FAILED", "EXPIRED"):
            return error(409, cmd["result"] or "No se pudo parar el riego")
        time.sleep(0.2)
    db.expire_command(cmd_id)
    return error(504, "WM_Central no ha respondido a tiempo")


# --------------------------------------------------------------- WM_W
@app.put("/api/weather/<ws_id>")
def aviso_clima(ws_id):
    if not es_wm_w():
        return no_autorizado("WM_W?")
    ws_id = ws_id.upper()
    d = leer_json()
    if not ID_RE.match(ws_id):
        return error(400, "Id de estación inválido")
    if "alert" not in d or not isinstance(d["alert"], bool):
        return error(400, "Falta 'alert' (true/false)")
    city = str(d.get("city", ""))[:60]
    reason = str(d.get("reason", ""))[:100]
    temp = d.get("temp")
    if temp is not None and not isinstance(temp, (int, float)):
        return error(400, "'temp' debe ser un número")
    if not db.station_exists(ws_id):
        return error(404, f"La estación {ws_id} no está registrada")
    anterior = {w["ws_id"]: w for w in db.list_weather()}.get(ws_id)
    db.set_weather(ws_id, city, d["alert"], reason, temp)
    # Solo se audita si cambia: la primera vez que llega una WS sin alerta no
    # es una «cancelación» (antes tampoco tenía alerta).
    estaba_en_alerta = bool(anterior and anterior["active"])
    cambio = estaba_en_alerta != d["alert"]
    if cambio:
        audit("WEATHER_ALERT" if d["alert"] else "WEATHER_CLEAR", "WM_W",
              f"{ws_id} ({city}): {reason or 'clima favorable'}"
              + (f", {temp:.1f} ºC" if isinstance(temp, (int, float)) else ""),
              "WARNING" if d["alert"] else "INFO")
    return jsonify({"ok": True, "ws": ws_id, "alert": d["alert"]})


@app.put("/api/weather-office")
def latido_wm_w():
    if not es_wm_w():
        return no_autorizado("WM_W?")
    d = leer_json()
    db.weather_office_status(bool(d.get("ok", True)), str(d.get("message", ""))[:200])
    return jsonify({"ok": True})


# ----------------------------------------------------------------- errores
@app.errorhandler(404)
def no_encontrado(_e):
    return error(404, "Recurso no encontrado")


@app.errorhandler(405)
def metodo_no_permitido(_e):
    return error(405, "Método no permitido en este recurso")


@app.errorhandler(500)
def error_interno(_e):
    return error(500, "Error interno de API_Central")


# ---------------------------------------------------------------- arranque
def main():
    parser = argparse.ArgumentParser(description="API_Central (API REST sobre HTTPS)")
    parser.add_argument("--port", type=int, default=int(os.environ.get("API_PORT", 8444)))
    parser.add_argument("--cert", default=os.environ.get("TLS_CERT", "certs/cert.pem"))
    parser.add_argument("--key", default=os.environ.get("TLS_KEY", "certs/key.pem"))
    args = parser.parse_args()

    if not ADMIN_PASSWORD:
        log("AVISO: sin PANEL_PASSWORD no se podrá parar riegos desde el Front")
    if not WEATHER_API_KEY:
        log("AVISO: sin WEATHER_API_KEY WM_W no podrá notificar alertas")
    for f in (args.cert, args.key):
        if not os.path.exists(f):
            sys.exit(f"ERROR: no existe {f}. Genera el certificado con certs/generar_certs.sh")

    db.init_db()
    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    contexto.load_cert_chain(args.cert, args.key)

    log(f"API_Central escuchando en https://0.0.0.0:{args.port}/api/")
    app.run(host="0.0.0.0", port=args.port, ssl_context=contexto, threaded=True)


if __name__ == "__main__":
    main()
