"""
wm_registry.py  (WM_Registry) - Registro de estaciones de riego (Release 2).

API REST sobre HTTPS con la que una estación (su Monitor, WM_WS_M), o
cualquier cliente que se autentique (Postman, curl...), da de alta, renueva
o da de baja una WS. En el alta y en la renovación devuelve el TOKEN con el
que la WS se autenticará después en WM_Central.

Uso:
    python wm_registry.py [--port 8443] [--cert certs/cert.pem] [--key certs/key.pem]

Variables de entorno:
    REGISTRY_API_KEY    clave que deben enviar los clientes (obligatoria)
    REGISTRY_TOKEN_TTL  validez de los tokens en segundos (por defecto 3600)
    WM_DB_PATH          fichero SQLite compartido con WM_Central

Seguridad:
  - Canal cifrado: TLS (HTTPS) con un certificado autofirmado. Así el token y
    los datos de la estación no viajan nunca en claro por la red.
  - Autenticación de los clientes de la API: cabecera  X-API-Key.
  - Los tokens son aleatorios (secrets, criptográficamente seguros), caducan
    y en la BD solo se guarda su hash SHA-256.

Endpoints (todos responden JSON):
    GET    /api/stations          lista de estaciones registradas
    GET    /api/stations/<id>     una estación
    POST   /api/stations          alta      body {"id": "WS-01", "location": "Campello"}
                                            -> 201 {..., "token", "expires_at"}
    PUT    /api/stations/<id>     renovar   body {"location": "..."} (opcional)
                                            -> 200 {..., "token", "expires_at"}
    DELETE /api/stations/<id>     baja      -> 200
"""
import argparse
import hmac
import os
import re
import secrets
import ssl
import sys
import time
from datetime import datetime

from flask import Flask, jsonify, request

import registry_db as db

API_KEY = os.environ.get("REGISTRY_API_KEY", "")
TOKEN_TTL = int(os.environ.get("REGISTRY_TOKEN_TTL", "3600"))

# Ids tipo WS-01. Ubicación: solo letras (con tildes), números, espacios y
# . , ' ( ) -   Así no puede llevar '#' ni '|' (separadores de nuestros
# mensajes de sockets y Kafka) ni '<' '>' (evita inyectar HTML/JS en el panel).
ID_RE = re.compile(r"^WS-\d{1,3}$")
LOCATION_RE = re.compile(r"^[\w .,'()\-]{1,60}$")

app = Flask(__name__)
app.json.ensure_ascii = False      # tildes legibles en el JSON (Postman, curl)


def log(texto):
    print(f"[{datetime.now():%H:%M:%S}] {texto}", flush=True)


def audit(action, actor="", detail="", level="INFO"):
    """Auditoría en la tabla compartida audit_log (y en consola)."""
    ip = request.remote_addr or ""
    log(f"AUDIT {level:<7} {action:<20} {actor or '-'}@{ip} | {detail}")
    try:
        db.add_audit(action, actor, ip, detail, level)
    except Exception as e:
        log(f"No se pudo guardar la auditoría: {e}")


def error(status, mensaje):
    return jsonify({"error": mensaje}), status


def nuevo_token():
    """Devuelve (token, hash, caducidad en epoch, caducidad legible)."""
    token = secrets.token_urlsafe(32)          # 256 bits aleatorios
    expires = time.time() + TOKEN_TTL
    return (token, db.hash_token(token), expires,
            datetime.fromtimestamp(expires).isoformat(timespec="seconds"))


# ------------------------------------------------------------ autenticación
@app.before_request
def comprobar_api_key():
    """Se ejecuta ANTES de cada petición: sin la clave correcta, 401."""
    recibida = request.headers.get("X-API-Key", "")
    # compare_digest: comparación en tiempo constante (evita ataques por tiempo)
    if not hmac.compare_digest(recibida.encode(), API_KEY.encode()):
        audit("REGISTRY_AUTH_FAIL", "", f"{request.method} {request.path}: API key incorrecta",
              "WARNING")
        return error(401, "No autorizado: API key incorrecta o ausente")
    return None


def leer_json():
    datos = request.get_json(silent=True)
    return datos if isinstance(datos, dict) else {}


# ------------------------------------------------------------------- rutas
@app.get("/api/stations")
def listar():
    return jsonify(db.list_stations())


@app.get("/api/stations/<ws_id>")
def consultar(ws_id):
    st = db.get_station(ws_id)
    if st is None:
        return error(404, f"La estación {ws_id} no está registrada")
    return jsonify(st)


@app.post("/api/stations")
def alta():
    datos = leer_json()
    ws_id = str(datos.get("id", "")).strip().upper()
    location = str(datos.get("location", "")).strip()
    if not ID_RE.match(ws_id):
        return error(400, "Id inválido (formato WS-NN)")
    if not LOCATION_RE.match(location):
        return error(400, "Ubicación inválida (1-60 letras, números, espacios o . , ' ( ) -)")

    token, token_hash, expires, expires_txt = nuevo_token()
    if not db.create_station(ws_id, location, token_hash, expires):
        audit("REGISTRY_ALTA_FAIL", ws_id, "Ya estaba registrada", "WARNING")
        return error(409, f"{ws_id} ya está registrada: usa PUT para renovar sus credenciales")
    audit("REGISTRY_ALTA", ws_id, f"Alta en {location}; token válido hasta {expires_txt}")
    return jsonify({"id": ws_id, "location": location,
                    "token": token, "expires_at": expires_txt,
                    "expires_epoch": expires}), 201


@app.put("/api/stations/<ws_id>")
def renovar(ws_id):
    ws_id = ws_id.upper()
    datos = leer_json()
    location = datos.get("location")
    if location is not None:
        location = str(location).strip()
        if not LOCATION_RE.match(location):
            return error(400, "Ubicación inválida (1-60 letras, números, espacios o . , ' ( ) -)")
    token, token_hash, expires, expires_txt = nuevo_token()
    if not db.renew_station(ws_id, location, token_hash, expires):
        audit("REGISTRY_RENEW_FAIL", ws_id, "No registrada", "WARNING")
        return error(404, f"La estación {ws_id} no está registrada: haz primero el alta")
    st = db.get_station(ws_id)
    audit("REGISTRY_RENEW", ws_id, f"Credenciales renovadas ({st['location']}); "
                                   f"válidas hasta {expires_txt}")
    return jsonify({"id": ws_id, "location": st["location"],
                    "token": token, "expires_at": expires_txt,
                    "expires_epoch": expires})


@app.delete("/api/stations/<ws_id>")
def baja(ws_id):
    ws_id = ws_id.upper()
    if not db.delete_station(ws_id):
        return error(404, f"La estación {ws_id} no está registrada")
    audit("REGISTRY_BAJA", ws_id, "Baja en el sistema", "WARNING")
    return jsonify({"id": ws_id, "deleted": True})


@app.errorhandler(404)
def no_encontrado(_e):
    return error(404, "Recurso no encontrado")


@app.errorhandler(405)
def metodo_no_permitido(_e):
    return error(405, "Método no permitido en este recurso")


@app.errorhandler(500)
def error_interno(_e):
    return error(500, "Error interno de WM_Registry")


# ---------------------------------------------------------------- arranque
def main():
    parser = argparse.ArgumentParser(description="WM_Registry (API REST sobre HTTPS)")
    parser.add_argument("--port", type=int, default=int(os.environ.get("REGISTRY_PORT", 8443)))
    parser.add_argument("--cert", default=os.environ.get("TLS_CERT", "certs/cert.pem"))
    parser.add_argument("--key", default=os.environ.get("TLS_KEY", "certs/key.pem"))
    args = parser.parse_args()

    if not API_KEY:
        sys.exit("ERROR: define REGISTRY_API_KEY (en el .env) antes de arrancar WM_Registry")
    for f in (args.cert, args.key):
        if not os.path.exists(f):
            sys.exit(f"ERROR: no existe {f}. Genera el certificado con certs/generar_certs.sh")

    db.init_db()

    # Contexto TLS de servidor: solo TLS 1.2 o superior (versiones antiguas son inseguras)
    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    contexto.load_cert_chain(args.cert, args.key)

    log(f"WM_Registry escuchando en https://0.0.0.0:{args.port}/api/stations "
        f"(tokens válidos {TOKEN_TTL} s)")
    # threaded=True: cada petición en su propio hilo (servidor concurrente)
    app.run(host="0.0.0.0", port=args.port, ssl_context=contexto, threaded=True)


if __name__ == "__main__":
    main()
