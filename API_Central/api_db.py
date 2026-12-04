"""
api_db.py - Acceso de API_Central a la base de datos SQLite (Release 2).

API_Central es un proceso (contenedor) APARTE de WM_Central. Comparten el
MISMO fichero SQLite (volumen central-data), igual que WM_Registry:
  - LEE el estado que mantiene CENTRAL: estaciones, operarios, riegos,
    claves, incidencias de cifrado y auditoría.
  - ESCRIBE solo en tres tablas "buzón":
      weather_alert   alertas climáticas que manda WM_W (CENTRAL las aplica)
      front_command   órdenes del Front, p. ej. parar un riego (CENTRAL las
                      ejecuta y deja el resultado)
      service_status  latido y último mensaje de WM_W
    y en audit_log.
Así, si API_Central se cae, CENTRAL y el riego siguen funcionando (y al revés:
si CENTRAL se cae, el Front sigue viendo el último estado y avisa de la caída).

Las tablas se crean con el MISMO DDL que WM_Central/database.py (CREATE TABLE
IF NOT EXISTS): da igual qué contenedor arranque primero.
"""
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime

DB_PATH = os.environ.get("WM_DB_PATH", "wm_central.db")

# Si CENTRAL no deja su latido en este tiempo, la damos por caída
CENTRAL_TIMEOUT = 5
WM_W_TIMEOUT = 15

AVAILABLE, WATERING, LEAK = "DISPONIBLE", "REGANDO", "FUGA"
OUT_OF_SERVICE, DISCONNECTED = "FUERA_DE_SERVICIO", "DESCONECTADA"


@contextmanager
def _conn():
    """Una conexión corta por operación (Flask atiende cada petición en un hilo)."""
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


_DDL = [
    """CREATE TABLE IF NOT EXISTS registry (
        id TEXT PRIMARY KEY, location TEXT NOT NULL, token_hash TEXT,
        token_expires REAL, registered_at TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS audit_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, source TEXT NOT NULL,
        actor TEXT, ip TEXT, action TEXT NOT NULL, detail TEXT,
        level TEXT NOT NULL DEFAULT 'INFO')""",
    """CREATE TABLE IF NOT EXISTS ws_keys (
        ws_id TEXT PRIMARY KEY, crypto_key TEXT,
        revoked INTEGER NOT NULL DEFAULT 0, issued_at TEXT)""",
    """CREATE TABLE IF NOT EXISTS watering_station (
        id TEXT PRIMARY KEY, location TEXT NOT NULL,
        connected INTEGER NOT NULL DEFAULT 0, blocked INTEGER NOT NULL DEFAULT 0,
        leak INTEGER NOT NULL DEFAULT 0, watering INTEGER NOT NULL DEFAULT 0,
        flow REAL NOT NULL DEFAULT 0, volume REAL NOT NULL DEFAULT 0,
        operator_id TEXT, last_seen TEXT)""",
    """CREATE TABLE IF NOT EXISTS operator (id TEXT PRIMARY KEY, name TEXT)""",
    """CREATE TABLE IF NOT EXISTS weather_alert (
        ws_id TEXT PRIMARY KEY, city TEXT, active INTEGER NOT NULL DEFAULT 0,
        reason TEXT, temp REAL, updated TEXT)""",
    """CREATE TABLE IF NOT EXISTS crypto_issue (
        ws_id TEXT PRIMARY KEY, reason TEXT, since TEXT)""",
    """CREATE TABLE IF NOT EXISTS front_command (
        id INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT NOT NULL, ws_id TEXT NOT NULL,
        actor TEXT, ip TEXT, created REAL NOT NULL,
        status TEXT NOT NULL DEFAULT 'PENDING', result TEXT)""",
    """CREATE TABLE IF NOT EXISTS service_status (
        name TEXT PRIMARY KEY, last_seen REAL, ok INTEGER NOT NULL DEFAULT 1,
        message TEXT)""",
]


def init_db():
    with _conn() as c:
        c.execute("PRAGMA journal_mode=WAL")   # varios procesos sobre el mismo fichero
        for ddl in _DDL:
            c.execute(ddl)


def _iso(epoch):
    return datetime.fromtimestamp(epoch).isoformat(timespec="seconds") if epoch else None


# ---------------------------------------------------------------- servicios
def services():
    """Estado de CENTRAL y de WM_W según su último latido en la BD."""
    with _conn() as c:
        rows = {r["name"]: dict(r) for r in c.execute("SELECT * FROM service_status")}
    ahora = time.time()

    def info(nombre, timeout):
        r = rows.get(nombre)
        if r is None:
            return {"online": False, "last_seen": None, "ok": False,
                    "message": "Nunca se ha conectado"}
        online = ahora - (r["last_seen"] or 0) < timeout
        return {"online": online, "last_seen": _iso(r["last_seen"]),
                "ok": bool(r["ok"]), "message": r["message"] or ""}

    return {"central": info("CENTRAL", CENTRAL_TIMEOUT),
            "weather_office": info("WM_W", WM_W_TIMEOUT)}


def weather_office_status(ok, message):
    """Latido de WM_W con su último mensaje (p. ej. OpenWeather no disponible)."""
    with _conn() as c:
        c.execute("""INSERT INTO service_status (name, last_seen, ok, message)
                     VALUES ('WM_W', ?, ?, ?)
                     ON CONFLICT(name) DO UPDATE SET last_seen = excluded.last_seen,
                         ok = excluded.ok, message = excluded.message""",
                  (time.time(), 1 if ok else 0, message))


# --------------------------------------------------------------- estaciones
_STATION_SELECT = """
    SELECT r.id AS id, r.location AS location, r.registered_at AS registered_at,
           r.token_expires AS token_expires,
           COALESCE(w.connected, 0) AS connected, COALESCE(w.blocked, 0) AS blocked,
           COALESCE(w.leak, 0) AS leak, COALESCE(w.watering, 0) AS watering,
           COALESCE(w.flow, 0) AS flow, COALESCE(w.volume, 0) AS volume,
           w.operator_id AS operator_id, w.last_seen AS last_seen,
           COALESCE(k.revoked, 0) AS key_revoked,
           k.crypto_key IS NOT NULL AS has_key, k.issued_at AS key_issued_at,
           COALESCE(a.active, 0) AS weather_alert, a.city AS weather_city,
           a.temp AS weather_temp, a.reason AS weather_reason,
           a.updated AS weather_updated,
           ci.reason AS crypto_error
    FROM registry r
         LEFT JOIN watering_station w ON w.id = r.id
         LEFT JOIN ws_keys k          ON k.ws_id = r.id
         LEFT JOIN weather_alert a    ON a.ws_id = r.id
         LEFT JOIN crypto_issue ci    ON ci.ws_id = r.id
"""


def _status(r):
    """Mismo criterio que WM_Central/database._derive_status."""
    if r["key_revoked"]:
        return OUT_OF_SERVICE
    if not r["connected"]:
        return DISCONNECTED
    if r["blocked"]:
        return OUT_OF_SERVICE
    if r["leak"]:
        return LEAK
    if r["watering"]:
        return WATERING
    if r["weather_alert"]:
        return OUT_OF_SERVICE
    return AVAILABLE


def _station_json(r):
    """Fila de la BD -> JSON público. NUNCA se sacan la clave ni el hash del token."""
    ahora = time.time()
    status = _status(r)
    return {
        "id": r["id"],
        "location": r["location"],
        "status": status,
        "registry": {"registered": True, "registered_at": r["registered_at"],
                     "token_expires": _iso(r["token_expires"]),
                     "token_valid": bool(r["token_expires"] and r["token_expires"] > ahora)},
        "activation": {"authenticated": bool(r["connected"]),
                       "has_key": bool(r["has_key"]) and not r["key_revoked"],
                       "key_revoked": bool(r["key_revoked"]),
                       "key_issued_at": r["key_issued_at"],
                       "crypto_error": r["crypto_error"]},
        "blocked": bool(r["blocked"]),
        "leak": bool(r["leak"]),
        "watering": ({"operator": r["operator_id"], "flow": r["flow"], "volume": r["volume"]}
                     if status == WATERING else None),
        "weather": {"alert": bool(r["weather_alert"]), "city": r["weather_city"],
                    "temp": r["weather_temp"], "reason": r["weather_reason"],
                    "updated": r["weather_updated"]},
        "last_seen": r["last_seen"],
    }


def list_stations():
    with _conn() as c:
        rows = c.execute(_STATION_SELECT + " ORDER BY r.id").fetchall()
    return [_station_json(r) for r in rows]


def get_station(ws_id):
    with _conn() as c:
        r = c.execute(_STATION_SELECT + " WHERE r.id = ?", (ws_id,)).fetchone()
    return _station_json(r) if r else None


# ---------------------------------------------------------------- operarios
def list_operators():
    """Operarios dados de alta y dónde está regando cada uno ahora mismo."""
    regando = {}
    for s in list_stations():
        if s["watering"] and s["watering"]["operator"]:
            regando.setdefault(s["watering"]["operator"], []).append(s["id"])
    with _conn() as c:
        rows = c.execute("SELECT id, name FROM operator ORDER BY id").fetchall()
    ops = [{"id": "CENTRAL", "name": "Admin: Riego iniciado desde central", "system": True}]
    ops += [{"id": r["id"], "name": r["name"] or "", "system": False}
            for r in rows if r["id"] != "CENTRAL"]
    for o in ops:
        o["watering_at"] = regando.get(o["id"], [])
    return ops


# ------------------------------------------------------------------- clima
def list_weather():
    with _conn() as c:
        return [dict(r) for r in c.execute("SELECT * FROM weather_alert ORDER BY ws_id")]


def set_weather(ws_id, city, active, reason, temp):
    """WM_W informa del clima de una WS: alerta (active=1) o cancelación (0)."""
    with _conn() as c:
        c.execute("""INSERT INTO weather_alert (ws_id, city, active, reason, temp, updated)
                     VALUES (?, ?, ?, ?, ?, ?)
                     ON CONFLICT(ws_id) DO UPDATE SET city = excluded.city,
                         active = excluded.active, reason = excluded.reason,
                         temp = excluded.temp, updated = excluded.updated""",
                  (ws_id, city, 1 if active else 0, reason, temp,
                   datetime.now().isoformat(timespec="seconds")))


def station_exists(ws_id):
    with _conn() as c:
        return c.execute("SELECT 1 FROM registry WHERE id = ?", (ws_id,)).fetchone() is not None


# ------------------------------------------------------ órdenes del Front
def queue_command(action, ws_id, actor, ip):
    with _conn() as c:
        cur = c.execute("""INSERT INTO front_command (action, ws_id, actor, ip, created)
                           VALUES (?, ?, ?, ?, ?)""", (action, ws_id, actor, ip, time.time()))
        return cur.lastrowid


def get_command(cmd_id):
    with _conn() as c:
        r = c.execute("SELECT * FROM front_command WHERE id = ?", (cmd_id,)).fetchone()
    return dict(r) if r else None


def expire_command(cmd_id):
    with _conn() as c:
        c.execute("UPDATE front_command SET status = 'EXPIRED' "
                  "WHERE id = ? AND status = 'PENDING'", (cmd_id,))


# -------------------------------------------------------------- auditoría
def add_audit(action, actor="", ip="", detail="", level="INFO"):
    with _conn() as c:
        c.execute("""INSERT INTO audit_log (ts, source, actor, ip, action, detail, level)
                     VALUES (?, 'API_CENTRAL', ?, ?, ?, ?, ?)""",
                  (datetime.now().isoformat(timespec="seconds"),
                   actor, ip, action, detail, level))


def list_audit(limit=100, level=None):
    sql, args = "SELECT * FROM audit_log", []
    if level:
        sql += " WHERE level = ?"
        args.append(level)
    sql += " ORDER BY id DESC LIMIT ?"
    args.append(limit)
    with _conn() as c:
        return [dict(r) for r in c.execute(sql, args)]
