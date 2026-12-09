import hashlib
import hmac
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime

# Ruta de la BD. En local usa un fichero junto al código;
DB_PATH = os.environ.get("WM_DB_PATH", "wm_central.db")

# Estados que ve el panel
AVAILABLE = "DISPONIBLE"
WATERING = "REGANDO"
LEAK = "FUGA"
OUT_OF_SERVICE = "FUERA_DE_SERVICIO"
DISCONNECTED = "DESCONECTADA"


@contextmanager
def _conn():
    """Una conexión corta por operación (seguro con varios hilos)."""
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


def init_db():
    """Crea las tablas si no existen y deja todas las WS como desconectadas.

    Se llama al arrancar CENTRAL: hasta que una WS conecte, no se
    conoce su estado real (requisito del enunciado).
    """
    with _conn() as c:
        # WAL: CENTRAL y WM_Registry son DOS procesos que usan el mismo
        # fichero SQLite. En modo WAL un proceso puede leer mientras el otro
        # escribe, así se bloquean mucho menos entre ellos.
        c.execute("PRAGMA journal_mode=WAL")
        # --- Tablas compartidas con WM_Registry (mismo DDL en registry_db.py) ---
        # registry: estaciones dadas de alta en WM_Registry. Guardamos el HASH
        # del token, nunca el token: si alguien roba la BD no puede suplantar a
        # ninguna estación.
        c.execute("""
            CREATE TABLE IF NOT EXISTS registry (
                id            TEXT PRIMARY KEY,
                location      TEXT NOT NULL,
                token_hash    TEXT,
                token_expires REAL,
                registered_at TEXT NOT NULL
            )""")
        # audit_log: registro de auditoría estructurado (fecha, quién, desde
        # dónde, qué acción y detalle). Lo escriben CENTRAL y WM_Registry.
        c.execute("""
            CREATE TABLE IF NOT EXISTS audit_log (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                ts      TEXT NOT NULL,
                source  TEXT NOT NULL,
                actor   TEXT,
                ip      TEXT,
                action  TEXT NOT NULL,
                detail  TEXT,
                level   TEXT NOT NULL DEFAULT 'INFO'
            )""")
        # --- Tablas propias de CENTRAL ---
        # ws_keys: clave simétrica ÚNICA de cada WS (Fernet, ver crypto.py).
        # revoked = 1 -> CENTRAL la ha revocado: la WS queda fuera de servicio
        # hasta que su Monitor se vuelva a autenticar desde el menú.
        c.execute("""
            CREATE TABLE IF NOT EXISTS ws_keys (
                ws_id      TEXT PRIMARY KEY,
                crypto_key TEXT,
                revoked    INTEGER NOT NULL DEFAULT 0,
                issued_at  TEXT
            )""")
        c.execute("""
            CREATE TABLE IF NOT EXISTS watering_station (
                id          TEXT PRIMARY KEY,
                location    TEXT NOT NULL,
                connected   INTEGER NOT NULL DEFAULT 0,
                blocked     INTEGER NOT NULL DEFAULT 0,
                leak        INTEGER NOT NULL DEFAULT 0,
                watering    INTEGER NOT NULL DEFAULT 0,
                flow        REAL    NOT NULL DEFAULT 0,
                volume      REAL    NOT NULL DEFAULT 0,
                operator_id TEXT,
                last_seen   TEXT
            )""")
        c.execute("""
            CREATE TABLE IF NOT EXISTS operator (
                id   TEXT PRIMARY KEY,
                name TEXT
            )""")
        c.execute("""
            CREATE TABLE IF NOT EXISTS operator_summary (
                operator_id TEXT PRIMARY KEY,
                ws_id       TEXT NOT NULL,
                volume      REAL NOT NULL,
                duration    INTEGER NOT NULL,
                reason      TEXT NOT NULL,
                timestamp   TEXT NOT NULL
            )""")
        # --- Tablas compartidas con API_Central (mismo DDL en api_db.py) ---
        # weather_alert: alertas climáticas de WM_W (las escribe API_Central,
        # CENTRAL las lee cada segundo y actúa).
        c.execute("""
            CREATE TABLE IF NOT EXISTS weather_alert (
                ws_id   TEXT PRIMARY KEY,
                city    TEXT,
                active  INTEGER NOT NULL DEFAULT 0,
                reason  TEXT,
                temp    REAL,
                updated TEXT
            )""")
        # crypto_issue: WS con mensajes no comprensibles ahora mismo (para el Front)
        c.execute("""
            CREATE TABLE IF NOT EXISTS crypto_issue (
                ws_id  TEXT PRIMARY KEY,
                reason TEXT,
                since  TEXT
            )""")
        # front_command: órdenes del Front (parar un riego). API_Central las
        # encola y CENTRAL las ejecuta y deja el resultado.
        c.execute("""
            CREATE TABLE IF NOT EXISTS front_command (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                action  TEXT NOT NULL,
                ws_id   TEXT NOT NULL,
                actor   TEXT,
                ip      TEXT,
                created REAL NOT NULL,
                status  TEXT NOT NULL DEFAULT 'PENDING',
                result  TEXT
            )""")
        # service_status: latido de CENTRAL y de WM_W (el Front ve si están vivos)
        c.execute("""
            CREATE TABLE IF NOT EXISTS service_status (
                name      TEXT PRIMARY KEY,
                last_seen REAL,
                ok        INTEGER NOT NULL DEFAULT 1,
                message   TEXT
            )""")
        c.execute("DELETE FROM crypto_issue")
        # Órdenes del Front que quedaron sin ejecutar con CENTRAL apagada: caducan
        c.execute("UPDATE front_command SET status = 'EXPIRED' WHERE status = 'PENDING'")
        c.execute("""
            UPDATE watering_station
            SET connected = 0, watering = 0, flow = 0, operator_id = NULL
        """)
        # Fichas de estaciones que ya no están en el Registry (dadas de baja
        # mientras CENTRAL estaba apagada, o restos de la Release 1).
        c.execute("DELETE FROM watering_station "
                  "WHERE id NOT IN (SELECT id FROM registry)")
        c.execute("DELETE FROM ws_keys WHERE ws_id NOT IN (SELECT id FROM registry)")


# ----------------------------------------------------------------- Registry
def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def get_registry(ws_id):
    """Ficha de la estación en WM_Registry, o None si no está dada de alta."""
    with _conn() as c:
        row = c.execute("SELECT * FROM registry WHERE id = ?", (ws_id,)).fetchone()
    return dict(row) if row else None


def check_token(ws_id, token):
    """Valida las credenciales que el Registry entregó a la estación.
    Devuelve (True, ubicación) o (False, motivo del rechazo)."""
    reg = get_registry(ws_id)
    if reg is None:
        return False, "WS no registrada en WM_Registry"
    if not reg["token_hash"]:
        return False, "La WS no tiene credenciales: renuévalas en WM_Registry"
    # compare_digest: comparación en tiempo constante (evita ataques por tiempo)
    if not hmac.compare_digest(_hash_token(token), reg["token_hash"]):
        return False, "Token inválido"
    if reg["token_expires"] is not None and time.time() > reg["token_expires"]:
        return False, "Token caducado: renuévalo en WM_Registry"
    return True, reg["location"]


# ------------------------------------------------- Claves simétricas por WS
def get_key(ws_id):
    """Devuelve (clave o None, revocada: bool)."""
    with _conn() as c:
        row = c.execute("SELECT crypto_key, revoked FROM ws_keys WHERE ws_id = ?",
                        (ws_id,)).fetchone()
    if row is None:
        return None, False
    return row["crypto_key"], bool(row["revoked"])


def set_key(ws_id, key):
    """Guarda una clave nueva y quita la marca de revocada."""
    with _conn() as c:
        c.execute("""INSERT INTO ws_keys (ws_id, crypto_key, revoked, issued_at)
                     VALUES (?, ?, 0, ?)
                     ON CONFLICT(ws_id) DO UPDATE SET
                        crypto_key = excluded.crypto_key, revoked = 0,
                        issued_at = excluded.issued_at""",
                  (ws_id, key, datetime.now().isoformat(timespec="seconds")))


def revoke_key(ws_id):
    """Borra la clave de la WS y la marca como revocada."""
    with _conn() as c:
        c.execute("""INSERT INTO ws_keys (ws_id, crypto_key, revoked) VALUES (?, NULL, 1)
                     ON CONFLICT(ws_id) DO UPDATE SET crypto_key = NULL, revoked = 1""",
                  (ws_id,))


def delete_key(ws_id):
    """La WS se ha dado de baja: su clave deja de tener sentido."""
    with _conn() as c:
        c.execute("DELETE FROM ws_keys WHERE ws_id = ?", (ws_id,))


# ---------------------------------------------------------------- Auditoría
def add_audit(source, action, actor="", ip="", detail="", level="INFO"):
    with _conn() as c:
        c.execute("""INSERT INTO audit_log (ts, source, actor, ip, action, detail, level)
                     VALUES (?, ?, ?, ?, ?, ?, ?)""",
                  (datetime.now().isoformat(timespec="seconds"), source,
                   actor, ip, action, detail, level))


def list_audit(limit=200):
    """Últimos eventos de auditoría, del más reciente al más antiguo."""
    with _conn() as c:
        rows = c.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT ?",
                         (limit,)).fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------- operarios
def add_operator(operator_id, name=None):
    with _conn() as c:
        c.execute("""INSERT INTO operator (id, name) VALUES (?, ?)
                        ON CONFLICT(id) DO UPDATE SET name = excluded.name""",
                  (operator_id, name))

def sync_operators(operators):
    """operators: lista de (id, nombre). Deja la tabla igual que el fichero:
    añade los nuevos, actualiza nombres y borra los que ya no están."""
    ids = [op_id for op_id, _ in operators]
    if not ids:                      # un fichero vacío no debe vaciar la tabla
        return
    with _conn() as c:
        c.executemany("""INSERT INTO operator (id, name) VALUES (?, ?)
                            ON CONFLICT(id) DO UPDATE SET name = excluded.name""",
                      operators)
        marcas = ",".join("?" * len(ids))
        c.execute(f"DELETE FROM operator WHERE id NOT IN ({marcas})", ids)

def operator_exists(operator_id) -> bool:
    with _conn() as c:
        row = c.execute("SELECT 1 FROM operator WHERE id = ?",
                        (operator_id,)).fetchone()
    return row is not None

def list_operators():
    """Devuelve la lista de todos los operarios registrados."""
    with _conn() as c:
        rows = c.execute("SELECT id, name FROM operator ORDER BY id").fetchall()
    return [dict(row) for row in rows]


# ----------------------------------------------------------------- estaciones
def _derive_status(row) -> str:
    # Claves revocadas por CENTRAL: fuera de servicio aunque esté desconectada
    if row["key_revoked"]:
        return OUT_OF_SERVICE
    if not row["connected"]:
        return DISCONNECTED
    if row["blocked"]:
        return OUT_OF_SERVICE
    if row["leak"]:
        return LEAK
    if row["watering"]:
        # Con alerta climática el riego en curso termina con normalidad
        return WATERING
    if row["weather_alert"]:
        return OUT_OF_SERVICE
    return AVAILABLE


def register_station(ws_id, location):
    """Alta o reconexión de una WS (mensaje REGISTER del Monitor).

    Si ya existía conserva su 'blocked' (orden de CENTRAL) y su ubicación
    se actualiza. La marca como conectada y sin riego en curso.
    """
    
    with _conn() as c:
        c.execute("""
            INSERT INTO watering_station (id, location, connected, last_seen)
            VALUES (?, ?, 1, datetime('now'))
            ON CONFLICT(id) DO UPDATE SET
                location  = excluded.location,
                connected = 1,
                leak      = 0,
                watering  = 0,
                flow      = 0,
                operator_id = NULL,
                last_seen = datetime('now')
        """, (ws_id, location))


def touch_station(ws_id):
    """Anota que hemos recibido un STATUS reciente (latido)."""
    with _conn() as c:
        c.execute("UPDATE watering_station SET last_seen = datetime('now') "
                  "WHERE id = ?", (ws_id,))


def set_disconnected(ws_id):
    """El socket se cerró o dejaron de llegar latidos."""
    with _conn() as c:
        c.execute("""UPDATE watering_station
                     SET connected = 0, watering = 0, flow = 0,
                         operator_id = NULL
                     WHERE id = ?""", (ws_id,))


def set_leak(ws_id, leak: bool) -> bool:
    """Marca o desmarca fuga. Devuelve True si había un riego en curso
    que ha quedado cortado (para que CENTRAL mande STOP y avise)."""
    with _conn() as c:
        row = c.execute("SELECT watering FROM watering_station WHERE id = ?",
                        (ws_id,)).fetchone()
        was_watering = bool(row and row["watering"])
        if leak:
            c.execute("""UPDATE watering_station
                         SET leak = 1, watering = 0, flow = 0,
                             operator_id = NULL
                         WHERE id = ?""", (ws_id,))
        else:
            c.execute("UPDATE watering_station SET leak = 0 WHERE id = ?",
                      (ws_id,))
    return leak and was_watering


def set_blocked(ws_id, blocked: bool) -> bool:
    """Bloquea (fuera de servicio) o reactiva. Igual que set_leak,
    devuelve True si se cortó un riego en curso."""
    with _conn() as c:
        row = c.execute("SELECT watering FROM watering_station WHERE id = ?",
                        (ws_id,)).fetchone()
        was_watering = bool(row and row["watering"])
        if blocked:
            c.execute("""UPDATE watering_station
                         SET blocked = 1, watering = 0, flow = 0,
                             operator_id = NULL
                         WHERE id = ?""", (ws_id,))
        else:
            c.execute("UPDATE watering_station SET blocked = 0 WHERE id = ?",
                      (ws_id,))
    return blocked and was_watering


def can_water(ws_id):
    """Devuelve (True, '') o (False, motivo). Sirve para los mensajes
    NOTIFY/DENIED al operario."""
    st = get_station(ws_id)
    if st is None:
        return False, "La estación no existe"
    if st["status"] == AVAILABLE:
        return True, ""
    if st["status"] == OUT_OF_SERVICE and st["weather_alert"]:
        return False, (f"Alerta climática en {st['weather_city'] or st['location']}: "
                       f"{st['weather_reason']}. La estación está fuera de servicio")
    motivos = {
        DISCONNECTED: "La estación está desconectada",
        OUT_OF_SERVICE: "La estación está fuera de servicio",
        LEAK: "La estación tiene una fuga",
        WATERING: "La estación ya está regando",
    }
    return False, motivos[st["status"]]


def start_watering(ws_id, operator_id) -> bool:
    """Intenta pasar la WS a REGANDO de forma atómica.

    El UPDATE solo se aplica si la WS sigue disponible en ese instante,
    así dos operarios pidiendo a la vez la misma WS no la reservan los dos.
    """
    with _conn() as c:
        cur = c.execute("""
            UPDATE watering_station
            SET watering = 1, flow = 0, volume = 0, operator_id = ?
            WHERE id = ? AND connected = 1 AND blocked = 0
                  AND leak = 0 AND watering = 0
                  AND id NOT IN (SELECT ws_id FROM weather_alert WHERE active = 1)
        """, (operator_id, ws_id))
        return cur.rowcount == 1


def set_watering(ws_id, operator_id):
    with _conn() as c:
        c.execute("""UPDATE watering_station
                     SET watering = 1, operator_id = ?
                     WHERE id = ? AND connected = 1""", (operator_id, ws_id))


def update_telemetry(ws_id, flow, volume):
    with _conn() as c:
        c.execute("UPDATE watering_station SET flow = ?, volume = ? "
                  "WHERE id = ?", (flow, volume, ws_id))


def end_watering(ws_id):
    with _conn() as c:
        c.execute("""UPDATE watering_station
                     SET watering = 0, flow = 0, operator_id = NULL
                     WHERE id = ?""", (ws_id,))


# Las estaciones que existen son las dadas de alta en WM_Registry (tabla
# registry). Su estado en tiempo real está en watering_station, que solo tiene
# fila desde la primera vez que la estación se autentica. Con LEFT JOIN, una
# estación registrada pero que nunca se ha conectado sale como DESCONECTADA.
_STATION_SELECT = """
    SELECT r.id                         AS id,
           r.location                   AS location,
           COALESCE(w.connected, 0)     AS connected,
           COALESCE(w.blocked, 0)       AS blocked,
           COALESCE(w.leak, 0)          AS leak,
           COALESCE(w.watering, 0)      AS watering,
           COALESCE(w.flow, 0)          AS flow,
           COALESCE(w.volume, 0)        AS volume,
           w.operator_id                AS operator_id,
           w.last_seen                  AS last_seen,
           r.token_expires              AS token_expires,
           COALESCE(k.revoked, 0)       AS key_revoked,
           k.crypto_key IS NOT NULL     AS has_key,
           COALESCE(a.active, 0)        AS weather_alert,
           a.city                       AS weather_city,
           a.temp                       AS weather_temp,
           a.reason                     AS weather_reason,
           ci.reason                    AS crypto_error
    FROM registry r
         LEFT JOIN watering_station w ON w.id = r.id
         LEFT JOIN ws_keys k          ON k.ws_id = r.id
         LEFT JOIN weather_alert a    ON a.ws_id = r.id
         LEFT JOIN crypto_issue ci    ON ci.ws_id = r.id
"""


# ------------------------------------------- clima, Front y latidos (R2)
def active_weather_alerts():
    """{ws_id: fila} de las alertas climáticas activas."""
    with _conn() as c:
        rows = c.execute("SELECT * FROM weather_alert WHERE active = 1").fetchall()
    return {r["ws_id"]: dict(r) for r in rows}


def set_crypto_issue(ws_id, reason):
    with _conn() as c:
        c.execute("""INSERT INTO crypto_issue (ws_id, reason, since)
                     VALUES (?, ?, ?)
                     ON CONFLICT(ws_id) DO UPDATE SET reason = excluded.reason""",
                  (ws_id, reason, datetime.now().isoformat(timespec="seconds")))


def clear_crypto_issue(ws_id):
    with _conn() as c:
        c.execute("DELETE FROM crypto_issue WHERE ws_id = ?", (ws_id,))


def heartbeat(name, ok=True, message=""):
    """Latido de un servicio (CENTRAL) para que API_Central sepa si está vivo."""
    with _conn() as c:
        c.execute("""INSERT INTO service_status (name, last_seen, ok, message)
                     VALUES (?, ?, ?, ?)
                     ON CONFLICT(name) DO UPDATE SET last_seen = excluded.last_seen,
                         ok = excluded.ok, message = excluded.message""",
                  (name, time.time(), 1 if ok else 0, message))


def pending_front_commands(max_age=15):
    """Órdenes del Front por ejecutar. Las demasiado viejas caducan."""
    with _conn() as c:
        c.execute("UPDATE front_command SET status = 'EXPIRED' "
                  "WHERE status = 'PENDING' AND created < ?", (time.time() - max_age,))
        rows = c.execute("SELECT * FROM front_command WHERE status = 'PENDING' "
                         "ORDER BY id").fetchall()
    return [dict(r) for r in rows]


def finish_front_command(cmd_id, status, result):
    with _conn() as c:
        c.execute("UPDATE front_command SET status = ?, result = ? WHERE id = ?",
                  (status, result, cmd_id))


def get_station(ws_id):
    with _conn() as c:
        row = c.execute(_STATION_SELECT + " WHERE r.id = ?",
                        (ws_id,)).fetchone()
    if row is None:
        return None
    d = dict(row)
    d["status"] = _derive_status(row)
    return d


def list_stations():
    with _conn() as c:
        rows = c.execute(_STATION_SELECT + " ORDER BY r.id").fetchall()
    result = []
    for row in rows:
        d = dict(row)
        d["status"] = _derive_status(row)
        result.append(d)
    return result

def save_operator_summary(operator_id, ws_id, volume, duration, reason):
    """Guarda el último resumen de servicio de un operario para que sobreviva caídas."""
    with _conn() as c:
        c.execute("""
            INSERT INTO operator_summary (operator_id, ws_id, volume, duration, reason, timestamp)
            VALUES (?, ?, ?, ?, ?, datetime('now'))
            ON CONFLICT(operator_id) DO UPDATE SET
                ws_id = excluded.ws_id,
                volume = excluded.volume,
                duration = excluded.duration,
                reason = excluded.reason,
                timestamp = excluded.timestamp
        """, (operator_id, ws_id, volume, duration, reason))


def get_operator_summary(operator_id):
    """Devuelve el último resumen de un operario o None si no hay ninguno."""
    with _conn() as c:
        row = c.execute("SELECT * FROM operator_summary WHERE operator_id = ?",
                        (operator_id,)).fetchone()
        return dict(row) if row else None
