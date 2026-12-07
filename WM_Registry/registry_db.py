"""
registry_db.py - Acceso de WM_Registry a la base de datos SQLite.

WM_Registry y WM_Central son procesos (contenedores) distintos que comparten
el MISMO fichero SQLite (volumen Docker central-data montado en /data):
  - WM_Registry ESCRIBE en la tabla registry (altas, bajas, tokens).
  - WM_Central LEE la tabla registry para autenticar a las estaciones.
  - Los dos escriben eventos en audit_log.

El DDL de estas dos tablas es idéntico al de WM_Central/database.py
(CREATE TABLE IF NOT EXISTS): da igual cuál de los dos arranque primero.
"""
import hashlib
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime

DB_PATH = os.environ.get("WM_DB_PATH", "wm_central.db")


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


def init_db():
    with _conn() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("""
            CREATE TABLE IF NOT EXISTS registry (
                id            TEXT PRIMARY KEY,
                location      TEXT NOT NULL,
                token_hash    TEXT,
                token_expires REAL,
                registered_at TEXT NOT NULL
            )""")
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


def hash_token(token: str) -> str:
    """SHA-256 del token. En la BD solo se guarda el hash, nunca el token."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _public(row) -> dict:
    """Ficha que se puede enseñar por la API (sin el hash del token)."""
    expires = row["token_expires"]
    return {
        "id": row["id"],
        "location": row["location"],
        "registered_at": row["registered_at"],
        "token_expires_at": (datetime.fromtimestamp(expires).isoformat(timespec="seconds")
                             if expires else None),
        "token_valid": bool(expires and expires > time.time()),
    }


def list_stations():
    with _conn() as c:
        rows = c.execute("SELECT * FROM registry ORDER BY id").fetchall()
    return [_public(r) for r in rows]


def get_station(ws_id):
    with _conn() as c:
        row = c.execute("SELECT * FROM registry WHERE id = ?", (ws_id,)).fetchone()
    return _public(row) if row else None


def create_station(ws_id, location, token_hash, expires) -> bool:
    """Alta. Devuelve False si la estación ya existía."""
    try:
        with _conn() as c:
            c.execute("""INSERT INTO registry (id, location, token_hash, token_expires, registered_at)
                         VALUES (?, ?, ?, ?, ?)""",
                      (ws_id, location, token_hash, expires,
                       datetime.now().isoformat(timespec="seconds")))
        return True
    except sqlite3.IntegrityError:      # PRIMARY KEY repetida
        return False


def renew_station(ws_id, location, token_hash, expires) -> bool:
    """Nuevo token (y, si se indica, nueva ubicación). False si no existe."""
    with _conn() as c:
        cur = c.execute("""UPDATE registry
                           SET token_hash = ?, token_expires = ?,
                               location = COALESCE(?, location)
                           WHERE id = ?""", (token_hash, expires, location, ws_id))
        return cur.rowcount == 1


def delete_station(ws_id) -> bool:
    """Baja. False si no existía."""
    with _conn() as c:
        cur = c.execute("DELETE FROM registry WHERE id = ?", (ws_id,))
        return cur.rowcount == 1


def add_audit(action, actor="", ip="", detail="", level="INFO"):
    with _conn() as c:
        c.execute("""INSERT INTO audit_log (ts, source, actor, ip, action, detail, level)
                     VALUES (?, 'REGISTRY', ?, ?, ?, ?, ?)""",
                  (datetime.now().isoformat(timespec="seconds"),
                   actor, ip, action, detail, level))
