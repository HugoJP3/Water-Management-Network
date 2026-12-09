"""
audit.py - Registro de auditoría de WM_Central (Release 2).

Cada evento se guarda de forma ESTRUCTURADA (columnas separadas, no una
línea de texto libre) en la tabla audit_log de SQLite:

    ts      fecha y hora del evento           2026-12-04T12:30:05
    source  módulo que lo registra            CENTRAL / REGISTRY
    actor   quién lo provoca                  WS-01, FO-03, PANEL...
    ip      desde dónde                       IP de la WS, del FO o del navegador
    action  qué acción (código fijo)          AUTH_FAIL, LEAK, WS_BLOCKED...
    detail  parámetros o descripción          "Token caducado"
    level   gravedad                          INFO / WARNING / ERROR

Al ser una tabla, se puede filtrar y consultar (por IP, por acción...) y
API_Central podrá servirla al Front. Además se escribe una línea en la
consola de CENTRAL para verlo en directo con `docker compose logs`.

Un fallo al auditar nunca debe tumbar a CENTRAL: se captura y se avisa.
"""
import threading
from datetime import datetime

import database as db

SOURCE = "CENTRAL"

# Códigos de acción (para no escribir cada vez un texto distinto)
AUTH_OK = "AUTH_OK"                    # WS autenticada en CENTRAL
AUTH_FAIL = "AUTH_FAIL"                # credenciales rechazadas
WS_CONNECTED = "WS_CONNECTED"
WS_DISCONNECTED = "WS_DISCONNECTED"
WS_UNREGISTERED = "WS_UNREGISTERED"    # dada de baja en Registry estando conectada
LEAK = "LEAK"                          # fuga / avería
LEAK_RESOLVED = "LEAK_RESOLVED"
WS_BLOCKED = "WS_BLOCKED"
WS_ACTIVATED = "WS_ACTIVATED"
WATERING_REQUEST = "WATERING_REQUEST"
WATERING_DENIED = "WATERING_DENIED"
WATERING_START = "WATERING_START"
WATERING_END = "WATERING_END"
WATERING_STOP = "WATERING_STOP"        # parada desde CENTRAL o FO
STOP_DENIED = "STOP_DENIED"            # parada no autorizada
KEY_ISSUED = "KEY_ISSUED"              # clave simétrica nueva entregada a una WS
KEY_REVOKED = "KEY_REVOKED"            # CENTRAL revoca la clave de una WS
CRYPTO_ERROR = "CRYPTO_ERROR"          # mensajes no comprensibles (claves distintas)
CRYPTO_OK = "CRYPTO_OK"                # las claves vuelven a coincidir
TLS_FAIL = "TLS_FAIL"                  # handshake TLS fallido en el socket
WEATHER_ALERT = "WEATHER_ALERT"        # WM_W avisa de helada/lluvia en una WS
WEATHER_CLEAR = "WEATHER_CLEAR"        # WM_W cancela la alerta
ERROR = "ERROR"

_print_lock = threading.Lock()


def audit(action, actor="", ip="", detail="", level="INFO"):
    """Registra un evento de auditoría (tabla audit_log + consola)."""
    actor, ip, detail = str(actor or ""), str(ip or ""), str(detail or "")
    try:
        db.add_audit(SOURCE, action, actor, ip, detail, level)
    except Exception as e:          # p. ej. BD bloqueada: no paramos CENTRAL
        detail += f" (NO GUARDADO EN BD: {e})"
    with _print_lock:
        print(f"[{datetime.now():%H:%M:%S}] AUDIT {level:<7} {action:<17} "
              f"{actor or '-'}@{ip or '-'} | {detail}", flush=True)
