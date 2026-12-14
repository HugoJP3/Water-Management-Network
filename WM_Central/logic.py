"""
logic.py - Lógica de negocio de WM_Central.

Aquí está TODO lo que Central "decide": validar peticiones de riego,
llevar las sesiones de riego en curso, cortar riegos por fuga/bloqueo,
resúmenes finales, órdenes manuales...

No sabe nada de Kafka ni de sockets: cuando necesita enviar un mensaje
llama a send(topic, mensaje). Quien arranca Central (wm_central.py)
decide qué hay detrás de send():
  - con broker  -> el productor real de Kafka (kafka_io.py)
  - sin broker  -> solo escribe en el log
Esto permite probar la lógica sin Kafka (ver test_logic.py).

Mensajes (texto con campos separados por '#'):
  fo-requests       FO -> Central   REQUEST#FO-12#WS-01#60
                                    STOP_REQUEST#FO-12#WS-01  (parar SU riego)
                                    LAST_SERVICE#FO-12
  fo-notifications  Central -> FO   NOTIFY#FO-12#WS-01#texto
                                    REPLY#FO-12#WS-01#ACCEPTED
                                    REPLY#FO-12#WS-01#DENIED#motivo
                                    SUMMARY#FO-12#WS-01#litros#segundos#motivo
  ws-commands       Central -> WS   START#WS-01#FO-12#60 | STOP#WS-01
                                    BLOCK#WS-01 | ACTIVATE#WS-01   (ws puede ser ALL)
  ws-telemetry      WS -> Central   TELEMETRY#WS-01#FO-12#caudal#volumen
                                    END_WATERING#WS-01#litros#segundos#motivo
  ws-status         Central -> todos STATIONS#WS-01|ubicacion|ESTADO#WS-02|...
"""
import threading
import time
from collections import deque
from datetime import datetime

import audit as A
import crypto
import database as db
import protocol as proto
from audit import audit

# ----------------------------------------------------------------- topics
T_FO_REQUESTS = "fo-requests"
T_FO_NOTIFICATIONS = "fo-notifications"
T_WS_COMMANDS = "ws-commands"
T_WS_TELEMETRY = "ws-telemetry"
T_WS_STATUS = "ws-status"
ALL_TOPICS = [T_FO_REQUESTS, T_FO_NOTIFICATIONS, T_WS_COMMANDS,
              T_WS_TELEMETRY, T_WS_STATUS]

# Si durante un riego no llega telemetría en este tiempo (segundos), Central
# da el riego por perdido y libera la estación. La estación manda una
# telemetría cada segundo, así que 5 s deja margen.
STALL_TIMEOUT = 5
CLOSING_TTL = 5


# -------------------------------------------------------------------- log
_log_lock = threading.Lock()
# Últimas líneas del log, para mostrarlas en el panel web. maxlen evita que
# crezca sin límite: al llenarse, descarta las más antiguas.
_log_buffer = deque(maxlen=300)


def log(msg: str):
    """Mensajes de Central en pantalla (lo exige el enunciado)."""
    line = f"[{datetime.now():%H:%M:%S}] {msg}"
    with _log_lock:
        print(line, flush=True)
        _log_buffer.append(line)


def get_log() -> list:
    """Copia de las últimas líneas del log (la usa el panel web)."""
    with _log_lock:
        return list(_log_buffer)


# ------------------------------------------------------------------ envío
_sender = None


def set_sender(fn):
    """Registra la función que envía de verdad: fn(topic, mensaje)."""
    global _sender
    _sender = fn


def has_sender() -> bool:
    return _sender is not None


def send(topic: str, message: str):
    if _sender is None:
        log(f"(sin Kafka) {topic} <- {message}")
    else:
        _sender(topic, message)


def send_ws(ws_id: str, order: str, *args, quiet: bool = False) -> bool:
    """Envía una orden a UNA estación por ws-commands, CIFRADA con su clave.
    send_ws("WS-01", "START", "FO-12", 60)  cifra  START#WS-01#FO-12#60
    y lo mete en un sobre  WS-01#<cifrado>  (ver crypto.py).
    Sin clave (no autenticada o revocada) no se puede enviar nada."""
    key, _revoked = db.get_key(ws_id)
    if not key:
        if not quiet:
            log(f"{ws_id} -> orden {order} NO enviada: la WS no tiene clave de cifrado")
        return False
    send(T_WS_COMMANDS, crypto.wrap(ws_id, key, proto.pack(order, ws_id, *args)))
    return True


# ----------------------------------------------- incidencias de cifrado
# WS cuyos mensajes no se pueden descifrar ahora mismo: {ws_id: (desde, motivo)}
_crypto_bad = {}


def _crypto_incident(ws_id: str, motivo: str):
    with _lock:
        nueva = ws_id not in _crypto_bad
        _crypto_bad[ws_id] = (time.time(), motivo)
    if nueva:       # solo se avisa al cambiar de estado, no en cada mensaje
        log(f"ERROR: Imposible conectar con {ws_id}. Mensajes no comprensibles ({motivo})")
        audit(A.CRYPTO_ERROR, ws_id, "", motivo, "ERROR")
        _db_quiet(db.set_crypto_issue, ws_id, motivo)   # para API_Central / Front


def _crypto_ok(ws_id: str):
    with _lock:
        estaba = _crypto_bad.pop(ws_id, None)
    if estaba:
        log(f"{ws_id} -> comunicación cifrada RESTABLECIDA")
        audit(A.CRYPTO_OK, ws_id, "", "Las claves vuelven a coincidir")
        _db_quiet(db.clear_crypto_issue, ws_id)
        sync_station(ws_id)


def _db_quiet(fn, *args):
    """Escritura secundaria en la BD (solo informativa): si falla, se avisa
    pero no se interrumpe lo que se estaba haciendo."""
    try:
        fn(*args)
    except Exception as e:
        log(f"AVISO: no se pudo actualizar la BD ({fn.__name__}): {e}")


def crypto_issues() -> dict:
    """{ws_id: motivo} de las WS con problemas de cifrado (para el panel/API)."""
    with _lock:
        return {ws: m for ws, (_t, m) in _crypto_bad.items()}


def _crypto_problem(ws_id: str):
    """Motivo para no regar si la WS tiene una incidencia de cifrado (None si no).
    Sin entendernos con la WS, su START no le llegaría: se deniega antes."""
    with _lock:
        bad = ws_id in _crypto_bad
    return f"Imposible conectar con {ws_id}. Mensajes no comprensibles" if bad else None


# ---------------------------------------------------------------- operarios
# Operarios INTERNOS del sistema. Viven en el código, no en operators.txt.
#   CENTRAL -> riego iniciado desde el panel de CENTRAL
# (Un riego pedido desde el menú de la propia estación llega como MANUAL.)
# operators.txt queda solo para los operarios reales que da de alta el admin.
INTERNAL_OPERATORS = {
    "CENTRAL": "Admin: Riego iniciado desde central",
}


def is_valid_operator(operator_id: str) -> bool:
    """Un operario es válido si es interno del sistema o está dado de alta en la BD."""
    return operator_id in INTERNAL_OPERATORS or db.operator_exists(operator_id)


def operators_overview() -> list:
    """Lista para el panel: internos + dados de alta, con la estación en la que
    está regando cada uno ahora mismo (si lo está)."""
    regando = {}
    for s in db.list_stations():
        if s["status"] == db.WATERING and s["operator_id"]:
            regando.setdefault(s["operator_id"], []).append(s["id"])
    filas = [{"id": i, "name": n, "system": True}
             for i, n in INTERNAL_OPERATORS.items()]
    for o in db.list_operators():
        if o["id"] not in INTERNAL_OPERATORS:
            filas.append({"id": o["id"], "name": o["name"] or "", "system": False})
    for f in filas:
        f["watering_at"] = regando.get(f["id"], [])
    return filas


def notify(operator_id: str, ws_id: str, text: str):
    """Paso informativo para el operario (y también en pantalla de Central)."""
    log(f"[{operator_id} / {ws_id}] {text}")
    send(T_FO_NOTIFICATIONS, proto.pack("NOTIFY", operator_id, ws_id, text))


def _deny(operator_id: str, ws_id: str, motivo: str, ip: str = ""):
    log(f"Riego DENEGADO a {operator_id} en {ws_id}: {motivo}")
    audit(A.WATERING_DENIED, operator_id, ip, f"{ws_id}: {motivo}", "WARNING")
    send(T_FO_NOTIFICATIONS,
         proto.pack("REPLY", operator_id, ws_id, "DENIED", motivo))


# --------------------------------------------------------------- sesiones
# Un riego en curso = una "sesión". Vive en memoria (si Central se reinicia,
# init_db() deja las estaciones DESCONECTADAS y no hay riegos que recuperar).
#   _sessions["WS-01"] = {"operator": "FO-12", "start": t0, "last_tele": t}
_sessions = {}
_closing = {}
_lock = threading.Lock()   # sockets, Kafka y housekeeping tocan _sessions a la vez


def _open_session(ws_id: str, operator_id: str):
    now = time.time()
    with _lock:
        _closing.pop(ws_id, None)
        _sessions[ws_id] = {"operator": operator_id, "start": now,
                            "last_tele": now}


def restore_session(ws_id: str):
    with _lock:
        s = _sessions.get(ws_id)
        op = s["operator"] if s else None
    if op is not None:
        db.set_watering(ws_id, op)
        log(f"{ws_id} -> reconectada con un riego en curso de {op}: el riego continúa")


def abort_session(ws_id: str, motivo: str, send_stop: bool = True) -> bool:
    """Corta el riego en curso de una estación (fuga, bloqueo, desconexión,
    silencio de telemetría...). Avisa al operario con NOTIFY + SUMMARY.

    Devuelve False si no había ningún riego en curso en esa estación.
    """
    with _lock:
        s = _sessions.pop(ws_id, None)
        if s is not None:
            _closing[ws_id] = time.time()
    if s is None:
        return False

    st = db.get_station(ws_id)
    litros = st["volume"] if st else 0
    segundos = int(time.time() - s["start"])
    db.end_watering(ws_id)          # la BD deja de ver la estación como REGANDO

    if send_stop:
        send_ws(ws_id, "STOP")
    op = s["operator"]
    db.save_operator_summary(op, ws_id, float(litros), int(segundos), str(motivo))
    notify(op, ws_id, f"Riego interrumpido: {motivo}")
    send(T_FO_NOTIFICATIONS,
         proto.pack("SUMMARY", op, ws_id, litros, segundos, motivo))
    log(f"{ws_id} -> riego de {op} interrumpido ({motivo}): "
        f"{litros} L en {segundos} s")
    audit(A.WATERING_END, ws_id, "",
          f"Riego de {op} interrumpido: {motivo} ({litros} L en {segundos} s)", "WARNING")
    return True


def check_stalled(now=None):
    """Libera las estaciones que llevan demasiado sin enviar telemetría
    estando en riego. Se llama cada segundo desde wm_central.py."""
    now = now if now is not None else time.time()
    with _lock:
        colgadas = [ws for ws, s in _sessions.items()
                    if now - s["last_tele"] > STALL_TIMEOUT]
    for ws_id in colgadas:
        abort_session(ws_id, "sin telemetría de la estación")


# ---------------------------------------------------- mensajes de Kafka
def handle_stop_request(op: str, ws_id: str, ip: str = ""):
    """fo-requests: STOP_REQUEST#operario#estacion.

    Un operario pide parar un riego. Solo se autoriza si ESE operario es
    quien tiene el riego en curso en esa estación (cliente autorizado):
    un FO no puede parar el riego de otro, ni uno de CENTRAL o manual.
    Las respuestas van como NOTIFY (no REPLY) para que el FO no las confunda
    con la respuesta a una petición de riego."""
    log(f"Petición de PARADA: {op} -> {ws_id}")
    if not is_valid_operator(op):
        notify(op, ws_id, "Parada denegada: operario no registrado")
        audit(A.STOP_DENIED, op, ip, f"{ws_id}: operario no registrado", "WARNING")
        return
    with _lock:
        s = _sessions.get(ws_id)
        propietario = s["operator"] if s else None
    if propietario is None:
        notify(op, ws_id, "Parada denegada: la estación no tiene ningún riego en curso")
        audit(A.STOP_DENIED, op, ip, f"{ws_id}: sin riego en curso")
        return
    if propietario != op:
        notify(op, ws_id, "Parada denegada: ese riego no es tuyo")
        log(f"{ws_id} -> {op} intentó parar un riego de {propietario}: DENEGADO")
        audit(A.STOP_DENIED, op, ip, f"{ws_id}: el riego es de {propietario}", "WARNING")
        return
    notify(op, ws_id, "Parada autorizada. Enviando STOP a la estación")
    audit(A.WATERING_STOP, op, ip, f"{ws_id}: parada pedida por el operario")
    # abort_session manda STOP a la WS y el SUMMARY final al operario
    abort_session(ws_id, f"detenido por el operario {op}")


def handle_request(fields):
    """fo-requests: REQUEST#operario#estacion#segundos, LAST_SERVICE#operario
    o STOP_REQUEST#operario#estacion.

    Release 2: el FO añade su IP como ÚLTIMO campo opcional (#ip), porque
    Kafka no nos dice quién envía un mensaje y la auditoría pide la IP del FO.
    Sin ese campo se sigue aceptando el formato de la Release 1."""
    if fields and fields[0] == "STOP_REQUEST":
        if len(fields) in (3, 4) and fields[1] and fields[2]:
            handle_stop_request(fields[1], fields[2], fields[3] if len(fields) == 4 else "")
        else:
            log(f"Petición de parada mal formada ignorada: {fields}")
        return

    if fields and fields[0] == "LAST_SERVICE" and len(fields) >= 2:
        op = fields[1]
        res = db.get_operator_summary(op)
        if res:
            log(f"Enviando último resumen de servicio a {op}: {res['volume']} L en {res['duration']} s")
            send(T_FO_NOTIFICATIONS,
                 proto.pack("SUMMARY", op, res["ws_id"], res["volume"], res["duration"], res["reason"]))
        else:
            send(T_FO_NOTIFICATIONS,
                 proto.pack("NOTIFY", op, "NONE", "No hay servicios previos registrados"))
        return

    if len(fields) not in (4, 5) or fields[0] != "REQUEST":
        log(f"Petición mal formada ignorada: {fields}")
        return
    _, op, ws_id, secs_txt = fields[:4]
    ip = fields[4] if len(fields) == 5 else ""

    log(f"Petición de riego: {op} -> {ws_id} ({secs_txt} s)")
    audit(A.WATERING_REQUEST, op, ip, f"{ws_id} durante {secs_txt} s")
    notify(op, ws_id, "Petición recibida por CENTRAL")

    try:
        secs = int(secs_txt)
        if secs <= 0:
            raise ValueError
    except ValueError:
        _deny(op, ws_id, "Tiempo límite inválido", ip)
        return

    if not is_valid_operator(op):
        _deny(op, ws_id, "Operario no registrado", ip)
        return

    notify(op, ws_id, "Comprobando el estado de la estación...")
    problema = _crypto_problem(ws_id)
    if problema:
        _deny(op, ws_id, problema, ip)
        return
    # start_watering comprueba y reserva la estación en una sola operación
    # atómica (ver database.py): dos operarios a la vez no pueden coincidir.
    if not db.start_watering(ws_id, op):
        _, motivo = db.can_water(ws_id)
        _deny(op, ws_id, motivo or "No se pudo iniciar el riego", ip)
        return

    _open_session(ws_id, op)
    notify(op, ws_id, "Estación disponible. Autorizando el riego")
    send(T_FO_NOTIFICATIONS, proto.pack("REPLY", op, ws_id, "ACCEPTED"))
    send_ws(ws_id, "START", op, secs)
    log(f"{ws_id} -> START enviado ({op}, {secs} s)")
    audit(A.WATERING_START, op, ip, f"{ws_id}: riego autorizado ({secs} s)")


def handle_ws_message(envelope: str):
    """ws-telemetry: sobre cifrado  WS-01#<cifrado>  enviado por un Engine.
    Lo descifra con la clave de ESA estación y se lo pasa a handle_telemetry.
    Si no se puede descifrar -> incidencia "mensajes no comprensibles"."""
    try:
        ws_id, token = crypto.unwrap(envelope)
    except crypto.CryptoError as e:
        log(f"Mensaje de ws-telemetry descartado: {e}")
        return
    key, revoked = db.get_key(ws_id)
    if not key:
        _crypto_incident(ws_id, "claves revocadas" if revoked
                         else "la WS no tiene clave: no se ha autenticado")
        return
    try:
        fields = proto.unpack(crypto.decrypt(key, token))
    except crypto.CryptoError:
        _crypto_incident(ws_id, "clave de cifrado distinta en la WS y en CENTRAL")
        return
    # Dentro del mensaje cifrado debe venir el mismo id que en el sobre:
    # así una WS no puede hacerse pasar por otra cambiando el sobre.
    if len(fields) < 2 or fields[1] != ws_id:
        log(f"{ws_id} -> mensaje cifrado con un id que no coincide: {fields[:2]}")
        return
    if fields[0] == "CRYPTO_ERROR":
        # La WS nos entiende, pero NO entiende lo que le manda CENTRAL
        _crypto_incident(ws_id, "la WS no puede descifrar los mensajes de CENTRAL")
        return
    _crypto_ok(ws_id)
    if fields[0] == "ALIVE":        # latido del Engine: solo sirve para lo anterior
        return
    handle_telemetry(fields)


def handle_telemetry(fields):
    """ws-telemetry: TELEMETRY#... (cada segundo) y END_WATERING#..."""
    kind = fields[0] if fields else ""

    if kind == "TELEMETRY" and len(fields) in (5, 6):
        _, ws_id, _op, flow, volume = fields[:5]
        try:
            flow, volume = float(flow), float(volume)
            elapsed = float(fields[5]) if len(fields) == 6 else 0.0
        except ValueError:
            log(f"Telemetría con números inválidos: {fields}")
            return
        now = time.time()
        nueva = False
        with _lock:
            s = _sessions.get(ws_id)
            if s is None:
                cerrada = _closing.get(ws_id)
                if cerrada is not None and now - cerrada < CLOSING_TTL:
                    return
                op_name = _op or "MANUAL"
                _sessions[ws_id] = {"operator": op_name, "start": now - elapsed,
                                    "last_tele": now}
                nueva = True
            else:
                s["last_tele"] = now
        if nueva:
            db.set_watering(ws_id, op_name)
            log(f"{ws_id} -> riego en curso detectado por telemetría (operario: {op_name})")
            audit(A.WATERING_START, ws_id, "", f"Riego detectado por telemetría ({op_name})")
        db.update_telemetry(ws_id, flow, volume)
        # El FO ya no puede leer ws-telemetry (va cifrado con la clave de la
        # WS): CENTRAL le reenvía SOLO la telemetría de su riego.
        with _lock:
            s = _sessions.get(ws_id)
            op_actual = s["operator"] if s else None
        if op_actual and op_actual not in ("MANUAL", "CENTRAL"):
            send(T_FO_NOTIFICATIONS, proto.pack("TELEMETRY", op_actual, ws_id,
                                                f"{flow:.1f}", f"{volume:.1f}"))

    elif kind == "REJECTED" and len(fields) >= 4:
        _, ws_id, op, motivo = fields[0], fields[1], fields[2], "#".join(fields[3:])
        with _lock:
            s = _sessions.get(ws_id)
            if s is not None and s["operator"] == op:
                _sessions.pop(ws_id)
            else:
                s = None
        if s is None:
            log(f"{ws_id} -> rechazo de START de {op} ignorado (no hay sesión suya)")
            return
        db.end_watering(ws_id)
        log(f"{ws_id} -> la estación RECHAZÓ el riego de {op}: {motivo}")
        if op not in INTERNAL_OPERATORS:
            _deny(op, ws_id, f"La estación ha rechazado el riego: {motivo}")

    elif kind == "END_WATERING" and len(fields) in (5, 6):
        _, ws_id, litros, segundos, motivo = fields[:5]
        op_msg = fields[5] if len(fields) == 6 and fields[5] else None
        with _lock:
            s = _sessions.pop(ws_id, None)
            cerrada = _closing.pop(ws_id, None)
        if s is None and cerrada is not None and motivo != "CAIDA_ENGINE":
            db.end_watering(ws_id)
            log(f"{ws_id} -> la estación confirma el fin del riego ({motivo}): {litros} L en {segundos} s")
            return
        db.end_watering(ws_id)
        op = s["operator"] if s else (op_msg or "MANUAL")
        try:
            db.save_operator_summary(op, ws_id, float(litros), int(segundos), str(motivo))
        except Exception as e:
            log(f"Error guardando resumen de {op}: {e}")
        log(f"{ws_id} -> riego terminado ({motivo}): {litros} L en {segundos} s")
        audit(A.WATERING_END, ws_id, "", f"Riego de {op} terminado ({motivo}): {litros} L en {segundos} s")
        if op not in ("MANUAL", "CENTRAL"):
            send(T_FO_NOTIFICATIONS,
                 proto.pack("SUMMARY", op, ws_id, litros, segundos, motivo))

    else:
        log(f"Mensaje de telemetría no reconocido: {fields}")


# --------------------------------------------- órdenes manuales de CENTRAL
def _targets(ws_id: str):
    """'ALL' = todas las estaciones conocidas."""
    if ws_id == "ALL":
        return [s["id"] for s in db.list_stations()]
    return [ws_id]


def manual_start(ws_id: str, seconds: int = 60, actor: str = "PANEL", ip: str = ""):
    """Inicia un riego desde CENTRAL (como si fuera un operario).
    Devuelve [(estacion, ok, motivo)] para que el panel lo muestre."""
    resultados = []
    for w in _targets(ws_id):
        problema = _crypto_problem(w)
        if problema:
            log(f"{w} -> no se puede iniciar riego manual: {problema}")
            resultados.append((w, False, problema))
            continue
        if db.start_watering(w, "CENTRAL"):
            _open_session(w, "CENTRAL")
            send_ws(w, "START", "CENTRAL", seconds)
            log(f"{w} -> riego manual iniciado desde CENTRAL ({seconds} s)")
            audit(A.WATERING_START, actor, ip, f"{w}: riego iniciado desde CENTRAL ({seconds} s)")
            resultados.append((w, True, ""))
        else:
            _, motivo = db.can_water(w)
            log(f"{w} -> no se puede iniciar riego manual: {motivo}")
            resultados.append((w, False, motivo))
    return resultados


def stop_watering(ws_id: str, actor: str = "PANEL", ip: str = ""):
    """Detiene desde CENTRAL el riego en curso de una estación (o de todas
    con 'ALL'), sea de un operario, de CENTRAL o manual. La estación NO
    queda bloqueada: vuelve a DISPONIBLE.
    Devuelve [(estacion, ok, motivo)] para que el panel lo muestre."""
    resultados = []
    for w in _targets(ws_id):
        if abort_session(w, "detenido por CENTRAL"):
            log(f"{w} -> riego DETENIDO desde CENTRAL")
            audit(A.WATERING_STOP, actor, ip, f"{w}: riego detenido desde CENTRAL")
            resultados.append((w, True, ""))
        elif ws_id != "ALL":
            # Con ALL no listamos las que no regaban: sería ruido en el panel
            resultados.append((w, False, "No hay ningún riego en curso"))
    if ws_id == "ALL" and not resultados:
        resultados.append(("ALL", False, "No hay ningún riego en curso"))
    return resultados


def revoke_keys(ws_id: str, actor: str = "PANEL", ip: str = ""):
    """Revoca (borra) la clave simétrica de UNA estación ante una supuesta
    vulnerabilidad. La WS queda FUERA DE SERVICIO: CENTRAL cierra la conexión
    con su Monitor en el siguiente latido (ver wm_central.py), y el Monitor
    tiene que volver a autenticarse desde su menú para recibir una clave nueva."""
    # Primero se corta el riego (el STOP aún va cifrado con la clave vieja,
    # que el Engine todavía tiene) y después se borra la clave.
    abort_session(ws_id, "claves revocadas por CENTRAL")
    db.revoke_key(ws_id)
    with _lock:
        _crypto_bad.pop(ws_id, None)
    _db_quiet(db.clear_crypto_issue, ws_id)
    log(f"{ws_id} -> claves REVOCADAS: fuera de servicio hasta que se reautentique")
    audit(A.KEY_REVOKED, actor, ip, f"{ws_id}: claves revocadas, WS fuera de servicio", "WARNING")


def block_station(ws_id: str, actor: str = "PANEL", ip: str = ""):
    """Pone la(s) estación(es) FUERA DE SERVICIO por orden de CENTRAL."""
    for w in _targets(ws_id):
        db.set_blocked(w, True)
        # La estación corta sola al recibir BLOCK, por eso send_stop=False
        abort_session(w, "estación bloqueada por CENTRAL", send_stop=False)
        send_ws(w, "BLOCK", quiet=(ws_id == "ALL"))
        log(f"{w} -> FUERA DE SERVICIO (orden de CENTRAL)")
        audit(A.WS_BLOCKED, actor, ip, f"{w} puesta FUERA DE SERVICIO")


def activate_station(ws_id: str, actor: str = "PANEL", ip: str = ""):
    """Devuelve la(s) estación(es) a DISPONIBLE."""
    for w in _targets(ws_id):
        db.set_blocked(w, False)
        send_ws(w, "ACTIVATE", quiet=(ws_id == "ALL"))
        log(f"{w} -> ACTIVADA (orden de CENTRAL)")
        audit(A.WS_ACTIVATED, actor, ip, f"{w} ACTIVADA")


def sync_station(ws_id: str):
    """Al (re)conectar una estación: si CENTRAL la tenía bloqueada, se lo
    recordamos, porque la estación no guarda ese estado al reiniciarse."""
    st = db.get_station(ws_id)
    if st and st["blocked"]:
        send_ws(ws_id, "BLOCK")
        log(f"{ws_id} -> reconectada: se reenvía BLOCK (sigue fuera de servicio)")
    if st and st["weather_alert"]:
        send_ws(ws_id, "WEATHER_STOP")
        log(f"{ws_id} -> reconectada: sigue con alerta climática (se reenvía la parada)")


# ------------------------------------------------- alertas de WM_W (clima)
# WM_W -> API_Central -> tabla weather_alert -> CENTRAL (cada segundo).
# _weather_on: estaciones a las que CENTRAL ya ha aplicado la alerta.
_weather_on = set()


def apply_weather():
    """Compara las alertas de la BD con las ya aplicadas y actúa en los cambios.

    Alerta nueva: se manda WEATHER_STOP a la WS. Si está regando, el riego
    NO se corta: termina con normalidad y después la WS queda FUERA DE
    SERVICIO (lo deriva database._derive_status). Alerta cancelada:
    WEATHER_OK y la WS se restaura."""
    alertas = db.active_weather_alerts()
    for ws_id, a in alertas.items():
        if ws_id in _weather_on:
            continue
        _weather_on.add(ws_id)
        lugar, motivo = a["city"] or "?", a["reason"] or "clima adverso"
        st = db.get_station(ws_id)
        regando = bool(st and st["watering"])
        log(f"ALERTA CLIMÁTICA en {ws_id} ({lugar}): {motivo}. "
            + ("El riego en curso terminará con normalidad y después la WS quedará "
               "FUERA DE SERVICIO" if regando else "WS FUERA DE SERVICIO"))
        audit(A.WEATHER_ALERT, "WM_W", "", f"{ws_id} ({lugar}): {motivo}", "WARNING")
        send_ws(ws_id, "WEATHER_STOP", quiet=True)
    for ws_id in list(_weather_on):
        if ws_id not in alertas:
            _weather_on.discard(ws_id)
            log(f"Alerta climática CANCELADA en {ws_id}: la estación se restaura")
            audit(A.WEATHER_CLEAR, "WM_W", "", f"{ws_id}: clima favorable")
            send_ws(ws_id, "WEATHER_OK", quiet=True)


# ------------------------------------------- órdenes del Front (API_Central)
def process_front_commands():
    """Ejecuta las órdenes que el Front ha dejado en la BD vía API_Central."""
    for cmd in db.pending_front_commands():
        actor = cmd["actor"] or "FRONT"
        if cmd["action"] == "stop":
            res = stop_watering(cmd["ws_id"], actor, cmd["ip"] or "")
            ok = bool(res) and all(r[1] for r in res)
            texto = "; ".join(f"{w}: {'riego detenido' if k else m}" for w, k, m in res)
            db.finish_front_command(cmd["id"], "DONE" if ok else "FAILED", texto)
        else:
            db.finish_front_command(cmd["id"], "FAILED", f"Acción desconocida: {cmd['action']}")


def broadcast_stations():
    """Publica el estado de todas las estaciones para que los operarios
    puedan verlas (punto 10 del enunciado)."""
    if not has_sender():
        return
    partes = [f"{s['id']}|{s['location']}|{s['status']}"
              for s in db.list_stations()]
    send(T_WS_STATUS, proto.pack("STATIONS", *partes))