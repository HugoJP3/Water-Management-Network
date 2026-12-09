"""
WM_Central - Sistema central de WaterManagement.

Piezas:
  - Servidor de sockets: atiende a los Monitores (AUTH con el token del
    Registry y latidos STATUS).
  - Hilo consumidor de Kafka (kafka_io.py): peticiones de riego y telemetría.
  - Hilo de mantenimiento: libera riegos sin telemetría y publica la lista
    de estaciones para los operarios.
  - Panel web (panel_web.py): monitorización y órdenes de CENTRAL.
  - La lógica de negocio está en logic.py; la BD en database.py.

Uso:
    python wm_central.py <puerto_sockets> [IP:PUERTO_broker_kafka] [--web-port N]
Ejemplos:
    python wm_central.py 5000 localhost:9092
    python wm_central.py 5000              (solo sockets, sin Kafka)

Variables de entorno útiles (para Docker/Railway):
    WM_DB_PATH      ruta del fichero SQLite
    PORT            puerto HTTP del panel web (Railway lo define solo)
    PANEL_PASSWORD  contraseña del panel (y PANEL_USER, por defecto "admin")
"""
import argparse
import os
import signal
import socket
import ssl
import threading
import traceback

import audit as A
import crypto
import database as db
import logic
from audit import audit
import panel_web
import protocol as proto

log = logic.log

# Si no llega un STATUS en este tiempo, damos la estación por desconectada.
HEARTBEAT_TIMEOUT = 3

# Conexión vigente de cada estación: {"WS-01": <socket>}
_active = {}
_active_lock = threading.Lock()

# Contexto TLS de servidor (se crea en main con certs/cert.pem y certs/key.pem)
_tls = None


# ------------------------------------------------------------ lógica de STATUS
def process_status(ws_id: str, state: str, ip: str = ""):
    """Procesa un latido STATUS#ws_id#OK|FUGA de una estación."""
    db.touch_station(ws_id)
    station = db.get_station(ws_id)

    if state == "FUGA":
        # Solo actuamos la primera vez; el Monitor repite el mensaje cada segundo
        if not station["leak"]:
            db.set_leak(ws_id, True)
            log(f"{ws_id} -> FUGA detectada")
            audit(A.LEAK, ws_id, ip, "Fuga/avería informada por el Monitor", "WARNING")
            # Si había un riego en curso: STOP a la estación + aviso al operario
            logic.abort_session(ws_id, "fuga detectada en la estación")

    elif state == "OK":
        if station["leak"]:
            db.set_leak(ws_id, False)
            log(f"{ws_id} -> avería resuelta, vuelve a estar DISPONIBLE")
            audit(A.LEAK_RESOLVED, ws_id, ip, "Avería resuelta, WS disponible")

    else:
        log(f"{ws_id} -> estado desconocido en STATUS: {state!r}")


# ------------------------------------------------------- hilo de cada Monitor
def handle_monitor(raw: socket.socket, addr):
    """Atiende a un Monitor durante toda su conexión (un hilo por Monitor).

    Release 2:
      - El socket va dentro de TLS (sockets seguros): el token y la clave
        simétrica que se entrega nunca viajan en claro.
      - AUTH#id#token[#RENEW]  ->  ACK_AUTH#OK#<clave>  |  ACK_AUTH#KO#motivo
      - Los latidos STATUS van además CIFRADOS con la clave de la WS (Fernet).
    """
    ws_id = None
    conn = raw
    try:
        raw.settimeout(HEARTBEAT_TIMEOUT)
        # 0) Handshake TLS (dentro del hilo: un cliente lento no bloquea accept)
        try:
            conn = _tls.wrap_socket(raw, server_side=True)
        except (ssl.SSLError, OSError) as e:
            log(f"{addr[0]} -> handshake TLS fallido ({e})")
            audit(A.TLS_FAIL, "?", addr[0], f"Handshake TLS fallido: {e}", "WARNING")
            return

        # 1) Handshake ENQ/ACK del protocolo de tramas
        if not proto.server_handshake(conn):
            log(f"{addr} -> handshake inválido, se cierra")
            return

        # 2) El primer mensaje debe ser AUTH#id#token (token que el Monitor
        #    obtuvo al darse de alta en WM_Registry). RENEW = reautenticación
        #    pedida desde el menú del Monitor (necesaria tras una revocación).
        fields = proto.unpack(proto.recv_message(conn))
        if (len(fields) not in (3, 4) or fields[0] != "AUTH"
                or not fields[1] or not fields[2]):
            proto.send_message(conn, proto.pack(
                "ACK_AUTH", "KO", "Mensaje de autenticación inválido"))
            log(f"{addr} -> autenticación mal formada: {fields[:2]}")
            audit(A.AUTH_FAIL, "?", addr[0], "Mensaje de autenticación mal formado", "WARNING")
            return
        auth_id, token = fields[1], fields[2]
        renew = len(fields) == 4 and fields[3] == "RENEW"

        # 2b) Validar las credenciales contra la tabla del Registry
        ok, info = db.check_token(auth_id, token)
        if not ok:
            proto.send_message(conn, proto.pack("ACK_AUTH", "KO", info))
            log(f"{auth_id} -> autenticación RECHAZADA desde {addr[0]}: {info}")
            audit(A.AUTH_FAIL, auth_id, addr[0], info, "WARNING")
            return
        ws_id, location = auth_id, info

        # 2c) Clave simétrica ÚNICA de esta WS
        key, revoked = db.get_key(ws_id)
        if revoked and not renew:
            # Una reconexión automática NO basta: hay que reautenticarse a mano
            motivo = ("REVOCADA: CENTRAL ha revocado las claves de esta WS. "
                      "Autentícate de nuevo desde el menú del Monitor")
            proto.send_message(conn, proto.pack("ACK_AUTH", "KO", motivo))
            log(f"{ws_id} -> autenticación rechazada: claves revocadas")
            audit(A.AUTH_FAIL, ws_id, addr[0], "Claves revocadas: falta reautenticación manual",
                  "WARNING")
            ws_id = None            # no llegó a conectarse: no tocar su estado
            return
        if key is None or revoked:
            key = crypto.generate_key()
            db.set_key(ws_id, key)
            audit(A.KEY_ISSUED, ws_id, addr[0], "Nueva clave simétrica entregada")
        # Si ya tenía una clave válida se reutiliza: así un reinicio de CENTRAL
        # o del Monitor no obliga a cambiar la clave del Engine en mitad de un riego.

        # 3) Si ya había una conexión de esa estación, la nueva la sustituye
        with _active_lock:
            old = _active.get(ws_id)
            _active[ws_id] = conn
        if old is not None:
            try:
                old.close()
            except OSError:
                pass

        # 4) Alta/reconexión en la BD y confirmación al Monitor (con la clave)
        db.register_station(ws_id, location)
        proto.send_message(conn, proto.pack("ACK_AUTH", "OK", key))
        log(f"{ws_id} -> autenticada/conectada ({location}) desde {addr[0]}")
        audit(A.AUTH_OK, ws_id, addr[0], f"Autenticación correcta ({location})")
        logic.restore_session(ws_id)
        logic.sync_station(ws_id)        # si estaba bloqueada, se lo recordamos

        # 5) Bucle de latidos (cifrados)
        while True:
            cifrado = proto.recv_message(conn)
            # ¿Se ha dado de baja en el Registry estando conectada? -> fuera
            if db.get_registry(ws_id) is None:
                log(f"{ws_id} -> dada de BAJA en WM_Registry: se cierra su conexión")
                audit(A.WS_UNREGISTERED, ws_id, addr[0],
                      "Baja en WM_Registry con la WS conectada", "WARNING")
                db.delete_key(ws_id)
                break
            # ¿CENTRAL ha revocado sus claves? -> fuera de servicio
            key, revoked = db.get_key(ws_id)
            if revoked or not key:
                log(f"{ws_id} -> claves revocadas: se cierra su conexión (FUERA DE SERVICIO)")
                break
            try:
                fields = proto.unpack(crypto.decrypt(key, cifrado))
            except crypto.CryptoError:
                log(f"ERROR: Imposible entender a {ws_id}. Mensajes no comprensibles "
                    "(latido con otra clave): se cierra la conexión")
                audit(A.CRYPTO_ERROR, ws_id, addr[0], "Latido del Monitor no descifrable", "ERROR")
                break
            if len(fields) == 3 and fields[0] == "STATUS" and fields[1] == ws_id:
                process_status(ws_id, fields[2], addr[0])
            else:
                log(f"{ws_id} -> mensaje no esperado: {fields}")

    except (OSError, ValueError) as e:
        if ws_id is None:
            log(f"{addr} -> conexión terminada antes de autenticarse ({e})")
    finally:
        # Solo marcamos DESCONECTADA si esta conexión sigue siendo la vigente
        if ws_id is not None:
            with _active_lock:
                es_vigente = _active.get(ws_id) is conn
                if es_vigente:
                    del _active[ws_id]
            if es_vigente:
                db.set_disconnected(ws_id)
                log(f"{ws_id} -> DESCONECTADA")
                audit(A.WS_DISCONNECTED, ws_id, addr[0],
                      "Sin latidos del Monitor / conexión cerrada", "WARNING")
                logic.abort_session(ws_id, "estación desconectada")
        try:
            conn.close()
        except OSError:
            pass


# --------------------------------------------------------------- mantenimiento
def housekeeping(stop_event: threading.Event):
    """Cada segundo: libera riegos sin telemetría, deja el latido de CENTRAL
    en la BD (API_Central lo usa para saber si estamos vivos), aplica las
    alertas climáticas de WM_W y ejecuta las órdenes del Front.
    Cada 2 s: publica la lista de estaciones en Kafka para los operarios."""
    n = 0
    while not stop_event.wait(1.0):
        n += 1
        # Cada tarea por separado: si una falla (p. ej. BD ocupada) las demás siguen
        for tarea in (logic.check_stalled,
                      lambda: db.heartbeat("CENTRAL"),      # API_Central sabe que vivimos
                      logic.apply_weather,                  # alertas de WM_W
                      logic.process_front_commands,         # órdenes del Front
                      lambda: n % 2 == 0 and logic.broadcast_stations()):
            try:
                tarea()
            except Exception:
                log("ERROR en el hilo de mantenimiento:\n" + traceback.format_exc())


# ------------------------------------------------------------------- arranque
# Release 2: ya no hay lista de estaciones autorizadas en un fichero.
# Una estación está autorizada si se ha dado de alta en WM_Registry
# (tabla registry) y presenta un token válido (ver db.check_token).

def load_operators(path: str = "operators.txt"):
    """Da de alta los operarios desde un fichero de texto (una línea por
    operario: 'FO-01' o 'FO-01,Nombre'; las líneas con # se ignoran).
    Si el fichero no existe, crea FO-01..FO-20 para poder probar."""
    if not os.path.exists(path):
        log(f"AVISO: no existe {path}; se crean FO-01..FO-20 de prueba")
        for i in range(1, 21):
            db.add_operator(f"FO-{i:02d}")
        return
    
    operators = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            op_id, _, name = line.partition(",")
            operators.append((op_id.strip(), name.strip() or None))
    db.sync_operators(operators)
    log(f"{len(operators)} operarios sincronizados desde {path}")


def main():
    parser = argparse.ArgumentParser(description="WM_Central")
    parser.add_argument("port", type=int,
                        help="Puerto de escucha del servidor de sockets (Monitores)")
    parser.add_argument("broker", nargs="?", default=None,
                        help="IP:PUERTO del broker de Kafka (si se omite, sin Kafka)")
    parser.add_argument("--web-port", type=int,
                        default=int(os.environ.get("PORT", 8080)),
                        help="Puerto HTTP del panel web (por defecto $PORT o 8080)")
    parser.add_argument("--no-panel", action="store_true",
                        help="No arrancar el panel web")
    parser.add_argument("--cert", default=os.environ.get("TLS_CERT", "certs/cert.pem"),
                        help="certificado TLS del socket de los Monitores")
    parser.add_argument("--key", default=os.environ.get("TLS_KEY", "certs/key.pem"),
                        help="clave privada del certificado")
    args = parser.parse_args()

    # Sockets seguros: TLS 1.2 o superior con nuestro certificado autofirmado
    global _tls
    for f in (args.cert, args.key):
        if not os.path.exists(f):
            raise SystemExit(f"ERROR: no existe {f}. Genera el certificado con certs/generar_certs.sh")
    _tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    _tls.minimum_version = ssl.TLSVersion.TLSv1_2
    _tls.load_cert_chain(args.cert, args.key)

    # Al arrancar: crear tablas y dejar todas las estaciones DESCONECTADAS
    db.init_db()
    load_operators()
    log(f"Estaciones dadas de alta en WM_Registry: "
        f"{[(s['id'], s['status']) for s in db.list_stations()]}")

    stop_event = threading.Event()

    # Kafka (import tardío: así Central también arranca sin confluent-kafka
    # instalado cuando se ejecuta en modo solo sockets)
    kafka_io = None
    consumer_thread = None
    if args.broker:
        import kafka_io
        kafka_io.connect(args.broker)
        consumer_thread = threading.Thread(target=kafka_io.consume_forever,
                                          args=(args.broker, stop_event), daemon=True)
        consumer_thread.start()
    else:
        log("AVISO: sin broker Kafka. Solo funcionan los sockets.")

    threading.Thread(target=housekeeping, args=(stop_event,), daemon=True).start()

    if not args.no_panel:
        panel_web.start(args.web_port, args.broker)

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", args.port))
    server.listen()
    server.settimeout(1.0)   # para que Ctrl+C funcione también en Windows
    log(f"WM_Central escuchando sockets seguros (TLS) en el puerto {args.port}")


    # ------------------------------------------------------------ Ctrl+C, SIGTERM (docker stop y docker restart)
    def on_sigterm(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, on_sigterm)

    try:
        while True:
            try:
                conn, addr = server.accept()
            except socket.timeout:
                continue
            threading.Thread(target=handle_monitor, args=(conn, addr),
                             daemon=True).start()
    except KeyboardInterrupt:
        log("Apagando WM_Central...")
    finally:
        stop_event.set()
        server.close()
        if consumer_thread is not None:
            consumer_thread.join(timeout=5.0) # Cerrar el consumidor de Kafka antes de salir
        if kafka_io is not None:
            kafka_io.close()


if __name__ == "__main__":
    main()