"""
wm_ws_m.py  (WM_WS_M) - Monitor de una estación de riego.

Uso:
    python wm_ws_m.py <puerto_engine> <ip_central:puerto> <id_ws> [ubicacion]
                      --registry <ip_registry:puerto> [--cert certs/cert.pem]
                      [--cred-dir credenciales]

Ejemplo:
    python wm_ws_m.py 6001 localhost:5000 WS-01 Campello --registry localhost:8443

Variable de entorno obligatoria para usar el Registry:
    REGISTRY_API_KEY   clave de la API de WM_Registry (no va en el código)

Release 2 - antes de prestar servicio la estación debe:
  1. Darse de ALTA en WM_Registry (opción [1] del menú). Va por HTTPS, así
     que el id, la ubicación y el token nunca viajan en claro. El Registry
     devuelve un TOKEN con caducidad, que se guarda en credenciales/<id>.json
     para no perderlo si el Monitor se reinicia.
  2. Autenticarse en CENTRAL con ese token por un SOCKET SEGURO (TLS):
         AUTH#WS-01#<token>[#RENEW]
     CENTRAL contesta ACK_AUTH#OK#<clave simétrica> o ACK_AUTH#KO#motivo
     (no registrada, token inválido o caducado, claves revocadas...).
  3. Pasa la clave simétrica a su Engine (KEY#<clave>) para que cifre todo
     lo que manda por Kafka. Los latidos STATUS a CENTRAL también van
     cifrados con esa clave (crypto.py, Fernet).

Después hace lo mismo que en la Release 1, cada segundo:
  - Pregunta al Engine:  HEALTH  ->  OK / KO
  - Informa a CENTRAL:   STATUS#WS-01#OK   o   STATUS#WS-01#FUGA

Hilos:
  - Hilo "bucle": sockets con el Engine y con CENTRAL (el bucle de siempre).
  - Hilo principal: menú (alta, renovar, baja, autenticarse, estado).
"""
import argparse
import json
import os
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request

import crypto
import protocol

INTERVALO = 1.0         # segundos entre comprobaciones
TIMEOUT_ENGINE = 2.0    # segundos esperando respuesta del Engine
TIMEOUT_CENTRAL = 3.0   # segundos esperando respuesta de CENTRAL
TIMEOUT_REGISTRY = 5.0  # segundos esperando respuesta de WM_Registry

# Errores de red que pueden saltar al hablar con el otro extremo
ERRORES_RED = (socket.timeout, ConnectionError, protocol.ProtocolError, OSError)


class AutenticacionRechazada(Exception):
    """CENTRAL ha contestado ACK_AUTH#KO."""


class RegistryError(Exception):
    """No se ha podido hablar con WM_Registry."""


def log(texto):
    """Mensaje por pantalla con la hora."""
    print(f"\n[{time.strftime('%H:%M:%S')}] {texto}", flush=True)


def leer_direccion(texto):
    host, puerto = texto.rsplit(":", 1)
    return host, int(puerto)


# --------------------------------------------------------------------- CENTRAL
def conectar_central(host, puerto, ws_id, token, ctx_tls, renew=False):
    """Conecta con CENTRAL por TLS y se autentica con el token del Registry.
    Devuelve (socket, clave simétrica). Lanza AutenticacionRechazada si
    CENTRAL dice KO, o un error de red / TLS."""
    raw = socket.create_connection((host, puerto), timeout=TIMEOUT_CENTRAL)
    try:
        # Socket seguro: todo lo que sigue (token y clave incluidos) va cifrado
        sock = ctx_tls.wrap_socket(raw, server_hostname=host)
    except Exception:
        raw.close()
        raise
    try:
        if not protocol.client_handshake(sock):
            raise protocol.ProtocolError("CENTRAL rechazó el ENQ")
        campos_auth = ["AUTH", ws_id, token] + (["RENEW"] if renew else [])
        protocol.send_message(sock, protocol.pack(*campos_auth))
        campos = protocol.unpack(protocol.recv_message(sock))
    except Exception:
        sock.close()
        raise

    if campos[0] == "ACK_AUTH" and len(campos) > 2 and campos[1] == "OK":
        return sock, campos[2]
    motivo = campos[2] if len(campos) > 2 else "sin motivo"
    protocol.close_connection(sock)
    raise AutenticacionRechazada(motivo)


def cerrar(sock):
    """Cierra un socket sin que falle si ya estaba roto."""
    if sock is not None:
        try:
            protocol.close_connection(sock)
        except OSError:
            pass


# ---------------------------------------------------------------------- ENGINE
def esperar_engine(servidor, ws_id, pendiente=None, clave=None):
    """Espera (como mucho INTERVALO segundos) a que se conecte el Engine.
    Devuelve el socket del Engine ya identificado, o None si no hay nadie."""
    try:
        conn, addr = servidor.accept()
    except socket.timeout:
        return None

    conn.settimeout(TIMEOUT_ENGINE)
    try:
        if not protocol.server_handshake(conn):
            raise protocol.ProtocolError("El Engine no empezó con ENQ")
        # El Monitor le dice al Engine qué estación es; el Engine confirma con OK
        protocol.send_message(conn, protocol.pack("ID", ws_id))
        respuesta = protocol.recv_message(conn)
        if respuesta == "OK":
            log(f"Engine conectado desde {addr[0]}:{addr[1]}")
            # La clave antes que el PENDING: el Engine la necesita para cifrar
            # el estado final del riego interrumpido.
            enviar_clave(conn, clave)
            if pendiente is not None:
                protocol.send_message(conn, protocol.pack("PENDING", *pendiente))
                protocol.recv_message(conn)
                log(f"Enviado al Engine el riego interrumpido por su caída "
                    f"({pendiente[0]}: {pendiente[1]} L en {pendiente[2]} s)")
            return conn
        log(f"Engine rechazado: contestó {respuesta!r} al ID")
    except ERRORES_RED as e:
        log(f"Fallo al conectar el Engine: {e}")
    conn.close()
    return None


def enviar_clave(conn, clave):
    """KEY#<clave> al Engine (o KEY#- si ya no hay clave: revocada)."""
    protocol.send_message(conn, protocol.pack("KEY", clave or "-"))
    protocol.recv_message(conn)


def comprobar_engine(conn, central_ok=True):
    """Pregunta HEALTH al Engine.
    Devuelve (estado, riego):  "OK" | "KO" | "CAIDO", y el riego en curso o None."""
    try:
        protocol.send_message(conn, protocol.pack(
            "HEALTH", "CENTRAL_OK" if central_ok else "CENTRAL_KO"))
        respuesta = protocol.recv_message(conn)
    except ERRORES_RED:
        return "CAIDO", None
    campos = protocol.unpack(respuesta)
    estado = "OK" if campos[0] == "OK" else "KO"
    riego = tuple(campos[2:5]) if len(campos) >= 5 and campos[1] == "RIEGO" else None
    return estado, riego


# ===================================================================== MONITOR
class Monitor:
    def __init__(self, args):
        self.puerto = args.puerto_engine
        self.central_addr = leer_direccion(args.central)
        self.registry_addr = leer_direccion(args.registry) if args.registry else None
        self.ws_id = args.id_ws.upper()
        self.ubicacion = args.ubicacion
        self.api_key = os.environ.get("REGISTRY_API_KEY", "")
        self.fichero_cred = os.path.join(args.cred_dir, f"{self.ws_id}.json")
        self.ssl_ctx = self._contexto_tls(args.cert)

        # Estado compartido entre el hilo del bucle y el menú (con self.lock)
        self.lock = threading.Lock()
        self.creds = self._cargar_credenciales()   # dict o None
        self.intentar_auth = self.creds is not None
        self.reautenticar = False      # el menú pide cerrar y volver a autenticar
        self.renovar_clave = False     # la próxima AUTH lleva RENEW (opción [4])
        self.clave = None              # clave simétrica recibida de CENTRAL
        self.revocada = False          # CENTRAL ha revocado nuestras claves
        self.central_conectada = False
        self.estado_salud = "?"
        self.parar = threading.Event()

    # ------------------------------------------------------------ TLS cliente
    @staticmethod
    def _contexto_tls(cert):
        """Si tenemos el certificado público del servidor (cert.pem), lo usamos
        para VERIFICAR que hablamos con nuestro Registry y no con un impostor
        (evita MITM). No comprobamos el nombre de host porque la IP pública
        de la EC2 cambia en cada arranque. Sin certificado, el canal sigue
        cifrado pero no se verifica la identidad del servidor."""
        if cert and os.path.exists(cert):
            ctx = ssl.create_default_context(cafile=cert)
            ctx.check_hostname = False
            if hasattr(ssl, "VERIFY_X509_STRICT"):
                ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
            log(f"TLS: se verificará el certificado de WM_Registry ({cert})")
            return ctx
        log("AVISO TLS: sin certs/cert.pem; canal cifrado pero sin verificar "
            "la identidad de WM_Registry")
        return ssl._create_unverified_context()

    # ----------------------------------------------------------- credenciales
    def _cargar_credenciales(self):
        try:
            with open(self.fichero_cred, encoding="utf-8") as f:
                creds = json.load(f)
            if creds.get("id") == self.ws_id and creds.get("token"):
                log(f"Credenciales cargadas de {self.fichero_cred} "
                    f"(token válido hasta {creds.get('expires_at')})")
                return creds
        except (OSError, ValueError):
            pass
        return None

    def _guardar_credenciales(self, datos):
        creds = {k: datos.get(k) for k in ("id", "location", "token",
                                            "expires_at", "expires_epoch")}
        try:
            os.makedirs(os.path.dirname(self.fichero_cred) or ".", exist_ok=True)
            with open(self.fichero_cred, "w", encoding="utf-8") as f:
                json.dump(creds, f, indent=2)
            try:
                os.chmod(self.fichero_cred, 0o600)   # solo legible por el dueño
            except OSError:
                pass
        except OSError as e:
            log(f"AVISO: no se pudieron guardar las credenciales en disco ({e})")
        with self.lock:
            self.creds = creds
            if creds.get("location"):
                self.ubicacion = creds["location"]

    def _borrar_credenciales(self):
        try:
            os.remove(self.fichero_cred)
        except OSError:
            pass
        with self.lock:
            self.creds = None
            self.intentar_auth = False
            self.reautenticar = True       # cierra la conexión con CENTRAL

    def _pedir_autenticacion(self):
        """Pide al bucle que (re)abra la conexión con CENTRAL con el token actual."""
        with self.lock:
            self.intentar_auth = True
            self.reautenticar = True

    # --------------------------------------------------------- WM_Registry
    def _registry(self, metodo, ruta="", cuerpo=None):
        """Petición HTTPS a WM_Registry. Devuelve (código_http, json)."""
        if self.registry_addr is None:
            raise RegistryError("No se ha indicado la dirección de WM_Registry (--registry)")
        if not self.api_key:
            raise RegistryError("Falta REGISTRY_API_KEY en el entorno")
        host, puerto = self.registry_addr
        url = f"https://{host}:{puerto}/api/stations{ruta}"
        datos = json.dumps(cuerpo).encode("utf-8") if cuerpo is not None else None
        peticion = urllib.request.Request(
            url, data=datos, method=metodo,
            headers={"X-API-Key": self.api_key, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(peticion, context=self.ssl_ctx,
                                        timeout=TIMEOUT_REGISTRY) as r:
                return r.status, json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:         # 4xx / 5xx: hay respuesta JSON
            try:
                return e.code, json.loads(e.read() or b"{}")
            except ValueError:
                return e.code, {}
        except urllib.error.URLError as e:
            if isinstance(e.reason, ssl.SSLError):
                raise RegistryError(f"Certificado de WM_Registry no válido ({e.reason})")
            raise RegistryError("WM_Registry no responde.")
        except (socket.timeout, OSError, ValueError):
            raise RegistryError("WM_Registry no responde.")

    def alta(self):
        ubicacion = input(f"Ubicación [{self.ubicacion}]: ").strip() or self.ubicacion
        try:
            codigo, datos = self._registry("POST", "", {"id": self.ws_id, "location": ubicacion})
        except RegistryError as e:
            log(f"ERROR: {e}")
            return
        if codigo == 201:
            self._guardar_credenciales(datos)
            log(f"ALTA correcta en WM_Registry ({ubicacion}). "
                f"Token válido hasta {datos['expires_at']}. Autenticando en CENTRAL...")
            self._pedir_autenticacion()
        elif codigo == 409:
            log(f"{self.ws_id} ya estaba registrada. Usa [2] para renovar sus credenciales.")
        else:
            log(f"WM_Registry rechazó el alta ({codigo}): {datos.get('error', datos)}")

    def renovar(self):
        nueva = input("Nueva ubicación (Enter = mantener la actual): ").strip()
        cuerpo = {"location": nueva} if nueva else {}
        try:
            codigo, datos = self._registry("PUT", f"/{self.ws_id}", cuerpo)
        except RegistryError as e:
            log(f"ERROR: {e}")
            return
        if codigo == 200:
            self._guardar_credenciales(datos)
            log(f"Credenciales RENOVADAS ({datos['location']}). "
                f"Token válido hasta {datos['expires_at']}. Autenticando en CENTRAL...")
            self._pedir_autenticacion()
        else:
            log(f"WM_Registry rechazó la renovación ({codigo}): {datos.get('error', datos)}")

    def baja(self):
        if input(f"¿Seguro que quieres dar de BAJA {self.ws_id}? (s/N): ").strip().lower() != "s":
            return
        try:
            codigo, datos = self._registry("DELETE", f"/{self.ws_id}")
        except RegistryError as e:
            log(f"ERROR: {e}")
            return
        if codigo in (200, 404):
            self._borrar_credenciales()
            log(f"{self.ws_id} dada de BAJA: deja de estar autorizada en CENTRAL"
                if codigo == 200 else f"{self.ws_id} no estaba registrada en WM_Registry")
        else:
            log(f"WM_Registry rechazó la baja ({codigo}): {datos.get('error', datos)}")

    def autenticar(self):
        with self.lock:
            creds = self.creds
        if creds is None:
            print("Esta estación no tiene credenciales: haz primero el alta [1]")
            return
        exp = creds.get("expires_epoch")
        if exp and time.time() > exp:
            print("AVISO: el token parece caducado; si CENTRAL lo rechaza, renuévalo con [2]")
        log("Autenticando en CENTRAL con el token del Registry (y pidiendo clave)...")
        with self.lock:
            self.renovar_clave = True
        self._pedir_autenticacion()

    def mostrar_estado(self):
        with self.lock:
            creds, conectada, salud = self.creds, self.central_conectada, self.estado_salud
        print(f"\n  Estación     : {self.ws_id} ({self.ubicacion})")
        if creds:
            print(f"  Registro     : dada de alta, token válido hasta {creds.get('expires_at')}")
        else:
            print("  Registro     : SIN credenciales (usa [1] alta o [2] renovar)")
        print(f"  WM_Central   : {'AUTENTICADA y conectada' if conectada else 'NO conectada'}")
        with self.lock:
            clave, revocada = self.clave, self.revocada
        print(f"  Cifrado      : " + ("CLAVES REVOCADAS por CENTRAL (usa [4])" if revocada
              else "clave simétrica recibida" if clave else "sin clave"))
        print(f"  Salud        : {salud}")

    # ------------------------------------------------- bucle de sockets (hilo)
    def bucle(self):
        # Servidor para el Engine. timeout = INTERVALO, así accept() también
        # marca el ritmo del bucle cuando no hay Engine conectado.
        servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        servidor.bind(("0.0.0.0", self.puerto))
        servidor.listen(1)
        servidor.settimeout(INTERVALO)
        log(f"Monitor de {self.ws_id} escuchando al Engine en el puerto {self.puerto}")

        central = None
        engine = None
        estado_anterior = None
        central_avisada = False   # para no repetir el mensaje "sin CENTRAL" cada segundo
        riego_engine = None
        pendiente = None
        clave_engine = None       # última clave que le hemos pasado al Engine
        host_c, puerto_c = self.central_addr

        try:
            while not self.parar.is_set():
                inicio = time.time()

                # 0. ¿El menú pide cerrar la sesión con CENTRAL (baja / reautenticar)?
                with self.lock:
                    reautenticar, self.reautenticar = self.reautenticar, False
                    intentar, creds = self.intentar_auth, self.creds
                    renew = self.renovar_clave
                if reautenticar and central is not None:
                    cerrar(central)
                    central = None

                # 1. Asegurar la conexión con CENTRAL (autenticación incluida)
                if central is None and intentar and creds is not None:
                    try:
                        central, clave = conectar_central(host_c, puerto_c, self.ws_id,
                                                          creds["token"], self.ssl_ctx, renew)
                        with self.lock:
                            cambio = clave != self.clave
                            self.clave, self.revocada, self.renovar_clave = clave, False, False
                        log(f"AUTENTICADA en CENTRAL por TLS ({host_c}:{puerto_c})"
                            + (". Clave simétrica nueva recibida" if cambio else ""))
                        central_avisada = False
                    except AutenticacionRechazada as e:
                        with self.lock:
                            self.intentar_auth = False
                            self.renovar_clave = False
                            if str(e).startswith("REVOCADA"):
                                self.revocada, self.clave = True, None
                        if str(e).startswith("REVOCADA"):
                            log("CENTRAL ha REVOCADO las claves de esta estación: queda "
                                "FUERA DE SERVICIO. Usa [4] para autenticarte y obtener claves nuevas.")
                        else:
                            log(f"CENTRAL rechazó la autenticación: {e}. "
                                "Usa [2] para renovar credenciales o [1] para darte de alta.")
                    except ssl.SSLError as e:
                        if not central_avisada:
                            log(f"Imposible conectar con WM_Central: fallo TLS ({e})")
                            central_avisada = True
                    except ERRORES_RED as e:
                        if not central_avisada:
                            log(f"Imposible conectar con WM_Central ({e}). "
                                "Reintentando cada segundo...")
                            central_avisada = True

                # 2. Asegurar la conexión con el Engine
                with self.lock:
                    clave_actual = self.clave
                if engine is None:
                    engine = esperar_engine(servidor, self.ws_id, pendiente, clave_actual)  # hasta 1 s
                    if engine is not None:
                        pendiente = None
                        clave_engine = clave_actual
                elif clave_actual != clave_engine:
                    # Clave nueva (o revocada): se la pasamos al Engine
                    try:
                        enviar_clave(engine, clave_actual)
                        clave_engine = clave_actual
                        log("Clave simétrica entregada al Engine" if clave_actual
                            else "Clave retirada al Engine (revocada)")
                    except ERRORES_RED:
                        pass        # el HEALTH de abajo detectará la caída

                # 3. Estado de salud
                if engine is None:
                    estado = "FUGA"
                    motivo = "Engine no conectado"
                else:
                    resultado, riego = comprobar_engine(engine, central is not None)
                    if resultado != "CAIDO":
                        riego_engine = riego
                    elif riego_engine is not None:
                        pendiente = riego_engine
                        riego_engine = None
                        log(f"El Engine se cayó durante un riego de {pendiente[0]} "
                            f"({pendiente[1]} L en {pendiente[2]} s): se le enviará al recuperarse")
                    if resultado == "OK":
                        estado, motivo = "OK", ""
                    elif resultado == "KO":
                        estado, motivo = "FUGA", "el Engine informa de avería (KO)"
                    else:
                        estado, motivo = "FUGA", "el Engine no responde o se ha desconectado"
                        engine.close()
                        engine = None

                if estado != estado_anterior:
                    log("Estación OK: funcionamiento normal" if estado == "OK"
                        else f"¡FUGA DETECTADA! {motivo}")
                    estado_anterior = estado

                # 4. Informar a CENTRAL
                if central is not None and clave_actual is None:
                    cerrar(central)         # sin clave no podemos hablar cifrado
                    central = None
                if central is not None:
                    try:
                        # Latido CIFRADO con la clave simétrica de esta WS
                        protocol.send_message(central, crypto.encrypt(
                            clave_actual, protocol.pack("STATUS", self.ws_id, estado)))
                    except ERRORES_RED as e:
                        log(f"Se perdió la conexión con WM_Central ({e})")
                        cerrar(central)
                        central = None

                with self.lock:
                    self.central_conectada = central is not None
                    self.estado_salud = "OK" if estado == "OK" else f"FUGA ({motivo})"

                # 5. Esperar lo que falte para completar el segundo
                resto = INTERVALO - (time.time() - inicio)
                if resto > 0:
                    self.parar.wait(resto)
        finally:
            cerrar(central)
            cerrar(engine)
            servidor.close()

    # ---------------------------------------------------------------- menú
    def menu(self):
        ayuda = ("\n  [1] Alta en WM_Registry          [2] Renovar credenciales (token)\n"
                 "  [3] Baja en WM_Registry          [4] Autenticarse en WM_Central\n"
                 "  [5] Ver estado                   [h] Ayuda    [0] Salir")
        print(ayuda)
        if self.creds is None:
            log("Estación sin credenciales: usa [1] para darte de alta en WM_Registry")
        while True:
            try:
                opcion = input("> ").strip().lower()
            except EOFError:
                log("Sin teclado (stdin cerrado): sigo sin menú. Ctrl+C para salir.")
                while True:
                    time.sleep(3600)
            acciones = {"1": self.alta, "2": self.renovar, "3": self.baja,
                        "4": self.autenticar, "5": self.mostrar_estado}
            if opcion in acciones:
                acciones[opcion]()
            elif opcion == "h":
                print(ayuda)
            elif opcion == "0":
                return
            elif opcion:
                print("Opción no válida (h = ayuda)")

    def arrancar(self):
        hilo = threading.Thread(target=self.bucle, daemon=True)
        hilo.start()
        try:
            self.menu()
        except KeyboardInterrupt:
            pass
        log("Monitor detenido por el usuario")
        self.parar.set()
        hilo.join(timeout=3)


def main():
    parser = argparse.ArgumentParser(description="WM_WS_M - Monitor de una estación")
    parser.add_argument("puerto_engine", type=int, help="puerto donde escucha al Engine")
    parser.add_argument("central", help="IP:PUERTO de WM_Central (sockets)")
    parser.add_argument("id_ws", help="id de la estación, p. ej. WS-01")
    parser.add_argument("ubicacion", nargs="?", default="Alicante",
                        help="ubicación que se usará al darse de alta")
    parser.add_argument("--registry", default=os.environ.get("REGISTRY_ADDR"),
                        help="IP:PUERTO de WM_Registry (HTTPS)")
    parser.add_argument("--cert", default=os.environ.get("TLS_CERT", "certs/cert.pem"),
                        help="certificado público del servidor para verificarlo")
    parser.add_argument("--cred-dir", default="credenciales",
                        help="carpeta donde guardar el token recibido")
    args = parser.parse_args()
    try:
        leer_direccion(args.central)
        if args.registry:
            leer_direccion(args.registry)
    except ValueError:
        sys.exit("Dirección no válida (formato ip:puerto)")
    Monitor(args).arrancar()


if __name__ == "__main__":
    main()
