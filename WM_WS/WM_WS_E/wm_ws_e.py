"""
wm_ws_e.py  (WM_WS_E) - Engine de una estación de riego.

Uso:
    python wm_ws_e.py <ip_kafka:puerto> <ip_monitor:puerto>

Ejemplo:
    python wm_ws_e.py localhost:9092 localhost:6001

El Engine NO recibe su id por argumento: se lo dice el Monitor al conectarse
(mensaje  ID#WS-01 ), y el Engine contesta OK.

Qué hace, todo a la vez (cada cosa en su hilo):
  - Hilo "monitor":   habla por SOCKETS con el Monitor. Contesta OK o KO
                      a cada HEALTH. KO = avería simulada.
  - Hilo "comandos":  escucha en KAFKA el tema ws-commands (órdenes de CENTRAL).
  - Hilo "riego":     si está regando, cada segundo publica la telemetría
                      en ws-telemetry y comprueba si se acabó el tiempo.
  - Hilo principal:   menú por teclado (riego manual, finalizar, avería...).

Estado de la estación (se calcula a partir de tres cosas):
    averia     -> FUGA
    bloqueada  -> FUERA DE SERVICIO
    riego      -> REGANDO
    nada       -> DISPONIBLE

Release 2 - cifrado simétrico (crypto.py, Fernet):
  - El Monitor le pasa la clave de la estación por el socket local: KEY#<clave>
    (KEY#- si CENTRAL la ha revocado).
  - Todo lo que el Engine publica en ws-telemetry va CIFRADO en un sobre
        WS-01#<cifrado>
    y las órdenes de CENTRAL en ws-commands llegan igual: solo se aceptan las
    que se pueden descifrar con nuestra clave.
  - Cada 3 s publica un latido cifrado ALIVE para que CENTRAL detecte al
    momento si las claves no coinciden (aunque no se esté regando).
  - Opción [5]: simular una clave incorrecta en ESTE extremo (prueba de la
    guía de corrección: incidencia en Engine, CENTRAL y Front; se recupera
    al restaurarla).

Los ficheros protocol.py, crypto.py y wm_ws_e.py deben estar en la misma carpeta.
"""
import random
import socket
from collections import deque
import sys
import threading
import time

import crypto
import protocol

TOPIC_COMANDOS = "ws-commands"
TOPIC_TELEMETRIA = "ws-telemetry"

CAUDAL_MIN = 4.5   # L/min, el caudal simulado varía entre estos dos valores
CAUDAL_MAX = 6.0
DURACION_MANUAL = 60   # segundos por defecto del riego manual
INTERVALO_ALIVE = 3    # segundos entre latidos cifrados a CENTRAL

ERRORES_RED = (ConnectionError, protocol.ProtocolError, OSError)


def log(texto):
    """Mensaje por pantalla con la hora."""
    print(f"\n[{time.strftime('%H:%M:%S')}] {texto}", flush=True)


# ============================================================ KAFKA (aislado)
class KafkaBus:
    """Todo lo de Kafka vive aquí. El resto del programa solo usa
    publish() y escuchar(), así que se puede probar sin Kafka."""

    def __init__(self, bootstrap):
        self.bootstrap = bootstrap
        self.producer = None
        self.consumer = None

    def conectar(self, ws_id):
        from kafka import KafkaProducer, KafkaConsumer
        try:
            from kafka.errors import NoBrokersAvailable as ErrorSinBroker
        except ImportError:
            from kafka.errors import KafkaTimeoutError as ErrorSinBroker    
        while True:
            try:
                self.producer = KafkaProducer(bootstrap_servers=self.bootstrap)
                # group_id ÚNICO por estación y por ejecución: así cada Engine
                # recibe TODAS las órdenes (si compartieran grupo, se las repartirían)
                # y al reiniciar no recibe órdenes antiguas.
                self.consumer = KafkaConsumer(
                    TOPIC_COMANDOS,
                    bootstrap_servers=self.bootstrap,
                    group_id=f"engine-{ws_id}-{int(time.time())}",
                    auto_offset_reset="latest",
                )
                self._esperar_asignacion()
                log(f"Conectado a Kafka ({self.bootstrap})")
                return
            except ErrorSinBroker:
                log(f"No hay Kafka en {self.bootstrap}. Reintentando en 3 s...")
                time.sleep(3)

    def _esperar_asignacion(self):
        """Un consumidor nuevo tarda unos segundos en 'apuntarse' a las particiones.
        Si CENTRAL enviara una orden antes, se perdería. Por eso esperamos aquí
        a tenerlas asignadas y fijamos la posición (último mensaje)."""
        limite = time.time() + 20
        while not self.consumer.assignment() and time.time() < limite:
            self.consumer.poll(timeout_ms=500)
        for particion in self.consumer.assignment():
            self.consumer.position(particion)

    def publish(self, topic, mensaje):
        try:
            self.producer.send(topic, mensaje.encode("utf-8"))
            self.producer.flush(timeout=3)
            return True, ""
        except Exception as e:
            log(f"No se pudo publicar en {topic}: {e}")
            return False, str(e)

    def escuchar(self, callback):
        """Bloquea para siempre, llamando a callback(texto) por cada mensaje.
        Si el broker cae, el consumidor lanza una excepción: la capturamos y
        reintentamos cada 3 s (sin esto, el hilo moría y no se recuperaba)."""
        caido = False
        while True:
            try:
                for registro in self.consumer:
                    if caido:
                        log("Conexión con Kafka restablecida")
                        caido = False
                    try:
                        callback(registro.value.decode("utf-8"))
                    except Exception as e:
                        log(f"Error procesando mensaje de Kafka: {e}")
            except Exception as e:
                if not caido:
                    log(f"Kafka no disponible ({type(e).__name__}). Reintentando cada 3 s...")
                    caido = True
                time.sleep(3)


# ================================================================== ENGINE
class Engine:
    def __init__(self, monitor_host, monitor_port, bus):
        self.monitor_addr = (monitor_host, monitor_port)
        self.bus = bus
        self.ws_id = None                  # lo dice el Monitor
        self.id_listo = threading.Event()  # se activa cuando ya sabemos el id

        # Estado compartido entre hilos. SIEMPRE se toca con self.lock.
        self.lock = threading.RLock()
        self.monitor_conectado = False  # True cuando el socket con el Monitor está activo
        self.central_ok = False
        self.bus_listo = threading.Event()
        # --- cifrado ---
        self.clave = None              # clave simétrica (la da el Monitor)
        self.clave_falsa = None        # != None -> simulando clave incorrecta
        self.incidencia_cifrado = False
        self.avisado_sin_clave = False
        # Alerta climática (WM_W -> CENTRAL): no se admiten riegos nuevos;
        # el que esté en curso termina con normalidad.
        self.alerta_clima = False
        # Mensajes IMPORTANTES (fin de riego, rechazos) que no se han podido
        # enviar aún (sin Kafka o sin clave): se envían en cuanto se pueda.
        # Así no se pierde ninguna transacción.
        self.cola_importantes = []
        # Órdenes llegadas antes de tener clave (p. ej. el BLOCK que CENTRAL
        # reenvía nada más autenticarse): se reintentan al recibir la clave.
        self.ordenes_sin_clave = deque(maxlen=20)
        self.averia = False       # avería simulada (tecla)
        self.bloqueada = False    # puesta fuera de servicio por CENTRAL
        self.riego = None         # None, o dict con los datos del riego en curso

    # ------------------------------------------------------------ cifrado
    def _clave_en_uso(self):
        with self.lock:
            return self.clave_falsa or self.clave

    def publicar(self, mensaje, importante=False):
        """Publica en ws-telemetry CIFRADO con la clave de la estación.
        No llamar con self.lock cogido (publicar en Kafka puede tardar)."""
        clave = self._clave_en_uso()
        if clave is None or not self.bus_listo.is_set():
            if importante:
                with self.lock:
                    self.cola_importantes.append(mensaje)
                log("Mensaje guardado: se enviará a CENTRAL cuando haya clave y conexión")
            elif clave is None and not self.avisado_sin_clave:
                self.avisado_sin_clave = True
                log("Sin clave de cifrado: no se puede hablar con CENTRAL")
            return False
        self.avisado_sin_clave = False
        ok, _ = self.bus.publish(TOPIC_TELEMETRIA, crypto.wrap(self.ws_id, clave, mensaje))
        if not ok and importante:
            with self.lock:
                self.cola_importantes.append(mensaje)
        return ok

    def _vaciar_pendientes(self):
        """Reenvía lo pendiente cuando ya hay clave y Kafka."""
        if self._clave_en_uso() is None or not self.bus_listo.is_set():
            return
        with self.lock:
            cola, self.cola_importantes = self.cola_importantes, []
            ordenes = list(self.ordenes_sin_clave)
            self.ordenes_sin_clave.clear()
        for m in cola:
            self.publicar(m, importante=True)
        for env in ordenes:
            self.procesar_comando(env)

    def nueva_clave(self, clave):
        """El Monitor nos pasa la clave (o '-' si CENTRAL la ha revocado)."""
        clave = None if clave in ("", "-") else clave
        with self.lock:
            cambio = clave != self.clave
            self.clave = clave
        if not cambio:
            return
        if clave:
            log("Clave simétrica recibida del Monitor: comunicación cifrada con CENTRAL")
            self._vaciar_pendientes()
        else:
            log("CENTRAL ha REVOCADO las claves: estación FUERA DE SERVICIO "
                "hasta que el Monitor se vuelva a autenticar")

    def alternar_clave_falsa(self):
        """Prueba de la guía: cambiar la clave solo en este extremo."""
        with self.lock:
            if self.clave_falsa is None:
                self.clave_falsa = crypto.generate_key()
                activa = True
            else:
                self.clave_falsa = None
                activa = False
        if activa:
            log("SIMULACIÓN: el Engine usa ahora una clave INCORRECTA "
                "(CENTRAL no entenderá sus mensajes ni él los de CENTRAL)")
        else:
            log("Clave correcta restaurada")
            self._vaciar_pendientes()

    # ------------------------------------------------------------- estado
    def estado(self):
        with self.lock:
            if not self.monitor_conectado:
                return "AVERIADA (Monitor desconectado)"
            if self.averia:
                return "FUGA"
            if self.bloqueada:
                return "FUERA DE SERVICIO"
            if self.clave is None:
                return "FUERA DE SERVICIO (sin clave de cifrado)"
            if self.riego is not None:
                return ("REGANDO (alerta climática: al terminar quedará fuera de servicio)"
                        if self.alerta_clima else "REGANDO")
            if self.alerta_clima:
                return "FUERA DE SERVICIO (alerta climática)"
            return "DISPONIBLE"

    def estado_cifrado(self):
        with self.lock:
            if self.clave is None:
                return "sin clave"
            if self.clave_falsa:
                return "SIMULANDO CLAVE INCORRECTA"
            if self.incidencia_cifrado:
                return "mensajes con WM_Central NO comprensibles"
            return "OK (Fernet)"

    def salud(self):
        """Lo que contestamos a HEALTH."""
        with self.lock:
            base = "KO" if self.averia else "OK"
            r = self.riego
            if r is None:
                return base
            return protocol.pack(base, "RIEGO", r["operario"], f"{r['litros']:.1f}",
                                 f"{time.time() - r['inicio']:.0f}")

    # -------------------------------------------------------------- riego
    def iniciar_riego(self, operario, segundos):
        """Devuelve (True, "") o (False, motivo del rechazo)."""
        with self.lock:
            if not self.monitor_conectado:
                return False, "la estación está averiada (Monitor desconectado)"
            if self.averia:
                return False, "la estación tiene una avería"
            if self.bloqueada:
                return False, "la estación está fuera de servicio"
            if self.alerta_clima:
                return False, "alerta climática: la estación está fuera de servicio"
            if self.riego is not None:
                return False, "ya está regando"
            if operario == "MANUAL" and not self.central_ok:
                return False, "Imposible conectar con WM_Central (no se admiten riegos)"
            # Sin entendernos con CENTRAL, el riego no quedaría controlado ni registrado
            if operario == "MANUAL" and self.clave_falsa:
                return False, "Mensajes con WM_Central no comprensibles (no se admiten riegos)"
            ahora = time.time()
            self.riego = {"operario": operario, "limite": segundos,
                          "inicio": ahora, "ultimo": ahora, "litros": 0.0}
        log(f"RIEGO INICIADO por {operario} durante {segundos} s (electroválvula ABIERTA)")
        return True, ""

    def terminar_riego(self, motivo):
        """Cierra el riego en curso y avisa a CENTRAL. Devuelve False si no había riego.
        IMPORTANTE: no llamar con el lock cogido (publicar en Kafka puede tardar)."""
        with self.lock:
            if self.riego is None:
                return False
            r = self.riego
            self.riego = None
            duracion = time.time() - r["inicio"]
            mensaje = protocol.pack("END_WATERING", self.ws_id,
                                    f"{r['litros']:.1f}", f"{duracion:.0f}", motivo,
                                    r["operario"])
        self.publicar(mensaje, importante=True)
        log(f"RIEGO TERMINADO ({motivo}): {r['litros']:.1f} L en {duracion:.0f} s "
            f"(electroválvula CERRADA)")
        return True

    def alternar_averia(self):
        with self.lock:
            self.averia = not self.averia
            hay_averia = self.averia
        if hay_averia:
            log("AVERÍA simulada: a partir de ahora contesto KO al Monitor")
            self.terminar_riego("FUGA")     # un riego en curso se corta al instante
        else:
            log("Avería reparada: vuelvo a contestar OK al Monitor")

    # -------------------------------------------- órdenes de CENTRAL (Kafka)
    def procesar_comando(self, sobre):
        """Órdenes de CENTRAL por ws-commands, CIFRADAS:  WS-01#<cifrado>
        Dentro: START#WS-01#FO-12#60 | STOP#WS-01 | BLOCK#WS-01 | ACTIVATE#WS-01
                | WEATHER_STOP#WS-01 | WEATHER_OK#WS-01 (alertas climáticas)
        (CENTRAL ya no manda ALL: cifra una orden para cada estación)."""
        try:
            destino, token = crypto.unwrap(sobre)
        except crypto.CryptoError:
            return
        if destino != self.ws_id:
            return   # no es para mí (ni siquiera intento descifrarlo)
        clave = self._clave_en_uso()
        if clave is None:
            with self.lock:
                self.ordenes_sin_clave.append(sobre)
            return
        try:
            texto = crypto.decrypt(clave, token)
        except crypto.CryptoError:
            with self.lock:
                nueva = not self.incidencia_cifrado
                self.incidencia_cifrado = True
            if nueva:
                log("ERROR: Mensajes con WM_Central no comprensibles (clave de cifrado incorrecta)")
            # Se lo decimos a CENTRAL (cifrado con nuestra clave: si ella
            # tampoco lo entiende, también detectará la incidencia)
            self.publicar(protocol.pack("CRYPTO_ERROR", self.ws_id))
            # Si estaba regando, se cierra la electroválvula: sin entender a
            # CENTRAL no le llegaría su STOP, y CENTRAL ya da el riego por
            # interrumpido (así no se riega sin control ni hay dos resúmenes).
            self.terminar_riego("MENSAJES_NO_COMPRENSIBLES")
            return
        with self.lock:
            recuperada = self.incidencia_cifrado
            self.incidencia_cifrado = False
        if recuperada:
            log("Comunicación cifrada con WM_Central RESTABLECIDA")

        campos = protocol.unpack(texto)
        if len(campos) < 2 or campos[1] != self.ws_id:
            return
        orden = campos[0]
        log(f"Orden de CENTRAL: {texto}")

        if orden == "START" and len(campos) >= 4:
            try:
                segundos = int(campos[3])
            except ValueError:
                log("START con duración no válida, ignorado")
                return
            ok, motivo = self.iniciar_riego(campos[2], segundos)
            if not ok:
                log(f"No puedo iniciar el riego: {motivo}")
                self.publicar(protocol.pack("REJECTED", self.ws_id, campos[2], motivo),
                              importante=True)
        elif orden == "STOP":
            self.terminar_riego("STOP")
        elif orden == "BLOCK":
            self.terminar_riego("BLOQUEO")
            with self.lock:
                self.bloqueada = True
            log("Estación FUERA DE SERVICIO por orden de CENTRAL")
        elif orden == "ACTIVATE":
            with self.lock:
                self.bloqueada = False
            log("Estación ACTIVADA por orden de CENTRAL")
        elif orden == "WEATHER_STOP":
            # NO se corta el riego en curso: termina con normalidad
            with self.lock:
                self.alerta_clima = True
                regando = self.riego is not None
            log("ALERTA CLIMÁTICA (helada o lluvia): "
                + ("el riego en curso terminará con normalidad y después la estación "
                   "quedará FUERA DE SERVICIO" if regando else "estación FUERA DE SERVICIO"))
        elif orden == "WEATHER_OK":
            with self.lock:
                self.alerta_clima = False
            log("Clima favorable: alerta climática cancelada, estación RESTAURADA")
        else:
            log(f"Orden desconocida: {texto}")

    # ------------------------------------------------------------- HILOS
    def hilo_monitor(self):
        """Sockets con el Monitor. Si se cae, reintenta para siempre."""
        avisado = False
        while True:
            sock = None
            try:
                sock = socket.create_connection(self.monitor_addr, timeout=5)
                sock.settimeout(None)
                if not protocol.client_handshake(sock):
                    raise protocol.ProtocolError("El Monitor rechazó el ENQ")

                # El Monitor nos dice quiénes somos: ID#WS-01
                campos = protocol.unpack(protocol.recv_message(sock))
                if campos[0] != "ID" or len(campos) < 2:
                    protocol.send_message(sock, "KO")
                    raise protocol.ProtocolError(f"Se esperaba ID y llegó {campos}")
                if self.ws_id is not None and self.ws_id != campos[1]:
                    protocol.send_message(sock, "KO")
                    raise protocol.ProtocolError(f"Id distinto al anterior ({campos[1]})")
                self.ws_id = campos[1]
                protocol.send_message(sock, "OK")
                self.id_listo.set()
                with self.lock:
                    self.monitor_conectado = True
                log(f"Conectado al Monitor. Soy la estación {self.ws_id}")
                avisado = False

                # Bucle de salud: contestar a cada HEALTH
                while True:
                    mensaje = protocol.recv_message(sock)
                    campos = protocol.unpack(mensaje)
                    if campos[0] == "HEALTH":
                        if len(campos) > 1:
                            self._actualizar_central(campos[1] == "CENTRAL_OK")
                        protocol.send_message(sock, self.salud())
                    elif campos[0] == "KEY" and len(campos) >= 2:
                        protocol.send_message(sock, "OK")
                        self.nueva_clave(campos[1])
                    elif campos[0] == "PENDING" and len(campos) >= 4:
                        protocol.send_message(sock, "OK")
                        self._riego_recuperado(campos[1], campos[2], campos[3])
                    else:
                        log(f"Mensaje inesperado del Monitor: {mensaje}")
            except ERRORES_RED as e:
                with self.lock:
                    self.monitor_conectado = False
                    self.central_ok = False
                if not avisado:
                    log(f"Sin conexión con el Monitor ({e}). Estación AVERIADA. Reintentando...")
                    avisado = True
                self.terminar_riego("MONITOR_CAIDO")
                if sock is not None:
                    sock.close()
                time.sleep(2)

    def _riego_recuperado(self, operario, litros, segundos):
        mensaje = protocol.pack("END_WATERING", self.ws_id, litros, segundos,
                                "CAIDA_ENGINE", operario)
        log(f"Riego anterior interrumpido por la caída del Engine ({operario}): "
            f"{litros} L en {segundos} s. Se envía el estado final a CENTRAL")
        self.publicar(mensaje, importante=True)

    def _actualizar_central(self, ok):
        with self.lock:
            cambio = ok != self.central_ok
            self.central_ok = ok
        if cambio:
            log("Conexión con WM_Central restablecida" if ok else
                "Imposible conectar con WM_Central: no se admiten nuevos riegos")

    def hilo_comandos(self):
        self.bus.escuchar(self.procesar_comando)

    def hilo_riego(self):
        """Cada segundo: si hay riego, publica telemetría y vigila el tiempo."""
        while True:
            time.sleep(1)
            mensaje = None
            caducado = False
            with self.lock:
                r = self.riego
                if r is None:
                    continue
                ahora = time.time()
                caudal = random.uniform(CAUDAL_MIN, CAUDAL_MAX)           # L/min
                r["litros"] += caudal * (ahora - r["ultimo"]) / 60.0      # L
                r["ultimo"] = ahora
                mensaje = protocol.pack("TELEMETRY", self.ws_id, r["operario"],
                                        f"{caudal:.1f}", f"{r['litros']:.1f}",
                                        f"{ahora - r['inicio']:.0f}")
                caducado = (ahora - r["inicio"]) >= r["limite"]
                resumen = f"Regando ({r['operario']}): {caudal:.1f} L/min, {r['litros']:.1f} L"
            entregada = self.publicar(mensaje)
            log(resumen)
            if caducado:
                self.terminar_riego("TIEMPO")
            elif not entregada:
                self.cortar_riego_sin_central()

    def cortar_riego_sin_central(self):
        """La telemetría no llega a CENTRAL (p. ej. Kafka caído): tampoco nos
        llegaría su STOP, así que se cierra la electroválvula para no regar sin
        control. No se envía END_WATERING: CENTRAL ya da el riego por
        interrumpido al dejar de recibir telemetría (check_stalled), y un fin
        enviado al volver Kafka sería un segundo resumen."""
        with self.lock:
            r, self.riego = self.riego, None
        if r is not None:
            log(f"RIEGO CORTADO: la telemetría no llega a WM_Central (Kafka no disponible). "
                f"{r['litros']:.1f} L en {time.time() - r['inicio']:.0f} s "
                "(electroválvula CERRADA). CENTRAL lo da por interrumpido")

    def hilo_alive(self):
        """Latido cifrado: CENTRAL comprueba con él que las claves coinciden."""
        while True:
            time.sleep(INTERVALO_ALIVE)
            with self.lock:
                conectado = self.monitor_conectado
            if conectado and self._clave_en_uso():
                self.publicar(protocol.pack("ALIVE", self.ws_id))

    # --------------------------------------------------------------- MENÚ
    def menu(self):
        ayuda = ("\n  [1] Iniciar riego manual      [2] o [p] PARAR riego en curso\n"
                 "  [3] Simular / reparar avería  [4] Ver estado\n"
                 "  [5] Simular clave incorrecta / restaurarla\n"
                 "  [h] Ayuda                     [0] Salir")
        print(ayuda)
        while True:
            try:
                opcion = input("> ").strip().lower()
            except EOFError:
                log("Sin teclado (stdin cerrado): sigo sin menú. Ctrl+C para salir.")
                while True:
                    time.sleep(3600)
            except KeyboardInterrupt:
                return

            if opcion == "1":
                with self.lock:
                    mon_ok = self.monitor_conectado
                if not mon_ok:
                    print("No se puede regar: Estación AVERIADA (Monitor desconectado)")
                    continue
                dato = input(f"Duración en segundos [{DURACION_MANUAL}]: ").strip()
                try:
                    segundos = int(dato) if dato else DURACION_MANUAL
                    if segundos <= 0:
                        print("El tiempo debe ser mayor que 0")
                        continue
                except ValueError:
                    print("Número no válido")
                    continue
                # Riego manual autónomo: la estación opera sobre sí misma sin esperar a Central
                ok, motivo = self.iniciar_riego("MANUAL", segundos)
                if not ok:
                    print(f"No se puede regar: {motivo}")

            elif opcion in ("2", "p"):
                # Parada local: cierra la electroválvula y publica END_WATERING;
                # CENTRAL reenvía el resumen final al operario dueño del riego.
                if not self.terminar_riego("PARADO_EN_ESTACION"):
                    print("No hay ningún riego en curso")
            elif opcion == "3":
                self.alternar_averia()
            elif opcion == "4":
                print(f"Estación {self.ws_id}: {self.estado()} · cifrado: {self.estado_cifrado()}")
            elif opcion == "5":
                self.alternar_clave_falsa()
            elif opcion == "h":
                print(ayuda)
            elif opcion == "0":
                return
            elif opcion:
                print("Opción no válida (h = ayuda)")

    # ------------------------------------------------------------- ARRANQUE
    def arrancar(self):
        threading.Thread(target=self.hilo_monitor, daemon=True).start()
        log(f"Esperando al Monitor en {self.monitor_addr[0]}:{self.monitor_addr[1]}...")
        self.id_listo.wait()    # hasta que el Monitor nos diga el id

        self.bus.conectar(self.ws_id)
        self.bus_listo.set()
        self._vaciar_pendientes()
        threading.Thread(target=self.hilo_comandos, daemon=True).start()
        threading.Thread(target=self.hilo_riego, daemon=True).start()
        threading.Thread(target=self.hilo_alive, daemon=True).start()
        log(f"Engine de {self.ws_id} listo")
        self.menu()


def leer_direccion(texto):
    try:
        host, puerto = texto.rsplit(":", 1)
        return host, int(puerto)
    except ValueError:
        print(f"Dirección no válida: {texto} (formato ip:puerto)")
        sys.exit(1)


def main():
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(1)
    kafka = sys.argv[1]
    leer_direccion(kafka)    # solo para validar el formato
    monitor_host, monitor_port = leer_direccion(sys.argv[2])
    engine = Engine(monitor_host, monitor_port, KafkaBus(kafka))
    try:
        engine.arrancar()
    except KeyboardInterrupt:
        pass
    log("Engine detenido")


if __name__ == "__main__":
    main()