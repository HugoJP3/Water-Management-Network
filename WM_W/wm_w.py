"""
wm_w.py  (WM_W - Weather Control Office) - Oficina meteorológica (Release 2).

Cada 4 segundos:
  1. Pide a API_Central la lista de estaciones (WS) y su localización.
  2. Para cada WS decide la ciudad: la de ciudades.txt si se ha cambiado a
     mano (simulación), o si no la localización con la que se dio de alta.
  3. Consulta el clima actual de cada ciudad en OpenWeather (Current weather data).
  4. Si la temperatura baja de 0 ºC o llueve/nieva -> ALERTA para esa WS.
     Se lo comunica a WM_Central a través de API_Central (PUT /api/weather/<id>).
     Cuando el clima vuelve a ser favorable, envía la cancelación (alert=false).

Las ciudades se pueden cambiar EN CALIENTE (sin reiniciar nada):
  - desde el menú (opción [2]), o
  - editando ciudades.txt (líneas  WS-01=Oymyakon): se relee si cambia.

Uso:
    python wm_w.py --api https://<IP_EC2>:8444 [--cert certs/cert.pem] [--ciudades ciudades.txt]

Variables de entorno (en el .env, nunca en el código):
    OPENWEATHER_API_KEY   API key gratuita de OpenWeather
    WEATHER_API_KEY       clave para que API_Central acepte nuestros avisos
    API_CENTRAL_ADDR      alternativa a --api
"""
import argparse
import json
import os
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime

INTERVALO = 4            # segundos entre consultas (lo pide el enunciado)
TIMEOUT = 5
OWM_URL = "https://api.openweathermap.org/data/2.5/weather"
# Condiciones de OpenWeather ("weather"[0]["main"]) en las que no se riega
LLUVIA = {"Rain": "Lluvia", "Drizzle": "Llovizna", "Thunderstorm": "Tormenta", "Snow": "Nieve"}


def log(texto):
    print(f"\n[{datetime.now():%H:%M:%S}] {texto}", flush=True)


class ErrorClima(Exception):
    """No se ha podido obtener el clima (red, API key, ciudad...)."""


class OficinaClima:
    def __init__(self, args):
        self.api = args.api.rstrip("/")
        self.fichero = args.ciudades
        self.owm_key = os.environ.get("OPENWEATHER_API_KEY", "")
        self.api_key = os.environ.get("WEATHER_API_KEY", "")
        self.lock = threading.Lock()
        self.parar = threading.Event()

        # HTTPS hacia API_Central: solo confiamos en NUESTRO certificado
        # (pinning). Sin comprobar el nombre porque la IP de la EC2 cambia.
        self.ctx_api = ssl.create_default_context(cafile=args.cert)
        self.ctx_api.check_hostname = False
        if hasattr(ssl, "VERIFY_X509_STRICT"):
            self.ctx_api.verify_flags &= ~ssl.VERIFY_X509_STRICT
        # HTTPS hacia OpenWeather: certificados normales de Internet
        self.ctx_owm = ssl.create_default_context()

        self.ciudades = {}          # WS-01 -> ciudad puesta a mano (ciudades.txt)
        self.mtime = None
        self.estaciones = {}        # WS-01 -> localización (de API_Central)
        self.clima = {}             # WS-01 -> dict con el último clima conocido
        self.alertas = {}           # WS-01 -> True/False (último estado mostrado)
        self.error_owm = None       # último error con OpenWeather (para no repetirlo)
        self.api_caida = False

    # ------------------------------------------------------- ciudades.txt
    def cargar_ciudades(self, forzar=False):
        """Relee ciudades.txt si ha cambiado (así se puede editar en caliente)."""
        try:
            mtime = os.path.getmtime(self.fichero)
        except OSError:
            mtime = None
        if not forzar and mtime == self.mtime:
            return
        nuevas = {}
        if mtime is not None:
            with open(self.fichero, encoding="utf-8") as f:
                for n, linea in enumerate(f, 1):
                    linea = linea.strip()
                    if not linea or linea.startswith("#"):
                        continue
                    ws, sep, ciudad = linea.partition("=")
                    if not sep or not ws.strip() or not ciudad.strip():
                        log(f"ciudades.txt línea {n} ignorada (formato WS-01=Ciudad): {linea}")
                        continue
                    nuevas[ws.strip().upper()] = ciudad.strip()
        with self.lock:
            cambio = nuevas != self.ciudades
            self.ciudades, self.mtime = nuevas, mtime
        if cambio and self.mtime is not None:
            log(f"Ciudades cargadas de {self.fichero}: "
                + (", ".join(f"{w}={c}" for w, c in sorted(nuevas.items())) or "(ninguna)"))

    def guardar_ciudades(self):
        with self.lock:
            datos = dict(self.ciudades)
        with open(self.fichero, "w", encoding="utf-8") as f:
            f.write("# Ciudad de cada WS para WM_W (formato WS-01=Ciudad).\n"
                    "# Las WS que no aparecen usan la localización con la que se dieron de alta.\n"
                    "# Se puede editar con WM_W en marcha: se relee cada 4 segundos.\n")
            for ws, ciudad in sorted(datos.items()):
                f.write(f"{ws}={ciudad}\n")
        self.mtime = os.path.getmtime(self.fichero)

    def ciudad_de(self, ws):
        with self.lock:
            return self.ciudades.get(ws) or self.estaciones.get(ws)

    # ------------------------------------------------------- API_Central
    def _api(self, metodo, ruta, cuerpo=None):
        datos = json.dumps(cuerpo).encode() if cuerpo is not None else None
        req = urllib.request.Request(self.api + ruta, data=datos, method=metodo,
                                     headers={"Content-Type": "application/json",
                                              "X-API-Key": self.api_key})
        with urllib.request.urlopen(req, context=self.ctx_api, timeout=TIMEOUT) as r:
            return json.load(r)

    def leer_estaciones(self):
        lista = self._api("GET", "/api/stations")
        with self.lock:
            self.estaciones = {s["id"]: s["location"] for s in lista}

    # --------------------------------------------------------- OpenWeather
    def consultar(self, ciudad):
        """Clima actual de una ciudad -> (temp, condición, alerta, motivo)."""
        if not self.owm_key:
            raise ErrorClima("Falta OPENWEATHER_API_KEY (en el .env o con la opción [5])")
        q = urllib.parse.urlencode({"q": ciudad, "appid": self.owm_key,
                                    "units": "metric", "lang": "es"})
        try:
            with urllib.request.urlopen(f"{OWM_URL}?{q}", context=self.ctx_owm,
                                        timeout=TIMEOUT) as r:
                d = json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 401:
                raise ErrorClima("API key de OpenWeather no válida") from e
            if e.code == 404:
                raise ErrorClima(f"Ciudad '{ciudad}' no encontrada en OpenWeather") from e
            if e.code == 429:       # plan gratuito: 60 llamadas/min -> máximo 4 ciudades cada 4 s
                raise ErrorClima("Límite de llamadas de OpenWeather superado "
                                 "(plan gratuito: máximo 4 ciudades distintas)") from e
            raise ErrorClima(f"OpenWeather respondió HTTP {e.code}") from e
        except (urllib.error.URLError, OSError, ValueError) as e:
            raise ErrorClima("Imposible acceder al clima. Conexión con OpenWeather "
                             "no disponible.") from e

        temp = float(d["main"]["temp"])                 # "main": {"temp": ...}
        principal = d["weather"][0]["main"] if d.get("weather") else ""
        descripcion = d["weather"][0].get("description", "") if d.get("weather") else ""
        if temp < 0:
            return temp, descripcion, True, f"Helada ({temp:.1f} ºC)"
        if principal in LLUVIA:
            return temp, descripcion, True, f"{LLUVIA[principal]} ({descripcion})"
        return temp, descripcion, False, f"Favorable ({descripcion})"

    # ------------------------------------------------------------ bucle
    def ciclo(self):
        self.cargar_ciudades()
        try:
            self.leer_estaciones()
            if self.api_caida:
                log("Conexión con API_Central restablecida")
            self.api_caida = False
        except Exception as e:
            if not self.api_caida:
                log(f"ERROR: Imposible conectar con API_Central ({e}). "
                    "Sigo consultando el clima y reintento cada 4 s.")
            self.api_caida = True

        with self.lock:
            estaciones = sorted(self.estaciones)
        cache, errores = {}, []
        for ws in estaciones:
            ciudad = self.ciudad_de(ws)
            if ciudad not in cache:
                try:
                    cache[ciudad] = self.consultar(ciudad)
                except ErrorClima as e:
                    cache[ciudad] = e
            res = cache[ciudad]
            if isinstance(res, ErrorClima):
                errores.append(str(res))
                continue
            temp, desc, alerta, motivo = res
            with self.lock:
                self.clima[ws] = {"ciudad": ciudad, "temp": temp, "desc": desc,
                                  "alerta": alerta, "motivo": motivo,
                                  "hora": datetime.now().strftime("%H:%M:%S")}
                anterior = self.alertas.get(ws)
                self.alertas[ws] = alerta
            if anterior != alerta:
                log((f"ALERTA CLIMÁTICA en {ws} ({ciudad}): {motivo}. Se notifica a WM_Central"
                     if alerta else
                     f"{ws} ({ciudad}): clima favorable ({temp:.1f} ºC)"
                     + (". Se notifica la CANCELACIÓN de la alerta" if anterior else "")))
            # Se envía en cada ciclo (no solo al cambiar): así, si API_Central
            # estuvo caída, al volver recibe el estado actual sin perder alertas.
            try:
                self._api("PUT", f"/api/weather/{ws}",
                          {"city": ciudad, "alert": alerta, "reason": motivo, "temp": temp})
            except Exception:
                pass        # ya avisado arriba como API_Central caída

        # Errores con OpenWeather: se muestran una vez (no cada 4 s)
        error = "; ".join(sorted(set(errores))) or None
        if error != self.error_owm:
            log(f"ERROR: {error}" if error else "Conexión con OpenWeather correcta")
            self.error_owm = error
        try:
            self._api("PUT", "/api/weather-office",
                      {"ok": error is None,
                       "message": error or f"Consultando el clima de {len(estaciones)} WS cada {INTERVALO} s"})
        except Exception:
            pass

    def bucle(self):
        while not self.parar.is_set():
            inicio = time.time()
            try:
                self.ciclo()
            except Exception as e:          # nunca se cae el hilo del clima
                log(f"ERROR inesperado en el ciclo del clima: {e}")
            self.parar.wait(max(0.0, INTERVALO - (time.time() - inicio)))

    # -------------------------------------------------------------- menú
    def mostrar(self):
        with self.lock:
            estaciones, clima, propias = dict(self.estaciones), dict(self.clima), dict(self.ciudades)
        if not estaciones:
            print("  No hay estaciones (o API_Central no responde).")
        for ws in sorted(estaciones):
            c = clima.get(ws)
            origen = "manual" if ws in propias else "alta"
            if c:
                estado = "⚠ ALERTA" if c["alerta"] else "OK"
                print(f"  {ws}: {c['ciudad']} ({origen}) · {c['temp']:.1f} ºC · {c['desc']} · "
                      f"{estado}: {c['motivo']} · {c['hora']}")
            else:
                print(f"  {ws}: {self.ciudad_de(ws)} ({origen}) · sin datos todavía")
        if self.error_owm:
            print(f"  Último error: {self.error_owm}")

    def menu(self):
        ayuda = ("\n  [1] Ver clima de las WS          [2] Cambiar la ciudad de una WS\n"
                 "  [3] Volver a la localización de alta  [4] Recargar ciudades.txt\n"
                 "  [5] Cambiar API key de OpenWeather    [h] Ayuda   [0] Salir")
        print(ayuda)
        while True:
            try:
                op = input("> ").strip().lower()
            except EOFError:
                log("Sin teclado (stdin cerrado): sigo sin menú. Ctrl+C para salir.")
                self.parar.wait()
                return
            except KeyboardInterrupt:
                return
            if op == "1":
                self.mostrar()
            elif op == "2":
                ws = input("Estación (p. ej. WS-01): ").strip().upper()
                ciudad = input("Nueva ciudad (p. ej. Oymyakon, Reykjavik, Alicante): ").strip()
                if not ws or not ciudad or "=" in ciudad:
                    print("Datos no válidos")
                    continue
                with self.lock:
                    self.ciudades[ws] = ciudad
                self.guardar_ciudades()
                log(f"{ws} -> ciudad cambiada a {ciudad} (se aplica en el próximo ciclo, 4 s)")
            elif op == "3":
                ws = input("Estación: ").strip().upper()
                with self.lock:
                    quitada = self.ciudades.pop(ws, None)
                if quitada:
                    self.guardar_ciudades()
                    log(f"{ws} vuelve a usar la localización de su alta")
                else:
                    print("Esa WS no tenía ciudad manual")
            elif op == "4":
                self.cargar_ciudades(forzar=True)
                log("ciudades.txt recargado")
            elif op == "5":
                k = input("Nueva API key de OpenWeather: ").strip()
                if k:
                    self.owm_key = k
                    log("API key de OpenWeather actualizada (solo en memoria)")
            elif op in ("h", "?"):
                print(ayuda)
            elif op == "0":
                return
            elif op:
                print("Opción no válida (h = ayuda)")

    def arrancar(self):
        log(f"WM_W: API_Central en {self.api}; ciudades en {self.fichero}; "
            f"consulta a OpenWeather cada {INTERVALO} s")
        if not self.api_key:
            log("AVISO: falta WEATHER_API_KEY: API_Central rechazará los avisos")
        self.cargar_ciudades(forzar=True)
        threading.Thread(target=self.bucle, daemon=True).start()
        try:
            self.menu()
        finally:
            self.parar.set()
            log("WM_W detenido")


def main():
    p = argparse.ArgumentParser(description="WM_W - Weather Control Office")
    p.add_argument("--api", default=os.environ.get("API_CENTRAL_ADDR"),
                   help="URL de API_Central, p. ej. https://1.2.3.4:8444")
    p.add_argument("--cert", default=os.environ.get("TLS_CERT", "certs/cert.pem"),
                   help="certificado del proyecto (para verificar API_Central)")
    p.add_argument("--ciudades", default="ciudades.txt")
    args = p.parse_args()
    if not args.api:
        p.error("indica --api https://<IP>:8444 (o API_CENTRAL_ADDR)")
    if not args.api.startswith("https://"):
        args.api = "https://" + args.api
    if not os.path.exists(args.cert):
        p.error(f"no existe el certificado {args.cert} (copia cert.pem de la EC2)")
    OficinaClima(args).arrancar()


if __name__ == "__main__":
    main()
