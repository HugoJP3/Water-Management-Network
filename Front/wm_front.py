"""
wm_front.py  (Front) - Servidor de la web pública del panel (Release 2).

Solo sirve ficheros estáticos (static/index.html, app.js, style.css) por
HTTPS. TODA la información la obtiene el navegador pidiéndosela a API_Central
(ver static/app.js): este servidor no toca la BD ni habla con CENTRAL.
Por eso se puede abrir en tantos navegadores a la vez como se quiera.

Uso:
    python wm_front.py [--port 8445] [--cert certs/cert.pem] [--key certs/key.pem]

Variables de entorno:
    API_CENTRAL_URL   dirección pública de API_Central, p. ej. https://1.2.3.4:8444
                      Si no se da, el navegador usa la misma IP que el Front y
                      el puerto 8444 (así no hay que cambiar nada cuando cambia
                      la IP de la EC2).
"""
import argparse
import json
import os
import ssl
import sys
from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

STATIC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
API_URL = os.environ.get("API_CENTRAL_URL", "")
FICHEROS = {"/": "index.html", "/index.html": "index.html",
            "/app.js": "app.js", "/style.css": "style.css"}


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=STATIC, **kwargs)

    def log_message(self, fmt, *args):      # sin una línea por cada petición
        pass

    def end_headers(self):
        # Cabeceras de seguridad: la página solo ejecuta nuestro JS y solo
        # puede conectarse por HTTPS (a API_Central)
        self.send_header("Content-Security-Policy",
                         "default-src 'self'; connect-src 'self' https:; "
                         "img-src 'self' data:; frame-ancestors 'none'")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def do_GET(self):
        ruta = self.path.split("?")[0]
        if ruta == "/config.js":
            cuerpo = f"window.WM_API = {json.dumps(API_URL)};\n".encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript; charset=utf-8")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)
            return
        if ruta not in FICHEROS:          # solo servimos nuestros ficheros
            self.send_error(404, "No encontrado")
            return
        self.path = "/" + FICHEROS[ruta]
        super().do_GET()


def main():
    parser = argparse.ArgumentParser(description="Front web de Water Management (HTTPS)")
    parser.add_argument("--port", type=int, default=int(os.environ.get("FRONT_PORT", 8445)))
    parser.add_argument("--cert", default=os.environ.get("TLS_CERT", "certs/cert.pem"))
    parser.add_argument("--key", default=os.environ.get("TLS_KEY", "certs/key.pem"))
    args = parser.parse_args()
    for f in (args.cert, args.key):
        if not os.path.exists(f):
            sys.exit(f"ERROR: no existe {f}. Genera el certificado con certs/generar_certs.sh")

    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    contexto.load_cert_chain(args.cert, args.key)

    # ThreadingHTTPServer: un hilo por petición (varios navegadores a la vez)
    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    server.socket = contexto.wrap_socket(server.socket, server_side=True)
    print(f"[{datetime.now():%H:%M:%S}] Front en https://0.0.0.0:{args.port} "
          f"(API_Central: {API_URL or 'misma IP, puerto 8444'})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
