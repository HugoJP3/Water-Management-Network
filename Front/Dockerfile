FROM python:3.12-slim

WORKDIR /app

# Solo biblioteca estándar (http.server + ssl): no hay requirements
COPY . .

ENV PYTHONUNBUFFERED=1

EXPOSE 8445

# El certificado NO va dentro de la imagen: se monta en /certs (ver compose.yml)
CMD ["python", "wm_front.py", "--port", "8445", "--cert", "/certs/cert.pem", "--key", "/certs/key.pem"]
