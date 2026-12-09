FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PYTHONUNBUFFERED=1
ENV WM_DB_PATH=/data/wm_central.db

EXPOSE 8444

# El certificado NO va dentro de la imagen: se monta en /certs (ver compose.yml)
CMD ["python", "api_central.py", "--port", "8444", "--cert", "/certs/cert.pem", "--key", "/certs/key.pem"]
