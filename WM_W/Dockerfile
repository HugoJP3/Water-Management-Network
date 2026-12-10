FROM python:3.12-slim

WORKDIR /app

# Solo biblioteca estándar (urllib + ssl): no hay requirements
COPY . .

ENV PYTHONUNBUFFERED=1

# ciudades.txt y cert.pem se montan desde el PC (ver lanzadores): así se
# pueden editar las ciudades en caliente sin reconstruir la imagen.
ENTRYPOINT ["python", "wm_w.py"]
