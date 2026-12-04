#!/bin/sh
# Genera el certificado AUTOFIRMADO (y su clave privada) que usan los
# servicios cloud con TLS (WM_Registry por HTTPS; más adelante CENTRAL).
# Es el mismo comando del tutorial de la asignatura, con -keyout y -out
# separados para no mezclar la clave privada con el certificado público.
#
#   cert.pem -> certificado PÚBLICO: se puede copiar a los PCs del laboratorio
#               para que los clientes verifiquen que hablan con nuestro servidor.
#   key.pem  -> clave PRIVADA: solo en el servidor. NUNCA se sube a GitHub.
#
# Uso (en la EC2, desde la raíz del repositorio):  sh certs/generar_certs.sh
cd "$(dirname "$0")"
openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
    -keyout key.pem -out cert.pem \
    -subj "/C=ES/ST=Alicante/L=Alicante/O=UA-SD Water Management/CN=wm-cloud"
chmod 600 key.pem
chmod 644 cert.pem
echo "Certificado generado: certs/cert.pem (público) y certs/key.pem (privado)"
