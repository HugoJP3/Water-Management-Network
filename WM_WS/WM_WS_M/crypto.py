"""
crypto.py - Cifrado simétrico de los mensajes entre WM_Central y las WS.

Este mismo fichero lo usan CENTRAL, el Monitor y el Engine (cada módulo
tiene su copia, igual que protocol.py). Si se cambia, cambiarlo en todas.

ALGORITMO: Fernet (biblioteca `cryptography`).
  - Cifra con AES-128 en modo CBC (clave de cifrado de 128 bits).
  - Firma cada mensaje con HMAC-SHA256 (otra clave de 128 bits): la clave
    Fernet son 32 bytes = 16 para AES + 16 para HMAC, en Base64.
  - Cada mensaje lleva un IV aleatorio, así que dos mensajes iguales dan
    cifrados distintos (un espía no ve patrones).
  - Lleva la marca de tiempo de creación.
  Por qué Fernet y no "AES a secas": es cifrado AUTENTICADO. Si alguien
  modifica un mensaje en el camino (MITM) o se usa una clave distinta, el
  HMAC no cuadra y decrypt() falla: no se acepta nada manipulado y se
  detecta al instante que las claves no coinciden. Además la API es
  sencilla, lo que evita errores típicos (reutilizar el IV, olvidar la firma).

CLAVES: una distinta por estación, generada por CENTRAL al autenticarla y
entregada al Monitor dentro del canal TLS. Nunca están en el código.

SOBRE KAFKA: los topics ws-commands y ws-telemetry los comparten todas las
WS, así que cada mensaje va en un "sobre":
        WS-01#<mensaje cifrado>
El id va en claro solo para saber con qué clave descifrar (y que cada
Engine sepa qué mensajes son suyos). Todo el contenido va cifrado.
"""
from cryptography.fernet import Fernet, InvalidToken


class CryptoError(Exception):
    """No se puede descifrar: clave incorrecta o mensaje manipulado."""


def generate_key() -> str:
    """Clave nueva aleatoria (32 bytes en Base64 URL-safe, 44 caracteres)."""
    return Fernet.generate_key().decode("ascii")


def encrypt(key: str, text: str) -> str:
    return Fernet(key.encode("ascii")).encrypt(text.encode("utf-8")).decode("ascii")


def decrypt(key: str, token: str) -> str:
    try:
        return Fernet(key.encode("ascii")).decrypt(token.encode("ascii")).decode("utf-8")
    except (InvalidToken, ValueError, UnicodeError) as e:
        raise CryptoError("mensaje no comprensible (clave incorrecta o manipulado)") from e


def wrap(ws_id: str, key: str, text: str) -> str:
    """Sobre para Kafka:  WS-01#<cifrado>"""
    return f"{ws_id}#{encrypt(key, text)}"


def unwrap(envelope: str):
    """Devuelve (ws_id, cifrado). Lanza CryptoError si no tiene forma de sobre."""
    ws_id, sep, token = envelope.partition("#")
    if not sep or not ws_id or not token:
        raise CryptoError("mensaje sin formato de sobre cifrado")
    return ws_id, token
