# 🌊 Water Management Network

**Sistemas Distribuidos:** Práctica no guiada de Sockets TCP, Streaming de Eventos (Apache Kafka), Colas y Arquitectura Modular.
**Release 2:** API REST (WM_Registry, API_Central, OpenWeather) y Seguridad (HTTPS/TLS, tokens, cifrado simétrico por estación, auditoría).

| Módulo | Dónde | Qué hace |
|---|---|---|
| `WM_Central` | Cloud (EC2) | Núcleo: autoriza riegos, sockets TLS con los Monitores, Kafka cifrado, panel web, auditoría |
| `WM_Registry` | Cloud (EC2) | API REST HTTPS de alta / renovación / baja de estaciones; entrega los tokens |
| `API_Central` | Cloud (EC2) | API REST HTTPS para el Front y WM_W (estado, riegos, clima, alertas, auditoría) |
| `Front` | Cloud (EC2) | Web pública (HTTPS) con el panel de control; todo lo pide a API_Central |
| `WM_W` | PC laboratorio 1 | Oficina meteorológica: OpenWeather cada 4 s y alertas a API_Central |
| `WM_FO` | PC laboratorio 1 | Operarios de campo |
| `WM_WS` (M + E) | PC laboratorio 2 | Estaciones de riego (Monitor + Engine) |

---

## 📋 Índice
1. [Visión General y Requisitos](#-visión-general-y-requisitos)
2. [Direcciones de Red y Configuración (.env)](#-direcciones-de-red-y-configuración-env)
3. [Despliegue del Servidor Central (AWS EC2)](#-despliegue-del-servidor-central-aws-ec2)
4. [Construcción de Imágenes Docker](#-construcción-de-imágenes-docker)
5. [Ejecución de Clientes (Lanzador Inteligente)](#-ejecución-de-clientes-lanzador-inteligente)
6. [Ejecución Alternativa (Manual Docker y Local)](#-ejecución-alternativa-manual-docker-y-local)
7. [Manual de Uso de las Aplicaciones](#-manual-de-uso-de-las-aplicaciones)
8. [Configuración Avanzada (`operators.txt` y `requests.txt`)](#-configuración-avanzada)
9. [Registro de Prompts de IA](#-registro-de-prompts-de-ia)

---

## ⚙️ Visión General y Requisitos

### Tecnologías Utilizadas
* **Lenguaje:** Python 3.x
* **Contenerización:** Docker Desktop
* **Mensajería & Streaming:** Apache Kafka
* **Infraestructura Cloud:** AWS EC2 (Ubuntu)

### Requisitos Previos
* **Security Group (AWS):** Abrir puertos **5000/TCP** (Sockets TLS de Central), **9092/TCP** (Kafka), **8080/TCP** (Panel Web Central), **8443/TCP** (WM_Registry), **8444/TCP** (API_Central) y **8445/TCP** (Front) habilitados a `0.0.0.0/0`.
* ⚠️ **Nota sobre Redes Universitarias (UA):** La red Wi-Fi *eduroam/UA* suele bloquear puertos no estándar (5000 / 9092). Se recomienda utilizar la red Ethernet del laboratorio o un punto de acceso móvil.

---

## 🌐 Direcciones de Red y Configuración (`.env`)

Crea o edita un archivo `.env` en la raíz del proyecto para definir el entorno:

```env
PANEL_USER=admin
PANEL_PASSWORD=SDcontraseña_
EC2_PUBLIC_IP=198.51.100.24  # IP pública del servidor AWS EC2 o 'localhost' para pruebas
# Release 2 (los mismos valores en la EC2 y en los PCs del laboratorio)
REGISTRY_API_KEY=<clave aleatoria>   # clientes de WM_Registry (Monitor, Postman)
REGISTRY_TOKEN_TTL=3600              # validez de los tokens de las WS (s)
WEATHER_API_KEY=<clave aleatoria>    # WM_W -> API_Central
OPENWEATHER_API_KEY=<tu API key>     # WM_W -> OpenWeather (solo en el PC de WM_W)
```
Claves aleatorias: `python -c "import secrets; print(secrets.token_urlsafe(24))"`. El `.env` nunca se sube a Git.

> ⚠️ **La IP pública de la EC2 cambia** cada vez que se para y arranca la instancia: actualiza `EC2_PUBLIC_IP` en todos los `.env` y relanza (`docker compose up -d` en la EC2).

### Tabla de Conexiones
| Componente | Quién se conecta | Dirección / Puerto |
|---|---|---|
| **Central Web Panel** | Navegador Web | `http://<EC2_PUBLIC_IP>:8080` |
| **Central Sockets** | Monitores WS | `<EC2_PUBLIC_IP>:5000` |
| **Kafka Broker** | Clientes externos (FO, Engine) | `<EC2_PUBLIC_IP>:9092` |
| **Kafka Interno** | Comunicación interna en Docker (EC2) | `broker:29092` |
| **WM_Registry** | Monitor WS, Postman (cabecera `X-API-Key`) | `https://<EC2_PUBLIC_IP>:8443/api/stations` |
| **API_Central** | Front, WM_W | `https://<EC2_PUBLIC_IP>:8444/api/status` |
| **Front** | Navegador Web | `https://<EC2_PUBLIC_IP>:8445` |

---

## ☁️ Despliegue del Servidor Central (AWS EC2)

> **Optimización en EC2:** En instancias `t3.micro`, habilita memoria SWAP para evitar colapsos de memoria al compilar/levantar Kafka:
> ```bash
> sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile
> sudo mkswap /swapfile && sudo swapon /swapfile
> ```

### Pasos para desplegar o actualizar el servidor Central:

```bash
# 1. Actualizar repositorio
git pull

# 2. Configurar la IP pública actual en el .env
sed -i '/^EC2_PUBLIC_IP=/d' .env
echo "EC2_PUBLIC_IP=$(curl -s ifconfig.me)" >> .env

# 3. (Solo la primera vez) Certificado TLS autofirmado: cert.pem (público) + key.pem (privado)
sh certs/generar_certs.sh
#    Copia SOLO certs/cert.pem a la carpeta certs/ de los PCs del laboratorio

# 4. Levantar servicios (broker, central, registry, api_central, front)
docker compose up -d --build
docker compose ps

# 5. Ver registros en tiempo real (Ctrl+C para salir)
docker compose logs -f central
```

---

## 🐳 Construcción de Imágenes Docker

Para generar o distribuir las imágenes de los clientes (`wm_fo`, `wm_ws_m`, `wm_ws_e`, `wm_w`):

```bash
# Construir imágenes en la máquina cliente
docker build -t wm_fo ./WM_FO               # Field Operator
docker build -t wm_ws_m ./WM_WS/WM_WS_M     # WS Monitor
docker build -t wm_ws_e ./WM_WS/WM_WS_E     # WS Engine
docker build -t wm_w ./WM_W                 # Oficina meteorológica

# (Opcional) Exportar / Cargar mediante paquete tar
docker save wm_fo wm_ws_m wm_ws_e wm_w -o wm_images.tar
docker load -i wm_images.tar
```

---

## 🚀 Ejecución de Clientes (Lanzador Inteligente)

El script `lanzar` gestiona automáticamente la detección de puertos libres (`6001+`), reutilización de IDs de instancias cerradas y asignación de terminales independientes.

### Sintaxis
* **Windows (CMD / PowerShell):** `.\lanzar.bat [CANTIDAD] <TIPO> [EXTRA]`
* **Linux / macOS / Git Bash:** `./lanzar.sh [CANTIDAD] <TIPO> [EXTRA]`

### Comandos Frecuentes
| Comando | Descripción |
|---|---|
| `.\Lanzar\lanzar.bat 10 fo` | Lanza 10 Field Operators (`FO-01` a `FO-10`) |
| `.\Lanzar\lanzar.bat fo FO-12 peticiones/prueba1.txt` | Lanza un Field Operator con ID `FO-12` y ejecuta el archivo peticiones/prueba1.txt buscado desde el path actual |
| `.\Lanzar\lanzar.bat 5 WS` | Lanza 5 Estaciones completas (10 terminales: 5 Monitores + 5 Engines) |
| `.\Lanzar\lanzar.bat WS Campello` | Lanza 1 WS completa asignando la ubicación "Campello" |
| `.\Lanzar\lanzar.bat WS WS-02 Campello` | Lanza 1 WS completa con ID `WS-02` |
| `.\Lanzar\lanzar.bat 2 monitor` | Lanza solo la parte Monitor de 2 estaciones |
| `.\Lanzar\lanzar.bat 2 engine` | Lanza solo la parte Engine (se asocia automáticamente a monitores libres) |
| `.\Lanzar\lanzar.bat w` | Lanza WM_W (ciudades editables en caliente en `WM_W/ciudades.txt`) |
| `.\Lanzar\lanzar.bat status` | Muestra el estado de las instancias activas en el equipo |
| `.\Lanzar\lanzar.bat clean` | Detiene y elimina todos los contenedores de prueba activos |

---

## 💻 Ejecución Alternativa (Manual Docker y Local)

### 1. Despliegue Manual con Docker

```bash
# Field Operator (con volumen para peticiones)
docker run -it --rm --name fo1 -v "$(pwd)/peticiones:/app/peticiones" wm_fo <EC2_PUBLIC_IP>:9092 FO-01 [requests.txt]

# Water Station 01 (Monitor en puerto 6001 + Engine)
docker run -it --rm --name ws_m1 -p 6001:6001 wm_ws_m 6001 <EC2_PUBLIC_IP>:5000 WS-01 Campello
docker run -it --rm --name ws_e1 --add-host=host.docker.internal:host-gateway wm_ws_e <EC2_PUBLIC_IP>:9092 host.docker.internal:6001
```

### 2. Ejecución Local Directa (Python - Entorno de Desarrollo)

```powershell
# Definir EC2_PUBLIC_IP=localhost en el .env antes de ejecutar:

# Monitor
python .\WM_WS\WM_WS_M\wm_ws_m.py 6001 localhost:5000 WS-01 Alicante

# Engine
python .\WM_WS\WM_WS_E\wm_ws_e.py localhost:9092 localhost:6001

# Field Operator
python .\WM_FO\wm_fo.py localhost:9092 FO-01
```

---

## ⌨️ Manual de Uso de las Aplicaciones

### 1. Field Operator (FO)
* **[1] Pedir riego a una estación:** Especifica tiempo (segundos) e ID de la estación destino.
* **[2] Ejecutar fichero de peticiones:** Ejecuta `requests.txt` por defecto o un archivo personalizado presente en la carpeta montada `/peticiones`.
* **[3] Ver estaciones:** Muestra la lista de estaciones disponibles y su estado.
* **[4] Ver último resultado de servicio:** Muestra el último mensaje recibido por Central.
* **[5] Parar mi riego en curso:** Solo el operario que tiene el riego puede pararlo.

### 2. Engine (WS)
* **[1] Iniciar riego manual:** Activa el riego indicando la duración en segundos.
* **[2] Finalizar riego:** Detiene el riego activo en el momento.
* **[3] Simular / reparar avería:** Alterna entre estado de fallo (respuestas KO) u operativo (respuestas OK) ante la Central.
* **[4] Ver estado:** Consulta el estado actual de la Estación de Agua (y del cifrado).
* **[5] Simular clave incorrecta / restaurarla:** Prueba de claves que no coinciden con CENTRAL.

### 2b. Monitor (WS)
* **[1] Alta en WM_Registry** · **[2] Renovar credenciales (token)** · **[3] Baja**
* **[4] Autenticarse en WM_Central:** Obligatorio tras una revocación de claves para recibir una clave nueva.
* **[5] Ver estado:** Registro, token, conexión con CENTRAL, cifrado y salud.

### 3. Panel Web Central (`http://<IP>:8080`)
* **Autenticación:** Usuario y contraseña definidos en `.env` desde AWS EC2.
* **Funcionalidades:** Iniciar/detener riego global, bloquear o activar estaciones, **revocar las claves** de una WS, consultar el estado de FOs y examinar la traza completa del registro de eventos del sistema.

### 4. Front (`https://<IP>:8445`)
* Panel público: estado de las WS (registro, token, activación, cifrado, localización), riegos en curso, clima y alertas de WM_W, operarios, mensajes de error y auditoría. Se refresca cada 2 s y se puede abrir en varios navegadores a la vez.
* **La primera vez** el navegador avisa del certificado autofirmado: acéptalo en el Front y en API_Central (el propio Front muestra el enlace).
* **🔐 Admin:** con el usuario y la contraseña del panel se pueden parar riegos desde el Front.

### 5. WM_W (oficina meteorológica)
* **[1] Ver clima de las WS** · **[2] Cambiar la ciudad de una WS** · **[3] Volver a la localización de alta** · **[4] Recargar `ciudades.txt`** · **[5] Cambiar API key de OpenWeather**
* También se puede editar `WM_W/ciudades.txt` (`WS-01=Oymyakon`) con WM_W en marcha. Si hace menos de 0 ºC o llueve/nieva, la WS termina su riego y queda fuera de servicio; cuando el clima es favorable se restaura.

---

## 👥 Configuración Avanzada

### Gestión de Operarios (`WM_Central/operators.txt`)
Define el listado de operarios autorizados en la Central al iniciar el sistema:
```text
# Formato: ID o ID,Nombre
FO-01,Operario Alicante
FO-02,Operario Elche
FO-03,Operario San Vicente
```
> ⚠️ **Nota:** Al arrancar o reiniciarse la Central (`docker compose restart central`), la base de datos sincronizará su estado con este fichero. No hay otra forma de inscribir/eliminar operarios en la base de datos.

### Gestión de Estaciones (`WM_Central/stations.txt`)
> **Release 2:** las estaciones autorizadas son las dadas de alta en **WM_Registry** (menú del Monitor o Postman). Este fichero ya solo lo usa el lanzador para proponer una ubicación por defecto.

Ubicaciones por defecto para el lanzador:
```text
# Formato: ID o ID,Ubicacion
WS-01,Campello
WS-02,Retiro
WS-03,San Juan
```

### Fichero de Peticiones (`requests.txt`)
Permite automatizar secuencias de riego. Cada línea especifica una orden de la forma `ESTACIÓN#SEGUNDOS`:
```text
// Formato: WS-ID#Duracion
WS-01#10
WS-02#5
WS-01#8
```
> ⚠️ **Nota:** `lanzar` monta automáticamente una carpeta `peticiones/` de tu equipo con los Field Operators. Así, podrás crear dentro de ella tantos `requests.txt` como desees para automatizar procesos. Si usas un método manual de despliegue, deberás asignarla como se ha especificado anteriormente.

---

## 📁 Registro de Prompts de IA

En cumplimiento con la normativa de la asignatura, el historial completo de consultas y soporte mediante Inteligencia Artificial utilizado durante la arquitectura y desarrollo de este proyecto se encuentra documentado en la carpeta `/prompts`.