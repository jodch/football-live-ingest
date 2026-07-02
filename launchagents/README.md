# LaunchAgents — setup de infraestructura local (macOS)

Los LaunchAgents son el mecanismo de macOS (`launchd`) para arrancar procesos automáticamente cuando el usuario inicia sesión y mantenerlos vivos si crashean. Este proyecto usa cuatro servicios, cada uno con su plist.

## Prerrequisitos generales

- macOS con una sesión de usuario que arranque automáticamente (o que alguien inicie manualmente)
- Todos los servicios se instalan **solo para el usuario actual** (`~/Library/LaunchAgents/`)

---

## 1. MongoDB Community (obligatorio)

El único almacenamiento del pipeline. Se instala manualmente para tener control total del directorio de datos.

**Instalación:**
```bash
# Descargar MongoDB Community desde https://www.mongodb.com/try/download/community
# Versión usada en este proyecto: 7.0.34

mkdir -p ~/mongodb/{bin,data,logs}
# Extraer el .tgz y copiar los binarios a ~/mongodb/bin/
# También instalar mongosh y mongodb-database-tools (mongodump/mongorestore)
```

**Configuración mínima** — crear `~/mongodb/mongod.conf`:
```yaml
storage:
  dbPath: /Users/YOUR_USERNAME/mongodb/data

net:
  port: 27017
  bindIp: 127.0.0.1   # solo localhost, sin auth

systemLog:
  destination: file
  path: /Users/YOUR_USERNAME/mongodb/logs/mongod.log
  logAppend: true
```

**LaunchAgent:**
1. Copiar `dev.YOUR_LABEL.mongodb.plist` a `~/Library/LaunchAgents/`
2. Reemplazar `YOUR_USERNAME` con tu usuario (`whoami`) y `YOUR_LABEL` con tu identificador (ej. `dev`)
3. Ajustar la ruta del binario si instalaste con Homebrew (`/opt/homebrew/bin/mongod`)
4. Cargar:
```bash
launchctl load ~/Library/LaunchAgents/dev.YOUR_LABEL.mongodb.plist
```

**Verificar:**
```bash
launchctl list | grep mongodb   # columna 2 debe ser 0 (sin error)
mongosh --eval "db.adminCommand('ping')"
```

---

## 2. mundial-ingest (obligatorio)

El proceso de ingesta WebSocket. Requiere MongoDB corriendo y el archivo `.env` con `BSD_TOKEN`.

**Prerrequisitos:**
- Node.js v22+ via [nvm](https://github.com/nvm-sh/nvm)
- `npm install` ejecutado en el directorio del proyecto

```bash
# Instalar nvm si no lo tenés
curl -o- https://raw.githubusercontent.com/nvm-sh/nvm/v0.40.1/install.sh | bash
nvm install 22
nvm use 22

# Instalar dependencias del proyecto
cd ~/Documents/mundial-ingest
npm install
```

**Obtener el path absoluto de node** (los LaunchAgents no heredan el PATH del shell):
```bash
which node
# Ejemplo: /Users/YOUR_USERNAME/.nvm/versions/node/v22.22.3/bin/node
```

**LaunchAgent:**
1. Copiar `dev.YOUR_LABEL.mundial-ingest.plist` a `~/Library/LaunchAgents/`
2. Reemplazar `YOUR_USERNAME`, `YOUR_LABEL` y `vX.X.X` con tus valores reales
3. Crear el directorio de logs si no existe: `mkdir -p ~/Documents/mundial-ingest/logs`
4. Cargar:
```bash
launchctl load ~/Library/LaunchAgents/dev.YOUR_LABEL.mundial-ingest.plist
```

**Verificar:**
```bash
launchctl list | grep mundial-ingest
tail -f ~/Documents/mundial-ingest/logs/ingest.stdout.log
```

**Logs útiles:**
```bash
# Solo watcher (suscripciones, rotación de slots)
tail -f logs/ingest.stdout.log | grep --line-buffered -E '\[watcher\]|\[auto\]'

# Solo eventos en vivo (score, tiempo, commentary)
tail -f logs/ingest.stdout.log | grep --line-buffered -v -E '\[watcher\]|\[auto\]'
```

---

## 3. Cloudflare Tunnel (opcional — solo si usás n8n expuesto a internet)

Expone n8n bajo un dominio propio con SSL sin abrir puertos en el router.

**Prerrequisitos:**
- Cuenta en [Cloudflare](https://cloudflare.com) con un dominio gestionado ahí
- `cloudflared` instalado: `brew install cloudflared`

**Setup del túnel (una sola vez):**
```bash
cloudflared tunnel login           # abre el browser para autenticar
cloudflared tunnel create YOUR_TUNNEL_NAME
# Anota el UUID del túnel que muestra el comando

# Configurar el túnel para apuntar a n8n local
# Crear ~/.cloudflared/config.yml:
```

```yaml
tunnel: YOUR_TUNNEL_UUID
credentials-file: /Users/YOUR_USERNAME/.cloudflared/YOUR_TUNNEL_UUID.json

ingress:
  - hostname: YOUR_N8N_DOMAIN
    service: http://localhost:5678
  - service: http_status:404
```

```bash
# Crear el registro DNS en Cloudflare
cloudflared tunnel route dns YOUR_TUNNEL_NAME YOUR_N8N_DOMAIN
```

**LaunchAgent:**
1. Copiar `dev.YOUR_LABEL.cloudflared.plist` a `~/Library/LaunchAgents/`
2. Reemplazar `YOUR_USERNAME`, `YOUR_LABEL` y `YOUR_TUNNEL_NAME`
3. Cargar:
```bash
launchctl load ~/Library/LaunchAgents/dev.YOUR_LABEL.cloudflared.plist
```

---

## 4. n8n (opcional — alerting y automatizaciones)

Self-hosted automation para monitoreo del ingest, backups y alertas por Telegram.

**Instalación:**
```bash
npm install -g n8n
mkdir -p ~/.n8n/logs
```

**LaunchAgent:**
1. Copiar `dev.YOUR_LABEL.n8n.plist` a `~/Library/LaunchAgents/`
2. Reemplazar `YOUR_USERNAME`, `YOUR_LABEL`, `vX.X.X` y `YOUR_N8N_DOMAIN`
3. Si no usás Cloudflare, podés sacar `N8N_EDITOR_BASE_URL` y `WEBHOOK_URL`
4. Cargar:
```bash
launchctl load ~/Library/LaunchAgents/dev.YOUR_LABEL.n8n.plist
```

Acceso local: `http://localhost:5678`

---

## Gestión general

```bash
# Ver todos los servicios del proyecto
launchctl list | grep YOUR_LABEL

# Reiniciar un servicio
launchctl unload ~/Library/LaunchAgents/dev.YOUR_LABEL.SERVICIO.plist
launchctl load  ~/Library/LaunchAgents/dev.YOUR_LABEL.SERVICIO.plist

# Ver si hay errores (columna 2 distinta de 0 = crash)
launchctl list | grep YOUR_LABEL
```

> **Nota operativa:** no reiniciar la máquina durante ventanas de partido activo. Un reinicio cuesta ~3 minutos de datos (~6 frames livedata + ~4 event). El LaunchAgent relanza todo automáticamente después del boot.
