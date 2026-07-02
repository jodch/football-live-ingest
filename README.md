# mundial-ingest

Pipeline de ingesta WebSocket para el **Mundial 2026 Open Dataset** — trabajo integrador de la Diplomatura en IA (UBA).

Conecta a la API de BSD vía WebSocket, captura frames en tiempo real (snapshots de estado cada ~30 s + posiciones y situaciones cada ~5 s) y los escribe verbatim en MongoDB local. Un segundo WebSocket al endpoint `/live/football/` captura también los frames de acción (`action`). El módulo Watcher gestiona las suscripciones automáticamente: siempre tiene los próximos 10 partidos del calendario suscritos y rota al liberar un slot.

## Stack

| Componente | Versión | Rol |
|---|---|---|
| Node.js (ESM) | v22+ | Runtime del pipeline |
| MongoDB Community | 7.0+ | Almacenamiento crudo (`mundial-raw`) |
| BSD WebSocket | — | Fuente de datos primaria |
| macOS LaunchAgents | — | Autostart y KeepAlive de servicios |

## Quickstart

### Prerrequisitos

- Node.js v22+ via [nvm](https://github.com/nvm-sh/nvm)
- MongoDB corriendo localmente en `localhost:27017`
- Token de API de BSD ([sports.bzzoiro.com](https://sports.bzzoiro.com))

### Setup

```bash
git clone <repo>
cd mundial-ingest
npm install
cp .env.example .env   # completar BSD_TOKEN
```

**`.env` necesario:**
```
BSD_TOKEN=tu_token_aqui
MONGO_URI=mongodb://127.0.0.1:27017   # opcional, este es el default
DB_WC_RAW=mundial-raw                 # opcional, este es el default
```

### Correr manualmente

```bash
# Modo watcher: suscripciones automáticas según el calendario
node ingest.mjs

# Modo manual: event_ids específicos
node ingest.mjs 8287 8288
```

### Correr como servicio (macOS, recomendado)

Ver [`launchagents/README.md`](launchagents/README.md) para configurar el LaunchAgent que arranca el proceso al login y lo mantiene vivo.

## Scripts disponibles

| Script | Uso |
|---|---|
| `node ingest.mjs` | Pipeline principal (watcher + WebSocket) |
| `node fetch-stats.mjs <event_id> [...]` | Fetcha stats post-partido manualmente para uno o más event_ids |
| `node snapshot-squads.mjs <pre\|weekly\|post>` | Snapshot de planteles completos (1.444 jugadores en el snapshot PRE) |

## Arquitectura

```
BSD WebSocket (event ~30s)  ──┐
BSD WebSocket (livedata ~5s) ─┤── ingest.mjs ──┬── MongoDB mundial-raw
BSD WebSocket (action)      ──┘                 │     ├── event
                                                │     ├── livedata
Watcher (calendar API + fallback)               │     ├── fulldata
  └── suscribe/desuscribe los 10 próximos ──────┘     ├── post-match-stats
                                                       ├── post-match-incidents
BSD REST API (post-match bundle)                       ├── post-match-details
  └── stats, incidents, details ──────────────────────┘
```

**Capas de datos en `mundial-raw`:**

| Colección | Qué contiene | Cadencia |
|---|---|---|
| `event` | Snapshot de estado: score, equipos, 46 stats acumuladas | ~30 s |
| `livedata` | Coordenadas, situación, commentary | ~5 s |
| `fulldata` | Frames del endpoint `/live/football/` (event + livedata + action) | mixto |
| `post-match-stats` | Stats finales + shotmap + xG por minuto vía REST | post-partido |
| `post-match-incidents` | Log de incidencias vía REST | post-partido |
| `post-match-details` | Detalle del partido (clima, árbitro, asistencia) vía REST | post-partido |
| `jugadores-raw` | Snapshot de planteles (pre / weekly / post) | 3 momentos |

Todos los documentos siguen el mismo envelope:
```js
{
  _id: "<event_id>_<received_at>",  // dedup natural en reconexiones
  source: "bsd",
  channel: "event" | "livedata" | ...,
  event_id: 8287,
  received_at: "2026-06-11T19:00:00.000Z",
  payload: { ...frame verbatim... }
}
```

La capa cruda es **append-only**: nunca se edita ni borra. El dataset curado se construye aparte (KNIME) transformando esta capa.

## Resiliencia

- Backoff exponencial 1 s → 30 s con jitter en reconexiones
- Ping cada 25 s + silence timeout de 60 s (fuerza reconexión)
- Deduplicación por `_id`: los ~30 frames que BSD replaya al resuscribir rebotan silenciosamente (error 11000)
- LaunchAgent con `KeepAlive` y `ThrottleInterval 10s`: relanza automáticamente si el proceso muere
- Watcher stateless: al reiniciar, deriva el estado deseado del calendario y la hora actual sin necesitar estado persistido

Downtime medido en pruebas reales: ~3 minutos por reinicio del Mac (~6 livedata + ~4 event perdidos). Cobertura esperada sin reinicios: >99%.

## Logs

```bash
# Todos los logs en vivo
tail -f logs/ingest.stdout.log

# Solo watcher (suscripciones, rotación)
tail -f logs/ingest.stdout.log | grep --line-buffered -E '\[watcher\]|\[auto\]'

# Solo eventos en vivo (score, tiempo, commentary)
tail -f logs/ingest.stdout.log | grep --line-buffered -v -E '\[watcher\]|\[auto\]'
```

## Infraestructura de soporte (opcional)

Para correr el pipeline 24/7 en una Mac local se usa:

- **MongoDB como servicio**: LaunchAgent que arranca `mongod` al login
- **n8n** (self-hosted): alerting vía Telegram + workflow de backup diario a Google Drive
- **Cloudflare Tunnel**: expone n8n bajo dominio propio con SSL sin abrir puertos

Ver [`launchagents/`](launchagents/) para los templates de configuración.

## Contexto del proyecto

Dataset de time-series del Mundial 2026 pensado para publicación abierta en Kaggle/HuggingFace. La fuente de verdad del diseño, las decisiones de arquitectura y el plan de validación están en el documento maestro v4 (no incluido en el repo por su tamaño).

La publicación del dataset queda condicionada a obtener confirmación escrita de BSD sobre el uso de sus datos.
