import "dotenv/config";
import { WebSocket } from "ws";
import { MongoClient } from "mongodb";
import { createWatcher } from "./watcher.mjs";

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------
const BSD_TOKEN = process.env.BSD_TOKEN;
if (!BSD_TOKEN) {
  console.error("[fatal] BSD_TOKEN env var is required");
  process.exit(1);
}

const MONGO_URI = process.env.MONGO_URI ?? "mongodb://127.0.0.1:27017";
const DB_NAME = process.env.DB_WC_RAW ?? "mundial-raw";
const WS_URL = `wss://sports.bzzoiro.com/ws/live/?token=${BSD_TOKEN}`;
const WS_FULL_URL = `wss://sports.bzzoiro.com/live/football/?token=${BSD_TOKEN}`;

const PING_INTERVAL_MS = 25_000;
const SILENCE_TIMEOUT_MS = 60_000;
const BACKOFF_BASE_MS = 1_000;
const BACKOFF_MAX_MS = 30_000;

// ---------------------------------------------------------------------------
// CLI args — optional manual override; if absent, Watcher manages subscriptions
// ---------------------------------------------------------------------------
const manualIds = process.argv.slice(2).map(Number).filter(Boolean);
const manualMode = manualIds.length > 0;
if (manualMode) {
  console.log(`[ingest] manual mode — event_ids: ${manualIds.join(", ")}`);
} else {
  console.log("[ingest] watcher mode — subscriptions managed automatically");
}

// ---------------------------------------------------------------------------
// MongoDB setup
// ---------------------------------------------------------------------------
const mongo = new MongoClient(MONGO_URI);
await mongo.connect();
const db = mongo.db(DB_NAME);

const collections = {
  event: db.collection("event"),
  livedata: db.collection("livedata"),
  fulldata: db.collection("fulldata"),
  stats: db.collection("post-match-stats"),
  incidents: db.collection("post-match-incidents"),
  details: db.collection("post-match-details"),
};

for (const [name, col] of Object.entries(collections)) {
  await col.createIndex({ event_id: 1, received_at: 1 });
  console.log(`[mongo] index ensured on collection "${name}"`);
}

// ---------------------------------------------------------------------------
// Active subscription set (owned by this module; Watcher reads it via getActive)
// ---------------------------------------------------------------------------
const activeIds = new Set(manualIds);

function wsSubscribe(id) {
  if (activeIds.has(id)) return;
  activeIds.add(id);
  if (ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ action: "subscribe", event_id: id }));
    console.log(`[ws] subscribed event_id=${id}`);
  }
  if (wsFull?.readyState === WebSocket.OPEN) {
    wsFull.send(JSON.stringify({ action: "subscribe", event_id: id }));
    console.log(`[ws+] subscribed event_id=${id}`);
  }
}

function wsUnsubscribe(id) {
  activeIds.delete(id);
  if (ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ action: "unsubscribe", event_id: id }));
    console.log(`[ws] unsubscribed event_id=${id}`);
  }
  if (wsFull?.readyState === WebSocket.OPEN) {
    wsFull.send(JSON.stringify({ action: "unsubscribe", event_id: id }));
    console.log(`[ws+] unsubscribed event_id=${id}`);
  }
}

// ---------------------------------------------------------------------------
// Watcher (skipped in manual mode)
// ---------------------------------------------------------------------------
const watcher = manualMode
  ? null
  : createWatcher({
      subscribe: wsSubscribe,
      unsubscribe: wsUnsubscribe,
      getActive: () => new Set(activeIds),
      postMatchCols: {
        stats: collections.stats,
        incidents: collections.incidents,
        details: collections.details,
      },
    });

// ---------------------------------------------------------------------------
// Ingest loop
// ---------------------------------------------------------------------------
const finishedCount = new Map(); // event_id -> number of "finished" docs saved
const FINISHED_MAX = 3;

// In-memory state for pretty live logging (no DB queries)
const matchState = new Map(); // event_id -> { home, away, score, stats, time }
const STAT_FIELDS = ["passes", "fouls", "corner_kicks", "free_kicks", "big_saves", "goal_kicks", "recoveries", "clearances"];

function abbr(name) {
  return (name ?? "???").slice(0, 3).toUpperCase();
}

function liveLine(event_id, time) {
  const s = matchState.get(event_id);
  if (!s) return null;
  const { home, away, score, stats, time: t } = s;
  const display = time?.display ?? t?.display ?? "?:??";
  const status  = t?.status ?? "?";
  // pick a stat field that has data in at least one side
  const available = STAT_FIELDS.filter(f => (stats?.home?.[f] ?? 0) > 0 || (stats?.away?.[f] ?? 0) > 0);
  const field = available.length
    ? available[Math.floor(Math.random() * available.length)]
    : STAT_FIELDS[Math.floor(Math.random() * STAT_FIELDS.length)];
  const hVal = stats?.home?.[field] ?? 0;
  const aVal = stats?.away?.[field] ?? 0;
  return `${abbr(home?.short_name ?? home?.name)} ${score?.home ?? 0} - ${score?.away ?? 0} ${abbr(away?.short_name ?? away?.name)} | ${display} | ${status} | ${field}: ${hVal}/${aVal}`;
}

let attempt = 0;
let ws = null;
let pingTimer = null;
let silenceTimer = null;
let stopping = false;

// Second WS — full source endpoint
let attemptFull = 0;
let wsFull = null;
let pingTimerFull = null;
let silenceTimerFull = null;
const finishedCountFull = new Map();

function backoffMs() {
  const ms = Math.min(BACKOFF_BASE_MS * 2 ** attempt, BACKOFF_MAX_MS);
  // add ±20% jitter
  return ms * (0.8 + Math.random() * 0.4);
}

function resetSilenceTimer() {
  clearTimeout(silenceTimer);
  silenceTimer = setTimeout(() => {
    console.warn("[ws] silence timeout — forcing reconnect");
    ws?.terminate();
  }, SILENCE_TIMEOUT_MS);
}

function connect() {
  if (stopping) return;

  console.log(`[ws] connecting (attempt ${attempt + 1}) → ${WS_URL.replace(BSD_TOKEN, "***")}`);
  ws = new WebSocket(WS_URL);

  ws.on("open", () => {
    attempt = 0;
    console.log("[ws] connected");

    // Resubscribe to the current active set (manual IDs or whatever Watcher decided)
    for (const id of activeIds) {
      ws.send(JSON.stringify({ action: "subscribe", event_id: id }));
      console.log(`[ws] resubscribed event_id=${id}`);
    }

    // Start Watcher on first open; it takes over subscription management
    if (watcher && !stopping) {
      watcher.start().catch((err) => console.error("[watcher] start error:", err.message));
    }

    // application-level ping
    clearInterval(pingTimer);
    pingTimer = setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ action: "ping" }));
      }
    }, PING_INTERVAL_MS);

    resetSilenceTimer();
  });

  ws.on("message", async (raw) => {
    resetSilenceTimer(); // any message counts as proof of life

    let frame;
    try {
      frame = JSON.parse(raw);
    } catch {
      console.warn("[ws] unparseable frame, skipping");
      return;
    }

    const type = frame?.type;

    // ignore odds and debug frames
    if (type === "odds" || type === "odds_book" || type === "ingest_debug") return;

    // log control frames but don't write them
    if (["subscribed", "unsubscribed", "pong", "error"].includes(type)) {
      console.log(`[ws] control frame type=${type}`, type === "error" ? frame : "");
      return;
    }

    // write event / livedata frames
    if (type === "event" || type === "livedata") {
      const status = frame?.time?.status;
      if (status === "notstarted" || status === "postponed") return;
      if (status === "finished") {
        const event_id = frame.event_id ?? frame.id ?? null;
        const count = finishedCount.get(event_id) ?? 0;
        if (count >= FINISHED_MAX) return;
        finishedCount.set(event_id, count + 1);
        if (count + 1 === FINISHED_MAX) {
          ws?.send(JSON.stringify({ action: "unsubscribe", event_id }));
          console.log(`[ws] unsubscribed event_id=${event_id} (finished)`);
        }
      }
      const received_at = new Date().toISOString();
      const event_id = frame.event_id ?? frame.id ?? null;

      // Cache event state for live logging
      if (type === "event") {
        matchState.set(event_id, {
          home:  frame.home,
          away:  frame.away,
          score: frame.score,
          stats: frame.stats,
          time:  frame.time,
        });
      }

      const doc = {
        _id: `${event_id}_${received_at}`,
        source: "bsd",
        channel: type,
        event_id,
        received_at,
        payload: frame,
      };
      try {
        await collections[type].insertOne(doc);
      } catch (e) {
        if (e.code === 11000) return; // duplicate on reconnect, skip silently
        throw e;
      }

      if (type === "event") {
        const line = liveLine(event_id, frame.time);
        if (line) console.log(`[event] ${line}`);
      } else if (type === "livedata" && frame.commentary) {
        console.log(`[livedata] ${frame.commentary}`);
      }
      return;
    }

    // unknown types — log only
    console.log(`[ws] unknown frame type=${type}`);
  });

  ws.on("close", (code, reason) => {
    clearInterval(pingTimer);
    clearTimeout(silenceTimer);
    if (stopping) return;

    const wait = backoffMs();
    console.log(`[ws] disconnected code=${code} reason=${reason} — reconnecting in ${Math.round(wait / 1000)}s`);
    attempt++;
    setTimeout(connect, wait);
  });

  ws.on("error", (err) => {
    console.error("[ws] error:", err.message);
    // close event will fire after this and trigger reconnect
  });
}

// ---------------------------------------------------------------------------
// Graceful shutdown
// ---------------------------------------------------------------------------
async function shutdown() {
  if (stopping) return;
  stopping = true;
  console.log("[shutdown] closing...");
  clearInterval(pingTimer);
  clearTimeout(silenceTimer);
  clearInterval(pingTimerFull);
  clearTimeout(silenceTimerFull);
  watcher?.stop();
  ws?.close();
  wsFull?.close();
  await mongo.close();
  console.log("[shutdown] done");
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

// ---------------------------------------------------------------------------
// Second WebSocket — full source (wss://sports.bzzoiro.com/live/football/)
// Saves all frames (event, livedata, action) to the fulldata collection.
// Shares activeIds and the watcher with the main WS.
// ---------------------------------------------------------------------------
function backoffMsFull() {
  const ms = Math.min(BACKOFF_BASE_MS * 2 ** attemptFull, BACKOFF_MAX_MS);
  return ms * (0.8 + Math.random() * 0.4);
}

function resetSilenceTimerFull() {
  clearTimeout(silenceTimerFull);
  silenceTimerFull = setTimeout(() => {
    console.warn("[ws+] silence timeout — forcing reconnect");
    wsFull?.terminate();
  }, SILENCE_TIMEOUT_MS);
}

function connectFull() {
  if (stopping) return;

  console.log(`[ws+] connecting (attempt ${attemptFull + 1}) → ${WS_FULL_URL.replace(BSD_TOKEN, "***")}`);
  wsFull = new WebSocket(WS_FULL_URL);

  wsFull.on("open", () => {
    attemptFull = 0;
    console.log("[ws+] connected");

    for (const id of activeIds) {
      wsFull.send(JSON.stringify({ action: "subscribe", event_id: id }));
      console.log(`[ws+] resubscribed event_id=${id}`);
    }

    clearInterval(pingTimerFull);
    pingTimerFull = setInterval(() => {
      if (wsFull.readyState === WebSocket.OPEN) {
        wsFull.send(JSON.stringify({ action: "ping" }));
      }
    }, PING_INTERVAL_MS);

    resetSilenceTimerFull();
  });

  wsFull.on("message", async (raw) => {
    resetSilenceTimerFull();

    let frame;
    try {
      frame = JSON.parse(raw);
    } catch {
      console.warn("[ws+] unparseable frame, skipping");
      return;
    }

    const type = frame?.type;

    if (type === "odds" || type === "odds_book" || type === "ingest_debug") return;

    if (["subscribed", "unsubscribed", "pong", "error"].includes(type)) {
      console.log(`[ws+] control frame type=${type}`, type === "error" ? frame : "");
      return;
    }

    if (type === "event" || type === "livedata" || type === "action") {
      const event_id = frame.event_id ?? frame.id ?? null;

      // Status filter — new endpoint uses frame.status.name, old uses frame.time.status
      const status = frame?.time?.status ?? frame?.status?.name;
      if (status === "notstarted" || status === "postponed") return;
      if (status === "finished") {
        const count = finishedCountFull.get(event_id) ?? 0;
        if (count >= FINISHED_MAX) return;
        finishedCountFull.set(event_id, count + 1);
        if (count + 1 === FINISHED_MAX) {
          wsFull?.send(JSON.stringify({ action: "unsubscribe", event_id }));
          console.log(`[ws+] unsubscribed event_id=${event_id} (finished)`);
        }
      }

      const received_at = new Date().toISOString();
      // action frames carry a unique tracker id (tid) — use it for dedup on reconnect
      const _id = type === "action" && frame.tid
        ? `${event_id}_action_${frame.tid}`
        : `${event_id}_${type}_${received_at}`;

      const doc = {
        _id,
        source: "bsd",
        channel: "fulldata",
        event_id,
        received_at,
        payload: frame,
      };
      try {
        await collections.fulldata.insertOne(doc);
      } catch (e) {
        if (e.code === 11000) return;
        throw e;
      }

      if (type === "action") {
        const at = frame.action_type ?? "?";
        const player = frame.player?.name ?? "?";
        const team = frame.team ?? "?";
        console.log(`[fulldata] action=${at} | ${team} | ${player} | event_id=${event_id}`);
      } else if (type === "livedata") {
        const sit = frame.situation ?? "?";
        const x = frame.x != null ? frame.x.toFixed(1) : "?";
        const y = frame.y != null ? frame.y.toFixed(1) : "?";
        console.log(`[fulldata] livedata sit=${sit} x=${x} y=${y} event_id=${event_id}`);
      } else if (type === "event") {
        const score = frame.score ? `${frame.score.home}-${frame.score.away}` : "?-?";
        const min = frame.minute ?? frame.time?.minute ?? "?";
        console.log(`[fulldata] event score=${score} min=${min} event_id=${event_id}`);
      }
      return;
    }

    console.log(`[ws+] unknown frame type=${type}`);
  });

  wsFull.on("close", (code, reason) => {
    clearInterval(pingTimerFull);
    clearTimeout(silenceTimerFull);
    if (stopping) return;

    const wait = backoffMsFull();
    console.log(`[ws+] disconnected code=${code} reason=${reason} — reconnecting in ${Math.round(wait / 1000)}s`);
    attemptFull++;
    setTimeout(connectFull, wait);
  });

  wsFull.on("error", (err) => {
    console.error("[ws+] error:", err.message);
  });
}

// ---------------------------------------------------------------------------
// Boot
// ---------------------------------------------------------------------------
connect();
connectFull();
