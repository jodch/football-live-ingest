import "dotenv/config";
import { MongoClient } from "mongodb";

const BSD_TOKEN = process.env.BSD_TOKEN;
if (!BSD_TOKEN) {
  console.error("[fatal] BSD_TOKEN env var is required");
  process.exit(1);
}

const MONGO_URI = process.env.MONGO_URI ?? "mongodb://127.0.0.1:27017";
const DB_NAME = process.env.DB_WC_RAW ?? "mundial-raw";
const BASE_URL = "https://sports.bzzoiro.com/api/v2";

const PAUSE_MS = 500;

const eventIds = process.argv.slice(2).map(Number).filter(Boolean);
if (eventIds.length === 0) {
  console.error("[fatal] usage: node fetch-stats.mjs <event_id> [event_id ...]");
  process.exit(1);
}

const mongo = new MongoClient(MONGO_URI);
await mongo.connect();
const col = mongo.db(DB_NAME).collection("post-match-stats");

await col.createIndex({ event_id: 1, received_at: 1 });
console.log(`[mongo] index ensured on collection "post-match-stats"`);

async function fetchStats(event_id) {
  const url = `${BASE_URL}/events/${event_id}/stats/`;
  const res = await fetch(url, {
    headers: { Authorization: `Token ${BSD_TOKEN}` },
    signal: AbortSignal.timeout(10_000),
  });
  if (!res.ok) throw new Error(`HTTP ${res.status} for event_id=${event_id}`);
  return res.json();
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

let inserted = 0;
let failed = 0;

for (const event_id of eventIds) {
  console.log(`[stats] fetching event_id=${event_id}...`);
  try {
    const payload = await fetchStats(event_id);
    const received_at = new Date().toISOString();

    const doc = {
      _id: `${event_id}_${received_at}`,
      source: "bsd",
      channel: "stats",
      endpoint: "event_stats",
      event_id,
      received_at,
      payload,
    };

    try {
      await col.insertOne(doc);
      inserted++;
      const home = payload?.stats?.home ?? {};
      const away = payload?.stats?.away ?? {};
      console.log(
        `[stats] saved event_id=${event_id} | possession: ${home.ball_possession ?? "?"}/${away.ball_possession ?? "?"} | shots: ${home.total_shots ?? "?"}/${away.total_shots ?? "?"} | shotmap: ${payload?.shotmap?.length ?? 0} | momentum: ${payload?.momentum?.length ?? 0}`
      );
    } catch (e) {
      if (e.code === 11000) {
        console.log(`[stats] duplicate event_id=${event_id}, skipped`);
      } else {
        throw e;
      }
    }
  } catch (err) {
    failed++;
    console.error(`[stats] failed event_id=${event_id}: ${err.message}`);
  }

  if (event_id !== eventIds[eventIds.length - 1]) await sleep(PAUSE_MS);
}

await mongo.close();
console.log(`[stats] done — requested=${eventIds.length} inserted=${inserted} failed=${failed}`);
