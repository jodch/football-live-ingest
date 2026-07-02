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

const VALID_SNAPSHOTS = ["pre", "weekly", "post"];
const snapshotType = process.argv[2];
if (!VALID_SNAPSHOTS.includes(snapshotType)) {
  console.error(`[fatal] usage: node snapshot-squads.mjs <pre|weekly|post>`);
  process.exit(1);
}

const PAGE_SIZE = 200;
const PAUSE_MS = 500;

const mongo = new MongoClient(MONGO_URI);
await mongo.connect();
const col = mongo.db(DB_NAME).collection("jugadores-raw");

await col.createIndex(
  { "payload.team_id": 1, "payload.player_id": 1, snapshot: 1 },
  { background: true }
);
console.log(`[mongo] index ensured on jugadores-raw`);

async function fetchPage(offset) {
  const url = `${BASE_URL}/worldcup/squads/?limit=${PAGE_SIZE}&offset=${offset}`;
  const res = await fetch(url, {
    headers: { Authorization: `Token ${BSD_TOKEN}` },
  });
  if (!res.ok) throw new Error(`HTTP ${res.status} at offset=${offset}`);
  return res.json(); // { count, next, previous, results }
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

let offset = 0;
let inserted = 0;
let duplicates = 0;
let total = 0;

console.log(`[snapshot] starting snapshot="${snapshotType}" db="${DB_NAME}"`);

while (true) {
  console.log(`[snapshot] fetching offset=${offset}...`);
  const page = await fetchPage(offset);
  const records = page.results ?? [];

  if (records.length === 0) break;

  const received_at = new Date().toISOString();

  const ops = records.map((record) => ({
    insertOne: {
      document: {
        _id: `${record.id}_${received_at}`,
        source: "bsd",
        channel: "jugadores-raw",
        endpoint: "worldcup_squads",
        snapshot: snapshotType,
        received_at,
        payload: record,
      },
    },
  }));

  try {
    const result = await col.bulkWrite(ops, { ordered: false });
    inserted += result.insertedCount;
  } catch (e) {
    if (e.code === 65 || e.writeErrors) {
      // BulkWriteError — count inserted and duplicates separately
      const ok = e.result?.nInserted ?? 0;
      const dups = e.writeErrors?.filter((we) => we.code === 11000).length ?? 0;
      inserted += ok;
      duplicates += dups;
    } else {
      throw e;
    }
  }

  total += records.length;
  console.log(`[snapshot] page done offset=${offset} records=${records.length} total_count=${page.count}`);

  if (!page.next) break;

  offset += PAGE_SIZE;
  await sleep(PAUSE_MS);
}

await mongo.close();
console.log(
  `[snapshot] done — total_fetched=${total} inserted=${inserted} duplicates=${duplicates}`
);
