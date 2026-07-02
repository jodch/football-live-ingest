import { FIXTURES } from "./fixtures-fallback.mjs";

const BSD_TOKEN = process.env.BSD_TOKEN;
const BASE_URL = "https://sports.bzzoiro.com/api/v2";

const MAX_SLOTS = 10;
const RECON_INTERVAL_MS = 30_000;
const CALENDAR_REFRESH_MS = 15 * 60_000;
const SAFETY_CAP_MS = 420 * 60_000; // force-unsub 3.5h after kickoff
const STATS_DELAY_MS = 8 * 60 * 60_000; // ~2h match + 6h provider enrichment window
const STATS_SWEEP_MS = 15 * 60_000;
const STATS_PAUSE_MS = 500;
const TERMINAL = new Set(["finished", "cancelled", "postponed"]);

function abbr(name) {
  return name ? name.slice(0, 3).toUpperCase() : "???";
}

function label(fixture) {
  if (!fixture) return "???";
  return `${abbr(fixture.home)}-${abbr(fixture.away)}`;
}

async function fetchCalendar() {
  const url = `${BASE_URL}/events/?league_id=27&season_id=188&limit=200`;
  const res = await fetch(url, {
    headers: { Authorization: `Token ${BSD_TOKEN}` },
    signal: AbortSignal.timeout(10_000),
  });
  console.log(`[auto] Match list updated - ${res.status}`);
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  const data = await res.json();
  const items = Array.isArray(data) ? data : (data.results ?? []);
  return items.map((f) => ({
    id: f.id,
    kickoff_utc: f.kickoff_utc ?? f.start_time ?? f.event_date,
    status: f.status ?? "notstarted",
    home: f.home_team ?? null,
    away: f.away_team ?? null,
  }));
}

async function fetchJson(path) {
  const res = await fetch(`${BASE_URL}${path}`, {
    headers: { Authorization: `Token ${BSD_TOKEN}` },
    signal: AbortSignal.timeout(10_000),
  });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

// Post-match resources fetched per finished event. `name` must match the key
// in postMatchCols and the collection is "post-match-<name>".
const POST_MATCH_PARTS = [
  {
    name: "stats",
    endpoint: "event_stats",
    path: (id) => `/events/${id}/stats/`,
  },
  {
    name: "incidents",
    endpoint: "event_incidents",
    path: (id) => `/events/${id}/incidents/`,
  },
  {
    name: "details",
    endpoint: "event_details",
    path: (id) => `/events/${id}/`,
  },
];

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

export function createWatcher({
  subscribe,
  unsubscribe,
  getActive,
  postMatchCols,
}) {
  let calendar = [];
  let calendarMap = new Map(); // id -> fixture
  let reconTimer = null;
  let calendarTimer = null;
  let statsTimer = null;
  let statsSweeping = false;
  const postMatchDone = new Set(); // event_ids with all post-match parts already in Mongo
  let stopped = false;

  function activeSummary(ids) {
    if (ids.size === 0) return "none";
    return [...ids]
      .map((id) => label(calendarMap.get(id)) + ` #${id}`)
      .join(", ");
  }

  async function refreshCalendar() {
    const base = new Map(
      FIXTURES.map((f) => [
        f.id,
        {
          ...f,
          status: f.status ?? "notstarted",
          home: f.home ?? null,
          away: f.away ?? null,
        },
      ]),
    );
    try {
      const apiFixtures = await fetchCalendar();
      for (const f of apiFixtures) base.set(f.id, f);
      calendar = [...base.values()];
      calendarMap = new Map(calendar.map((f) => [f.id, f]));
      console.log(
        `[watcher] calendar refreshed — ${apiFixtures.length} from API + ${calendar.length} total`,
      );
    } catch (err) {
      calendar = [...base.values()];
      calendarMap = new Map(calendar.map((f) => [f.id, f]));
      console.warn(
        `[watcher] API unavailable, using fallback (${calendar.length} fixtures): ${err.message}`,
      );
    }
  }

  function desired(nowMs) {
    const candidates = calendar
      .filter((f) => {
        if (TERMINAL.has(f.status)) return false;
        // drop matches that ran past the safety cap without a terminal status
        if (nowMs - new Date(f.kickoff_utc).getTime() > SAFETY_CAP_MS)
          return false;
        return true;
      })
      .sort((a, b) => new Date(a.kickoff_utc) - new Date(b.kickoff_utc));
    return new Set(candidates.slice(0, MAX_SLOTS).map((f) => f.id));
  }

  async function reconcile() {
    if (stopped) return;
    const nowMs = Date.now();
    const active = getActive();
    const want = desired(nowMs);

    const toUnsub = [...active].filter((id) => !want.has(id));
    const toSub = [...want]
      .filter((id) => !active.has(id))
      .slice(0, MAX_SLOTS - (active.size - toUnsub.length));

    // Track running active set for accurate SUBS line
    const running = new Set(active);

    for (const id of toUnsub) {
      const fixture = calendarMap.get(id);
      const reason = TERMINAL.has(fixture?.status)
        ? fixture.status
        : "safety_cap";
      unsubscribe(id);
      running.delete(id);
      console.log(
        `[watcher] ${label(fixture)} #${id} unsubscribed (${reason}) | SUBS: ${activeSummary(running)}`,
      );
      if (reason === "finished") {
        console.log(
          `[watcher][hook] FINISHED ${label(fixture)} #${id} — stats bundle due in ${STATS_DELAY_MS / 3600_000}h`,
        );
      }
    }

    for (const id of toSub) {
      const fixture = calendarMap.get(id);
      subscribe(id);
      running.add(id);
      console.log(
        `[watcher] ${label(fixture)} #${id} subscribed | SUBS: ${activeSummary(running)}`,
      );
    }

    if (toSub.length === 0 && toUnsub.length === 0) {
      if (running.size > 0) {
        console.log(`[watcher] ACTIVE: ${activeSummary(running)}`);
      }
    }

    if (toUnsub.length > 0) {
      await refreshCalendar();
    }
  }

  // Post-match reconciliation: fetch the final stats/incidents/details once per
  // finished event, STATS_DELAY_MS after kickoff. State lives in Mongo
  // (snapshot:"final" per collection), so missed sweeps self-heal on the next
  // run or after a restart, and only the missing parts are retried.
  async function sweepStats() {
    if (stopped || !postMatchCols || statsSweeping) return;
    statsSweeping = true;
    try {
      const nowMs = Date.now();
      const due = calendar.filter(
        (f) =>
          f.status === "finished" &&
          nowMs - new Date(f.kickoff_utc).getTime() > STATS_DELAY_MS &&
          !postMatchDone.has(f.id),
      );

      for (const f of due) {
        let complete = true;

        for (const part of POST_MATCH_PARTS) {
          if (stopped) return;
          const col = postMatchCols[part.name];
          if (!col) continue;

          try {
            const exists = await col.findOne(
              { event_id: f.id, snapshot: "final" },
              { projection: { _id: 1 } },
            );
            if (exists) continue;

            const payload = await fetchJson(part.path(f.id));
            const received_at = new Date().toISOString();
            await col.insertOne({
              _id: `${f.id}_${received_at}`,
              source: "bsd",
              channel: part.name,
              endpoint: part.endpoint,
              snapshot: "final",
              event_id: f.id,
              received_at,
              payload,
            });

            console.log(
              `[stats] ${abbr(f.home)} - ${abbr(f.away)} added to post-match-${part.name}`,
            );
            await sleep(STATS_PAUSE_MS);
          } catch (err) {
            if (err.code === 11000) continue;
            complete = false;
            console.error(
              `[stats] ${label(f)} #${f.id} ${part.name} failed: ${err.message} — retrying next sweep`,
            );
          }
        }

        if (complete) postMatchDone.add(f.id);
      }
    } finally {
      statsSweeping = false;
    }
  }

  async function start() {
    await refreshCalendar();

    reconTimer = setInterval(() => {
      reconcile().catch((err) =>
        console.error("[watcher] reconcile error:", err.message),
      );
    }, RECON_INTERVAL_MS);

    calendarTimer = setInterval(() => {
      refreshCalendar().catch((err) =>
        console.error("[watcher] calendar timer error:", err.message),
      );
    }, CALENDAR_REFRESH_MS);

    statsTimer = setInterval(() => {
      sweepStats().catch((err) =>
        console.error("[watcher] stats sweep error:", err.message),
      );
    }, STATS_SWEEP_MS);

    await reconcile();
    await sweepStats(); // catch up anything finished while we were down

    console.log(
      `[watcher] started — recon every ${RECON_INTERVAL_MS / 1000}s, calendar refresh every ${CALENDAR_REFRESH_MS / 60000}min, stats sweep every ${STATS_SWEEP_MS / 60000}min`,
    );
  }

  function stop() {
    stopped = true;
    clearInterval(reconTimer);
    clearInterval(calendarTimer);
    clearInterval(statsTimer);
    console.log("[watcher] stopped");
  }

  return { start, stop };
}
