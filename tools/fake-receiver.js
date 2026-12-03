// A stand-in for Tequity's endpoint, for local testing. NOT started by docker compose.
//
// Like theirs, it is NOT idempotent (every 200 is a save, repeats included), and it
// misbehaves on purpose. Every save, and every outage start/end, is appended to
// SAVED_LOG as one JSON line, for tools/check.js.
//
//   node tools/fake-receiver.js
//
// Settings (environment variables):
//   PORT=9000  HOST=127.0.0.1         where to listen (127.0.0.1 = strictest case)
//   CHAOS=20-50                      seconds during which it misbehaves (default: always);
//                                    outside them every request gets a fast 200
//   FAIL_RATE=0.05                   share of requests answered 500       (during CHAOS)
//   RATE_LIMIT_RATE=0.02             share answered 429 ...               (during CHAOS)
//   RETRY_AFTER=1                    ... with this Retry-After (seconds)
//   SLOW_RATE=0.05  SLOW_MS=2000     share answered slowly, and how slowly (during CHAOS)
//   LATENCY_MS=20                    normal answer time
//   OUTAGES=30-50,120-130            down (port closed) from second 30 to 50, etc.
//   SAVED_LOG=saved.jsonl
//
// CHAOS and OUTAGES windows are logged as "failing" periods: the assignment's
// 5-minutes-after-recovery rule applies to them, the 30 s rule to the rest.
import http from 'node:http';
import { appendFileSync, writeFileSync } from 'node:fs';

const env = (name, fallback) => process.env[name] ?? fallback;
const PORT = Number(env('PORT', 9000));
const HOST = env('HOST', '127.0.0.1');
const FAIL_RATE = Number(env('FAIL_RATE', 0.05));
const RATE_LIMIT_RATE = Number(env('RATE_LIMIT_RATE', 0.02));
const RETRY_AFTER = env('RETRY_AFTER', '1');
const SLOW_RATE = Number(env('SLOW_RATE', 0.05));
const SLOW_MS = Number(env('SLOW_MS', 2000));
const LATENCY_MS = Number(env('LATENCY_MS', 20));
const SAVED_LOG = env('SAVED_LOG', 'saved.jsonl');
const windows = (value) => value.split(',').filter(Boolean).map((w) => w.split('-').map(Number));
const OUTAGES = windows(env('OUTAGES', ''));
const CHAOS = process.env.CHAOS === undefined ? null : windows(process.env.CHAOS);
let chaosOn = CHAOS === null; // no CHAOS setting: misbehave all the time

writeFileSync(SAVED_LOG, '');
const record = (obj) => appendFileSync(SAVED_LOG, `${JSON.stringify(obj)}\n`);
const stats = { requests: 0, saved: 0, 500: 0, 429: 0, slow: 0 };

const server = http.createServer((req, res) => {
  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', () => {
    stats.requests++;
    let event;
    try {
      event = JSON.parse(Buffer.concat(chunks).toString('utf8'));
    } catch {
      res.writeHead(400).end();
      return;
    }
    const r = chaosOn ? Math.random() : 1; // 1 = always the plain 200 path
    if (r < FAIL_RATE) {
      stats[500]++;
      setTimeout(() => res.writeHead(500).end(), LATENCY_MS);
      return;
    }
    if (r < FAIL_RATE + RATE_LIMIT_RATE) {
      stats[429]++;
      setTimeout(() => res.writeHead(429, { 'retry-after': RETRY_AFTER }).end(), LATENCY_MS);
      return;
    }
    const slow = r < FAIL_RATE + RATE_LIMIT_RATE + SLOW_RATE;
    if (slow) stats.slow++;
    setTimeout(() => {
      // Saved when we answer 200, even if the client gave up meanwhile.
      stats.saved++;
      record({ kind: 'save', event_id: event.event_id, user_id: event.user_id, created_at: event.created_at, at: Date.now() });
      if (!res.destroyed) res.writeHead(200).end();
    }, slow ? SLOW_MS : LATENCY_MS);
  });
});

const listen = () => new Promise((resolve) => server.listen(PORT, HOST, resolve));
const startedAt = Date.now();
await listen();
console.log(`fake receiver on http://${HOST}:${PORT}/events  outages=${JSON.stringify(OUTAGES)}  log=${SAVED_LOG}`);

for (const [from, to] of CHAOS ?? []) {
  setTimeout(() => {
    chaosOn = true;
    record({ kind: 'failing', at: Date.now() });
    console.log(`CHAOS (second ${from})`);
  }, startedAt + from * 1000 - Date.now());
  setTimeout(() => {
    chaosOn = false;
    record({ kind: 'healthy', at: Date.now() });
    console.log(`CALM  (second ${to})`);
  }, startedAt + to * 1000 - Date.now());
}
if (CHAOS === null) record({ kind: 'failing', at: Date.now() }); // failing the whole run

for (const [from, to] of OUTAGES) {
  setTimeout(() => {
    record({ kind: 'down', at: Date.now() });
    console.log(`DOWN  (second ${from})`);
    server.close();
    server.closeAllConnections(); // in-flight requests: connection lost
  }, startedAt + from * 1000 - Date.now());
  setTimeout(async () => {
    await listen();
    record({ kind: 'up', at: Date.now() });
    console.log(`UP    (second ${to})`);
  }, startedAt + to * 1000 - Date.now());
}

setInterval(() => console.log(JSON.stringify(stats)), 10_000).unref();
process.on('SIGINT', () => { console.log(JSON.stringify(stats)); process.exit(0); });
process.on('SIGTERM', () => { console.log(JSON.stringify(stats)); process.exit(0); });
