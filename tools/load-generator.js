// A stand-in for Tequity's load generator, for local testing. NOT started by docker compose.
//
// Sends RATE events per second for DURATION seconds to the intake API. Traffic is
// uneven: HOT_USERS users get HOT_SHARE of all events, the rest is spread over
// USERS other users. Requests are fired on a timer WITHOUT waiting for earlier
// ones, so a busy user's events can be in flight together and reach the API out
// of order (the reordering window handles that). RESEND_RATE of events are sent a
// second time a little later (same event_id). Every accepted (2xx) event is
// appended to ACCEPTED_LOG with the time of the 2xx, for tools/check.js.
//
//   node tools/load-generator.js
//
// Settings: TARGET=http://localhost:8080/events RATE=100 DURATION=60 USERS=200
//           HOT_USERS=5 HOT_SHARE=0.5 RESEND_RATE=0.05 ACCEPTED_LOG=accepted.jsonl
import { randomUUID } from 'node:crypto';
import { appendFileSync, writeFileSync } from 'node:fs';

const env = (name, fallback) => process.env[name] ?? fallback;
const TARGET = env('TARGET', 'http://localhost:8080/events');
const RATE = Number(env('RATE', 100));
const DURATION = Number(env('DURATION', 60));
const USERS = Number(env('USERS', 200));
const HOT_USERS = Number(env('HOT_USERS', 5));
const HOT_SHARE = Number(env('HOT_SHARE', 0.5));
const RESEND_RATE = Number(env('RESEND_RATE', 0.05));
const ACCEPTED_LOG = env('ACCEPTED_LOG', 'accepted.jsonl');

writeFileSync(ACCEPTED_LOG, '');
const lastCreatedAt = new Map(); // created_at never repeats within a user
const stats = { sent: 0, accepted: 0, duplicate: 0, rejected: {}, errors: {} };
const inFlight = new Set();

function nextEvent() {
  const hot = Math.random() < HOT_SHARE;
  const n = hot ? Math.floor(Math.random() * HOT_USERS) : Math.floor(Math.random() * USERS);
  const userId = hot ? `hot_${n}` : `usr_${String(n).padStart(6, '0')}`;
  const ms = Math.max(Date.now(), (lastCreatedAt.get(userId) ?? 0) + 1);
  lastCreatedAt.set(userId, ms);
  return {
    event_id: randomUUID(),
    user_id: userId,
    created_at: new Date(ms).toISOString(),
    type: 'user.updated',
    data: { email: `${userId}@example.com`, n: stats.sent },
  };
}

function send(event, isResend = false) {
  stats.sent++;
  const p = fetch(TARGET, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(event) })
    .then(async (res) => {
      await res.arrayBuffer();
      if (res.status === 202) {
        stats.accepted++;
        appendFileSync(ACCEPTED_LOG, `${JSON.stringify({ event_id: event.event_id, user_id: event.user_id, created_at: event.created_at, at: Date.now() })}\n`);
      } else if (res.status === 200) {
        stats.duplicate++;
        if (!isResend) appendFileSync(ACCEPTED_LOG, `${JSON.stringify({ event_id: event.event_id, user_id: event.user_id, created_at: event.created_at, at: Date.now() })}\n`);
      } else {
        stats.rejected[res.status] = (stats.rejected[res.status] ?? 0) + 1;
      }
    })
    .catch((err) => {
      const code = err.cause?.code ?? err.name;
      stats.errors[code] = (stats.errors[code] ?? 0) + 1;
    })
    .finally(() => inFlight.delete(p));
  inFlight.add(p);
  if (!isResend && Math.random() < RESEND_RATE) {
    setTimeout(() => send(event, true), 200 + Math.random() * 3000);
  }
}

console.log(`sending ${RATE}/s for ${DURATION}s to ${TARGET} (${HOT_USERS} hot users get ${HOT_SHARE * 100}%)`);
const started = Date.now();
const total = RATE * DURATION;
let fired = 0;
const timer = setInterval(() => {
  // Catch up to where we should be, so the average rate stays at RATE.
  const due = Math.min(total, Math.floor(((Date.now() - started) / 1000) * RATE));
  while (fired < due) {
    send(nextEvent());
    fired++;
  }
  if (fired >= total) clearInterval(timer);
}, 10);

const progress = setInterval(() => console.log(JSON.stringify(stats)), 10_000);
await new Promise((resolve) => {
  const check = setInterval(() => {
    if (fired >= total && inFlight.size === 0) {
      clearInterval(check);
      resolve();
    }
  }, 100);
});
await new Promise((resolve) => setTimeout(resolve, 3_500)); // late resends
await Promise.all(inFlight);
clearInterval(progress);
console.log('done', JSON.stringify(stats));
