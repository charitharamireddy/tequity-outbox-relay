// Grades a run against the assignment's pass criteria, from the two logs:
//   accepted.jsonl  (tools/load-generator.js)  events we answered 2xx, and when
//   saved.jsonl     (tools/fake-receiver.js)   every save, plus outage start/end
//
//   node tools/check.js [accepted.jsonl] [saved.jsonl]
//
// Checks:
//   1. every accepted event saved at least once; reports events saved more than once
//   2. per user, saves in created_at order
//   3. deadline: 30 s after the 2xx; if the receiver was down during that time,
//      5 minutes after it came back up
// Exit code 0 when no event is missing, out of order or late.
import { readFileSync } from 'node:fs';

const [acceptedFile = 'accepted.jsonl', savedFile = 'saved.jsonl'] = process.argv.slice(2);
const readJsonl = (f) => readFileSync(f, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l));

const accepted = new Map();
for (const a of readJsonl(acceptedFile)) if (!accepted.has(a.event_id)) accepted.set(a.event_id, a);

// Failing periods: outages (down/up) and chaos (failing/healthy). An open period
// (no end logged) lasts until the end of the run.
const saves = [];
const outages = [];
const open = {};
for (const s of readJsonl(savedFile)) {
  if (s.kind === 'save') saves.push(s);
  if (s.kind === 'down' || s.kind === 'failing') {
    open[s.kind] = { down: s.at, up: Infinity, kind: s.kind === 'down' ? 'outage' : 'chaos' };
    outages.push(open[s.kind]);
  }
  if (s.kind === 'up' && open.down) open.down.up = s.at;
  if (s.kind === 'healthy' && open.failing) open.failing.up = s.at;
}

// 1. missing / duplicates
const saveCount = new Map();
const firstSave = new Map();
for (const s of saves) {
  saveCount.set(s.event_id, (saveCount.get(s.event_id) ?? 0) + 1);
  if (!firstSave.has(s.event_id)) firstSave.set(s.event_id, s.at);
}
const missing = [...accepted.keys()].filter((id) => !saveCount.has(id));
const duplicated = [...saveCount].filter(([, n]) => n > 1).map(([id]) => id);
const unexpected = [...saveCount.keys()].filter((id) => !accepted.has(id));

// 2. per-user order
const lastByUser = new Map();
const outOfOrder = [];
for (const s of saves) {
  const t = Date.parse(s.created_at);
  if (t < (lastByUser.get(s.user_id) ?? -Infinity)) outOfOrder.push(s.event_id);
  else lastByUser.set(s.user_id, t);
}

// 3. deadlines: 30 s after the 2xx; if a failing period overlaps that, 5 minutes
//    after the failing period ends.
const late = [];
const latencies = [];
for (const [id, a] of accepted) {
  const savedAt = firstSave.get(id);
  if (savedAt === undefined) continue;
  latencies.push(savedAt - a.at);
  let deadline = a.at + 30_000;
  for (const o of outages) {
    if (o.down <= deadline && o.up >= a.at) deadline = Math.max(deadline, o.up + 5 * 60_000);
  }
  if (savedAt > deadline) late.push(id);
}
latencies.sort((x, y) => x - y);
const pct = (p) => latencies[Math.min(latencies.length - 1, Math.floor((p / 100) * latencies.length))] ?? 0;

console.log(`accepted events          ${accepted.size}`);
console.log(`saves at the receiver    ${saves.length}`);
console.log(`failing periods          ${outages.map((o) => `${o.kind} ${o.up === Infinity ? 'until the end' : `${Math.round((o.up - o.down) / 1000)}s`}`).join(', ') || 'none'}`);
console.log(`missing                  ${missing.length}`);
console.log(`saved more than once     ${duplicated.length}   (compare with: SELECT count(*) FROM events WHERE uncertain_sends > 0)`);
console.log(`saved but never accepted ${unexpected.length}`);
console.log(`out of order (per user)  ${outOfOrder.length}`);
console.log(`late (past deadline)     ${late.length}`);
console.log(`2xx -> saved latency     p50 ${pct(50)} ms, p95 ${pct(95)} ms, p99 ${pct(99)} ms, max ${latencies.at(-1) ?? 0} ms`);
if (missing.length) console.log('missing e.g.', missing.slice(0, 5));
if (duplicated.length) console.log('duplicated e.g.', duplicated.slice(0, 5));
if (outOfOrder.length) console.log('out of order e.g.', outOfOrder.slice(0, 5));

const pass = missing.length === 0 && outOfOrder.length === 0 && late.length === 0 && unexpected.length === 0;
console.log(pass ? 'RESULT: PASS (duplicates, if any, are listed above)' : 'RESULT: FAIL');
process.exit(pass ? 0 : 1);
