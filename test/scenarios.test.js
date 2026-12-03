// Whole pipeline, like the reviewer's run: events are POSTed to the intake API
// WHILE two independent relays (separate pools = like two worker containers)
// deliver them to a misbehaving receiver. Different user counts and volumes.
//
// Each user's events are sent in created_at order (README assumption 8), users
// in parallel, and ~10% of events are sent again (sometimes after delivery).
import { after, before, beforeEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createPool } from '../src/config.js';
import http from 'node:http';
import { createApp } from '../src/api.js';
import { startWorker } from '../src/worker.js';
import { checkDelivery, setupTestDb, sleep, startFakeReceiver, TEST_DB_URL, waitFor } from './helpers.js';

const pool = createPool({ max: 20, connectionString: TEST_DB_URL });
let intake;
let intakeUrl;

before(async () => {
  await setupTestDb();
  intake = http.createServer(createApp(pool));
  await new Promise((resolve) => intake.listen(0, '127.0.0.1', resolve));
  intakeUrl = `http://127.0.0.1:${intake.address().port}/events`;
});
beforeEach(() => pool.query('TRUNCATE events, user_queues'));
after(async () => {
  await new Promise((resolve) => intake.close(resolve));
  await pool.end();
});

// usersSpec: [{ count, perUser, prefix }]
function makeLoad(usersSpec) {
  const base = Date.parse('2026-11-17T10:00:00.000Z');
  const byUser = new Map();
  for (const { count, perUser, prefix } of usersSpec) {
    for (let u = 0; u < count; u++) {
      const userId = `${prefix}_${u}`;
      byUser.set(userId, Array.from({ length: perUser }, (_, i) => ({
        event_id: randomUUID(), user_id: userId,
        created_at: new Date(base + i * 1000).toISOString(), type: 'user.updated', data: { i },
      })));
    }
  }
  return byUser;
}

async function post(event) {
  const res = await fetch(intakeUrl, { method: 'POST', body: JSON.stringify(event) });
  return res.status;
}

// Sends every user's events in order, up to `parallelUsers` users at a time,
// resending ~10% of events (immediately or at the end of the user's stream).
async function sendLoad(byUser, { parallelUsers = 25, resendRate = 0.1 } = {}) {
  const statuses = { 202: 0, 200: 0, other: 0 };
  const count = (s) => { if (s === 202 || s === 200) statuses[s]++; else statuses.other++; };
  const queue = [...byUser.values()];
  async function lane() {
    for (let events = queue.shift(); events; events = queue.shift()) {
      const resendLater = [];
      for (const e of events) {
        count(await post(e));
        if (Math.random() < resendRate) {
          if (Math.random() < 0.5) count(await post(e)); else resendLater.push(e);
        }
      }
      for (const e of resendLater) count(await post(e)); // likely already delivered by now
    }
  }
  await Promise.all(Array.from({ length: parallelUsers }, lane));
  return statuses;
}

function startRelays(receiverUrl, { relays = 2, concurrency = 10, receiverTimeoutMs = 5_000, reorderWindowMs = 0 } = {}) {
  return Array.from({ length: relays }, () => {
    const relayPool = createPool({ max: concurrency + 10, connectionString: TEST_DB_URL });
    const relay = startWorker({
      pool: relayPool, receiverUrl, concurrency, receiverTimeoutMs,
      retryBaseMs: 20, retryMaxMs: 200, idlePollMs: 20, reorderWindowMs,
    });
    return { relay, relayPool };
  });
}

async function stopRelays(relays) {
  for (const { relay, relayPool } of relays) {
    await relay.stop();
    await relayPool.end();
  }
}

const pendingCount = async () =>
  (await pool.query('SELECT count(*)::int AS n FROM events WHERE delivered_at IS NULL')).rows[0].n;

// Accepted -> delivered time, from the database (the 30 s requirement).
async function latencyStats() {
  const { rows } = await pool.query(`
    SELECT percentile_cont(0.5)  WITHIN GROUP (ORDER BY ms) AS p50,
           percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) AS p95,
           max(ms) AS max
    FROM (SELECT extract(epoch FROM delivered_at - received_at) * 1000 AS ms FROM events) t`);
  const r = rows[0];
  return { p50: Math.round(r.p50), p95: Math.round(r.p95), max: Math.round(r.max) };
}

// A receiver that fails like theirs, at random: 5% 500, 2% 429, 3% slow.
const chaos = {
  respond: () => {
    const r = Math.random();
    if (r < 0.05) return 500;
    if (r < 0.07) return { status: 429, headers: { 'retry-after': '0' } };
    return 200;
  },
  latencyMs: () => (Math.random() < 0.03 ? 300 : Math.random() * 10),
};

const VOLUMES = [
  { name: 'many light users: 400 users x 2 events', spec: [{ count: 400, perUser: 2, prefix: 'light' }] },
  { name: 'few heavy users: 3 users x 150 events', spec: [{ count: 3, perUser: 150, prefix: 'heavy' }] },
  {
    name: 'skewed like the assignment: 5 hot users x 120 + 300 users x 2',
    spec: [{ count: 5, perUser: 120, prefix: 'hot' }, { count: 300, perUser: 2, prefix: 'cold' }],
  },
  { name: 'larger: 100 users x 25 events (2,500 events)', spec: [{ count: 100, perUser: 25, prefix: 'big' }] },
];

describe('volumes: intake + 2 relays + failing receiver (500 / 429 / slow) -> exactly once, in order', () => {
  for (const { name, spec } of VOLUMES) {
    test(name, async (t) => {
      const byUser = makeLoad(spec);
      const expected = [...byUser.values()].flat();
      const receiver = await startFakeReceiver(chaos);
      const relays = startRelays(receiver.url);

      const started = Date.now();
      const statuses = await sendLoad(byUser);
      await waitFor(async () => (await pendingCount()) === 0, { timeoutMs: 60_000, what: 'all delivered' });
      const totalMs = Date.now() - started;
      await stopRelays(relays);
      await receiver.close();

      assert.equal(statuses[202], expected.length, 'every event accepted once (202)');
      assert.equal(statuses.other, 0, 'no intake errors');
      checkDelivery(receiver.saved, expected, assert); // exactly once + per-user created_at order
      assert.equal(receiver.peaks.perUser, 1, 'a user had two deliveries in flight');
      const { rows } = await pool.query('SELECT coalesce(sum(uncertain_sends),0)::int AS u FROM events');
      assert.equal(rows[0].u, 0, 'no unknown outcomes in this scenario');

      const lat = await latencyStats();
      assert.ok(lat.max < 30_000, `slowest event took ${lat.max} ms (limit 30 s)`);
      t.diagnostic(
        `${expected.length} events, ${byUser.size} users, ${statuses[200]} resends -> 200 duplicate | ` +
        `${receiver.requests.length - expected.length} retried requests | ` +
        `accepted->delivered p50 ${lat.p50} ms, p95 ${lat.p95} ms, max ${lat.max} ms | ` +
        `${Math.round(expected.length / (totalMs / 1000))} events/s overall | peak in flight ${receiver.peaks.overall}`,
      );
    });
  }
});

describe('duplicates through the whole pipeline', () => {
  test('resend AFTER delivery -> 200 duplicate, NOT delivered again', async () => {
    const [[, [event]]] = makeLoad([{ count: 1, perUser: 1, prefix: 'dup' }]);
    const receiver = await startFakeReceiver();
    const relays = startRelays(receiver.url, { relays: 1, concurrency: 2 });

    assert.equal(await post(event), 202);
    await waitFor(async () => receiver.saved.length === 1, { what: 'first delivery' });
    assert.equal(await post(event), 200);
    assert.equal(await post(event), 200);
    await sleep(300); // give the relay a chance to (wrongly) send it again
    await stopRelays(relays);
    await receiver.close();
    assert.equal(receiver.requests.length, 1);
  });

  test('resend WHILE it is being delivered (slow receiver) -> still delivered once', async () => {
    const [[, [event]]] = makeLoad([{ count: 1, perUser: 1, prefix: 'dup' }]);
    const receiver = await startFakeReceiver({ latencyMs: () => 800 });
    const relays = startRelays(receiver.url, { relays: 2, concurrency: 4 });

    assert.equal(await post(event), 202);
    await waitFor(async () => receiver.requests.length === 1, { what: 'send in flight' });
    const statuses = await Promise.all(Array.from({ length: 10 }, () => post(event)));
    assert.ok(statuses.every((s) => s === 200));
    await waitFor(async () => (await pendingCount()) === 0, { what: 'delivered' });
    await sleep(300);
    await stopRelays(relays);
    await receiver.close();
    assert.equal(receiver.requests.length, 1);
    checkDelivery(receiver.saved, [event], assert);
  });
});

describe('events that reach the API out of created_at order (reordering window)', () => {
  test('A3, then A1 300 ms later, then A2 600 ms later -> delivered A1, A2, A3', async () => {
    const [[, [a1, a2, a3]]] = makeLoad([{ count: 1, perUser: 3, prefix: 'late' }]);
    const receiver = await startFakeReceiver();
    const relays = startRelays(receiver.url, { relays: 1, concurrency: 4, reorderWindowMs: 1500 });

    const t0 = Date.now();
    assert.equal(await post(a3), 202);
    await sleep(300);
    assert.equal(await post(a1), 202);
    await sleep(300);
    assert.equal(await post(a2), 202);
    await waitFor(async () => receiver.saved.length === 3, { what: 'delivery' });
    await stopRelays(relays);
    await receiver.close();

    assert.deepEqual(receiver.saved.map((e) => e.event_id), [a1.event_id, a2.event_id, a3.event_id]);
    assert.ok(receiver.requests[0].at - t0 >= 1500, 'nothing is sent before the window has passed');
  });

  // Shuffled order, up to 50 requests in flight (macOS refuses bursts of more
  // than 128 brand-new connections: kern.ipc.somaxconn; Linux allows 4096).
  async function postShuffled(events) {
    const queue = [...events].sort(() => Math.random() - 0.5);
    const statuses = [];
    await Promise.all(Array.from({ length: 50 }, async () => {
      for (let e = queue.shift(); e; e = queue.shift()) statuses.push(await post(e));
    }));
    return statuses;
  }

  async function burst(reorderWindowMs) {
    const expected = [...makeLoad([{ count: 5, perUser: 40, prefix: 'burst' }]).values()].flat();
    const receiver = await startFakeReceiver({ latencyMs: () => Math.random() * 5 });
    const relays = startRelays(receiver.url, { reorderWindowMs });
    try {
      const statuses = await postShuffled(expected);
      assert.ok(statuses.every((s) => s === 202));
      await waitFor(async () => (await pendingCount()) === 0, { what: 'all delivered' });
    } finally {
      await stopRelays(relays);
      await receiver.close();
    }
    return { expected, saved: receiver.saved };
  }

  test('5 busy users x 40 events, sent concurrently in shuffled order -> delivered in order', async () => {
    const { expected, saved } = await burst(1000);
    checkDelivery(saved, expected, assert);
  });

  test('same burst WITHOUT the window -> order breaks (why the window exists)', async () => {
    const { expected, saved } = await burst(0);
    assert.throws(() => checkDelivery(saved, expected, assert), /out of created_at order/);
  });

  test('limit: an event arriving later than the window, after a newer one was sent, is out of order', async () => {
    const [[, [a1, a2]]] = makeLoad([{ count: 1, perUser: 2, prefix: 'tooLate' }]);
    const receiver = await startFakeReceiver();
    const relays = startRelays(receiver.url, { relays: 1, concurrency: 2, reorderWindowMs: 300 });
    try {
      assert.equal(await post(a2), 202);
      await waitFor(async () => receiver.saved.length === 1, { what: 'a2 delivered' });
      assert.equal(await post(a1), 202); // much too late
      await waitFor(async () => receiver.saved.length === 2, { what: 'a1 delivered' });
    } finally {
      await stopRelays(relays);
      await receiver.close();
    }
    assert.deepEqual(receiver.saved.map((e) => e.event_id), [a2.event_id, a1.event_id]);
  });
});

describe('unknown outcomes at volume', () => {
  test('5% of sends time out: everything delivered, relay order kept, every duplicate recorded', async (t) => {
    const byUser = makeLoad([{ count: 40, perUser: 10, prefix: 'to' }]);
    const expected = [...byUser.values()].flat();
    const createdAt = new Map(expected.map((e) => [e.event_id, Date.parse(e.created_at)]));
    // Slow sends answer after our 200 ms timeout, but the receiver still saves them.
    const receiver = await startFakeReceiver({ latencyMs: () => (Math.random() < 0.05 ? 400 : 2) });
    const relays = startRelays(receiver.url, { receiverTimeoutMs: 200 });

    await sendLoad(byUser, { resendRate: 0 });
    await waitFor(async () => (await pendingCount()) === 0, { timeoutMs: 60_000, what: 'all delivered' });
    await stopRelays(relays);
    await sleep(500); // late saves of timed-out sends
    await receiver.close();

    const saves = new Map();
    for (const s of receiver.saved) saves.set(s.event_id, (saves.get(s.event_id) ?? 0) + 1);
    const { rows } = await pool.query('SELECT event_id, uncertain_sends FROM events');
    const uncertain = new Map(rows.map((r) => [r.event_id, r.uncertain_sends]));

    for (const e of expected) assert.ok(saves.get(e.event_id) >= 1, 'lost event');
    let duplicates = 0;
    for (const [id, n] of saves) {
      if (n > 1) duplicates++;
      assert.ok(n - 1 <= uncertain.get(id), `silent duplicate: ${id}`);
    }
    const last = new Map();
    for (const r of receiver.requests) {
      assert.ok(createdAt.get(r.event_id) >= (last.get(r.user_id) ?? 0), 'relay sent an older event after a newer one');
      last.set(r.user_id, createdAt.get(r.event_id));
    }
    const recorded = rows.filter((r) => r.uncertain_sends > 0).length;
    assert.ok(recorded > 0, 'expected some timeouts');
    t.diagnostic(`${expected.length} events | ${recorded} recorded as uncertain | ${duplicates} actually saved twice | 0 silent`);
  });
});
