// Worker crashes, stuck workers, lost DB connections, and graceful shutdown.
//
// What must hold after ANY of these (the relay's invariants):
//   1. nothing accepted is lost: every event is delivered
//   2. the relay never sends a user's older event after a newer one
//   3. no silent duplicates: if the receiver saved an event N times, the
//      database recorded at least N-1 uncertain sends for it
import { after, before, beforeEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createPool } from '../src/config.js';
import { INSERT_EVENT_SQL } from '../src/api.js';
import { startWorker } from '../src/worker.js';
import {
  connectionsOf, freePort, setupTestDb, sleep, spawnService, startFakeReceiver, TEST_DB_URL, waitFor,
} from './helpers.js';

const pool = createPool({ max: 20, connectionString: TEST_DB_URL });
const FAST = { receiverTimeoutMs: 5_000, retryBaseMs: 20, retryMaxMs: 100, idlePollMs: 20 };

before(setupTestDb);
beforeEach(() => pool.query('TRUNCATE events, user_queues'));
after(() => pool.end());

function makeEvents(userCount, perUser, prefix = 'usr') {
  const base = Date.parse('2026-11-17T10:00:00.000Z');
  const events = [];
  for (let u = 0; u < userCount; u++) {
    for (let i = 0; i < perUser; i++) {
      events.push({
        event_id: randomUUID(), user_id: `${prefix}_${u}`,
        created_at: new Date(base + i * 1000).toISOString(), type: 'test', data: { i },
      });
    }
  }
  return events;
}

async function store(events) {
  for (const e of events) {
    await pool.query(INSERT_EVENT_SQL, [e.event_id, e.user_id, e.created_at, JSON.stringify(e)]);
  }
}

const allDelivered = async () =>
  (await pool.query('SELECT 1 FROM events WHERE delivered_at IS NULL LIMIT 1')).rowCount === 0;

async function totalUncertain() {
  const { rows } = await pool.query('SELECT coalesce(sum(uncertain_sends), 0)::int AS n FROM events');
  return rows[0].n;
}

async function checkInvariants(events, receiver) {
  const { rows } = await pool.query('SELECT event_id, uncertain_sends FROM events');
  const uncertain = new Map(rows.map((r) => [r.event_id, r.uncertain_sends]));
  const createdAt = new Map(events.map((e) => [e.event_id, e.created_at]));

  // 1. nothing lost
  assert.ok(await allDelivered(), 'an accepted event was never delivered');
  const saves = new Map();
  for (const s of receiver.saved) saves.set(s.event_id, (saves.get(s.event_id) ?? 0) + 1);
  for (const e of events) assert.ok(saves.get(e.event_id) >= 1, `event ${e.event_id} never saved`);

  // 2. the relay never sent an older event after a newer one (per user)
  const lastSent = new Map();
  for (const r of receiver.requests) {
    const t = Date.parse(createdAt.get(r.event_id));
    assert.ok(t >= (lastSent.get(r.user_id) ?? -Infinity), `user ${r.user_id}: older event sent after a newer one`);
    lastSent.set(r.user_id, t);
  }

  // 3. no silent duplicates
  for (const [eventId, n] of saves) {
    assert.ok(n - 1 <= uncertain.get(eventId),
      `event ${eventId} saved ${n} times but only ${uncertain.get(eventId)} uncertain sends recorded`);
  }
}

describe('worker crashes', () => {
  test('3 hard crashes (SIGKILL) under load: nothing lost, order kept, every duplicate recorded', async () => {
    const events = makeEvents(10, 15);
    const receiver = await startFakeReceiver({ latencyMs: () => 20 + Math.random() * 60 });
    await store(events);

    for (let crash = 1; crash <= 3; crash++) {
      const before = receiver.requests.length;
      const worker = spawnService('src/worker.js', { RECEIVER_URL: receiver.url, WORKER_CONCURRENCY: '4' });
      await waitFor(async () => receiver.requests.length >= before + 15, { what: `progress before crash ${crash}` });
      worker.kill('SIGKILL'); // mid-delivery: sends in flight, transactions open
      await worker.exited;
    }

    const last = spawnService('src/worker.js', { RECEIVER_URL: receiver.url, WORKER_CONCURRENCY: '4' });
    await waitFor(allDelivered, { what: 'recovery after crashes' });
    last.kill('SIGTERM');
    assert.equal((await last.exited).code, 0);
    await sleep(150); // let the receiver finish requests from killed workers
    await receiver.close();

    await checkInvariants(events, receiver);
    assert.ok(await totalUncertain() >= 1, 'crashes mid-send should have been detected');
    assert.ok(last.logs().some((l) => l.possible_duplicate), 'the recovering worker logs possible duplicates');
  });

  test('frozen worker (SIGSTOP) holding a lock: freed after the stuck-worker timeout, another worker takes over', async () => {
    const [e1, e2] = makeEvents(1, 2);
    // First send never answers in time; the frozen worker cannot time out anyway.
    const receiver = await startFakeReceiver({ latencyMs: (e, n) => (n === 1 ? 4000 : 0) });
    await store([e1, e2]);

    const frozen = spawnService('src/worker.js', {
      RECEIVER_URL: receiver.url, WORKER_CONCURRENCY: '1',
      RECEIVER_TIMEOUT_MS: '1000', STUCK_WORKER_TIMEOUT_MS: '2500',
    });
    await waitFor(async () => receiver.requests.length === 1, { what: 'first send' });
    frozen.kill('SIGSTOP'); // alive but doing nothing: its lock is NOT released by a crash
    const frozenAt = Date.now();

    const logs = [];
    const relay = startWorker({ pool, receiverUrl: receiver.url, concurrency: 1, ...FAST,
      log: (msg, extra) => logs.push({ msg, ...extra }) });
    await waitFor(allDelivered, { what: 'takeover', timeoutMs: 15_000 });
    const takeoverMs = Date.now() - frozenAt;
    await relay.stop();

    frozen.kill('SIGCONT'); // wakes up: its session is gone; it must not crash or resend
    await sleep(1500);
    assert.equal(frozen.exitCode, null, 'frozen worker crashed after waking up');
    frozen.kill('SIGTERM');
    assert.equal((await frozen.exited).code, 0);
    await sleep(3000); // the first (slow) send is saved late by the receiver
    await receiver.close();

    assert.ok(takeoverMs >= 2000 && takeoverMs < 8000, `takeover after ${takeoverMs} ms`);
    await checkInvariants([e1, e2], receiver);
    assert.ok(logs.some((l) => l.possible_duplicate && l.event_id === e1.event_id));
  });

  test('DB connections killed mid-delivery (like a Postgres restart): worker survives and resumes', async () => {
    const events = makeEvents(6, 10);
    const receiver = await startFakeReceiver({ latencyMs: () => 100 });
    await store(events);
    const worker = spawnService('src/worker.js', { RECEIVER_URL: receiver.url, WORKER_CONCURRENCY: '4' });
    const appName = `outbox-worker-${worker.pid}`;

    await waitFor(async () => receiver.requests.length >= 8, { what: 'progress' });
    const { rowCount } = await pool.query(
      'SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1', [appName]);
    assert.ok(rowCount >= 1, 'no worker connections to kill');

    await waitFor(allDelivered, { what: 'resume after lost connections' });
    assert.equal(worker.exitCode, null, 'worker process died');
    worker.kill('SIGTERM');
    await worker.exited;
    await sleep(150);
    await receiver.close();

    await checkInvariants(events, receiver);
    assert.ok(worker.logs().some((l) => l.msg === 'db connection lost during delivery'));
  });
});

describe('graceful shutdown', () => {
  test('SIGTERM mid-delivery: in-flight sends finish, no duplicates, all DB connections closed', async () => {
    const events = makeEvents(3, 1);
    const receiver = await startFakeReceiver({ latencyMs: () => 1000 });
    await store(events);
    const worker = spawnService('src/worker.js', { RECEIVER_URL: receiver.url, WORKER_CONCURRENCY: '3' });
    const appName = `outbox-worker-${worker.pid}`;

    await waitFor(async () => receiver.requests.length === 3, { what: '3 sends in flight' });
    assert.ok(await connectionsOf(pool, appName) >= 3);
    worker.kill('SIGTERM');
    const { code } = await worker.exited;
    await receiver.close();

    assert.equal(code, 0);
    assert.equal(await connectionsOf(pool, appName), 0, 'connections left open');
    assert.equal(receiver.requests.length, 3, 'nothing was resent');
    await checkInvariants(events, receiver);
    assert.equal(await totalUncertain(), 0);
    const stopped = worker.logs().find((l) => l.msg === 'stopped');
    assert.equal(stopped.delivered, 3);
    assert.equal(stopped.open_db_connections, 0);
  });

  test('SIGTERM while idle or backing off (receiver down): exits at once, connections closed', async () => {
    await store(makeEvents(2, 2));
    const downUrl = `http://127.0.0.1:${await freePort()}/events`;
    const worker = spawnService('src/worker.js', {
      RECEIVER_URL: downUrl, WORKER_CONCURRENCY: '5', RETRY_BASE_MS: '5000', RETRY_MAX_MS: '5000',
    });
    const appName = `outbox-worker-${worker.pid}`;
    await waitFor(async () => worker.logs().some((l) => l.msg === 'pausing all slots'), { what: 'paused' });

    const sentAt = Date.now();
    worker.kill('SIGTERM');
    const { code, at } = await worker.exited;
    assert.equal(code, 0);
    assert.ok(at - sentAt < 1000, `took ${at - sentAt} ms to stop`);
    assert.equal(await connectionsOf(pool, appName), 0);
  });

  test('second signal forces exit; the abandoned send is recovered and recorded as uncertain', async () => {
    const [event] = makeEvents(1, 1);
    const receiver = await startFakeReceiver({ latencyMs: (e, n) => (n === 1 ? 3000 : 0) });
    await store([event]);
    const worker = spawnService('src/worker.js', { RECEIVER_URL: receiver.url, WORKER_CONCURRENCY: '1' });
    await waitFor(async () => receiver.requests.length === 1, { what: 'first send' });

    worker.kill('SIGTERM');
    await sleep(200);
    worker.kill('SIGTERM'); // impatient operator
    assert.equal((await worker.exited).code, 1);

    const relay = startWorker({ pool, receiverUrl: receiver.url, concurrency: 1, ...FAST });
    await waitFor(allDelivered, { what: 'recovery' });
    await relay.stop();
    await sleep(3000);
    await receiver.close();

    await checkInvariants([event], receiver);
    assert.equal(await totalUncertain(), 1);
  });

  test('API: SIGTERM -> exits 0, DB connections closed, events already accepted are kept', async () => {
    const port = await freePort();
    const api = spawnService('src/api.js', { API_PORT: String(port) });
    await waitFor(async () => api.logs().some((l) => l.msg === 'listening'), { what: 'api listening' });

    const events = makeEvents(1, 5, 'api');
    for (const e of events) {
      const res = await fetch(`http://127.0.0.1:${port}/events`, { method: 'POST', body: JSON.stringify(e) });
      assert.equal(res.status, 202);
    }
    const appName = `outbox-api-${api.pid}`;
    assert.ok(await connectionsOf(pool, appName) >= 1);

    api.kill('SIGTERM');
    assert.equal((await api.exited).code, 0);
    assert.equal(await connectionsOf(pool, appName), 0);
    const { rows } = await pool.query("SELECT count(*)::int AS n FROM events WHERE user_id LIKE 'api_%'");
    assert.equal(rows[0].n, 5);
  });
});

describe('race: "mark delivered" fallback vs. another slot (found in the Postgres-restart run)', () => {
  test('START_SEND refuses an event that was marked delivered after the slot read it', async () => {
    const { START_SEND_SQL, MARK_DELIVERED_BY_ID_SQL, OLDEST_EVENT_SQL } = await import('../src/worker.js');
    const [event] = makeEvents(1, 1);
    await store([event]);
    // Slot A started a send and got 200, but could not commit (DB restarting).
    await pool.query('UPDATE events SET send_count = 1 WHERE event_id = $1', [event.event_id]);

    // Slot B locks the user and reads the event: still pending, as far as it knows.
    const client = await pool.connect();
    await client.query('BEGIN');
    const seen = (await client.query(OLDEST_EVENT_SQL, [event.user_id, 0])).rows[0];
    assert.equal(seen.event_id, event.event_id);

    // Slot A's fallback now succeeds, without the user's lock.
    await pool.query(MARK_DELIVERED_BY_ID_SQL, [event.event_id]);

    // Slot B must not send it: START_SEND returns no row.
    assert.equal((await pool.query(START_SEND_SQL, [event.event_id])).rowCount, 0);
    await client.query('COMMIT');
    client.release();
    const { rows } = await pool.query('SELECT send_count, attempts, uncertain_sends FROM events');
    assert.deepEqual(rows[0], { send_count: 1, attempts: 1, uncertain_sends: 0 });
  });

  test('START_SEND counts lost sends from the row as it is now, not from an earlier read', async () => {
    const { START_SEND_SQL } = await import('../src/worker.js');
    const [event] = makeEvents(1, 1);
    await store([event]);
    await pool.query('UPDATE events SET send_count = 2, attempts = 0 WHERE event_id = $1', [event.event_id]);
    assert.deepEqual((await pool.query(START_SEND_SQL, [event.event_id])).rows, [{ lost_sends: 2 }]);
    const { rows } = await pool.query('SELECT send_count, attempts, uncertain_sends FROM events');
    assert.deepEqual(rows[0], { send_count: 3, attempts: 2, uncertain_sends: 2 });
  });
});

describe('configuration guard', () => {
  test('worker refuses to start if the stuck-worker timeout is not longer than the receiver timeout', async () => {
    const worker = spawnService('src/worker.js', { RECEIVER_TIMEOUT_MS: '60000', STUCK_WORKER_TIMEOUT_MS: '30000' });
    const { code } = await worker.exited;
    assert.notEqual(code, 0);
  });
});
