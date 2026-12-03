// Retry scenarios end to end: relay + Postgres + a misbehaving receiver.
// "Exactly once" is asserted only where the outcome of every send was known.
// Where it was not (timeout, dropped connection, worker killed mid-send), the
// tests show the duplicate the non-idempotent receiver can get, and that we
// record it in events.uncertain_sends instead of hiding it.
import { after, before, beforeEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { createPool } from '../src/db.js';
import { createIntakeServer } from '../src/intake.js';
import { insertEvent } from '../src/queue.js';
import { createRelay } from '../src/relay.js';
import {
  checkDelivery, freePort, setupTestDb, sleep, startFakeReceiver, TEST_DB_URL, waitFor,
} from './helpers.js';

const PROJECT_ROOT = fileURLToPath(new URL('..', import.meta.url));
const pool = createPool({ max: 40, connectionString: TEST_DB_URL });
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
    await insertEvent(pool, { eventId: e.event_id, userId: e.user_id, createdAt: e.created_at, rawBody: JSON.stringify(e) });
  }
}

async function row(eventId) {
  const { rows } = await pool.query(
    `SELECT delivered_at IS NOT NULL AS delivered, attempts, send_count, uncertain_sends, last_error
     FROM events WHERE event_id = $1`, [eventId]);
  return rows[0];
}

const allDelivered = async () =>
  (await pool.query('SELECT 1 FROM events WHERE delivered_at IS NULL LIMIT 1')).rowCount === 0;

function startRelay(url, concurrency = 4, overrides = {}) {
  const logs = [];
  const relay = createRelay({
    pool, receiverUrl: url, concurrency, ...FAST, ...overrides,
    log: (msg, extra) => logs.push({ msg, ...extra }),
  });
  relay.start();
  relay.logs = logs;
  return relay;
}

function spawnWorker(receiverUrl) {
  const child = spawn(process.execPath, ['src/worker.js'], {
    cwd: PROJECT_ROOT,
    env: {
      ...process.env, DATABASE_URL: TEST_DB_URL, RECEIVER_URL: receiverUrl, WORKER_CONCURRENCY: '2',
      RECEIVER_TIMEOUT_MS: '5000', RETRY_BASE_MS: '20', RETRY_MAX_MS: '100', IDLE_POLL_MS: '20', REORDER_WINDOW_MS: '0',
    },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  child.output = '';
  child.stdout.on('data', (d) => (child.output += d));
  child.exited = new Promise((resolve) => child.on('exit', (code, signal) => resolve({ code, signal })));
  return child;
}

describe('outcome known -> exactly once', () => {
  test('500, 500, then 200 -> retried, saved once, in order', async () => {
    const events = makeEvents(1, 3);
    const receiver = await startFakeReceiver({
      respond: (e, n) => (e.event_id === events[0].event_id && n <= 2 ? 500 : 200),
    });
    await store(events);
    const relay = startRelay(receiver.url);
    await waitFor(allDelivered, { what: 'delivery' });
    await relay.stop();
    await receiver.close();

    checkDelivery(receiver.saved, events, assert);
    assert.deepEqual(await row(events[0].event_id),
      { delivered: true, attempts: 3, send_count: 3, uncertain_sends: 0, last_error: 'HTTP 500' });
  });

  test('other non-2xx (400) is retried too: an accepted event is never dropped', async () => {
    const [event] = makeEvents(1, 1);
    const receiver = await startFakeReceiver({ respond: (e, n) => (n <= 2 ? 400 : 200) });
    await store([event]);
    const relay = startRelay(receiver.url);
    await waitFor(allDelivered, { what: 'delivery' });
    await relay.stop();
    await receiver.close();
    checkDelivery(receiver.saved, [event], assert);
    assert.equal((await row(event.event_id)).attempts, 3);
  });

  test('slow answer (1.5 s, within timeout) -> waited for, saved once, no retry', async () => {
    const [event] = makeEvents(1, 1);
    const receiver = await startFakeReceiver({ latencyMs: () => 1500 });
    await store([event]);
    const relay = startRelay(receiver.url);
    await waitFor(allDelivered, { what: 'delivery' });
    await relay.stop();
    await receiver.close();

    assert.equal(receiver.requests.length, 1);
    checkDelivery(receiver.saved, [event], assert);
    assert.equal((await row(event.event_id)).uncertain_sends, 0);
  });

  test('429 Retry-After: 1 -> that user waits ~1 s, other users are not held up, all saved once', async () => {
    const events = makeEvents(4, 2);
    const limited = events[0]; // usr_0's first event gets the 429
    let limitedAt = null;
    const receiver = await startFakeReceiver({
      respond: (e, n) => {
        if (e.event_id === limited.event_id && n === 1) {
          limitedAt = Date.now();
          return { status: 429, headers: { 'retry-after': '1' } };
        }
        return 200;
      },
    });
    await store(events);
    const relay = startRelay(receiver.url, 4);
    await waitFor(allDelivered, { what: 'delivery' });
    await relay.stop();
    await receiver.close();

    checkDelivery(receiver.saved, events, assert);
    const usr0 = receiver.requests.filter((r) => r.user_id === limited.user_id);
    assert.equal(usr0[0].event_id, limited.event_id);
    assert.ok(usr0[1].at - limitedAt >= 950, `usr_0 retried after ${usr0[1].at - limitedAt} ms, before Retry-After`);
    const others = receiver.saved.filter((e) => e.user_id !== limited.user_id);
    assert.equal(others.length, 6);
    assert.ok(receiver.requests.filter((r) => r.user_id !== limited.user_id).every((r) => r.at < limitedAt + 950),
      'other users were held up by usr_0\'s 429');
  });

  test('receiver down, then back up -> everything saved once, in order, soon after recovery', async () => {
    const port = await freePort();
    const events = makeEvents(3, 3);
    await store(events);
    const relay = startRelay(`http://127.0.0.1:${port}/events`, 4);

    await sleep(1500); // receiver is down
    const { rows } = await pool.query('SELECT DISTINCT last_error FROM events WHERE last_error IS NOT NULL');
    assert.match(rows[0].last_error, /unreachable \(ECONNREFUSED\)/);
    assert.ok(relay.logs.some((l) => l.why === 'receiver unreachable'));

    const receiver = await startFakeReceiver({ port }); // receiver recovers
    const recoveredAt = Date.now();
    await waitFor(allDelivered, { what: 'delivery after recovery' });
    const recoveryMs = Date.now() - recoveredAt;
    await relay.stop();
    await receiver.close();

    checkDelivery(receiver.saved, events, assert);
    assert.ok(recoveryMs < 3000, `took ${recoveryMs} ms after recovery`);
    const uncertain = await pool.query('SELECT sum(uncertain_sends)::int AS n FROM events');
    assert.equal(uncertain.rows[0].n, 0, 'connection refused is never uncertain');
  });

  test('intake keeps accepting while the receiver is slow (every slot busy)', async () => {
    const receiver = await startFakeReceiver({ latencyMs: () => 3000 });
    await store(makeEvents(4, 1, 'busy'));
    const relay = startRelay(receiver.url, 4);
    await waitFor(async () => receiver.requests.length === 4, { what: 'all slots busy' });

    const server = createIntakeServer(pool);
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const url = `http://127.0.0.1:${server.address().port}/events`;
    const started = Date.now();
    const statuses = await Promise.all(makeEvents(4, 25, 'busy').map((e) =>
      fetch(url, { method: 'POST', body: JSON.stringify(e) }).then((r) => r.status)));
    const elapsed = Date.now() - started;
    await new Promise((resolve) => server.close(resolve));
    await relay.stop();
    await receiver.close();

    assert.ok(statuses.every((s) => s === 202), 'all accepted');
    assert.ok(elapsed < 2000, `100 events took ${elapsed} ms while deliveries were stuck`);
  });
});

describe('outcome unknown -> at-least-once, possible duplicate recorded', () => {
  test('timeout: receiver saves late, we resend -> receiver has it twice, recorded as uncertain', async () => {
    const [e1, e2] = makeEvents(1, 2);
    // First send of e1 answers after our 300 ms timeout (but still saves).
    const receiver = await startFakeReceiver({
      latencyMs: (e, n) => (e.event_id === e1.event_id && n === 1 ? 800 : 0),
    });
    await store([e1, e2]);
    const relay = startRelay(receiver.url, 2, { receiverTimeoutMs: 300 });
    await waitFor(async () => (await allDelivered()) && receiver.saved.length >= 3, { what: 'delivery' });
    await relay.stop();
    await receiver.close();

    // What WE did: e2 was only sent after e1's retry was confirmed.
    const sent = receiver.requests.map((r) => r.event_id);
    assert.deepEqual(sent, [e1.event_id, e1.event_id, e2.event_id]);

    // What the receiver ended up with: e1 twice, and the late first copy of e1
    // lands AFTER e2. With an unknown outcome the receiver can get a duplicate
    // and, through it, an out-of-order save. That is the documented limitation.
    const savedIds = receiver.saved.map((e) => e.event_id);
    assert.deepEqual(savedIds, [e1.event_id, e2.event_id, e1.event_id]);
    assert.deepEqual(await row(e1.event_id), {
      delivered: true, attempts: 2, send_count: 2, uncertain_sends: 1, last_error: 'no answer within 300 ms',
    });
    assert.ok(relay.logs.some((l) => l.possible_duplicate && l.event_id === e1.event_id));
  });

  test('connection dropped after the request reached the receiver -> resent, recorded as uncertain', async () => {
    const [event] = makeEvents(1, 1);
    await store([event]);
    // First request: the connection drops before any answer (the receiver may
    // or may not have saved it). Second request: 200.
    const http = await import('node:http');
    let calls = 0;
    const dropping = http.createServer((req, res) => {
      calls++;
      if (calls === 1) return req.socket.destroy();
      res.writeHead(200).end();
    });
    await new Promise((resolve) => dropping.listen(0, '127.0.0.1', resolve));
    const relay = startRelay(`http://127.0.0.1:${dropping.address().port}/events`, 1);
    await waitFor(allDelivered, { what: 'delivery' });
    await relay.stop();
    dropping.closeAllConnections();
    await new Promise((resolve) => dropping.close(resolve));

    assert.equal(calls, 2);
    const r = await row(event.event_id);
    assert.equal(r.uncertain_sends, 1);
    assert.match(r.last_error, /connection lost/);
  });

  test('worker hard-killed mid-send -> next worker resends and records the lost outcome', async () => {
    const [event] = makeEvents(1, 1);
    const receiver = await startFakeReceiver({ latencyMs: (e, n) => (n === 1 ? 1500 : 0) });
    await store([event]);

    const worker = spawnWorker(receiver.url);
    await waitFor(async () => receiver.requests.length === 1, { what: 'first send' });
    worker.kill('SIGKILL'); // crash: no chance to record anything
    await worker.exited;

    const relay = startRelay(receiver.url, 1); // "the next worker"
    await waitFor(async () => (await allDelivered()) && receiver.saved.length === 2, { what: 'resend' });
    await relay.stop();
    await receiver.close();

    assert.equal(receiver.saved.length, 2, 'the first send was saved after the crash, then resent');
    assert.deepEqual(await row(event.event_id), {
      delivered: true, attempts: 2, send_count: 2, uncertain_sends: 1,
      last_error: 'previous send has no recorded outcome (worker stopped mid-send)',
    });
    assert.ok(relay.logs.some((l) => l.possible_duplicate && l.lost_sends === 1));
  });

  test('graceful stop mid-send (SIGTERM) -> in-flight delivery finishes, no duplicate', async () => {
    const [event] = makeEvents(1, 1);
    const receiver = await startFakeReceiver({ latencyMs: () => 1500 });
    await store([event]);

    const worker = spawnWorker(receiver.url);
    await waitFor(async () => receiver.requests.length === 1, { what: 'first send' });
    worker.kill('SIGTERM');
    const { code } = await worker.exited;
    assert.equal(code, 0);

    const relay = startRelay(receiver.url, 1); // a later worker finds nothing to resend
    await sleep(500);
    await relay.stop();
    await receiver.close();

    assert.equal(receiver.requests.length, 1);
    checkDelivery(receiver.saved, [event], assert);
    assert.deepEqual(await row(event.event_id),
      { delivered: true, attempts: 1, send_count: 1, uncertain_sends: 0, last_error: null });
  });
});
