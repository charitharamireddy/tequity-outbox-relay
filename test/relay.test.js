// Worker coordination tests: parallel users, per-user created_at order,
// several worker processes sharing one database.
import { after, before, beforeEach, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { createPool } from '../src/db.js';
import { insertEvent } from '../src/queue.js';
import { createRelay } from '../src/relay.js';
import { checkDelivery, setupTestDb, startFakeReceiver, TEST_DB_URL, waitFor } from './helpers.js';

const PROJECT_ROOT = fileURLToPath(new URL('..', import.meta.url));
const pool = createPool({ max: 30, connectionString: TEST_DB_URL });

const FAST_RETRIES = { receiverTimeoutMs: 5_000, retryBaseMs: 20, retryMaxMs: 100, idlePollMs: 20 };

before(setupTestDb);
beforeEach(() => pool.query('TRUNCATE events, user_queues'));
after(() => pool.end());

// users x perUser events; created_at increases within each user (1s apart).
function makeEvents(userCount, perUser, { prefix = 'usr' } = {}) {
  const base = Date.parse('2026-11-17T10:00:00.000Z');
  const events = [];
  for (let u = 0; u < userCount; u++) {
    for (let i = 0; i < perUser; i++) {
      events.push({
        event_id: randomUUID(),
        user_id: `${prefix}_${u}`,
        created_at: new Date(base + i * 1000 + u).toISOString(),
        type: 'test',
        data: { seq: i },
      });
    }
  }
  return events;
}

// Insert in RANDOM order: delivery order must come from created_at, not insert order.
async function storeShuffled(events) {
  const shuffled = [...events].sort(() => Math.random() - 0.5);
  for (const e of shuffled) {
    await insertEvent(pool, {
      eventId: e.event_id, userId: e.user_id, createdAt: e.created_at, rawBody: JSON.stringify(e),
    });
  }
}

async function pendingCount() {
  const { rows } = await pool.query('SELECT count(*)::int AS n FROM events WHERE delivered_at IS NULL');
  return rows[0].n;
}

function startRelay(receiverUrl, concurrency, overrides = {}) {
  const relay = createRelay({ pool, receiverUrl, concurrency, ...FAST_RETRIES, ...overrides });
  relay.start();
  return relay;
}

describe('one worker process, many slots', () => {
  test('20 users x 25 events, 8 slots: users in parallel, each user strictly in order', async () => {
    const receiver = await startFakeReceiver({ latencyMs: () => Math.random() * 15 });
    const events = makeEvents(20, 25);
    await storeShuffled(events);

    const relay = startRelay(receiver.url, 8);
    await waitFor(async () => (await pendingCount()) === 0, { what: 'all delivered' });
    await relay.stop();
    await receiver.close();

    checkDelivery(receiver.saved, events, assert);
    assert.equal(receiver.peaks.perUser, 1, 'a user had two deliveries in flight at once');
    assert.ok(receiver.peaks.overall > 1, 'different users were never delivered in parallel');
  });

  test('a failing event blocks only its own user (head-of-line), others continue', async () => {
    // User A's first event fails 3 times with 500, then succeeds.
    const [a1, a2, a3, b1, b2, b3] = [...makeEvents(1, 3, { prefix: 'A' }), ...makeEvents(1, 3, { prefix: 'B' })];
    const receiver = await startFakeReceiver({
      respond: (event, attemptNo) => (event.event_id === a1.event_id && attemptNo <= 3 ? 500 : 200),
    });
    await storeShuffled([a1, a2, a3, b1, b2, b3]);

    const relay = startRelay(receiver.url, 4, { retryBaseMs: 50, retryMaxMs: 200 });
    await waitFor(async () => (await pendingCount()) === 0, { what: 'all delivered' });
    await relay.stop();
    await receiver.close();

    checkDelivery(receiver.saved, [a1, a2, a3, b1, b2, b3], assert);
    assert.equal(receiver.attempts.get(a1.event_id), 4, 'A1: 3 failures + 1 success');
    assert.equal(receiver.attempts.get(a2.event_id), 1, 'A2 must not be tried before A1 succeeds');
    const order = receiver.saved.map((e) => e.event_id);
    assert.ok(order.indexOf(b3.event_id) < order.indexOf(a1.event_id), 'user B waited for user A');

    const { rows } = await pool.query('SELECT attempts, last_error FROM events WHERE event_id = $1', [a1.event_id]);
    assert.deepEqual(rows[0], { attempts: 4, last_error: 'HTTP 500' });
  });

  test('fairness: a user with 200 pending events does not starve users with 1', async () => {
    const hot = makeEvents(1, 200, { prefix: 'hot' });
    const small = makeEvents(10, 1, { prefix: 'small' });
    const receiver = await startFakeReceiver({ latencyMs: () => 5 });
    await storeShuffled(hot);
    await storeShuffled(small);

    const relay = startRelay(receiver.url, 2);
    await waitFor(async () => (await pendingCount()) === 0, { what: 'all delivered' });
    await relay.stop();
    await receiver.close();

    checkDelivery(receiver.saved, [...hot, ...small], assert);
    const position = (e) => receiver.saved.findIndex((s) => s.event_id === e.event_id);
    const lastSmall = Math.max(...small.map(position));
    assert.ok(lastSmall < 40, `small users finished at position ${lastSmall} of 210 (should be early)`);
  });
});

describe('several worker processes (like several worker containers)', () => {
  test('3 processes x 4 slots, 30 users x 20 events, some first attempts fail', async () => {
    const events = makeEvents(30, 20);
    const failFirstTry = new Set(events.filter((_, i) => i % 7 === 0).map((e) => e.event_id));
    const receiver = await startFakeReceiver({
      latencyMs: () => Math.random() * 10,
      respond: (event, attemptNo) => (failFirstTry.has(event.event_id) && attemptNo === 1 ? 500 : 200),
    });
    await storeShuffled(events);

    const workers = Array.from({ length: 3 }, () => {
      const child = spawn(process.execPath, ['src/worker.js'], {
        cwd: PROJECT_ROOT,
        env: {
          ...process.env,
          DATABASE_URL: TEST_DB_URL,
          RECEIVER_URL: receiver.url,
          WORKER_CONCURRENCY: '4',
          RECEIVER_TIMEOUT_MS: '5000',
          RETRY_BASE_MS: '20',
          RETRY_MAX_MS: '100',
          IDLE_POLL_MS: '20',
          REORDER_WINDOW_MS: '0',
        },
        stdio: ['ignore', 'pipe', 'inherit'],
      });
      child.output = '';
      child.stdout.on('data', (d) => (child.output += d));
      return child;
    });

    try {
      await waitFor(async () => (await pendingCount()) === 0, { what: 'all delivered' });
    } finally {
      await Promise.all(
        workers.map((w) => new Promise((resolve) => {
          w.on('exit', resolve);
          w.kill('SIGTERM');
        })),
      );
      await receiver.close();
    }

    checkDelivery(receiver.saved, events, assert);
    assert.equal(receiver.peaks.perUser, 1, 'two processes delivered the same user at once');
    assert.ok(receiver.peaks.overall > 4, 'more than one process should deliver in parallel');

    // Every process did real work and shut down gracefully.
    for (const w of workers) {
      const stopped = w.output.split('\n').filter(Boolean).map(JSON.parse).find((l) => l.msg === 'stopped');
      assert.ok(stopped, 'worker did not log a graceful stop');
      assert.ok(stopped.delivered > 0, `worker ${w.pid} delivered nothing`);
    }
  });
});
