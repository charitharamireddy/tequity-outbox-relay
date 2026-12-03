// Shared test helpers.
//  - A separate database (outbox_test) so the docker worker never touches test data.
//  - A fake receiver that records what it "saved" and checks concurrency per user.
import http from 'node:http';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { runMigrations } from '../src/migrate.js';

const PROJECT_ROOT = fileURLToPath(new URL('..', import.meta.url));

// Starts src/worker.js or src/api.js as a real separate process against the
// test database. Fast retry settings unless overridden.
//   child.logs()   parsed JSON log lines so far
//   child.exited   resolves to { code, signal, at }
export function spawnService(script, env = {}) {
  const child = spawn(process.execPath, [script], {
    cwd: PROJECT_ROOT,
    env: {
      ...process.env,
      DATABASE_URL: TEST_DB_URL,
      RECEIVER_TIMEOUT_MS: '5000',
      RETRY_BASE_MS: '20',
      RETRY_MAX_MS: '100',
      IDLE_POLL_MS: '20',
      REORDER_WINDOW_MS: '0',
      ...env,
    },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  let output = '';
  child.stdout.on('data', (d) => (output += d));
  child.logs = () => output.split('\n').filter(Boolean).map((l) => JSON.parse(l));
  child.exited = new Promise((resolve) =>
    child.on('exit', (code, signal) => resolve({ code, signal, at: Date.now() })));
  return child;
}

// Open Postgres connections of one of our processes (by its application_name).
export async function connectionsOf(pool, appName) {
  const { rows } = await pool.query(
    'SELECT count(*)::int AS n FROM pg_stat_activity WHERE application_name = $1', [appName]);
  return rows[0].n;
}

const ADMIN_URL = 'postgres://outbox:outbox@127.0.0.1:55432/postgres';
export const TEST_DB_URL =
  process.env.TEST_DATABASE_URL ?? 'postgres://outbox:outbox@127.0.0.1:55432/outbox_test';

export async function setupTestDb() {
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    await admin.query('CREATE DATABASE outbox_test');
  } catch (err) {
    if (err.code !== '42P04') throw err; // 42P04 = already exists
  } finally {
    await admin.end();
  }
  const originalLog = console.log;
  console.log = () => {}; // keep migration logs out of test output
  try {
    await runMigrations(TEST_DB_URL);
  } finally {
    console.log = originalLog;
  }
}

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// A port that nothing is listening on (used as "receiver is down").
export async function freePort() {
  const server = http.createServer();
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

export async function waitFor(check, { timeoutMs = 30_000, everyMs = 50, what = 'condition' } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await sleep(everyMs);
  }
  throw new Error(`timed out waiting for ${what}`);
}

// A misbehaving-on-demand receiver, like theirs: NOT idempotent (every 200 is
// a save, even a repeat).
//   respond(event, attemptNo)   -> status code, or { status, headers } (default 200)
//   latencyMs(event, attemptNo) -> how long to wait before answering
//   port                        -> fixed port (to stop and restart "the same" receiver)
// Like a real slow receiver, it saves when it answers 200, even if our client
// has already given up on the request (that is how timeouts create duplicates).
export async function startFakeReceiver({ respond = () => 200, latencyMs = () => 0, port = 0 } = {}) {
  const saved = []; // events in the order they were saved
  const requests = []; // { event_id, user_id, at } every request, in arrival order
  const attempts = new Map(); // event_id -> number of requests received
  const inFlightByUser = new Map();
  let inFlight = 0;
  const peaks = { overall: 0, perUser: 0 };

  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', async () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      const event = JSON.parse(raw);
      const attemptNo = (attempts.get(event.event_id) ?? 0) + 1;
      attempts.set(event.event_id, attemptNo);
      requests.push({ event_id: event.event_id, user_id: event.user_id, at: Date.now() });

      inFlight++;
      const userInFlight = (inFlightByUser.get(event.user_id) ?? 0) + 1;
      inFlightByUser.set(event.user_id, userInFlight);
      peaks.overall = Math.max(peaks.overall, inFlight);
      peaks.perUser = Math.max(peaks.perUser, userInFlight);

      await sleep(latencyMs(event, attemptNo));
      const answer = respond(event, attemptNo);
      const { status, headers = {} } = typeof answer === 'number'
        ? { status: answer, headers: answer === 429 ? { 'retry-after': '1' } : {} }
        : answer;
      if (status === 200) saved.push({ ...event, raw });

      inFlight--;
      inFlightByUser.set(event.user_id, inFlightByUser.get(event.user_id) - 1);
      if (!res.destroyed) res.writeHead(status, headers).end();
    });
  });
  await new Promise((resolve) => server.listen(port, '127.0.0.1', resolve));

  return {
    url: `http://127.0.0.1:${server.address().port}/events`,
    port: server.address().port,
    saved,
    requests,
    attempts,
    peaks,
    close: () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(resolve);
      }),
  };
}

// Asserts the two pass criteria on what the receiver saved:
//  - every expected event saved exactly once
//  - per user, saved in created_at order
export function checkDelivery(saved, expectedEvents, assert) {
  const counts = new Map();
  for (const e of saved) counts.set(e.event_id, (counts.get(e.event_id) ?? 0) + 1);
  for (const e of expectedEvents) {
    assert.equal(counts.get(e.event_id), 1, `event ${e.event_id} saved ${counts.get(e.event_id) ?? 0} times`);
  }
  assert.equal(saved.length, expectedEvents.length, 'unexpected extra saves');

  const byUser = new Map();
  for (const e of saved) {
    if (!byUser.has(e.user_id)) byUser.set(e.user_id, []);
    byUser.get(e.user_id).push(e.created_at);
  }
  for (const [userId, times] of byUser) {
    const sorted = [...times].sort((a, b) => Date.parse(a) - Date.parse(b));
    assert.deepEqual(times, sorted, `user ${userId} received events out of created_at order`);
  }
}
