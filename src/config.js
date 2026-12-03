// Settings and the Postgres connection pool, shared by the api, the worker and
// migrate. Every setting has a default, so no .env file is needed;
// docker-compose.yml sets them explicitly so they are visible in one place.
import pg from 'pg';

// Reads a whole-number setting from the environment; fails fast on a bad value.
function readNumber(name, fallback, { allowZero = false } = {}) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value < 0 || (value === 0 && !allowZero)) {
    throw new Error(`${name} must be a whole number${allowZero ? ' >= 0' : ' > 0'}, got "${raw}"`);
  }
  return value;
}

const receiverTimeoutMs = readNumber('RECEIVER_TIMEOUT_MS', 60_000);

// The longest a worker can hold a user's lock without talking to Postgres. A
// worker that freezes mid-delivery has its session ended by Postgres after this
// long, which rolls back and frees the user for other workers.
// It MUST be longer than the receiver timeout: otherwise a slow but healthy
// delivery could lose its lock while still sending (duplicate and order risk).
const stuckWorkerTimeoutMs = readNumber('STUCK_WORKER_TIMEOUT_MS', receiverTimeoutMs + 30_000);
if (stuckWorkerTimeoutMs <= receiverTimeoutMs + 1_000) {
  throw new Error(
    `STUCK_WORKER_TIMEOUT_MS (${stuckWorkerTimeoutMs}) must be more than 1 s longer than ` +
      `RECEIVER_TIMEOUT_MS (${receiverTimeoutMs})`,
  );
}

export const config = Object.freeze({
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://outbox:outbox@127.0.0.1:55432/outbox',
  receiverUrl: process.env.RECEIVER_URL ?? 'http://localhost:9000/events',
  apiPort: readNumber('API_PORT', 8080),
  // Delivery slots per worker process = deliveries in progress at the same time.
  workerConcurrency: readNumber('WORKER_CONCURRENCY', 50),
  receiverTimeoutMs,
  stuckWorkerTimeoutMs,
  // Retry delays: base, 2x, 4x ... capped at max. Short, so delivery resumes
  // within seconds of the endpoint recovering (the assignment allows 5 minutes).
  retryBaseMs: readNumber('RETRY_BASE_MS', 200),
  retryMaxMs: readNumber('RETRY_MAX_MS', 5_000),
  // How long an idle slot waits before asking Postgres for work again.
  idlePollMs: readNumber('IDLE_POLL_MS', 200),
  // Reordering window: an event is sent only after it has been saved this long,
  // so an earlier event of the same user that arrives slightly late still goes
  // first. 0 turns it off.
  reorderWindowMs: readNumber('REORDER_WINDOW_MS', 2_000, { allowZero: true }),
});

// One pool per process (api or worker).
//   applicationName             shown in Postgres' pg_stat_activity: who holds what
//   idleInTransactionTimeoutMs  Postgres ends a session that sits inside an open
//                               transaction longer than this; the limit on how long
//                               a frozen worker can hold a lock
export function createPool({ max, connectionString = config.databaseUrl, applicationName, idleInTransactionTimeoutMs }) {
  const pool = new pg.Pool({
    connectionString,
    max,
    connectionTimeoutMillis: 5_000,
    keepAlive: true,
    application_name: applicationName,
    idle_in_transaction_session_timeout: idleInTransactionTimeoutMs,
  });
  // An idle connection can fail (e.g. Postgres restarted). Without this handler
  // the error would crash the process; the pool simply replaces the connection.
  pool.on('error', (err) => {
    console.error(JSON.stringify({ msg: 'idle db connection error', error: err.message }));
  });
  return pool;
}
