// All settings in one place. Every value has a default, so the service runs
// without a .env file; docker-compose.yml sets them explicitly for visibility.

function intFromEnv(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer, got "${raw}"`);
  }
  return value;
}

function nonNegativeIntFromEnv(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value < 0) {
    throw new Error(`${name} must be a whole number >= 0, got "${raw}"`);
  }
  return value;
}

const receiverTimeoutMs = intFromEnv('RECEIVER_TIMEOUT_MS', 60_000);

// Upper bound on how long a worker can hold a user's lock without talking to
// Postgres. A worker that freezes or hangs mid-delivery has its session ended by
// Postgres after this long, which rolls back and frees the user for others.
// It MUST exceed the receiver timeout: otherwise a healthy but slow delivery
// would lose its lock while still sending (duplicate and out-of-order risk).
const stuckWorkerTimeoutMs = intFromEnv('STUCK_WORKER_TIMEOUT_MS', receiverTimeoutMs + 30_000);
if (stuckWorkerTimeoutMs <= receiverTimeoutMs + 1_000) {
  throw new Error(
    `STUCK_WORKER_TIMEOUT_MS (${stuckWorkerTimeoutMs}) must be more than 1 s longer than ` +
      `RECEIVER_TIMEOUT_MS (${receiverTimeoutMs})`,
  );
}

export const config = Object.freeze({
  databaseUrl:
    process.env.DATABASE_URL ?? 'postgres://outbox:outbox@127.0.0.1:55432/outbox',
  receiverUrl: process.env.RECEIVER_URL ?? 'http://localhost:9000/events',
  apiPort: intFromEnv('API_PORT', 8080),
  // Delivery slots per worker process = deliveries in flight at the same time.
  workerConcurrency: intFromEnv('WORKER_CONCURRENCY', 50),
  receiverTimeoutMs,
  stuckWorkerTimeoutMs,
  // Retry delay after a failed attempt: base * 2^(attempt-1), capped. Kept short so
  // events arrive within 5 minutes of the receiver recovering.
  retryBaseMs: intFromEnv('RETRY_BASE_MS', 200),
  retryMaxMs: intFromEnv('RETRY_MAX_MS', 5_000),
  // How long an idle slot waits before asking Postgres for work again.
  idlePollMs: intFromEnv('IDLE_POLL_MS', 200),
  // Reordering window: an event is sent only once it has been stored this long,
  // so an earlier event (by created_at) of the same user that reaches us a little
  // later still goes first. 0 disables it.
  reorderWindowMs: nonNegativeIntFromEnv('REORDER_WINDOW_MS', 2_000),
});
