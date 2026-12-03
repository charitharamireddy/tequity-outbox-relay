// Entry point for a worker process: runs WORKER_CONCURRENCY delivery slots.
// Several worker processes/containers can run at once; Postgres row locks keep
// each user owned by a single slot at a time.
import { config } from './config.js';
import { createPool } from './db.js';
import { createRelay } from './relay.js';

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'worker', pid: process.pid, msg, ...extra }));
}

// One connection per slot (held during a delivery) + spare ones for the short
// "send started" commits and the "mark delivered" fallback.
const pool = createPool({
  max: config.workerConcurrency + 10,
  applicationName: `outbox-worker-${process.pid}`,
  // Bounds how long this process can hold a user's lock if it freezes.
  idleInTransactionTimeoutMs: config.stuckWorkerTimeoutMs,
});

const relay = createRelay({
  pool,
  receiverUrl: config.receiverUrl,
  concurrency: config.workerConcurrency,
  receiverTimeoutMs: config.receiverTimeoutMs,
  retryBaseMs: config.retryBaseMs,
  retryMaxMs: config.retryMaxMs,
  idlePollMs: config.idlePollMs,
  reorderWindowMs: config.reorderWindowMs,
  log,
});

relay.start();
log('started', {
  receiverUrl: config.receiverUrl,
  concurrency: config.workerConcurrency,
  receiverTimeoutMs: config.receiverTimeoutMs,
  stuckWorkerTimeoutMs: config.stuckWorkerTimeoutMs,
  reorderWindowMs: config.reorderWindowMs,
});

// Graceful shutdown (SIGTERM from `docker compose stop`, or Ctrl+C):
//   1. stop starting new deliveries; idle slots exit at once
//   2. let in-flight deliveries finish and commit (at most the receiver timeout)
//   3. close every database connection, then exit 0
// A second signal, or the deadline passing, exits immediately. That is a crash
// as far as correctness goes: open transactions roll back, locks are released,
// and the next worker resends (counted in uncertain_sends).
let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) {
    log('second signal, exiting now', { signal });
    process.exit(1);
  }
  shuttingDown = true;
  log('shutting down, finishing in-flight deliveries', { signal });

  const deadlineMs = config.receiverTimeoutMs + 10_000;
  setTimeout(() => {
    log('shutdown deadline passed, exiting now', { deadline_ms: deadlineMs });
    process.exit(1);
  }, deadlineMs).unref();

  await relay.stop();
  await pool.end();
  log('stopped', { ...relay.stats, open_db_connections: pool.totalCount });
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

// A bug that escapes every handler: log it and exit so Docker restarts us.
// Nothing is lost: open transactions roll back and another worker continues.
process.on('uncaughtException', (err) => {
  log('fatal error, exiting', { error: err.stack ?? err.message });
  process.exit(1);
});
process.on('unhandledRejection', (err) => {
  log('fatal error, exiting', { error: err?.stack ?? String(err) });
  process.exit(1);
});
