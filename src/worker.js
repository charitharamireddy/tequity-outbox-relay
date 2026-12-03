// Entry point for a worker process: runs WORKER_CONCURRENCY delivery slots.
// Several worker processes/containers can run at once; Postgres row locks keep
// each user owned by a single slot at a time.
import { config } from './config.js';
import { createPool } from './db.js';
import { createRelay } from './relay.js';

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'worker', pid: process.pid, msg, ...extra }));
}

// One connection per slot (held during a delivery) + a few spare for the short
// "send started" commits and the "mark delivered" fallback.
const pool = createPool({ max: config.workerConcurrency + 10 });

const relay = createRelay({
  pool,
  receiverUrl: config.receiverUrl,
  concurrency: config.workerConcurrency,
  receiverTimeoutMs: config.receiverTimeoutMs,
  retryBaseMs: config.retryBaseMs,
  retryMaxMs: config.retryMaxMs,
  idlePollMs: config.idlePollMs,
  log,
});

relay.start();
log('started', { receiverUrl: config.receiverUrl, concurrency: config.workerConcurrency });

let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  log('shutting down, finishing in-flight deliveries', { signal });
  await relay.stop();
  await pool.end();
  log('stopped', { ...relay.stats });
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
