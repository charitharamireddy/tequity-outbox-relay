// PLACEHOLDER for the setup step: proves the container starts after migrations,
// reaches Postgres and stays up. Delivery loops are implemented in a later step.
import { config } from './config.js';
import { createPool } from './db.js';

const pool = createPool({ max: config.workerConcurrency });

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'worker', msg, ...extra }));
}

const { rows } = await pool.query(
  "SELECT count(*)::int AS pending FROM events WHERE delivered_at IS NULL",
);
log('started', {
  receiverUrl: config.receiverUrl,
  concurrency: config.workerConcurrency,
  pending: rows[0].pending,
});

const keepAlive = setInterval(() => {}, 60_000);

function shutdown(signal) {
  log('shutting down', { signal });
  clearInterval(keepAlive);
  pool.end().finally(() => process.exit(0));
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
