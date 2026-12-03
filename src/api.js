// Entry point for the intake API (POST /events on :8080).
import { config } from './config.js';
import { createPool } from './db.js';
import { createIntakeServer } from './intake.js';

const pool = createPool({ max: 10, applicationName: `outbox-api-${process.pid}` });
const server = createIntakeServer(pool);

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'api', pid: process.pid, msg, ...extra }));
}

server.listen(config.apiPort, () => log('listening', { port: config.apiPort }));

// Graceful shutdown: stop accepting connections, let in-flight requests finish
// (each either commits and gets its 2xx, or gets no 2xx), close DB connections.
const SHUTDOWN_DEADLINE_MS = 10_000;
let shuttingDown = false;
function shutdown(signal) {
  if (shuttingDown) {
    log('second signal, exiting now', { signal });
    process.exit(1);
  }
  shuttingDown = true;
  log('shutting down', { signal });
  setTimeout(() => {
    log('shutdown deadline passed, exiting now');
    process.exit(1);
  }, SHUTDOWN_DEADLINE_MS).unref();

  server.close(async () => {
    await pool.end();
    log('stopped', { open_db_connections: pool.totalCount });
    process.exit(0);
  });
  server.closeIdleConnections(); // keep-alive connections with no request in progress
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

process.on('uncaughtException', (err) => {
  log('fatal error, exiting', { error: err.stack ?? err.message });
  process.exit(1);
});
process.on('unhandledRejection', (err) => {
  log('fatal error, exiting', { error: err?.stack ?? String(err) });
  process.exit(1);
});
