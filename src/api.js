// Entry point for the intake API (POST /events on :8080).
import { config } from './config.js';
import { createPool } from './db.js';
import { createIntakeServer } from './intake.js';

const pool = createPool({ max: 10 });
const server = createIntakeServer(pool);

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'api', msg, ...extra }));
}

server.listen(config.apiPort, () => log('listening', { port: config.apiPort }));

// Stop accepting new connections, let in-flight requests finish, then exit.
function shutdown(signal) {
  log('shutting down', { signal });
  server.close(() => pool.end().finally(() => process.exit(0)));
  server.closeIdleConnections();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
