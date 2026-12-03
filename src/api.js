// PLACEHOLDER for the setup step: proves the container starts after migrations,
// reaches Postgres and listens on :8080. POST /events is implemented in the next step.
import http from 'node:http';
import { config } from './config.js';
import { createPool } from './db.js';

const pool = createPool({ max: 10 });

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'api', msg, ...extra }));
}

const server = http.createServer(async (req, res) => {
  if (req.method === 'GET' && req.url === '/health') {
    try {
      await pool.query('SELECT 1');
      res.writeHead(200, { 'content-type': 'application/json' }).end('{"status":"ok"}');
    } catch {
      res.writeHead(503, { 'content-type': 'application/json' }).end('{"status":"db unavailable"}');
    }
    return;
  }
  res.writeHead(404).end();
});

server.listen(config.apiPort, () => log('listening', { port: config.apiPort }));

function shutdown(signal) {
  log('shutting down', { signal });
  server.close(() => pool.end().finally(() => process.exit(0)));
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
