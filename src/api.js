// The intake API (Express), port 8080.
//
//   POST /events   validate the event, save it in Postgres, then answer:
//                    202 accepted   new event, saved
//                    200 duplicate  this event_id was already saved
//                    400            invalid event, nothing saved
//                    413            body over 1 MB
//                    503            Postgres unavailable, nothing saved (sender retries)
//   GET /health    200 when Postgres answers
//
// We answer 2xx only AFTER the event is committed: a 2xx is our promise that
// the event will reach the endpoint.
import { pathToFileURL } from 'node:url';
import express from 'express';
import { config, createPool } from './config.js';

export const MAX_BODY_BYTES = 1024 * 1024; // 1 MB

// ISO 8601 with a required timezone (Z or ±HH:MM). Without a timezone we could
// not tell where the event belongs in its user's order.
const ISO_TIMESTAMP = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$/i;

// Saves the event, and adds its user to user_queues if the user is new.
//
// - One SQL statement = one transaction: the event and its user row are saved
//   together, or not at all. A pending event never exists without its user row.
// - ON CONFLICT (event_id) DO NOTHING: if this event_id is already saved (the
//   sender sent it again), nothing is inserted and rowCount is 0. That is how
//   duplicates are detected, safely even when two copies arrive at the same time.
// - ON CONFLICT (user_id) DO NOTHING on user_queues never waits for a worker that
//   holds a lock on that user's row, so the API keeps accepting events while a
//   delivery to a slow endpoint is in progress.
// Exported so tests can store events exactly the way the API does.
export const INSERT_EVENT_SQL = `
  WITH ensure_user AS (
    INSERT INTO user_queues (user_id) VALUES ($2)
    ON CONFLICT (user_id) DO NOTHING
  )
  INSERT INTO events (event_id, user_id, created_at, payload)
  VALUES ($1, $2, $3, $4)
  ON CONFLICT (event_id) DO NOTHING`;

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'api', pid: process.pid, msg, ...extra }));
}

// Builds the Express app. Exported so tests can run it against a test database.
export function createApp(pool) {
  const app = express();
  app.disable('x-powered-by');

  // express.raw keeps the body as raw bytes instead of parsing it. We store and
  // forward the body exactly as received: parsing and re-serialising would change
  // key order and spacing, and corrupt big numbers such as 12345678901234567890.
  // type: accept any Content-Type (the sender does not have to set one).
  // limit: bodies over 1 MB are rejected with 413 by Express.
  const rawBody = express.raw({ type: () => true, limit: MAX_BODY_BYTES });

  app.post('/events', rawBody, async (req, res) => {
    // 1. Decode the body. It must be valid UTF-8 JSON, and it must be an object.
    const bodyBytes = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0); // no body at all -> empty
    let bodyText;
    try {
      bodyText = new TextDecoder('utf-8', { fatal: true }).decode(bodyBytes);
    } catch {
      return res.status(400).json({ error: 'body is not valid UTF-8' });
    }
    let event;
    try {
      event = JSON.parse(bodyText);
    } catch {
      return res.status(400).json({ error: 'body is not valid JSON' });
    }
    if (event === null || typeof event !== 'object' || Array.isArray(event)) {
      return res.status(400).json({ error: 'body must be a JSON object' });
    }

    // 2. Check the three fields we rely on. type and data are not checked: the
    //    body is forwarded unchanged, so we don't need to understand them.
    const { event_id: eventId, user_id: userId, created_at: createdAt } = event;
    if (typeof eventId !== 'string' || eventId === '') {
      return res.status(400).json({ error: 'event_id must be a non-empty string' });
    }
    if (typeof userId !== 'string' || userId === '') {
      return res.status(400).json({ error: 'user_id must be a non-empty string' });
    }
    if (typeof createdAt !== 'string' || !ISO_TIMESTAMP.test(createdAt) || Number.isNaN(Date.parse(createdAt))) {
      return res.status(400).json({
        error: 'created_at must be an ISO 8601 timestamp with a timezone, e.g. 2026-11-17T10:42:07.318Z',
      });
    }

    // 3. Save it. We store bodyText (the original text), not the parsed object.
    let result;
    try {
      result = await pool.query(INSERT_EVENT_SQL, [eventId, userId, createdAt, bodyText]);
    } catch (err) {
      // Postgres error class 22 = bad data (e.g. a timestamp out of range): the sender's fault.
      if (typeof err.code === 'string' && err.code.startsWith('22')) {
        return res.status(400).json({ error: `invalid event: ${err.message}` });
      }
      // Anything else (database down, too busy): the event is NOT saved, so never answer 2xx.
      log('store failed', { event_id: eventId, error: err.message });
      return res.status(503).json({ error: 'event not stored, please retry' });
    }

    // 4. Answer. rowCount 1 = the event was inserted now; 0 = it was already saved.
    if (result.rowCount === 1) {
      return res.status(202).json({ status: 'accepted', event_id: eventId });
    }
    return res.status(200).json({ status: 'duplicate', event_id: eventId });
  });

  // Any other method on /events.
  app.all('/events', (req, res) => {
    res.set('allow', 'POST').status(405).json({ error: 'use POST' });
  });

  app.get('/health', async (req, res) => {
    try {
      await pool.query('SELECT 1');
      res.status(200).json({ status: 'ok' });
    } catch {
      res.status(503).json({ status: 'db unavailable' });
    }
  });

  app.use((req, res) => {
    res.status(404).json({ error: 'not found' });
  });

  // Errors raised by Express itself, mainly the 1 MB body limit.
  app.use((err, req, res, next) => {
    if (err.type === 'entity.too.large') {
      return res.status(413).json({ error: `body larger than ${MAX_BODY_BYTES} bytes` });
    }
    if (err.status >= 400 && err.status < 500) {
      return res.status(err.status).json({ error: err.message });
    }
    log('unexpected error', { error: err.message });
    res.status(500).json({ error: 'internal error' });
  });

  return app;
}

// ---------------------------------------------------------------------------
// Startup: only when run as a program (node src/api.js), not when a test imports it.
// ---------------------------------------------------------------------------
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const pool = createPool({ max: 10, applicationName: `outbox-api-${process.pid}` });
  const server = createApp(pool).listen(config.apiPort, () => log('listening', { port: config.apiPort }));

  // Graceful shutdown: stop accepting connections, let requests in progress finish
  // (each either commits and gets its 2xx, or gets no 2xx), close DB connections.
  // A second signal, or 10 seconds passing, exits immediately.
  let shuttingDown = false;
  const shutdown = (signal) => {
    if (shuttingDown) {
      log('second signal, exiting now', { signal });
      process.exit(1);
    }
    shuttingDown = true;
    log('shutting down', { signal });
    setTimeout(() => {
      log('shutdown deadline passed, exiting now');
      process.exit(1);
    }, 10_000).unref();

    server.close(async () => {
      await pool.end();
      log('stopped', { open_db_connections: pool.totalCount });
      process.exit(0);
    });
    server.closeIdleConnections(); // keep-alive connections with no request in progress
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  // An unexpected crash needs no handler: Node exits with code 1 and Docker restarts
  // the container. No event is lost: we only answer 2xx after a commit.
}
