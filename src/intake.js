// POST /events: validate, store, then answer.
// A 2xx is sent only after the event is committed to Postgres.
import http from 'node:http';
import { insertEvent } from './queue.js';

export const MAX_BODY_BYTES = 1024 * 1024; // 1 MB

// ISO 8601 with a required timezone (Z or ±HH:MM). Without a timezone the
// position of the event in its user's order would be ambiguous.
const ISO_TIMESTAMP =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$/i;

const utf8 = new TextDecoder('utf-8', { fatal: true });

class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

// Reads the body as raw bytes. It is kept exactly as received and stored as-is:
// re-serialising a parsed object would change key order, spacing and big numbers.
function readRawBody(req) {
  return new Promise((resolve, reject) => {
    const declared = Number(req.headers['content-length']);
    if (declared > MAX_BODY_BYTES) {
      reject(new HttpError(413, `body larger than ${MAX_BODY_BYTES} bytes`));
      req.resume(); // drain and discard
      return;
    }
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size <= MAX_BODY_BYTES) chunks.push(chunk); // beyond the limit: discard
    });
    req.on('end', () => {
      if (size > MAX_BODY_BYTES) {
        reject(new HttpError(413, `body larger than ${MAX_BODY_BYTES} bytes`));
      } else {
        resolve(Buffer.concat(chunks));
      }
    });
    req.on('error', reject);
  });
}

function nonEmptyString(value) {
  return typeof value === 'string' && value.length > 0;
}

// Returns the fields we need. The full raw body is what gets stored and forwarded.
export function parseEvent(bodyBytes) {
  let text;
  try {
    text = utf8.decode(bodyBytes);
  } catch {
    throw new HttpError(400, 'body is not valid UTF-8');
  }

  let event;
  try {
    event = JSON.parse(text);
  } catch {
    throw new HttpError(400, 'body is not valid JSON');
  }
  if (event === null || typeof event !== 'object' || Array.isArray(event)) {
    throw new HttpError(400, 'body must be a JSON object');
  }

  const { event_id: eventId, user_id: userId, created_at: createdAt } = event;
  if (!nonEmptyString(eventId)) {
    throw new HttpError(400, 'event_id must be a non-empty string');
  }
  if (!nonEmptyString(userId)) {
    throw new HttpError(400, 'user_id must be a non-empty string');
  }
  if (
    !nonEmptyString(createdAt) ||
    !ISO_TIMESTAMP.test(createdAt) ||
    Number.isNaN(Date.parse(createdAt))
  ) {
    throw new HttpError(
      400,
      'created_at must be an ISO 8601 timestamp with a timezone, e.g. 2026-11-17T10:42:07.318Z',
    );
  }

  return { eventId, userId, createdAt, rawBody: text };
}

function sendJson(res, status, body, headers = {}) {
  res.writeHead(status, { 'content-type': 'application/json', ...headers });
  res.end(JSON.stringify(body));
}

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'api', msg, ...extra }));
}

async function handleEvent(req, res, pool) {
  const event = parseEvent(await readRawBody(req));

  let isNew;
  try {
    isNew = await insertEvent(pool, event);
  } catch (err) {
    // Postgres class 22 = data exception (e.g. a timestamp out of range): bad input.
    if (typeof err.code === 'string' && err.code.startsWith('22')) {
      throw new HttpError(400, `invalid event: ${err.message}`);
    }
    // Anything else (database down, pool exhausted): not stored, so never 2xx.
    log('store failed', { event_id: event.eventId, error: err.message });
    throw new HttpError(503, 'event not stored, please retry');
  }

  if (isNew) {
    sendJson(res, 202, { status: 'accepted', event_id: event.eventId });
  } else {
    sendJson(res, 200, { status: 'duplicate', event_id: event.eventId });
  }
}

async function handleHealth(res, pool) {
  try {
    await pool.query('SELECT 1');
    sendJson(res, 200, { status: 'ok' });
  } catch {
    sendJson(res, 503, { status: 'db unavailable' });
  }
}

export function createIntakeServer(pool) {
  return http.createServer(async (req, res) => {
    const path = new URL(req.url, 'http://localhost').pathname;
    try {
      if (path === '/events') {
        if (req.method !== 'POST') {
          req.resume();
          return sendJson(res, 405, { error: 'use POST' }, { allow: 'POST' });
        }
        return await handleEvent(req, res, pool);
      }
      if (path === '/health' && req.method === 'GET') {
        return await handleHealth(res, pool);
      }
      req.resume();
      sendJson(res, 404, { error: 'not found' });
    } catch (err) {
      if (res.headersSent) return;
      if (err instanceof HttpError) {
        sendJson(res, err.status, { error: err.message });
      } else {
        log('unexpected error', { error: err.message });
        sendJson(res, 500, { error: 'internal error' });
      }
    }
  });
}
