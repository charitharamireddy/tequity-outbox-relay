// Integration tests for POST /events against Postgres from docker compose
// (separate database outbox_test). Run: docker compose up -d && npm test
import { after, before, describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createPool } from '../src/config.js';
import http from 'node:http';
import { createApp, MAX_BODY_BYTES } from '../src/api.js';
import { setupTestDb, TEST_DB_URL } from './helpers.js';

const RUN = randomUUID().slice(0, 8); // keeps this run's rows separate
const pool = createPool({ max: 20, connectionString: TEST_DB_URL });
let server;
let baseUrl;

before(async () => {
  await setupTestDb();
  server = http.createServer(createApp(pool));
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  baseUrl = `http://127.0.0.1:${server.address().port}`;
});

after(async () => {
  await pool.query('DELETE FROM events WHERE user_id LIKE $1', [`test_${RUN}_%`]);
  await pool.query('DELETE FROM user_queues WHERE user_id LIKE $1', [`test_${RUN}_%`]);
  await new Promise((resolve) => server.close(resolve));
  await pool.end();
});

function newEvent(overrides = {}) {
  return {
    event_id: randomUUID(),
    user_id: `test_${RUN}_u1`,
    created_at: '2026-11-17T10:42:07.318Z',
    type: 'user.updated',
    data: { email: 'a@example.com' },
    ...overrides,
  };
}

async function post(body, { path = '/events', method = 'POST' } = {}) {
  const res = await fetch(baseUrl + path, {
    method,
    headers: { 'content-type': 'application/json' },
    body: typeof body === 'string' || Buffer.isBuffer(body) ? body : JSON.stringify(body),
  });
  return { status: res.status, body: await res.json() };
}

async function storedRows(eventId) {
  const { rows } = await pool.query(
    'SELECT user_id, created_at, payload::text AS payload, delivered_at FROM events WHERE event_id = $1',
    [eventId],
  );
  return rows;
}

describe('successful requests', () => {
  test('valid event -> 202, stored as pending, user row created', async () => {
    const event = newEvent();
    const res = await post(event);
    assert.equal(res.status, 202);
    assert.deepEqual(res.body, { status: 'accepted', event_id: event.event_id });

    const rows = await storedRows(event.event_id);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].user_id, event.user_id);
    assert.equal(rows[0].created_at.toISOString(), event.created_at);
    assert.equal(rows[0].delivered_at, null);

    const users = await pool.query('SELECT 1 FROM user_queues WHERE user_id = $1', [event.user_id]);
    assert.equal(users.rowCount, 1);
  });

  test('payload is stored byte-for-byte (key order, spacing, big numbers)', async () => {
    const eventId = randomUUID();
    const raw =
      `{ "data": {"id": 12345678901234567890, "price": 1.50, "b": 1, "a": 2},\n` +
      `  "user_id": "test_${RUN}_u1", "event_id": "${eventId}",` +
      `  "created_at": "2026-11-17T10:42:08.000Z", "type": "x", "note": "caf\\u00e9 ☕" }`;
    const res = await post(raw);
    assert.equal(res.status, 202);
    const rows = await storedRows(eventId);
    assert.equal(rows[0].payload, raw);
  });

  test('timezone offsets are accepted and normalised for ordering', async () => {
    const event = newEvent({ created_at: '2026-11-17T12:42:07.318+02:00' });
    assert.equal((await post(event)).status, 202);
    const rows = await storedRows(event.event_id);
    assert.equal(rows[0].created_at.toISOString(), '2026-11-17T10:42:07.318Z');
  });

  test('extra and missing optional fields (type, data) are accepted', async () => {
    const { type, data, ...minimal } = newEvent();
    assert.equal((await post(minimal)).status, 202);
    assert.equal((await post(newEvent({ extra: [1, 2, 3] }))).status, 202);
  });
});

describe('duplicate events', () => {
  test('same event twice -> 202 then 200 duplicate, stored once', async () => {
    const event = newEvent();
    assert.equal((await post(event)).status, 202);
    const second = await post(event);
    assert.equal(second.status, 200);
    assert.deepEqual(second.body, { status: 'duplicate', event_id: event.event_id });
    assert.equal((await storedRows(event.event_id)).length, 1);
  });

  test('same event_id with a different body -> first version kept', async () => {
    const first = newEvent({ data: { v: 'first' } });
    const second = { ...first, data: { v: 'second' } };
    assert.equal((await post(first)).status, 202);
    assert.equal((await post(second)).status, 200);
    const rows = await storedRows(first.event_id);
    assert.equal(rows.length, 1);
    assert.equal(JSON.parse(rows[0].payload).data.v, 'first');
  });

  test('25 concurrent copies -> exactly one 202, the rest 200, stored once', async () => {
    const event = newEvent();
    const results = await Promise.all(Array.from({ length: 25 }, () => post(event)));
    const statuses = results.map((r) => r.status);
    assert.equal(statuses.filter((s) => s === 202).length, 1);
    assert.equal(statuses.filter((s) => s === 200).length, 24);
    assert.equal((await storedRows(event.event_id)).length, 1);
  });
});

describe('invalid requests -> 4xx and nothing stored', () => {
  const cases = [
    ['not JSON', '{"event_id": "x",', /not valid JSON/],
    ['empty body', '', /not valid JSON/],
    ['JSON array', '[1,2,3]', /JSON object/],
    ['JSON null', 'null', /JSON object/],
    ['missing event_id', { user_id: 'u', created_at: '2026-11-17T10:42:07Z' }, /event_id/],
    ['empty event_id', { event_id: '', user_id: 'u', created_at: '2026-11-17T10:42:07Z' }, /event_id/],
    ['numeric event_id', { event_id: 42, user_id: 'u', created_at: '2026-11-17T10:42:07Z' }, /event_id/],
    ['missing user_id', { event_id: 'e', created_at: '2026-11-17T10:42:07Z' }, /user_id/],
    ['empty user_id', { event_id: 'e', user_id: '', created_at: '2026-11-17T10:42:07Z' }, /user_id/],
    ['missing created_at', { event_id: 'e', user_id: 'u' }, /created_at/],
    ['created_at not a date', { event_id: 'e', user_id: 'u', created_at: 'yesterday' }, /created_at/],
    ['created_at impossible date', { event_id: 'e', user_id: 'u', created_at: '2026-13-45T10:42:07Z' }, /created_at/],
    ['created_at without timezone', { event_id: 'e', user_id: 'u', created_at: '2026-11-17T10:42:07' }, /created_at/],
    ['created_at as number', { event_id: 'e', user_id: 'u', created_at: 1763376127318 }, /created_at/],
  ];

  for (const [name, body, message] of cases) {
    test(name, async () => {
      const eventId = `invalid_${RUN}_${randomUUID()}`;
      const payload =
        typeof body === 'object' && body !== null && body.event_id === 'e'
          ? { ...body, event_id: eventId }
          : body;
      const res = await post(payload);
      assert.equal(res.status, 400);
      assert.match(res.body.error, message);
      assert.equal((await storedRows(eventId)).length, 0);
    });
  }

  test('invalid UTF-8 -> 400', async () => {
    const bytes = Buffer.concat([Buffer.from('{"event_id":"'), Buffer.from([0xff, 0xfe]), Buffer.from('"}')]);
    const res = await post(bytes);
    assert.equal(res.status, 400);
    assert.match(res.body.error, /UTF-8/);
  });

  test('body over 1 MB -> 413', async () => {
    const big = JSON.stringify(newEvent({ data: 'x'.repeat(MAX_BODY_BYTES) }));
    const res = await post(big);
    assert.equal(res.status, 413);
  });

  test('GET /events -> 405, unknown path -> 404', async () => {
    const get = await fetch(`${baseUrl}/events`);
    assert.equal(get.status, 405);
    assert.equal(get.headers.get('allow'), 'POST');
    assert.equal((await post(newEvent(), { path: '/nope' })).status, 404);
  });
});

describe('storage failure', () => {
  test('database unreachable -> 503 (never 2xx without a commit)', async () => {
    const pg = (await import('pg')).default;
    const deadPool = new pg.Pool({
      connectionString: 'postgres://outbox:outbox@127.0.0.1:1/outbox',
      connectionTimeoutMillis: 500,
    });
    const deadServer = http.createServer(createApp(deadPool));
    await new Promise((resolve) => deadServer.listen(0, '127.0.0.1', resolve));
    try {
      const res = await fetch(`http://127.0.0.1:${deadServer.address().port}/events`, {
        method: 'POST',
        body: JSON.stringify(newEvent()),
      });
      assert.equal(res.status, 503);
    } finally {
      await new Promise((resolve) => deadServer.close(resolve));
      await deadPool.end();
    }
  });
});
