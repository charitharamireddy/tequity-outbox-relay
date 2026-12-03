// How each receiver behaviour is classified (no database involved).
import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { parseRetryAfter, sendToReceiver } from '../src/receiver.js';
import { freePort, sleep } from './helpers.js';

const PAYLOAD = '{"event_id":"e1", "user_id":"u1",  "n": 12345678901234567890}';

// Starts a one-off server; handler(req, res, body) decides the behaviour.
async function withServer(handler, run) {
  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => handler(req, res, Buffer.concat(chunks).toString('utf8')));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    return await run(`http://127.0.0.1:${server.address().port}/events`);
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
}

describe('successful responses', () => {
  for (const status of [200, 201, 204]) {
    test(`${status} -> delivered`, () =>
      withServer((req, res) => res.writeHead(status).end(), async (url) => {
        assert.deepEqual(await sendToReceiver(url, PAYLOAD, 2000), { outcome: 'delivered', reason: 'ok', status });
      }));
  }

  test('payload is forwarded unchanged as application/json POST', async () => {
    let seen;
    await withServer((req, res, body) => {
      seen = { method: req.method, type: req.headers['content-type'], body };
      res.writeHead(200).end();
    }, (url) => sendToReceiver(url, PAYLOAD, 2000));
    assert.deepEqual(seen, { method: 'POST', type: 'application/json', body: PAYLOAD });
  });

  test('slow 200 within the timeout -> delivered (we wait, no early give-up)', () =>
    withServer(async (req, res) => {
      await sleep(700);
      res.writeHead(200).end();
    }, async (url) => {
      assert.equal((await sendToReceiver(url, PAYLOAD, 3000)).outcome, 'delivered');
    }));

  test('200 status then a stalled body -> still delivered (status decides)', () =>
    withServer((req, res) => {
      res.writeHead(200, { 'content-length': '100' });
      res.write('partial'); // never finishes
    }, async (url) => {
      assert.equal((await sendToReceiver(url, PAYLOAD, 300)).outcome, 'delivered');
    }));
});

describe('HTTP failures -> not saved, safe to retry', () => {
  for (const status of [500, 502, 503, 400, 404]) {
    test(`${status} -> retry`, () =>
      withServer((req, res) => res.writeHead(status).end(), async (url) => {
        assert.deepEqual(await sendToReceiver(url, PAYLOAD, 2000), {
          outcome: 'retry', reason: 'http_status', status, error: `HTTP ${status}`,
        });
      }));
  }

  test('302 redirect is not followed (would turn POST into GET) -> retry', async () => {
    let requests = 0;
    await withServer((req, res) => {
      requests++;
      res.writeHead(302, { location: '/elsewhere' }).end();
    }, async (url) => {
      const result = await sendToReceiver(url, PAYLOAD, 2000);
      assert.equal(result.outcome, 'retry');
      assert.equal(result.status, 302);
    });
    assert.equal(requests, 1);
  });

  test('429 with Retry-After: 3 -> retry after 3000 ms', () =>
    withServer((req, res) => res.writeHead(429, { 'retry-after': '3' }).end(), async (url) => {
      assert.deepEqual(await sendToReceiver(url, PAYLOAD, 2000), {
        outcome: 'retry', reason: 'rate_limited', status: 429, error: 'HTTP 429', retryAfterMs: 3000,
      });
    }));

  test('Retry-After parsing', () => {
    assert.equal(parseRetryAfter('0'), 0);
    assert.equal(parseRetryAfter('5'), 5000);
    assert.equal(parseRetryAfter(null), 1000); // missing
    assert.equal(parseRetryAfter(''), 1000);
    assert.equal(parseRetryAfter('soon'), 1000); // invalid
    assert.equal(parseRetryAfter('-2'), 1000);
  });
});

describe('connection problems', () => {
  test('receiver down (connection refused) -> retry: it cannot have the event', async () => {
    const url = `http://127.0.0.1:${await freePort()}/events`;
    const result = await sendToReceiver(url, PAYLOAD, 2000);
    assert.equal(result.outcome, 'retry');
    assert.equal(result.reason, 'unreachable');
  });

  test('no answer within the timeout -> unknown (receiver MAY have saved it)', () =>
    withServer(async (req, res) => {
      await sleep(1000);
      if (!res.destroyed) res.writeHead(200).end();
    }, async (url) => {
      const result = await sendToReceiver(url, PAYLOAD, 200);
      assert.equal(result.outcome, 'unknown');
      assert.equal(result.reason, 'timeout');
    }));

  test('connection dropped after the request was sent -> unknown', () =>
    withServer((req) => req.socket.destroy(), async (url) => {
      const result = await sendToReceiver(url, PAYLOAD, 2000);
      assert.equal(result.outcome, 'unknown');
      assert.equal(result.reason, 'connection_lost');
    }));
});
