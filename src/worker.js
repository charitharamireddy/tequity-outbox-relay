// The worker: sends saved events to the endpoint, one user at a time, oldest first.
//
// Read this file top to bottom:
//   1. The SQL, in the order one delivery runs it.
//   2. startWorker(): the delivery slots, and deliverOneEvent(), which is one
//      delivery from start to finish.
//   3. Startup and shutdown (only when run as a program: node src/worker.js).
//
// How several workers share the work safely: a worker "owns" a user by locking
// that user's row in user_queues. Only one slot anywhere (in this process or in
// another worker container) can hold that lock, so a user's events are sent one at
// a time, in created_at order. Different users are delivered in parallel.
//
// Delivery guarantee: AT-LEAST-ONCE. Every accepted event is retried until the
// endpoint answers 2xx. The endpoint is not idempotent, so a send whose result we
// never learn (timeout, lost connection, worker killed mid-send) may produce a
// duplicate when we send again. Those sends are counted in events.uncertain_sends
// and logged with "possible_duplicate": true.
import { setTimeout as sleep } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { config, createPool } from './config.js';
import { sendToReceiver } from './receiver.js';

// ===========================================================================
// 1. SQL, in the order one delivery runs it
//
// Steps A, B, D and E run inside ONE transaction on ONE connection:
//   BEGIN → A claim a user (lock) → B pick its oldest event → C note the send
//   → (send to the endpoint, lock still held) → D/E record the result → COMMIT
// COMMIT releases the lock. If the worker dies at any point, Postgres rolls back
// and releases the lock by itself; the event is still pending and another slot
// picks it up. Step C deliberately runs on a DIFFERENT connection (see below).
// ===========================================================================

// A. Claim a user: lock one user's row so no other slot can work on that user.
// The user must be:
//   - not waiting for a retry (next_attempt_at has passed)
//   - holding an oldest pending event that was saved at least $1 ms ago (the
//     reordering window: an earlier event that arrives slightly late goes first)
//   - the one served longest ago (round-robin, so busy users can't starve others)
// FOR NO KEY UPDATE: lock the row. It is the weakest lock that still keeps other
//   workers out, and it does not block the API's "add this user if new" insert.
// OF q: lock only the user_queues row, never event rows.
// SKIP LOCKED: if another slot already holds a user, skip it and take the next
//   free one instead of waiting.
export const CLAIM_USER_SQL = `
  SELECT q.user_id
  FROM user_queues q
  WHERE q.next_attempt_at <= now()
    AND (
      SELECT e.received_at FROM events e
      WHERE e.user_id = q.user_id AND e.delivered_at IS NULL
      ORDER BY e.created_at, e.event_id
      LIMIT 1
    ) <= now() - $1 * interval '1 millisecond'
  ORDER BY q.last_served_at
  LIMIT 1
  FOR NO KEY UPDATE OF q SKIP LOCKED`;

// B. The claimed user's oldest pending event.
// It is a separate statement on purpose: each statement sees everything
// committed before it started, so it sees a delivery another slot finished just
// before we got the lock (one combined statement could see stale data and resend).
// payload::text: the pg driver would otherwise parse the json into an object; we
//   need the exact original text to forward.
// ready: saved at least $2 ms ago. It can be false even though step A saw a ready
//   event: an EARLIER event of this user may have arrived meanwhile, and that one
//   must wait out the window first.
export const OLDEST_EVENT_SQL = `
  SELECT event_id, payload::text AS payload, attempts, send_count,
         received_at <= now() - $2 * interval '1 millisecond' AS ready
  FROM events
  WHERE user_id = $1 AND delivered_at IS NULL
  ORDER BY created_at, event_id
  LIMIT 1`;

// C. Note "a send is about to start" (send_count + 1), just before the POST.
// Runs on a DIFFERENT connection from the transaction above, so it commits at
// once and survives a crash of this worker: a later slot can then see that a
// send happened whose result was never recorded (send_count > attempts) and
// count it as uncertain (a possible duplicate).
// Why a different connection: if the main transaction had written this row, the
// row would stay locked by our own open transaction and this statement would
// wait for it forever (a deadlock Postgres cannot detect).
// FOR UPDATE + delivered_at IS NULL: decide on the row as it is NOW. The fallback
// in ensureMarkedDelivered() can mark the event delivered without holding the
// user's lock (e.g. right after a Postgres restart); then no row comes back and
// we must NOT send.
// Returns one row with lost_sends (usually 0), or no row if already delivered.
export const START_SEND_SQL = `
  WITH current AS (
    SELECT event_id, GREATEST(send_count - attempts, 0) AS lost
    FROM events
    WHERE event_id = $1 AND delivered_at IS NULL
    FOR UPDATE
  )
  UPDATE events e
  SET uncertain_sends = e.uncertain_sends + current.lost,
      last_error      = CASE WHEN current.lost > 0
                          THEN 'previous send has no recorded outcome (worker stopped mid-send)'
                          ELSE e.last_error END,
      attempts        = GREATEST(e.attempts, e.send_count),
      send_count      = GREATEST(e.attempts, e.send_count) + 1
  FROM current
  WHERE e.event_id = current.event_id
  RETURNING current.lost AS lost_sends`;

// D. Delivered: mark the event, clear the user's retry wait, and move the user
// to the back of the round-robin line.
// clock_timestamp() = the real time now (now() is the transaction's start time,
// which can be many seconds earlier after a slow send).
export const RECORD_DELIVERED_SQL = `
  WITH delivered AS (
    UPDATE events
    SET delivered_at = clock_timestamp(), attempts = send_count
    WHERE event_id = $2
  )
  UPDATE user_queues
  SET last_served_at = clock_timestamp(), next_attempt_at = clock_timestamp()
  WHERE user_id = $1`;

// E. Not delivered: count the attempt, keep the reason, and make the WHOLE user
// wait until next_attempt_at. Its later events must wait too, to keep the order.
// $5 = true when we never learned the result (timeout, lost connection).
export const RECORD_FAILURE_SQL = `
  WITH failed AS (
    UPDATE events
    SET attempts        = attempts + 1,
        uncertain_sends = uncertain_sends + CASE WHEN $5 THEN 1 ELSE 0 END,
        last_error      = $3
    WHERE event_id = $2
  )
  UPDATE user_queues
  SET last_served_at  = clock_timestamp(),
      next_attempt_at = clock_timestamp() + $4 * interval '1 millisecond'
  WHERE user_id = $1`;

// Fallback: the endpoint answered 2xx, but our COMMIT failed (e.g. the database
// connection dropped). Mark the event delivered on a fresh connection so it is
// not sent again.
export const MARK_DELIVERED_BY_ID_SQL = `
  UPDATE events
  SET delivered_at = clock_timestamp(), attempts = send_count
  WHERE event_id = $1 AND delivered_at IS NULL`;

// ===========================================================================
// 2. The delivery slots
// ===========================================================================

const ERROR_PAUSE_MS = 1_000; // after an unexpected error (e.g. database down)
const MARK_DELIVERED_RETRY_MS = 250;
const UNREACHABLE_PAUSE_MS = 1_000; // all slots wait this long when the endpoint is down
const STATS_EVERY_MS = 10_000;

// Starts `concurrency` delivery slots and returns { stats, stop }.
// It takes its settings as arguments (instead of reading config directly) so tests
// can run several workers in one process, each with its own settings.
export function startWorker({
  pool,
  receiverUrl,
  concurrency,
  receiverTimeoutMs,
  retryBaseMs,
  retryMaxMs,
  idlePollMs,
  reorderWindowMs = 0,
  log = () => {},
}) {
  let stopping = false;
  // stop() aborts this, which ends every slot's sleep at once, so shutdown never
  // waits for an idle poll or a pause to run out.
  const stopSignal = new AbortController();
  const sleepUnlessStopping = (ms) => sleep(ms, undefined, { signal: stopSignal.signal }).catch(() => {});
  // While the endpoint is down (no connection), every slot of this process waits
  // until this time instead of sending requests that are bound to fail.
  // (A 429 only parks the user that got it, through RECORD_FAILURE_SQL.)
  let pausedUntil = 0;
  // Events the endpoint saved (2xx) whose delivery we could not record yet
  // (e.g. Postgres was restarting). Other slots of this process must not
  // resend them while ensureMarkedDelivered() keeps trying.
  const savedNotRecorded = new Set();
  const stats = { delivered: 0, failed: 0, uncertain: 0 };

  // The endpoint saved the event, but our commit failed. Keep trying to record
  // it so it is never sent again; give up only if we are shutting down (then the
  // next worker resends it and records the send as uncertain).
  async function ensureMarkedDelivered(eventId) {
    savedNotRecorded.add(eventId);
    try {
      for (let attempt = 1; ; attempt++) {
        try {
          await pool.query(MARK_DELIVERED_BY_ID_SQL, [eventId]);
          return;
        } catch (err) {
          log('mark delivered failed, retrying', { event_id: eventId, attempt, error: err.message });
          if (stopping && attempt >= 5) return;
          await sleep(MARK_DELIVERED_RETRY_MS);
        }
      }
    } finally {
      savedNotRecorded.delete(eventId);
    }
  }

  // One delivery, start to finish. Returns false when there was nothing to do.
  async function deliverOneEvent() {
    const client = await pool.connect();
    // While we hold this connection, Postgres may end the session (stuck-worker
    // timeout, restart, admin kill). node-postgres then emits 'error' on the
    // client; with no listener that would crash the whole process. Note it here;
    // the next query on this client fails and the normal error path handles it.
    const onConnectionError = (err) => log('db connection lost during delivery', { error: err.message });
    client.on('error', onConnectionError);
    let released = false;
    const release = (err) => {
      if (!released) {
        released = true;
        client.off('error', onConnectionError);
        client.release(err); // with err: the connection is destroyed -> Postgres rolls back
      }
    };

    try {
      await client.query('BEGIN');

      // A. Claim a user (row lock). Nothing ready -> nothing to do.
      const claimed = await client.query(CLAIM_USER_SQL, [reorderWindowMs]);
      if (claimed.rows.length === 0) {
        await client.query('COMMIT');
        return false;
      }
      const userId = claimed.rows[0].user_id;

      // B. Pick that user's oldest pending event.
      const found = await client.query(OLDEST_EVENT_SQL, [userId, reorderWindowMs]);
      const event = found.rows[0];
      if (!event) {
        // Delivered by another slot between the two statements; nothing to send.
        await client.query('COMMIT');
        return true;
      }
      if (!event.ready) {
        // An earlier event of this user just arrived: let it wait out the
        // reordering window before sending anything for this user.
        await client.query('COMMIT');
        return false;
      }
      if (savedNotRecorded.has(event.event_id)) {
        // The endpoint already has it; we are still recording that. Don't resend.
        await client.query('COMMIT');
        return false;
      }

      // C. Note the send, on its own connection (committed before the POST).
      const started = await pool.query(START_SEND_SQL, [event.event_id]);
      if (started.rows.length === 0) {
        // Marked delivered meanwhile by the fallback: don't send.
        await client.query('COMMIT');
        return true;
      }
      const lostSends = started.rows[0].lost_sends;
      if (lostSends > 0) {
        stats.uncertain += lostSends;
        log('previous send has no recorded outcome; resending (possible duplicate)', {
          event_id: event.event_id, user_id: userId, lost_sends: lostSends, possible_duplicate: true,
        });
      }

      // Send the stored body to the endpoint (the user's lock is still held).
      const result = await sendToReceiver(receiverUrl, event.payload, receiverTimeoutMs);

      // D. Delivered.
      if (result.outcome === 'delivered') {
        try {
          await client.query(RECORD_DELIVERED_SQL, [userId, event.event_id]);
          await client.query('COMMIT');
        } catch (err) {
          release(err);
          log('commit after delivery failed', { event_id: event.event_id, error: err.message });
          await ensureMarkedDelivered(event.event_id);
        }
        stats.delivered++;
        return true;
      }

      // E. Not delivered (or unknown): park the user until its retry time.
      // Retry time: on a 429, exactly what Retry-After says. Otherwise exponential
      // backoff: base, 2x, 4x, 8x ... capped at retryMaxMs (200 ms, 400 ms, 800 ms
      // ... 5 s by default), with ±20% random spread so retries don't all line up.
      const attempt = Math.max(event.send_count, event.attempts) + 1; // this send's number
      let retryInMs = result.retryAfterMs;
      if (retryInMs === undefined) {
        const backoff = Math.min(retryMaxMs, retryBaseMs * 2 ** (attempt - 1));
        retryInMs = Math.round(backoff * (0.8 + Math.random() * 0.4));
      }
      const uncertain = result.outcome === 'unknown';
      await client.query(RECORD_FAILURE_SQL, [userId, event.event_id, result.error, retryInMs, uncertain]);
      await client.query('COMMIT');

      // Endpoint down: pause every slot of this process briefly, not just this user.
      // (A 429 parks only this user, done above. Pausing every slot on each 429 was
      // tried and stalled delivery when 429s are frequent but random.)
      if (result.reason === 'unreachable') {
        const pauseMs = Math.min(retryInMs, UNREACHABLE_PAUSE_MS);
        if (Date.now() + pauseMs > pausedUntil) {
          pausedUntil = Date.now() + pauseMs;
          log('pausing all slots', { why: 'receiver unreachable', pause_ms: pauseMs });
        }
      }

      if (uncertain) {
        stats.uncertain++;
        log('outcome unknown; will resend (possible duplicate)', {
          event_id: event.event_id, user_id: userId, attempt, reason: result.reason,
          error: result.error, retry_in_ms: retryInMs, possible_duplicate: true,
        });
      } else {
        stats.failed++;
        log('not delivered; will retry', {
          event_id: event.event_id, user_id: userId, attempt, reason: result.reason,
          error: result.error, retry_in_ms: retryInMs,
        });
      }
      return true;
    } catch (err) {
      release(err);
      throw err;
    } finally {
      release();
    }
  }

  // One slot: deliver, deliver, deliver... sleeping briefly when there is no work.
  async function runSlot(slot) {
    while (!stopping) {
      const pausedFor = pausedUntil - Date.now();
      if (pausedFor > 0) {
        await sleepUnlessStopping(pausedFor);
        continue;
      }
      try {
        const didWork = await deliverOneEvent();
        // Nothing to do: wait a little (randomised, so 50 slots don't poll in step).
        if (!didWork) await sleepUnlessStopping(idlePollMs * (0.5 + Math.random()));
      } catch (err) {
        if (!stopping) log('slot error, pausing', { slot, error: err.message });
        await sleepUnlessStopping(ERROR_PAUSE_MS);
      }
    }
  }

  const slots = Array.from({ length: concurrency }, (_, slot) => runSlot(slot));
  const statsTimer = setInterval(() => log('stats', { ...stats }), STATS_EVERY_MS);
  statsTimer.unref();

  return {
    stats,
    // Graceful stop: no new deliveries start, sleeping slots wake up, and
    // deliveries in progress finish and commit (or roll back). Resolves when every
    // slot has returned its connection to the pool.
    async stop() {
      stopping = true;
      stopSignal.abort();
      clearInterval(statsTimer);
      await Promise.all(slots);
    },
  };
}

// ===========================================================================
// 3. Startup and shutdown (only when run as a program: node src/worker.js)
// ===========================================================================
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const log = (msg, extra = {}) =>
    console.log(JSON.stringify({ component: 'worker', pid: process.pid, msg, ...extra }));

  // One connection per slot (held during a delivery) + spare ones for the short
  // "send started" commits and the "mark delivered" fallback.
  const pool = createPool({
    max: config.workerConcurrency + 10,
    applicationName: `outbox-worker-${process.pid}`,
    // Bounds how long this process can hold a user's lock if it freezes.
    idleInTransactionTimeoutMs: config.stuckWorkerTimeoutMs,
  });

  const worker = startWorker({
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
  log('started', {
    receiverUrl: config.receiverUrl,
    concurrency: config.workerConcurrency,
    receiverTimeoutMs: config.receiverTimeoutMs,
    stuckWorkerTimeoutMs: config.stuckWorkerTimeoutMs,
    reorderWindowMs: config.reorderWindowMs,
  });

  // Graceful shutdown (SIGTERM from `docker compose stop`, or Ctrl+C):
  //   1. stop starting new deliveries; idle slots exit at once
  //   2. let deliveries in progress finish and commit (at most the receiver timeout)
  //   3. close every database connection, then exit 0
  // A second signal, or the deadline passing, exits immediately. That is a crash
  // as far as correctness goes: open transactions roll back, locks are released,
  // and the next worker resends (counted in uncertain_sends).
  let shuttingDown = false;
  const shutdown = async (signal) => {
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

    await worker.stop();
    await pool.end();
    log('stopped', { ...worker.stats, open_db_connections: pool.totalCount });
    process.exit(0);
  };
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
  // An unexpected crash needs no handler: Node exits with code 1, Docker restarts
  // the container, Postgres rolls back the open transactions, and another slot
  // resends what was in flight (recorded in uncertain_sends).
}
