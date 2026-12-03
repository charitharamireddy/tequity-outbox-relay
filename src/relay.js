// Delivery loops. Each "slot" is an async loop that delivers one event at a time:
//   claim a user (row lock) -> send its oldest pending event -> record -> commit.
// Postgres coordinates the slots of this process AND of any other worker process:
// a user is owned by at most one slot anywhere, so each user's events go out one
// at a time in created_at order, while different users are delivered in parallel.
//
// Delivery guarantee: AT-LEAST-ONCE. Every event we accepted is retried until the
// receiver answers 2xx. Because the receiver is not idempotent, a send whose
// outcome we never learn (timeout, connection lost, worker killed mid-send) may
// produce a duplicate when retried. Those sends are counted in
// events.uncertain_sends and logged; they are never silently dropped.
import {
  claimNextUser,
  markDeliveredById,
  oldestPendingEvent,
  recordDelivered,
  recordFailure,
  startSend,
} from './queue.js';
import { sendToReceiver } from './receiver.js';

const ERROR_PAUSE_MS = 1_000;
const MARK_DELIVERED_RETRY_MS = 250;
const UNREACHABLE_PAUSE_MS = 1_000;
const STATS_EVERY_MS = 10_000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export function createRelay({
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
  let loops = [];
  let statsTimer = null;
  // Wakes every sleeping slot at once when stop() is called.
  const stopSignal = new AbortController();
  // While the receiver is down (no connection), every slot of this process waits
  // briefly instead of sending more requests that are bound to fail.
  // (A 429 only parks the user that got it, see below.)
  let pausedUntil = 0;
  // Events the receiver saved (2xx) whose delivery we could not record yet
  // (e.g. Postgres was restarting). Other slots of this process must not
  // resend them while ensureMarkedDelivered keeps trying.
  const savedNotRecorded = new Set();
  const stats = { delivered: 0, failed: 0, uncertain: 0 };

  // Sleep that ends early when the relay is stopping, so shutdown never waits
  // for an idle poll, a backoff pause or an error pause.
  function napUnlessStopping(ms) {
    return new Promise((resolve) => {
      if (stopSignal.signal.aborted) return resolve();
      const done = () => {
        clearTimeout(timer);
        stopSignal.signal.removeEventListener('abort', done);
        resolve();
      };
      const timer = setTimeout(done, ms);
      stopSignal.signal.addEventListener('abort', done, { once: true });
    });
  }

  function pauseAll(ms, why) {
    const until = Date.now() + ms;
    if (until > pausedUntil) {
      pausedUntil = until;
      log('pausing all slots', { why, pause_ms: ms });
    }
  }

  // Exponential backoff with jitter: base, 2x, 4x ... capped at retryMaxMs.
  function backoffMs(attempt) {
    const exp = Math.min(retryMaxMs, retryBaseMs * 2 ** Math.max(0, attempt - 1));
    return Math.round(exp * (0.8 + Math.random() * 0.4));
  }

  // The receiver saved the event, but our commit failed. Keep trying to record
  // it so it is never sent again; give up only if we are shutting down (then the
  // next worker resends it and records the send as uncertain).
  async function ensureMarkedDelivered(eventId) {
    savedNotRecorded.add(eventId);
    try {
      for (let attempt = 1; ; attempt++) {
        try {
          await markDeliveredById(pool, eventId);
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

  // Delivers at most one event. Returns false when there was nothing to do.
  async function deliverOne() {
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
        client.release(err); // with err: connection is destroyed -> Postgres rolls back
      }
    };

    try {
      await client.query('BEGIN');

      const userId = await claimNextUser(client, reorderWindowMs);
      if (!userId) {
        await client.query('COMMIT');
        return false;
      }

      const event = await oldestPendingEvent(client, userId, reorderWindowMs);
      if (!event) {
        // Delivered by someone else between the two statements; nothing to send.
        await client.query('COMMIT');
        return true;
      }
      if (!event.ready) {
        // An earlier event of this user just arrived: let it age through the
        // reordering window before sending anything for this user.
        await client.query('COMMIT');
        return false;
      }

      if (savedNotRecorded.has(event.event_id)) {
        // The receiver already has it; we are still recording that. Don't resend.
        await client.query('COMMIT');
        return false;
      }

      // Committed on its own BEFORE the POST, so a crash during the POST is
      // detectable afterwards. If this write fails we have not sent anything.
      // It also records any earlier send whose outcome was lost, and refuses if
      // the event was marked delivered meanwhile (see startSend).
      const start = await startSend(pool, event.event_id);
      if (!start.send) {
        await client.query('COMMIT');
        return true;
      }
      const { lostSends } = start;
      if (lostSends > 0) {
        stats.uncertain += lostSends;
        log('previous send has no recorded outcome; resending (possible duplicate)', {
          event_id: event.event_id, user_id: userId, lost_sends: lostSends, possible_duplicate: true,
        });
      }

      const result = await sendToReceiver(receiverUrl, event.payload, receiverTimeoutMs);

      if (result.outcome === 'delivered') {
        try {
          await recordDelivered(client, userId, event.event_id);
          await client.query('COMMIT');
        } catch (err) {
          release(err);
          log('commit after delivery failed', { event_id: event.event_id, error: err.message });
          await ensureMarkedDelivered(event.event_id);
        }
        stats.delivered++;
        return true;
      }

      const attempt = Math.max(event.send_count, event.attempts) + 1; // this send's number
      const retryInMs = result.retryAfterMs ?? backoffMs(attempt);
      const uncertain = result.outcome === 'unknown';
      await recordFailure(client, userId, event.event_id, { error: result.error, retryInMs, uncertain });
      await client.query('COMMIT');

      // 429: recordFailure has parked this user for Retry-After. Other users carry
      // on; if the limit is endpoint-wide they each get a 429 and back off too, so
      // traffic drops to ~1 request per user per Retry-After. Pausing every slot on
      // each 429 was tried and stalled delivery when 429s are frequent but random.
      if (result.reason === 'unreachable') pauseAll(Math.min(retryInMs, UNREACHABLE_PAUSE_MS), 'receiver unreachable');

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

  async function runLoop(slot) {
    while (!stopping) {
      const pausedFor = pausedUntil - Date.now();
      if (pausedFor > 0) {
        await napUnlessStopping(pausedFor);
        continue;
      }
      try {
        const didWork = await deliverOne();
        if (!didWork) await napUnlessStopping(idlePollMs * (0.5 + Math.random()));
      } catch (err) {
        if (!stopping) log('slot error, pausing', { slot, error: err.message });
        await napUnlessStopping(ERROR_PAUSE_MS);
      }
    }
  }

  return {
    stats,
    start() {
      loops = Array.from({ length: concurrency }, (_, slot) => runLoop(slot));
      statsTimer = setInterval(() => log('stats', { ...stats }), STATS_EVERY_MS);
      statsTimer.unref();
    },
    // Graceful stop: no new deliveries start, sleeping slots wake up, and
    // in-flight deliveries finish and commit (or roll back). Resolves when every
    // slot has returned its connection to the pool.
    async stop() {
      stopping = true;
      stopSignal.abort();
      clearInterval(statsTimer);
      await Promise.all(loops);
    },
  };
}
