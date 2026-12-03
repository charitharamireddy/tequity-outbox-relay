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
  log = () => {},
}) {
  let stopping = false;
  let loops = [];
  let statsTimer = null;
  // While the receiver is rate limiting or down, every slot of this process
  // waits instead of sending more requests that are bound to fail.
  let pausedUntil = 0;
  const stats = { delivered: 0, failed: 0, uncertain: 0 };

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
  // it so it is never sent again by us; give up only if we are shutting down.
  async function ensureMarkedDelivered(eventId) {
    for (let attempt = 1; ; attempt++) {
      try {
        await markDeliveredById(pool, eventId);
        return;
      } catch (err) {
        log('mark delivered failed, retrying', { event_id: eventId, attempt, error: err.message });
        if (stopping && attempt >= 5) return;
        await sleep(ERROR_PAUSE_MS);
      }
    }
  }

  // Delivers at most one event. Returns false when there was nothing to do.
  async function deliverOne() {
    const client = await pool.connect();
    let released = false;
    const release = (err) => {
      if (!released) {
        released = true;
        client.release(err); // with err: connection is destroyed -> Postgres rolls back
      }
    };

    try {
      await client.query('BEGIN');

      const userId = await claimNextUser(client);
      if (!userId) {
        await client.query('COMMIT');
        return false;
      }

      const event = await oldestPendingEvent(client, userId);
      if (!event) {
        // Delivered by someone else between the two statements; nothing to send.
        await client.query('COMMIT');
        return true;
      }

      // Committed on its own BEFORE the POST, so a crash during the POST is
      // detectable afterwards. If this write fails we have not sent anything.
      // It also records any earlier send whose outcome was lost.
      await startSend(pool, event.event_id);
      const lostSends = event.send_count - event.attempts;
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

      if (result.reason === 'rate_limited') pauseAll(retryInMs, 'receiver rate limited (429)');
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
        await sleep(Math.min(pausedFor, 250)); // short steps so stop() stays responsive
        continue;
      }
      try {
        const didWork = await deliverOne();
        if (!didWork) await sleep(idlePollMs * (0.5 + Math.random()));
      } catch (err) {
        log('slot error, pausing', { slot, error: err.message });
        await sleep(ERROR_PAUSE_MS);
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
    // Graceful stop: no new deliveries start; in-flight ones finish and commit.
    async stop() {
      stopping = true;
      clearInterval(statsTimer);
      await Promise.all(loops);
    },
  };
}
