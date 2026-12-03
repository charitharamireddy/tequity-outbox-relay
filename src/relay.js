// Delivery loops. Each "slot" is an async loop that delivers one event at a time:
//   claim a user (row lock) -> send its oldest pending event -> record -> commit.
// Postgres coordinates the slots of this process AND of any other worker process:
// a user is owned by at most one slot anywhere, so each user's events go out one
// at a time in created_at order, while different users are delivered in parallel.
import {
  claimNextUser,
  markDeliveredById,
  oldestPendingEvent,
  recordDelivered,
  recordFailure,
} from './queue.js';
import { sendToReceiver } from './receiver.js';

const ERROR_PAUSE_MS = 1_000;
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
  const stats = { delivered: 0, failed: 0, unknown: 0 };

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

      const attempt = event.attempts + 1;
      const retryInMs = result.retryAfterMs ?? backoffMs(attempt);
      await recordFailure(client, userId, event.event_id, result.error, retryInMs);
      await client.query('COMMIT');

      if (result.outcome === 'unknown') {
        stats.unknown++;
        log('outcome unknown, will resend (possible duplicate)', {
          event_id: event.event_id, user_id: userId, attempt, error: result.error,
        });
      } else {
        stats.failed++;
        log('delivery failed, will retry', {
          event_id: event.event_id, user_id: userId, attempt, error: result.error, retry_in_ms: retryInMs,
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
