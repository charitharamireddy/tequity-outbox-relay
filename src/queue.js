// All SQL used by the api and the worker lives here.

// Stores an event and makes sure its user has a user_queues row.
//
// One statement = one transaction: the event and the user row are committed
// together, so a pending event can never exist without its user row.
// Both inserts use ON CONFLICT DO NOTHING:
//   - events:      a resent event_id is ignored (dedup by primary key)
//   - user_queues: never waits on a worker's lock on that row (verified in the
//                  schema step), so intake keeps accepting during slow deliveries
//
// Returns true if the event is new, false if event_id was already stored.
const INSERT_EVENT_SQL = `
  WITH ensure_user AS (
    INSERT INTO user_queues (user_id) VALUES ($2)
    ON CONFLICT (user_id) DO NOTHING
  )
  INSERT INTO events (event_id, user_id, created_at, payload)
  VALUES ($1, $2, $3, $4)
  ON CONFLICT (event_id) DO NOTHING`;

export async function insertEvent(pool, { eventId, userId, createdAt, rawBody }) {
  const result = await pool.query(INSERT_EVENT_SQL, [eventId, userId, createdAt, rawBody]);
  return result.rowCount === 1;
}

// ---------------------------------------------------------------------------
// Worker side. A delivery runs inside ONE transaction on ONE connection:
//
//   BEGIN
//   claimNextUser      lock one user's row (other workers skip it)
//   oldestPendingEvent separate statement -> fresh snapshot after the lock
//   startSend          on ANOTHER connection: commits on its own, survives a crash
//                      (the delivery transaction writes nothing before this)
//   ... POST to the receiver (lock still held) ...
//   recordDelivered / recordFailure
//   COMMIT             lock released
//
// If the worker dies at any point, Postgres rolls the transaction back and
// releases the lock; the event is still pending and another worker picks it up.
// ---------------------------------------------------------------------------

// Locks the next user to serve: ready (not backing off), its oldest pending
// event has been stored for at least the reordering window ($1 ms), not locked
// by another worker, and served longest ago (round-robin fairness).
//   oldest pending:    first entry of the user in events_pending_idx; NULL when
//                      the user has nothing pending, which excludes the user
//   FOR NO KEY UPDATE: weakest lock that still excludes other workers; it does
//                      not block intake's "insert user if missing".
//   OF q:              lock only the user_queues row, never event rows.
//   SKIP LOCKED:       don't wait for a busy user, move on to the next one.
const CLAIM_NEXT_USER_SQL = `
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

export async function claimNextUser(client, reorderWindowMs = 0) {
  const { rows } = await client.query(CLAIM_NEXT_USER_SQL, [reorderWindowMs]);
  return rows[0]?.user_id ?? null;
}

// The user's oldest pending event. Must run as its own statement AFTER the lock:
// in READ COMMITTED each statement sees everything committed before it started,
// including a delivery another worker committed just before we got the lock.
// payload::text: the pg driver would otherwise parse json into an object; we
// need the exact original text.
// ready = stored for at least the reordering window. It can be false here even
// though the claim saw a ready event: an EARLIER event of this user may have
// arrived in between. Then the caller waits, which is exactly the point.
const OLDEST_PENDING_SQL = `
  SELECT event_id, payload::text AS payload, attempts, send_count,
         received_at <= now() - $2 * interval '1 millisecond' AS ready
  FROM events
  WHERE user_id = $1 AND delivered_at IS NULL
  ORDER BY created_at, event_id
  LIMIT 1`;

export async function oldestPendingEvent(client, userId, reorderWindowMs = 0) {
  const { rows } = await client.query(OLDEST_PENDING_SQL, [userId, reorderWindowMs]);
  return rows[0] ?? null;
}

// Records "a send is about to start", right before the POST.
//
// Runs on a pool connection, NOT the delivery transaction, so it commits
// immediately and survives a crash of this worker. The delivery transaction must
// not have written this event row yet: it would hold the row lock and this
// statement would wait on our own transaction forever (a deadlock Postgres
// cannot see, because half of the wait is in our code).
//
// It also settles lost outcomes: if send_count > attempts, an earlier send
// started but its outcome was never recorded (the worker died mid-send), so the
// receiver may have saved it. Those sends are counted as uncertain.
//
// It decides from the row as it is NOW (FOR UPDATE reads the latest committed
// version), not from the caller's earlier read: the "mark delivered" fallback
// (markDeliveredById) can update the event without holding the user's lock, for
// example right after a Postgres restart. If the event turns out to be delivered
// already, nothing is updated and the caller must NOT send.
//
// Returns { send: false } if the event is already delivered, otherwise
// { send: true, lostSends }.
const START_SEND_SQL = `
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

export async function startSend(pool, eventId) {
  const { rows } = await pool.query(START_SEND_SQL, [eventId]);
  if (rows.length === 0) return { send: false };
  return { send: true, lostSends: rows[0].lost_sends };
}

// Event delivered: mark it, clear the user's backoff, move the user to the back
// of the round-robin line. clock_timestamp() = real time now (now() would be the
// transaction start, which may be many seconds earlier for a slow delivery).
const RECORD_DELIVERED_SQL = `
  WITH delivered AS (
    UPDATE events
    SET delivered_at = clock_timestamp(), attempts = send_count -- every send now has an outcome
    WHERE event_id = $2
  )
  UPDATE user_queues
  SET last_served_at = clock_timestamp(), next_attempt_at = clock_timestamp()
  WHERE user_id = $1`;

export async function recordDelivered(client, userId, eventId) {
  await client.query(RECORD_DELIVERED_SQL, [userId, eventId]);
}

// Attempt failed: count it, keep the reason, and park the whole user until
// next_attempt_at (its later events must wait: ordering). No worker sleeps.
// uncertain = we never learned the outcome (timeout / connection lost).
const RECORD_FAILURE_SQL = `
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

export async function recordFailure(client, userId, eventId, { error, retryInMs, uncertain }) {
  await client.query(RECORD_FAILURE_SQL, [userId, eventId, error, retryInMs, uncertain]);
}

// Fallback when the receiver said 200 but the delivery transaction could not
// commit (e.g. the DB connection dropped). Marks the event by id on a fresh
// connection so it is not sent again. Runs WITHOUT the user's lock (that was
// lost with the connection); startSend re-checks delivered_at for that reason.
const MARK_DELIVERED_BY_ID_SQL = `
  UPDATE events
  SET delivered_at = clock_timestamp(), attempts = send_count
  WHERE event_id = $1 AND delivered_at IS NULL`;

export async function markDeliveredById(pool, eventId) {
  await pool.query(MARK_DELIVERED_BY_ID_SQL, [eventId]);
}
