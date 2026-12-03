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
//   ... POST to the receiver (lock still held) ...
//   recordDelivered / recordFailure
//   COMMIT             lock released
//
// If the worker dies at any point, Postgres rolls the transaction back and
// releases the lock; the event is still pending and another worker picks it up.
// ---------------------------------------------------------------------------

// Locks the next user to serve: ready (not backing off), has pending events,
// not locked by another worker, and served longest ago (round-robin fairness).
//   FOR NO KEY UPDATE: weakest lock that still excludes other workers; it does
//                      not block intake's "insert user if missing".
//   OF q:              lock only the user_queues row, never event rows.
//   SKIP LOCKED:       don't wait for a busy user, move on to the next one.
const CLAIM_NEXT_USER_SQL = `
  SELECT q.user_id
  FROM user_queues q
  WHERE q.next_attempt_at <= now()
    AND EXISTS (
      SELECT 1 FROM events e
      WHERE e.user_id = q.user_id AND e.delivered_at IS NULL
    )
  ORDER BY q.last_served_at
  LIMIT 1
  FOR NO KEY UPDATE OF q SKIP LOCKED`;

export async function claimNextUser(client) {
  const { rows } = await client.query(CLAIM_NEXT_USER_SQL);
  return rows[0]?.user_id ?? null;
}

// The user's oldest pending event. Must run as its own statement AFTER the lock:
// in READ COMMITTED each statement sees everything committed before it started,
// including a delivery another worker committed just before we got the lock.
// payload::text: the pg driver would otherwise parse json into an object; we
// need the exact original text.
const OLDEST_PENDING_SQL = `
  SELECT event_id, payload::text AS payload, attempts
  FROM events
  WHERE user_id = $1 AND delivered_at IS NULL
  ORDER BY created_at, event_id
  LIMIT 1`;

export async function oldestPendingEvent(client, userId) {
  const { rows } = await client.query(OLDEST_PENDING_SQL, [userId]);
  return rows[0] ?? null;
}

// Event delivered: mark it, clear the user's backoff, move the user to the back
// of the round-robin line. clock_timestamp() = real time now (now() would be the
// transaction start, which may be many seconds earlier for a slow delivery).
const RECORD_DELIVERED_SQL = `
  WITH delivered AS (
    UPDATE events
    SET delivered_at = clock_timestamp(), attempts = attempts + 1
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
const RECORD_FAILURE_SQL = `
  WITH failed AS (
    UPDATE events
    SET attempts = attempts + 1, last_error = $3
    WHERE event_id = $2
  )
  UPDATE user_queues
  SET last_served_at  = clock_timestamp(),
      next_attempt_at = clock_timestamp() + $4 * interval '1 millisecond'
  WHERE user_id = $1`;

export async function recordFailure(client, userId, eventId, error, retryInMs) {
  await client.query(RECORD_FAILURE_SQL, [userId, eventId, error, retryInMs]);
}

// Fallback when the receiver said 200 but the delivery transaction could not
// commit (e.g. the DB connection dropped). Marks the event by id on a fresh
// connection so it is not sent again.
const MARK_DELIVERED_BY_ID_SQL = `
  UPDATE events
  SET delivered_at = clock_timestamp(), attempts = attempts + 1
  WHERE event_id = $1 AND delivered_at IS NULL`;

export async function markDeliveredById(pool, eventId) {
  await pool.query(MARK_DELIVERED_BY_ID_SQL, [eventId]);
}
