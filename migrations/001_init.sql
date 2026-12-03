-- Outbox relay schema.
--
-- events       the outbox: every accepted event, and whether it has been delivered
-- user_queues  one row per user: the row workers lock to own a user, plus retry
--              timing and round-robin fairness
--
-- Deliberately NOT here:
--   * No foreign key events.user_id -> user_queues.user_id. A FK check takes a lock
--     on the user row that conflicts with a worker's FOR UPDATE, so intake would wait
--     behind a slow delivery. Intake inserts both rows in one transaction instead.
--   * No status column. Pending = delivered_at IS NULL. "Being sent right now" is
--     represented by the Postgres row lock on user_queues, not by a column.

-- ---------------------------------------------------------------------------
-- events
-- ---------------------------------------------------------------------------
CREATE TABLE events (
  -- Primary key = dedup. A resent event (same event_id) is ignored on insert.
  -- text, not uuid: we do not reject an id just because it is not a UUID.
  -- Rows are never deleted, otherwise a late resend would be delivered again.
  event_id     text        PRIMARY KEY,

  user_id      text        NOT NULL,

  -- The true order of one user's events (we trust the sender). Microsecond precision.
  created_at   timestamptz NOT NULL,

  -- The request body exactly as received. json (not jsonb) keeps the original text
  -- unchanged: key order, spacing, number formatting. It is forwarded as-is.
  payload      json        NOT NULL,

  -- When we committed the event, i.e. when our 2xx promise started.
  received_at  timestamptz NOT NULL DEFAULT now(),

  -- NULL = pending, set = delivered (and when).
  delivered_at timestamptz,

  -- Diagnostics: failed attempts so far and the last failure reason.
  attempts     integer     NOT NULL DEFAULT 0,
  last_error   text,

  CONSTRAINT events_event_id_not_empty CHECK (event_id <> ''),
  CONSTRAINT events_user_id_not_empty  CHECK (user_id <> ''),
  CONSTRAINT events_attempts_non_negative CHECK (attempts >= 0)
);

-- Pending events only, in delivery order. Serves:
--   "does user X have pending events?"   -> any entry for X
--   "user X's oldest pending event"      -> first entry for X
-- Partial: delivered rows drop out, so the index stays the size of the backlog.
-- Queries must say "delivered_at IS NULL" for Postgres to use it.
CREATE INDEX events_pending_idx
  ON events (user_id, created_at, event_id)
  WHERE delivered_at IS NULL;

-- ---------------------------------------------------------------------------
-- user_queues
-- ---------------------------------------------------------------------------
CREATE TABLE user_queues (
  -- One row per user, created by intake ("insert if missing"). Never deleted.
  user_id         text        PRIMARY KEY,

  -- Backoff: the user is skipped until this time (after 500 / 429 / receiver down).
  -- Compared with Postgres now(), never with a worker's own clock.
  next_attempt_at timestamptz NOT NULL DEFAULT now(),

  -- Round-robin fairness: workers pick the ready user whose last turn is oldest.
  -- NOT NULL with a default: NULLs would sort last and starve new users.
  last_served_at  timestamptz NOT NULL DEFAULT now(),

  CONSTRAINT user_queues_user_id_not_empty CHECK (user_id <> '')
);

-- Lets workers walk users in fairness order and stop at the first usable one.
CREATE INDEX user_queues_last_served_idx ON user_queues (last_served_at);
