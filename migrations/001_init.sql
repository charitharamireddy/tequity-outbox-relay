-- events: every accepted event and whether it has been delivered.
CREATE TABLE events (
  event_id     text        PRIMARY KEY,           -- dedup: a resent event is ignored
  user_id      text        NOT NULL,
  created_at   timestamptz NOT NULL,              -- true order within a user
  payload      json        NOT NULL,              -- exact body as received (json keeps the text unchanged)
  received_at  timestamptz NOT NULL DEFAULT now(),
  delivered_at timestamptz,                       -- NULL = pending
  attempts     integer     NOT NULL DEFAULT 0,
  last_error   text
);

-- Pending events only, in delivery order: "does user X have work?" and
-- "user X's oldest pending event" are single index lookups. Delivered rows leave it.
CREATE INDEX events_pending_idx
  ON events (user_id, created_at, event_id)
  WHERE delivered_at IS NULL;

-- user_queues: one row per user. Workers lock this row to own a user, and use it
-- for retry timing and round-robin fairness. Rows are never deleted.
CREATE TABLE user_queues (
  user_id         text        PRIMARY KEY,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),  -- backoff after 500 / 429 / down
  last_served_at  timestamptz NOT NULL DEFAULT now()   -- round-robin: oldest turn goes next
);

CREATE INDEX user_queues_last_served_idx ON user_queues (last_served_at);
