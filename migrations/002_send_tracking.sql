-- Make possible duplicates visible instead of hiding them.
--
-- The receiver is not idempotent, so exactly-once cannot be guaranteed when we
-- never learn the outcome of a send. We count those sends:
--
--   send_count      incremented in its OWN commit just before each POST. It
--                   survives a worker crash (the delivery transaction rolls back,
--                   this does not).
--   attempts        incremented together with the recorded outcome (delivered or
--                   failed), inside the delivery transaction.
--   uncertain_sends sends whose outcome we never learned: timeout, connection
--                   lost after sending, or the worker died mid-send
--                   (detected as send_count > attempts). Each one MAY have been
--                   saved by the receiver, so a delivered event with
--                   uncertain_sends > 0 may have been saved more than once.
ALTER TABLE events
  ADD COLUMN send_count      integer NOT NULL DEFAULT 0,
  ADD COLUMN uncertain_sends integer NOT NULL DEFAULT 0,
  ADD CONSTRAINT events_send_count_non_negative CHECK (send_count >= 0),
  ADD CONSTRAINT events_uncertain_sends_non_negative CHECK (uncertain_sends >= 0);
