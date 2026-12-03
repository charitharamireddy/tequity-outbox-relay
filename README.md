# Outbox relay

> **Draft** — sections are filled in as the implementation progresses.

## Assumptions

Where the assignment is silent, this is what the service assumes.

**Intake (`POST /events`)**

1. `event_id` identifies an event. A resend with the same `event_id` is stored once and answered `200 {"status":"duplicate"}`. If a resend has a different body, the **first** version is kept.
2. A new event is answered `202 {"status":"accepted"}` only after it is committed to Postgres.
3. Only `event_id` (non-empty string), `user_id` (non-empty string) and `created_at` are validated. `type` and `data` are not checked: the body is forwarded unchanged.
4. `created_at` is ISO 8601 **with a timezone** (`Z` or `±HH:MM`). Without one, its place in the user's order would be ambiguous, so it is rejected with `400`.
5. `created_at` precision is at most microseconds (Postgres `timestamptz`). Ties within a user are ordered by `event_id`.
6. The body is a UTF-8 JSON object of at most 1 MB (`400` / `413` otherwise). `Content-Type` is not required.
7. If Postgres is unavailable the API answers `503` (never a 2xx without a commit), and the sender is expected to retry.
8. **Each user's events reach us in `created_at` order** (no event arrives after a later event of the same user was already delivered). See [Open items](#open-items).

**Delivery to the receiver**

9. Any `2xx` means saved. `500`, `429`, "could not connect", and **any other status** (other 4xx/5xx, and 3xx, which is not followed) mean **not saved** and are retried. An accepted event is never dropped, so a receiver that keeps rejecting one event blocks that user's later events (ordering) until it is accepted.
10. A slow answer is awaited for up to 60 s (`RECEIVER_TIMEOUT_MS`), because "slow" means "still coming".
11. A timeout, or a connection lost *after* the request was sent, is an **unknown** outcome: the receiver may have saved it. It is retried, counted in `events.uncertain_sends`, and logged as a possible duplicate.
12. `Retry-After` on a `429` is honoured: that user waits, and all delivery slots of that worker process pause for that long, since a rate limit is assumed to apply to the whole endpoint. A missing or invalid value means 1 s.
13. "Could not connect" pauses all slots of the process for up to 1 s, then retries. Retry delays grow 0.5 s, 1 s, 2 s, 4 s, capped at 5 s, so delivery resumes within seconds of the receiver recovering.
14. The receiver runs on the host at `localhost:9000`. The `api` and `worker` containers use host networking (Linux) to reach it however it is bound.
15. Ports `8080` and `127.0.0.1:55432` (Postgres) are free on the host.
16. The number of distinct users is moderate (thousands, not millions).

## Delivery guarantee

**At-least-once, not exactly-once.** The receiver is not idempotent, and no sender can make an unknown outcome safe: after a timeout, the receiver may or may not have saved the event, and both "resend" and "don't resend" can be wrong. This service resends, so an accepted event is never lost.

| What happened on a send | Receiver saved it? | Result |
|---|---|---|
| `2xx` | yes | delivered once |
| `500`, `429`, other status, could not connect | no | retried, **still exactly once** |
| slow answer within 60 s | yes | delivered once, no retry |
| graceful shutdown (`SIGTERM`) mid-send | — | the send finishes and is recorded, no retry |
| timeout, or connection lost after sending | maybe | resent: **possible duplicate** |
| worker hard-killed mid-send | maybe | resent by the next worker: **possible duplicate** |

So every failure the receiver *reports* is handled exactly once. Duplicates are possible only when the outcome is unknown, and those sends are not hidden: each one increments `events.uncertain_sends` and logs `"possible_duplicate": true`.

To list events that may have reached the receiver more than once:

```sql
SELECT event_id, user_id, uncertain_sends, last_error
FROM events WHERE uncertain_sends > 0;
```

## Crashes, stuck workers and shutdown

There is no "in flight" status to clean up. A worker owns a user by holding a row lock inside an open transaction for the whole delivery, so ownership ends automatically:

| What happens to a worker | How its user is freed | What happens to the event |
|---|---|---|
| Crashes / killed (`SIGKILL`, out of memory) | Connection closes → Postgres rolls back → lock released at once | Still pending. The next worker resends it and records the lost send in `uncertain_sends`. |
| Freezes or hangs, connection still open | Postgres ends the session after `STUCK_WORKER_TIMEOUT_MS` (default 90 s, set per session as `idle_in_transaction_session_timeout`) | Same as above. The frozen worker cannot commit anything afterwards. |
| Loses its DB connection (Postgres restart) | Postgres rolls back | The worker logs it and keeps running. A `2xx` it already received is recorded as soon as Postgres is back, and other slots do not resend that event meanwhile. |
| Graceful stop (`SIGTERM`, `docker compose stop`) | Commits normally | In-flight sends finish and are recorded, so no duplicate. Idle slots stop at once. All DB connections are closed, then exit 0. A second signal, or `RECEIVER_TIMEOUT_MS` + 10 s passing, exits immediately (treated as a crash). |

`STUCK_WORKER_TIMEOUT_MS` must be more than 1 s longer than `RECEIVER_TIMEOUT_MS`, or the worker refuses to start. Otherwise a slow but healthy delivery could lose its lock mid-send.

A crashed process exits non-zero and Docker restarts it (`restart: unless-stopped`). Note: `docker compose kill` counts as a manual stop, and Docker does not restart manually stopped containers. To simulate a crash, kill the process inside the container: `docker compose exec worker sh -c 'kill -9 $(pgrep -f src/worker.js)'`.

## Known limitations

- **Exactly-once cannot be guaranteed** with a non-idempotent receiver (see above). The windows are kept small: a long timeout, graceful shutdown that lets in-flight sends finish, and a `send_count` committed before each POST so a crash mid-send is detected rather than silent.
- **A worker cut off from Postgres but not from the receiver** (a network split) keeps sending until its receiver timeout, while Postgres may already have released its lock (TCP keepalive, about 25 s). Another worker can then resend the same event: a possible duplicate, recorded like any lost send.
- **An unknown outcome can also break per-user order.** If a timed-out send is saved by the receiver late, that copy can land after the user's next event: we send e1, time out, resend e1 (saved), send e2 (saved), then the late first e1 is saved. The relay itself never sends e2 before e1 is confirmed. The long timeout makes this unlikely.
- **One user's throughput is capped** at about `1 / receiver response time`, because a user's events are sent one at a time to keep order.
- **Delivered events are never deleted**, because deduplication depends on them. In production they would be pruned after a resend window.

## Open items

### Events that arrive late (per-user ordering)

- **What:** if an earlier event of a user (by `created_at`) reaches the API *after* a later event of that user was already delivered, the receiver gets them out of order. The relay orders by `created_at` among the events it has, but cannot recall one already sent.
- **Evidence:** in an end-to-end run, user A's events were posted as A3, A1, A2. The worker delivered A3 within milliseconds, before A1 arrived, so the receiver got A3 → A1 → A2. The database order was correct.
- **When it matters:** if the load generator sends one user's events in parallel or slightly out of order, or resends an earlier event after a delay.
- **Possible fix:** a short reordering window. Deliver a user's oldest pending event only once it has been received at least N seconds ago (for example 2 s), so earlier events arriving within that window go first. Cost: about N seconds of added latency (the limit is 30 s). It cannot fix events later than the window.
- **Status:** not implemented. Currently covered by assumption 8. Act on it if testing or the reviewer's load shows out-of-order arrivals.
