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

9. Any `2xx` means saved. `500`, `429`, any other status, and "could not connect" mean **not saved** and are retried.
10. A slow answer is awaited for up to 60 s (`RECEIVER_TIMEOUT_MS`), because "slow" means "still coming".
11. A timeout or connection reset *after* the request was sent is an **unknown** outcome. It is retried (at-least-once) and logged as a possible duplicate.
12. `Retry-After` on a `429` is honoured for that user (a missing or invalid value means 1 s).
13. The receiver runs on the host at `localhost:9000`. The `api` and `worker` containers use host networking (Linux) to reach it however it is bound.
14. Ports `8080` and `127.0.0.1:55432` (Postgres) are free on the host.
15. The number of distinct users is moderate (thousands, not millions).

## Known limitations

- **Exactly-once cannot be fully guaranteed** with a non-idempotent receiver. If our worker is hard-killed after the receiver saved an event but before we recorded it, that event is sent again. The window is milliseconds; graceful shutdown and the long timeout close the common cases.
- **One user's throughput is capped** at about `1 / receiver response time`, because a user's events are sent one at a time to keep order.
- **Delivered events are never deleted**, because deduplication depends on them. In production they would be pruned after a resend window.

## Open items

### Events that arrive late (per-user ordering)

- **What:** if an earlier event of a user (by `created_at`) reaches the API *after* a later event of that user was already delivered, the receiver gets them out of order. The relay orders by `created_at` among the events it has, but cannot recall one already sent.
- **Evidence:** in an end-to-end run, user A's events were posted as A3, A1, A2. The worker delivered A3 within milliseconds, before A1 arrived, so the receiver got A3 → A1 → A2. The database order was correct.
- **When it matters:** if the load generator sends one user's events in parallel or slightly out of order, or resends an earlier event after a delay.
- **Possible fix:** a short reordering window. Deliver a user's oldest pending event only once it has been received at least N seconds ago (for example 2 s), so earlier events arriving within that window go first. Cost: about N seconds of added latency (the limit is 30 s). It cannot fix events later than the window.
- **Status:** not implemented. Currently covered by assumption 8. Act on it if testing or the reviewer's load shows out-of-order arrivals.
