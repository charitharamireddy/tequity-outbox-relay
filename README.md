# Outbox relay

## Assumptions

Where the assignment is silent, this is what the service assumes.

**Events in (`POST /events`)**

1. `event_id` identifies an event. A resend with the same `event_id` is stored once and answered `200 {"status":"duplicate"}`. If a resend has a different body, the first version is kept.
2. A new event is answered `202 {"status":"accepted"}`, only after it is committed to Postgres.
3. Only `event_id` (non-empty string), `user_id` (non-empty string) and `created_at` are validated. `type` and `data` are not checked, since the body is forwarded unchanged.
4. `created_at` is ISO 8601 with a timezone (`Z` or `±HH:MM`), with at most microsecond precision. Without a timezone its place in the user's order is ambiguous, so it is rejected with `400`.
5. The body is a UTF-8 JSON object of at most 1 MB (`400` / `413` otherwise). `Content-Type` is not required.
6. If Postgres is unavailable the API answers `503` and the sender is expected to retry. There is never a 2xx without a commit.
7. Events of one user may reach the API slightly out of `created_at` order, for example when sent in parallel. Such an event is put in order if it arrives within the reordering window (`REORDER_WINDOW_MS`, 2 s) of a later event of that user. An event arriving later than that, after a newer one was already delivered, cannot be put back in order.

**Events out (to `localhost:9000`)**

8. Any `2xx` means saved. `500`, `429`, "could not connect", and any other status (other 4xx/5xx; 3xx, which is not followed) mean **not saved**, and are retried. An accepted event is never dropped, so an event the endpoint keeps rejecting holds back that user's later events.
9. A slow answer is awaited for up to 60 s (`RECEIVER_TIMEOUT_MS`), because "slow" means "still coming".
10. A timeout, or a connection lost after the request was sent, is an **unknown** outcome: the endpoint may have saved the event. It is resent (at-least-once) and recorded (see [Delivery guarantee](#delivery-guarantee-at-least-once-not-exactly-once)).
11. A `429` makes that user wait `Retry-After` seconds (a missing or invalid value means 1 s). Other users continue. If the limit is endpoint-wide, each user gets its own `429` and backs off, so traffic drops to about one request per user per `Retry-After`.
12. "Could not connect" pauses all delivery slots of a worker process for up to 1 s.
13. The endpoint runs on the host at `localhost:9000` (it may listen on `127.0.0.1` only). Host ports `8080` and `127.0.0.1:55432` (Postgres) are free.

**Scale and state**

14. "Up to 100 events/s" with "a few users sending far more": one user's events go out one at a time to keep order, so one user can be delivered at most at about `1 / endpoint response time` (about 25/s with a 20 ms endpoint). A user sending faster than the endpoint answers falls behind; other users don't.
15. Distinct users number in the thousands, not millions (one `user_queues` row each, never deleted).
16. All durable state is in Postgres. A worker process also keeps two short-lived hints in memory: "endpoint unreachable, pause briefly", and "this event got a 2xx, still recording it". Losing them on restart is safe.

## What this is

A service that takes events on `POST localhost:8080/events`, stores them in Postgres, and relays them to `POST localhost:9000/events`, in `created_at` order per user, while that endpoint fails, rate-limits, slows down or goes away. Node.js 22, Postgres 17, started with `docker compose up`.

## Quick start

```bash
git clone <this repo>
docker compose up
```

That's all: no `.env`, nothing to install besides Docker. Startup order: Postgres becomes healthy → `migrate` applies `migrations/*.sql` and exits → `api` (`:8080`) and `worker` start. The first start takes about 40 s (image pulls and `npm ci`).

```bash
curl -i -X POST localhost:8080/events -d '{"event_id":"6f1c2a9e-1d7b-4c1e-9a43-2b8f0d6e7c11","user_id":"usr_004211","created_at":"2026-11-17T10:42:07.318Z","type":"user.updated","data":{"email":"a@example.com"}}'
curl localhost:8080/health
docker compose logs -f worker              # JSON lines, a stats line every 10 s
docker compose down -v                     # stop and wipe the database
```

Linux networking: `api` and `worker` use the host network, so `localhost:9000` inside the worker is the host's port 9000 however the endpoint is bound, and the API listens on the host's 8080 directly. Postgres stays on Docker's network, published only on `127.0.0.1:55432`. (On Docker Desktop for Mac, enable *Settings → Resources → Network → Enable host networking*.)

## Architecture

```
 load generator ──POST :8080/events──▶ api ──INSERT (one transaction)──▶ Postgres
                                                                       events, user_queues
                                        worker ◀──lock a user, read its oldest event──┘
                                          │  (50 delivery slots; more containers can be added)
                                          └──POST :9000/events (same body)──▶ endpoint
```

- **api** ([src/api.js](src/api.js), [src/intake.js](src/intake.js)) validates, stores, answers. It never talks to the worker or the endpoint.
- **worker** ([src/worker.js](src/worker.js), [src/relay.js](src/relay.js)) runs `WORKER_CONCURRENCY` async delivery loops ("slots"). Postgres row locks coordinate the slots, and any number of worker processes.
- **Postgres** is the outbox and the only coordination point. No queue or broker.
- All SQL is in [src/queue.js](src/queue.js); the only code that calls the endpoint is [src/receiver.js](src/receiver.js).

## Database design

Two tables ([migrations/001_init.sql](migrations/001_init.sql), [migrations/002_send_tracking.sql](migrations/002_send_tracking.sql)).

**`events`**: every accepted event.

| Column | Purpose |
|---|---|
| `event_id` text, primary key | Deduplication. Rows are never deleted, so a late resend is still recognised. |
| `user_id` text | |
| `created_at` timestamptz | Delivery order within a user |
| `payload` **json** | The body exactly as received (`json` keeps the text; `jsonb` would reorder keys). Forwarded unchanged. |
| `received_at` | When we committed it (start of the 30 s clock and of the reordering window) |
| `delivered_at` | `NULL` = pending |
| `send_count` | Sends started. Committed on its own just before each POST, so it survives a crash. |
| `attempts` | Sends whose outcome is recorded |
| `uncertain_sends` | Sends whose outcome was never learned: possible duplicates |
| `last_error` | Last failure reason |

**`user_queues`**: one row per user. The row a worker locks to own a user.

| Column | Purpose |
|---|---|
| `user_id` primary key | |
| `next_attempt_at` | Backoff: the user is skipped until then (after 500 / 429 / down) |
| `last_served_at` | Round-robin fairness: the ready user served longest ago goes next |

**Indexes:** both primary keys; `events (user_id, created_at, event_id) WHERE delivered_at IS NULL` (pending events only, in delivery order, so it stays the size of the backlog); `user_queues (last_served_at)`.

**Deliberately absent:** a status column (pending = `delivered_at IS NULL`, and "being sent" is a row lock), and a foreign key from `events` to `user_queues` (its check would make intake wait behind a worker's lock).

## API

`POST /events`

| Answer | When |
|---|---|
| `202 {"status":"accepted","event_id":…}` | New event, committed |
| `200 {"status":"duplicate","event_id":…}` | `event_id` already stored (nothing changes) |
| `400 {"error":…}` | Not JSON / not UTF-8 / not an object / bad `event_id`, `user_id` or `created_at` |
| `413` | Body over 1 MB |
| `503` | Not stored (database unavailable). Retry. |

`GET /health` → `200 {"status":"ok"}` when the database answers.

## Worker processing

Each slot loops over one delivery at a time, inside **one transaction**:

1. **Claim a user:** lock one `user_queues` row that is not backing off, whose oldest pending event has been stored for at least `REORDER_WINDOW_MS`, and that was served longest ago. `FOR NO KEY UPDATE SKIP LOCKED`: slots skip users other slots own, and intake is never blocked.
2. **Read that user's oldest pending event** (by `created_at, event_id`), in a separate statement so it sees everything committed before the lock was taken.
3. **Record "send started"** (`send_count + 1`) on a separate connection, committed immediately.
4. **POST** the stored body to the endpoint. The lock is held meanwhile, so no one else sends this user's events.
5. **Record the outcome** (delivered, or failed with a retry time for this user), **commit**. The lock is released and the user goes to the back of the line.

So a user's events go out one at a time, oldest first; different users go out in parallel; a busy user occupies at most one slot. Nothing ever sleeps while holding a lock: a failing user is parked with `next_attempt_at`.

**Sizing.** Slots needed ≈ events/s × endpoint response time (100/s × 0.2 s = 20), plus headroom to drain a backlog after an outage. The default of 50 handles 100/s at up to 500 ms per answer. Scale with `WORKER_CONCURRENCY`, or with more workers: `docker compose up --scale worker=3`. Each slot holds one Postgres connection while delivering (Postgres `max_connections` is 200).

## Per-user ordering

The assignment requires each user's events to arrive in `created_at` order. Four mechanisms work together:

1. **One send at a time per user.** A worker sends an event only while holding that user's row lock, and the next event is sent only after the previous one is confirmed (`2xx`) and committed. This holds across all slots and all worker processes.
2. **Oldest first.** The event sent is always the user's oldest pending one, by `(created_at, event_id)`, read after the lock is taken. The order in which events were *stored* does not matter.
3. **Head-of-line blocking on failure.** If the oldest event fails (500, 429, endpoint down), the whole user waits for its retry; no later event of that user overtakes it. Other users are not affected.
4. **Reordering window.** An event is sent only after it has been stored for `REORDER_WINDOW_MS` (2 s). If a user's events reach the API slightly out of order (sent in parallel), an earlier event that arrives within the window is still sent first. When a backlog exists, events are already older than the window, so it adds no delay there.

What ordering cannot cover:

- **An event arriving later than the window**, after a newer event of the same user was already delivered (assumption 7).
- **A late copy from an unknown outcome.** If a timed-out send is saved late by the endpoint, that copy can land after the user's next event (see [Delivery guarantee](#delivery-guarantee-at-least-once-not-exactly-once)). The relay itself never *sends* a newer event before the older one is confirmed.

Tests: [test/relay.test.js](test/relay.test.js) (order with many slots and 3 processes, head-of-line blocking) and [test/scenarios.test.js](test/scenarios.test.js), which sends busy users' events in parallel and shuffled, and shows that order breaks without the window and holds with it.

## Retry strategy

| Endpoint answer | Saved? | What happens |
|---|---|---|
| `2xx` | yes | Delivered |
| `500`, other 4xx/5xx, 3xx | no | User retried after 0.2 s, 0.4 s, 0.8 s … capped at 5 s (±20% jitter) |
| `429` | no | User retried after `Retry-After` |
| Could not connect | no | Backoff as above. All slots of the process pause ≤ 1 s. |
| Slow, < 60 s | yes | Waited for |
| Timeout, or connection lost after sending | **maybe** | Retried with backoff. Counted in `uncertain_sends`, logged `possible_duplicate`. |

The cap is short so delivery resumes within seconds of the endpoint recovering, well inside the 5 minutes allowed. A retried event always blocks its user's later events.

## Delivery guarantee: at-least-once, not exactly-once

**At-least-once, not exactly-once.** The endpoint is not idempotent, and no sender can make an unknown outcome safe: after a timeout the endpoint may or may not have saved the event, and both "resend" and "don't resend" can be wrong. This service resends, so an accepted event is never lost.

| On a send | Endpoint saved it? | Result |
|---|---|---|
| `2xx` | yes | Once |
| `500`, `429`, other status, could not connect | no | Retried: **still exactly once** |
| Slow answer within 60 s | yes | Once, no retry |
| Graceful stop (`SIGTERM`) mid-send | — | Send finishes and is recorded: once |
| Timeout / connection lost after sending | maybe | Resent: **possible duplicate** |
| Worker killed or frozen mid-send | maybe | Resent by another worker: **possible duplicate** |

Every failure the endpoint *reports* is handled exactly once. Duplicates are possible only when the outcome is unknown, and they are never silent: each such send increments `events.uncertain_sends` and is logged with `"possible_duplicate": true`.

```sql
SELECT event_id, user_id, uncertain_sends, last_error FROM events WHERE uncertain_sends > 0;
```

An unknown outcome can also break per-user order: if a timed-out send is saved late by the endpoint, that copy can land after the user's next event. The relay itself never sends a newer event before the older one is confirmed. The 60 s timeout makes this rare.

## Crash recovery and shutdown

There is no "in flight" state to clean up. A worker owns a user by holding a row lock in an open transaction, so ownership ends by itself:

| Worker… | User freed by | Event |
|---|---|---|
| crashes / is killed | Connection closes → Postgres rolls back at once | Still pending. The next worker resends it and records the lost send as uncertain. |
| freezes or hangs | Postgres ends the session after `STUCK_WORKER_TIMEOUT_MS` (90 s; set per session as `idle_in_transaction_session_timeout`) | Same |
| loses its DB connection (Postgres restart) | Rollback | The worker keeps running. A `2xx` it already got is recorded when Postgres is back, and other slots don't resend it meanwhile. |
| is stopped gracefully (`SIGTERM`) | Normal commit | In-flight sends finish and are recorded; idle slots stop at once; all connections are closed; exit 0. A second signal, or `RECEIVER_TIMEOUT_MS + 10 s`, exits immediately (treated as a crash). |

`STUCK_WORKER_TIMEOUT_MS` must exceed `RECEIVER_TIMEOUT_MS` by more than 1 s, or the worker refuses to start: a slow but healthy delivery must never lose its lock. Crashed processes are restarted by Docker (`restart: unless-stopped`). `docker compose kill` counts as a manual stop and is *not* restarted; to simulate a crash, kill the process inside: `docker compose exec worker sh -c 'kill -9 $(pgrep -f src/worker.js)'`.

## Configuration

All have defaults; [docker-compose.yml](docker-compose.yml) sets them explicitly.

| Variable | Default | |
|---|---|---|
| `RECEIVER_URL` | `http://localhost:9000/events` | |
| `WORKER_CONCURRENCY` | 50 | Delivery slots per worker process |
| `RECEIVER_TIMEOUT_MS` | 60000 | Longest wait for an answer |
| `STUCK_WORKER_TIMEOUT_MS` | 90000 | Longest a worker can hold a lock without talking to Postgres |
| `REORDER_WINDOW_MS` | 2000 | Minimum time an event is stored before it is sent (0 = off) |
| `RETRY_BASE_MS` / `RETRY_MAX_MS` | 200 / 5000 | Backoff |
| `IDLE_POLL_MS` | 200 | Idle slot polling interval |

## Testing

**Automated tests** (77; Node's built-in runner, against the compose Postgres, in a separate `outbox_test` database):

```bash
docker compose up -d
npm install
npm test
```

| File | Covers |
|---|---|
| [test/intake.test.js](test/intake.test.js) | Validation, byte-exact storage, duplicates (incl. 25 concurrent copies), 503 when Postgres is down |
| [test/receiver.test.js](test/receiver.test.js) | How every endpoint behaviour is classified: 2xx, 4xx/5xx, 302, 429 + `Retry-After`, refused, timeout, dropped connection |
| [test/relay.test.js](test/relay.test.js) | Per-user order with many slots, head-of-line blocking, fairness, 3 real worker processes |
| [test/retry.test.js](test/retry.test.js) | 500→retry, 429, endpoint down then back, slow answers, timeouts and kills recorded as uncertain, intake unaffected by a stuck endpoint |
| [test/recovery.test.js](test/recovery.test.js) | Repeated `SIGKILL` under load, frozen worker (`SIGSTOP`), killed DB connections, graceful/forced shutdown, connections released |
| [test/scenarios.test.js](test/scenarios.test.js) | Whole pipeline at several volumes (up to 2,500 events, skewed users, random 500/429/slow), duplicates after delivery, out-of-order arrivals and the reordering window |

**Load run** against the real containers, with stand-ins for Tequity's load generator and endpoint ([tools/](tools/), not started by compose):

```bash
docker compose up -d
CHAOS=30-60 OUTAGES=75-90 node tools/fake-receiver.js &   # endpoint on 127.0.0.1:9000
RATE=100 DURATION=120 node tools/load-generator.js          # 100 events/s, 5 hot users get 50%
node tools/check.js                                          # grades accepted.jsonl vs saved.jsonl
```

Result of this run on a clean Linux Docker engine (Docker 27.5, from `git clone` + `docker compose up`): 12,000 events accepted (every request answered 2xx, including during the outage); **0 missing, 0 out of order, 0 late**; 2xx→delivered p50 2.0 s, max 21.6 s; 1 event saved twice (in flight when the endpoint went down), recorded in `uncertain_sends`.

## Known limitations

- **Exactly-once is not guaranteed** (see [Delivery guarantee](#delivery-guarantee-at-least-once-not-exactly-once)). Duplicates require an unknown outcome and are always recorded.
- **Per-user throughput is capped** at about `1 / endpoint response time` (assumption 14).
- **Late arrivals beyond the reordering window** cannot be reordered (assumption 7). The window adds about 2 s to every delivery.
- **A worker cut off from Postgres but not from the endpoint** (network split) keeps sending until its receiver timeout while Postgres may already have released its lock (TCP keepalive, about 25 s). Another worker can then resend: a possible duplicate, recorded like any lost send.
- **Delivered events are kept forever**, because deduplication needs them. In production they would be pruned after a resend window.

## Project layout

```
docker-compose.yml   postgres → migrate → api + worker
Dockerfile           one Node 22 image for all three
migrations/          numbered SQL, applied once each by src/migrate.js
src/                 api.js intake.js | worker.js relay.js receiver.js | queue.js db.js config.js migrate.js
test/                node:test suites + helpers (fake endpoint, process spawning)
tools/               fake-receiver.js, load-generator.js, check.js (manual load runs)
```
