# Outbox relay

## Assumptions

Where the assignment does not say what to do, the service makes these assumptions.

**Receiving events (`POST localhost:8080/events`)**

1. **`event_id` identifies an event.** If the same `event_id` arrives again, it is stored only once and the answer is `200 {"status":"duplicate"}`. If the repeated request has a different body, the first version is kept.
2. **A new event gets `202 {"status":"accepted"}`**, and only after it has been saved (committed) in Postgres.
3. **Only `event_id`, `user_id` and `created_at` are validated.** `event_id` and `user_id` must be non-empty strings. `type` and `data` are not checked, because the body is forwarded unchanged.
4. **`created_at` must be an ISO 8601 timestamp with a timezone** (`Z` or `±HH:MM`), with at most microsecond precision. A timestamp without a timezone is rejected with `400`, because we could not tell where it belongs in the user's order.
5. **The body must be a UTF-8 JSON object of at most 1 MB.** Otherwise the answer is `400` or `413`. A `Content-Type` header is not required.
6. **If Postgres is unavailable, the API answers `503`** and expects the sender to try again. The API never answers 2xx for an event it has not saved.
7. **A user's events usually reach us in `created_at` order, or close to it.** The assignment does not say events arrive in order. We hold every event for 2 seconds before sending it (the *reordering window*), so an earlier event that arrives up to about 2 seconds late is still sent first. An event that arrives later than that, after a newer event of the same user was already delivered, is delivered out of order. This includes the sender retrying an event after we answered `503`. See [Per-user ordering](#per-user-ordering).

**Delivering events (`POST localhost:9000/events`)**

8. **The endpoint's answers mean what the assignment says: `200` = saved, `500` = not saved, `429` = not saved.** We cannot check this; we trust it. In addition, our own assumptions are: any other `2xx` also means saved; any other status (other 4xx/5xx, and 3xx, which we do not follow) means not saved; "could not connect" means not saved. Every "not saved" event is retried. An accepted event is never dropped, so an event the endpoint keeps rejecting holds back that user's later events.
9. **A slow answer is awaited for up to 60 seconds**, because the assignment says a slow answer is "still coming".
10. **A timeout, or a connection lost after the request was sent, is an *unknown outcome*.** The endpoint may or may not have saved the event. We send it again (at-least-once) and record the send as a possible duplicate. See [Delivery guarantee](#delivery-guarantee-at-least-once-not-exactly-once).
11. **A `429` makes only that user wait** `Retry-After` seconds (1 second if the header is missing or invalid). Other users continue. If the limit applies to the whole endpoint, each user gets its own `429` and waits, so traffic drops to about one request per user per `Retry-After`.
12. **"Could not connect" pauses all delivery in that worker process for up to 1 second**, so we don't flood an endpoint that is down.
13. **The endpoint runs on the host at `localhost:9000`**, possibly listening on `127.0.0.1` only. Host ports `8080` and `127.0.0.1:55432` (Postgres) are free.

**Scale and state**

14. **One user's events are sent one at a time** to keep their order. So a single user can be delivered at most at about `1 ÷ endpoint response time` (about 25 events/s with a 20 ms endpoint). A user who sends faster than that falls behind; other users are not affected.
15. **There are thousands of distinct users, not millions.** Each user gets one row in `user_queues`, which is never deleted.
16. **All lasting state is in Postgres.** A worker also keeps two short-lived hints in memory: "the endpoint is unreachable, pause briefly" and "this event got a 2xx, I am still recording it". Losing them on a restart is safe.

## What this project does

The service sits between Tequity's load generator and Tequity's endpoint:

1. The load generator sends an event to `POST localhost:8080/events`.
2. We save the event in Postgres, then answer `202`. From this moment we have promised that the event will reach the endpoint.
3. A background worker sends the saved event to `POST localhost:9000/events`, with exactly the same body, in `created_at` order per user.
4. When the endpoint fails (`500`), rate-limits (`429`), is slow, or is down, the worker keeps retrying until the event is delivered.

This is the **transactional outbox** pattern: the database table is the "outbox" that holds events until they are delivered, and Postgres is the only queue. Built with Node.js 22, Express 5 and Postgres 17, started with `docker compose up`.

## Quick start

```bash
git clone <this repo>
docker compose up
```

Nothing else is needed: no `.env` file, nothing to install besides Docker. Startup order: Postgres becomes healthy → `migrate` creates the tables and exits → `api` (port 8080) and `worker` start. The first start takes about 40 seconds (downloading images and installing packages).

Try it:

```bash
curl -i -X POST localhost:8080/events -d '{"event_id":"6f1c2a9e-1d7b-4c1e-9a43-2b8f0d6e7c11","user_id":"usr_004211","created_at":"2026-11-17T10:42:07.318Z","type":"user.updated","data":{"email":"a@example.com"}}'
curl localhost:8080/health
docker compose logs -f worker      # JSON log lines, plus a stats line every 10 s
docker compose down -v             # stop everything and delete the database
```

**Networking on Linux.** Inside a container, `localhost` normally means the container itself, not your machine. So `api` and `worker` use the host's network (`network_mode: host`): for the worker, `localhost:9000` is then the host's port 9000, even if the endpoint only listens on `127.0.0.1`, and the API listens on the host's port 8080 directly. Postgres stays on Docker's own network and is published only on `127.0.0.1:55432`, an uncommon port so it does not clash with a Postgres already running on the machine. (On Docker Desktop for Mac, turn on *Settings → Resources → Network → Enable host networking*.)

## Architecture

```
 load generator ──POST :8080/events──▶ api ──INSERT (one transaction)──▶ Postgres
                                                                       events, user_queues
                                        worker ◀──lock a user, read its oldest event──┘
                                          │  (50 delivery slots; more containers can be added)
                                          └──POST :9000/events (same body)──▶ endpoint
```

| Part | Job | Code |
|---|---|---|
| **api** | Express app: validates the event, saves it, answers. Never talks to the worker or the endpoint. | [src/api.js](src/api.js) |
| **worker** | Runs 50 delivery loops ("slots") that send saved events. | [src/worker.js](src/worker.js) |
| **receiver** | Sends one event to the endpoint and reports what happened. | [src/receiver.js](src/receiver.js) |
| **Postgres** | Stores events and coordinates the workers through row locks. | [migrations/](migrations/) |

Each file reads top to bottom. The API's `INSERT` sits in [src/api.js](src/api.js) next to its route. The worker's SQL sits at the top of [src/worker.js](src/worker.js), in the order one delivery runs it (claim a user → pick its oldest event → note the send → record the result). The only code that calls the endpoint is [src/receiver.js](src/receiver.js). Settings and the database pool are in [src/config.js](src/config.js).

**Why this shape:**

- **The API and the worker are separate containers that share nothing but the database.** If the endpoint is down or slow, only the worker is affected; the API keeps accepting events, as the assignment requires. If the worker crashes, the API is not affected either.
- **Postgres is the only queue.** The assignment forbids Redis, Kafka and similar. Postgres row locks (explained [below](#how-postgresql-row-locks-coordinate-workers)) are enough to let many workers share the work safely.
- **One worker process runs many slots.** Sending an event is mostly waiting for the endpoint's answer, and Node.js can wait on many requests at once cheaply.

## Database design

Two tables, created by [migrations/001_init.sql](migrations/001_init.sql) and [migrations/002_send_tracking.sql](migrations/002_send_tracking.sql).

**`events`**: every event we accepted.

| Column | Purpose |
|---|---|
| `event_id` text, primary key | Removes duplicates: a second insert with the same id is ignored. Rows are never deleted, so a late resend is still recognised. |
| `user_id` text | Which user the event belongs to |
| `created_at` timestamptz | The event's position in its user's order |
| `payload` **json** | The request body exactly as received, forwarded unchanged |
| `received_at` | When we saved it. Starts the 30-second clock and the reordering window. |
| `delivered_at` | Empty = still pending. A time = delivered. |
| `send_count` | How many sends were started. Saved on its own just before each send, so it survives a crash. |
| `attempts` | How many sends have a recorded result |
| `uncertain_sends` | Sends whose result we never learned. Each one is a possible duplicate. |
| `last_error` | The last failure reason, for example `HTTP 500` |

**`user_queues`**: one row per user. A worker locks this row to "own" the user while delivering.

| Column | Purpose |
|---|---|
| `user_id` primary key | |
| `next_attempt_at` | Retry delay: the user is skipped until this time (after a `500`, `429` or outage) |
| `last_served_at` | Fairness: the ready user who was served longest ago goes next |

**Indexes:** both primary keys; `events (user_id, created_at, event_id) WHERE delivered_at IS NULL`; `user_queues (last_served_at)`.

**Why these choices:**

- **`json`, not `jsonb`, for the payload.** The assignment asks us to forward "the same body you received". `jsonb` reorders keys and normalises numbers and spacing. For example, `{"b":1, "a":2}` would come back as `{"a": 2, "b": 1}`. `json` keeps the original text. The API also stores the raw request text, not a re-serialised object, because JavaScript would corrupt very large numbers such as `12345678901234567890`.
- **A partial index on pending events only.** Delivered events are left out of the index, so it stays the size of the backlog (40 kB in a test with 200,000 delivered events) and finding "user X's oldest pending event" is one fast lookup.
- **No status column.** Pending is simply `delivered_at IS NULL`. "Being sent right now" is shown by a row lock, not a column, so there is nothing to clean up after a crash.
- **No foreign key from `events` to `user_queues`.** A foreign key check would make the API wait while a worker holds that user's lock during a slow delivery. The API inserts both rows in one transaction instead, so they always stay consistent.

## API

**`POST /events`**

```bash
curl -i -X POST localhost:8080/events -d '{"event_id":"e1","user_id":"usr_1","created_at":"2026-11-17T10:42:07.318Z","type":"t","data":{}}'
# HTTP/1.1 202 Accepted     {"status":"accepted","event_id":"e1"}

# the same request again:
# HTTP/1.1 200 OK           {"status":"duplicate","event_id":"e1"}

curl -i -X POST localhost:8080/events -d '{"user_id":"usr_1"}'
# HTTP/1.1 400 Bad Request  {"error":"event_id must be a non-empty string"}
```

| Answer | When |
|---|---|
| `202 {"status":"accepted","event_id":…}` | New event, saved |
| `200 {"status":"duplicate","event_id":…}` | `event_id` already saved; nothing changes |
| `400 {"error":…}` | Not JSON, not UTF-8, not an object, or a bad `event_id`, `user_id` or `created_at` |
| `413` | Body over 1 MB |
| `503` | Not saved (database unavailable). Try again. |

**`GET /health`** → `200 {"status":"ok"}` when the database answers.

## How delivery works

### How PostgreSQL row locks coordinate workers

A **row lock** is like an "occupied" sign on one row. When a worker locks a user's row in `user_queues`, no other worker can take that user until the lock is released. Three Postgres details make this work:

- **`SKIP LOCKED`.** A worker that finds a locked row does not wait; it skips it and takes the next free user.
- **A lock lives inside a transaction.** It is released when the transaction commits or rolls back, and also when the worker's connection closes, for example because the worker crashed. So a lock can never be left behind forever.
- **`FOR NO KEY UPDATE`.** This is the weakest lock that still keeps other workers out. It does not block the API's "add this user if new" insert, so the API never waits for a worker.

**Why lock the user and not the event?** If workers locked individual events, a second worker could skip the locked event `A1` and take `A2`. Then `A2` could reach the endpoint before `A1`. Locking the user means only one worker at a time can send any of that user's events.

**Example: two workers, user A with events A1 and A2, user B with event B1.**

1. Worker 1 locks user A and sends A1.
2. Worker 2 tries user A, sees the lock, skips it, locks user B and sends B1. Both users are now delivered in parallel.
3. The endpoint answers `200` for A1. Worker 1 marks A1 delivered and commits, which releases the lock on A.
4. The next free worker locks user A again and sends A2, now that A1 is confirmed.

### One delivery, step by step

Each slot repeats these steps. Steps 1–5 run inside one transaction:

1. **Claim a user.** Lock one `user_queues` row whose user is not waiting for a retry, whose oldest pending event has been stored for at least 2 seconds (the reordering window), and who was served longest ago.
2. **Read that user's oldest pending event**, ordered by `created_at` (then `event_id`). This is a separate SQL statement, so it sees every change committed before the lock was taken, including a delivery another worker just finished.
3. **Record "send started"** (`send_count + 1`) on a *different* database connection, committed immediately. If the worker crashes during the send, this record survives, and the next worker knows a send may have happened.
4. **Send** the stored body to the endpoint. The lock is held during the send.
5. **Record the result and commit.** On `2xx`: mark the event delivered. On failure: count the attempt, keep the reason, and set the user's `next_attempt_at`. Committing releases the lock, and the user moves to the back of the line.

A failing user is never handled by a worker sleeping while it holds a lock. The user is parked with `next_attempt_at`, and the worker moves on to other users immediately.

### Multiple workers and fairness

- **Parallel users.** Each slot holds at most one user, so 50 slots can deliver up to 50 different users at the same time.
- **One busy user cannot take over.** A user is held by at most one slot, so a user with thousands of pending events uses one slot and the other 49 serve everyone else.
- **Round-robin.** Workers pick the ready user whose last turn was longest ago, so a user with 1 event is not stuck behind a user with 1,000. (A test with one user holding 200 events and 10 users holding 1 event each, on only 2 slots, delivered all 10 small users within the first 40 deliveries.)
- **More workers.** Raise `WORKER_CONCURRENCY`, or run more worker containers: `docker compose up --scale worker=3`. The same row locks coordinate them, with no extra setup.

**How many slots?** Roughly `events per second × endpoint response time`. For example, 100 events/s × 0.2 s = 20 slots, plus extra to catch up after an outage. The default of 50 handles 100 events/s with answers taking up to 500 ms. Each slot holds one Postgres connection while it delivers; Postgres allows 200 connections.

## Per-user ordering

The assignment requires: *"For each user, events arrive in created_at order."* Four mechanisms work together:

1. **One send at a time per user.** A user's next event is sent only after the previous one is confirmed (`2xx`) and committed. The row lock enforces this across all slots and all worker processes.
2. **Oldest first.** The event sent is always the user's oldest pending event by `created_at`. The order in which events were *saved* does not matter.
3. **A failed event blocks its user.** If the oldest event fails, that user's later events wait for its retry; nothing overtakes it. Other users are not affected. This is called head-of-line blocking.
4. **The reordering window (2 seconds).** An event is sent only after it has been stored for at least `REORDER_WINDOW_MS`. This protects against events that arrive slightly out of order, for example when a busy user's requests are sent in parallel.

**Example of the reordering window.** User A's events arrive at our API in the wrong order:

| Time | What happens |
|---|---|
| 0.0 s | A3 arrives and is saved. It must wait until 2.0 s. |
| 0.3 s | A1 arrives (earlier `created_at`). It must wait until 2.3 s. |
| 0.6 s | A2 arrives. It must wait until 2.6 s. |
| 2.3 s | A1 is the oldest pending event and has waited long enough → sent first |
| 2.6 s | A2 → sent |
| after A2 | A3 → sent (it has already waited more than 2 s) |

The endpoint receives A1, A2, A3. Without the window, A3 would have been sent at 0.0 s, before A1 even arrived. A test shows exactly this: a burst of busy users' events sent in shuffled order arrives out of order without the window, and in order with it.

**Does the window satisfy the ordering requirement? Only partly.**

- It **is** sufficient when every event of a user reaches our API within about 2 seconds of its later events. In the 2-minute load run (busy users' requests sent in parallel at 100 events/s), there were 0 out-of-order deliveries.
- It is **not** a guarantee. If an event arrives more than about 2 seconds after a later event of the same user was stored, the later event may already have been delivered, and it cannot be taken back. A realistic case is the sender's own retry: if we answer `503` during a database outage and the sender retries 10 seconds later, a newer event may have gone out in the meantime.
- If the sender sends each user's events one after another (waiting for our answer before the next one), the window is not needed and the order is kept.
- The window is a trade-off. A longer window (`REORDER_WINDOW_MS`) tolerates later arrivals but delays every delivery by that much, and the assignment allows 30 seconds. Outside a backlog, the window adds about 2 seconds to every event; during a backlog, events are already older than the window, so it adds nothing.

One more case that can break order is covered under [Delivery guarantee](#delivery-guarantee-at-least-once-not-exactly-once): a late copy of a timed-out send.

## Retry strategy

| Endpoint answer | Saved? | What happens |
|---|---|---|
| `2xx` | yes | Delivered |
| `500`, other 4xx/5xx, 3xx | no | That user is retried after 0.2 s, 0.4 s, 0.8 s, 1.6 s … up to 5 s between tries (±20% random spread) |
| `429` | no | That user is retried after `Retry-After` seconds; other users continue |
| Could not connect | no | Retried as for `500`. All slots of the worker process also pause for up to 1 s. |
| Slow, under 60 s | yes | Waited for; no retry |
| Timeout, or connection lost after sending | **maybe** | Retried as for `500`, counted in `uncertain_sends`, logged as `possible_duplicate` |

**Example timeline for one event:** the endpoint answers `500` → retry after about 0.2 s → `500` again → retry after about 0.4 s → `200` → delivered once. Meanwhile, that user's later events wait, and other users are delivered normally.

**Why these choices:**

- **The longest gap between retries is 5 seconds**, so delivery resumes within seconds after the endpoint recovers. The assignment allows 5 minutes.
- **A `429` pauses only the user who got it.** An earlier version paused every slot on each `429`. In a load test with frequent `429`s, that made delivery fall far behind (median 5 s, slowest 18.6 s from 2xx to delivery), so it was changed.
- **"Could not connect" pauses the whole process briefly**, because an outage affects every user, and hammering a dead endpoint helps no one.
- **Slow answers are awaited for 60 seconds.** Giving up early is the most common way a non-idempotent endpoint ends up with duplicates (see the next section).

## Delivery guarantee: at-least-once, not exactly-once

**In one sentence:** every accepted event is delivered **at least once**; it is delivered **exactly once** unless the result of a send was unknown, and those cases are recorded.

**Why exactly-once cannot be guaranteed.** The endpoint is *not idempotent*: if it receives the same event twice, it saves it twice. Now imagine this:

1. We send event A1.
2. The endpoint saves A1.
3. The network connection drops before the `200` reaches us.

We now cannot know whether A1 was saved. We have two choices, and both can be wrong:

- **Send again:** if A1 *was* saved, the endpoint now has it twice (a duplicate).
- **Don't send again:** if A1 was *not* saved, it is lost, and we broke our promise that a 2xx "will reach your endpoint".

No sender can solve this alone; only an endpoint that ignores repeated `event_id`s could. We choose to **send again**, because a lost event is a silent failure, while a duplicate can be recorded.

**When is each event delivered exactly once, and when might it be duplicated?**

| What happened on a send | Did the endpoint save it? | Result |
|---|---|---|
| `2xx` | yes | Delivered once |
| `500`, `429`, other status, could not connect | no (see note below) | Retried; still delivered **exactly once** |
| Slow answer within 60 s | yes | Delivered once; no retry |
| Worker stopped gracefully (`SIGTERM`) during a send | — | The send finishes and is recorded: once |
| Timeout, or connection lost after sending | **unknown** | Sent again: **possible duplicate** |
| Worker crashed or froze during a send | **unknown** | Sent again by another worker: **possible duplicate** |

**Duplicates from unknown results are never silent.** Every such send increments `events.uncertain_sends` and is logged with `"possible_duplicate": true`. To list them:

```sql
SELECT event_id, user_id, uncertain_sends, last_error FROM events WHERE uncertain_sends > 0;
```

**Note: "500 means not saved" is the endpoint's promise, not something we can check.** The assignment states that `500` and `429` mean "not saved", and we rely on that. If the endpoint ever saved an event and still answered `500`, our retry would create a duplicate that is **not** counted in `uncertain_sends`, because our records would show a clean failure. The same applies to statuses the assignment does not define (other 4xx/5xx, 3xx), which we also treat as "not saved" (assumption 8).

**A late copy can also break order.** If a timed-out send is saved late by the endpoint, that copy can arrive after the user's next event. For example: we send A1 and time out; we resend A1 (saved); we send A2 (saved); then the endpoint finishes the first A1 (saved again, now after A2). We never *send* A2 before A1 is confirmed, but we cannot control when the endpoint finishes a request we gave up on. The 60-second timeout makes this rare.

## Crash recovery and shutdown

There is no "in progress" state to clean up after a crash. A worker owns a user only through a row lock inside an open transaction, and Postgres ends that ownership automatically.

**A worker crashes, step by step:**

1. The worker process dies, for example killed or out of memory, possibly in the middle of a send.
2. Its database connection closes. Postgres rolls back the open transaction, which releases the user's lock immediately.
3. The event is still pending, because "delivered" was never committed. The "send started" record (step 3 of [One delivery](#one-delivery-step-by-step)) survived, because it was committed separately.
4. Another worker claims the user, sees that a send was started but has no recorded result (`send_count > attempts`), records it as uncertain, and sends the event again.
5. Docker restarts the crashed container (`restart: unless-stopped`).

| What happens to a worker | How the user is freed | What happens to the event |
|---|---|---|
| Crashes or is killed | Its connection closes, Postgres rolls back at once | Resent by another worker; the lost send is recorded as uncertain |
| Freezes or hangs with its connection still open | Postgres ends the session after `STUCK_WORKER_TIMEOUT_MS` (90 s), using `idle_in_transaction_session_timeout` | Same as above. The frozen worker cannot commit anything later. |
| Loses its database connection (for example, Postgres restarts) | The open transaction rolls back | The worker keeps running. If it already received a `2xx`, it keeps trying to record the delivery, and its other slots do not resend that event meanwhile. |
| Is stopped gracefully (`SIGTERM`, `docker compose stop`) | Normal commit | Sends in progress finish and are recorded; idle slots stop at once; all database connections are closed; exit code 0. A second signal, or waiting longer than `RECEIVER_TIMEOUT_MS + 10 s`, exits immediately, which is handled like a crash. |

**Why `STUCK_WORKER_TIMEOUT_MS` must be longer than `RECEIVER_TIMEOUT_MS`:** otherwise Postgres could take the lock away from a worker that is still waiting for a slow but healthy answer, and a second worker could send the same event. The worker refuses to start unless the stuck-worker timeout is more than 1 second longer.

**Testing a crash yourself.** `docker compose kill` counts as a manual stop, and Docker does not restart manually stopped containers. To simulate a real crash, kill the process inside the container: `docker compose exec worker sh -c 'kill -9 $(pgrep -f src/worker.js)'`.

## Configuration

Every setting has a default; [docker-compose.yml](docker-compose.yml) sets them explicitly.

| Variable | Default | Meaning |
|---|---|---|
| `RECEIVER_URL` | `http://localhost:9000/events` | Where events are delivered |
| `WORKER_CONCURRENCY` | 50 | Delivery slots per worker process |
| `RECEIVER_TIMEOUT_MS` | 60000 | Longest wait for the endpoint's answer |
| `STUCK_WORKER_TIMEOUT_MS` | 90000 | Longest a worker can hold a lock without talking to Postgres |
| `REORDER_WINDOW_MS` | 2000 | Minimum time an event is stored before it is sent (0 = off) |
| `RETRY_BASE_MS` / `RETRY_MAX_MS` | 200 / 5000 | First retry delay / longest retry delay |
| `IDLE_POLL_MS` | 200 | How often an idle slot checks for new work |

## Testing

**Automated tests:** 77 tests using Node's built-in test runner. They use the Postgres started by Docker Compose, in a separate `outbox_test` database, so they never touch real data.

```bash
docker compose up -d
npm install
npm test
```

| File | What it checks |
|---|---|
| [test/intake.test.js](test/intake.test.js) | Validation, byte-exact storage, duplicates (including 25 identical requests at the same time), `503` when Postgres is down |
| [test/receiver.test.js](test/receiver.test.js) | How each endpoint behaviour is classified: 2xx, 4xx/5xx, 302, 429 with `Retry-After`, refused connection, timeout, dropped connection |
| [test/relay.test.js](test/relay.test.js) | Per-user order with many slots, head-of-line blocking, fairness, 3 separate worker processes |
| [test/retry.test.js](test/retry.test.js) | `500` then retry, `429`, endpoint down and back, slow answers, timeouts and kills recorded as uncertain, API unaffected by a stuck endpoint |
| [test/recovery.test.js](test/recovery.test.js) | Repeated `SIGKILL` under load, a frozen worker (`SIGSTOP`), killed database connections, graceful and forced shutdown, connections released |
| [test/scenarios.test.js](test/scenarios.test.js) | The whole pipeline at several volumes (up to 2,500 events, skewed users, random 500/429/slow answers), duplicates after delivery, out-of-order arrivals and the reordering window |

**Load run** against the real containers, using stand-ins for Tequity's load generator and endpoint ([tools/](tools/); not started by Docker Compose):

```bash
docker compose up -d
CHAOS=30-60 OUTAGES=75-90 node tools/fake-receiver.js &   # endpoint on 127.0.0.1:9000
RATE=100 DURATION=120 node tools/load-generator.js          # 100 events/s; 5 busy users send 50%
node tools/check.js                                          # compares accepted.jsonl with saved.jsonl
```

During this run, the fake endpoint misbehaves from second 30 to 60 (random `500`, `429` and slow answers) and is down from second 75 to 90.

**Result on a clean Linux Docker engine** (Docker 27.5, from `git clone` + `docker compose up`):

- 12,000 events accepted; every request answered 2xx, including during the outage
- **0 missing, 0 out of order, 0 late**
- time from 2xx to delivery: median 2.0 s, slowest 21.6 s
- 1 event saved twice (it was being sent when the endpoint went down), and it was recorded in `uncertain_sends`

## Known limitations

- **Exactly-once is not guaranteed.** Duplicates happen only when a send's result is unknown (timeout, lost connection, worker crash or freeze), and those are recorded in `uncertain_sends`. See [Delivery guarantee](#delivery-guarantee-at-least-once-not-exactly-once).
- **"Not saved" answers are trusted, not verified.** If the endpoint saved an event but answered `500` (or another non-2xx status), the retry creates a duplicate that is not recorded (assumption 8).
- **Per-user order is not guaranteed for late arrivals.** An event that reaches the API more than about 2 seconds after a later event of the same user may be delivered out of order, for example the sender's retry after a `503` (assumption 7). A late copy of a timed-out send can also arrive out of order.
- **The reordering window adds about 2 seconds** to every delivery outside a backlog.
- **Per-user throughput is limited** to about `1 ÷ endpoint response time`, because a user's events are sent one at a time (assumption 14).
- **A network split can cause a duplicate.** A worker cut off from Postgres but not from the endpoint keeps sending until its receiver timeout, while Postgres may already have released its lock (TCP keepalive, about 25 s). Another worker can then resend the event; this is recorded like any lost send.
- **Delivered events are kept forever**, because duplicate detection needs them. In production they would be deleted after a safe period.

## Project layout

```
docker-compose.yml   postgres → migrate → api + worker
Dockerfile           one Node 22 image for all three
migrations/          numbered SQL files, each applied once by src/migrate.js
src/config.js        settings + the Postgres pool
src/api.js           Express: POST /events (validate, INSERT, answer), GET /health, shutdown
src/worker.js        delivery: SQL in run order, the slot loop, retries, shutdown
src/receiver.js      one POST to the endpoint → delivered / retry / unknown
src/migrate.js       applies numbered migrations once, then exits
test/                node:test suites + helpers (fake endpoint, process spawning)
tools/               fake-receiver.js, load-generator.js, check.js (manual load runs)
```
