# mycelium-absurd

Postgres-backed durable queues for [Mycelium](https://github.com/mycelium-clj/mycelium), using [Absurd](https://github.com/earendil-works/absurd) stored procedures.

## What it does

Implements `mycelium.queue/WorkQueue` backed by Postgres. Tasks survive process restarts, workers can be distributed across machines, and all the queue guarantees (leases, retries, dead-lettering, heartbeats) are enforced at the database level via `SELECT ... FOR UPDATE SKIP LOCKED`.

## Setup

1. Apply `absurd.sql` to your Postgres database:
   ```
   psql -d mydb -f resources/sql/absurd.sql
   ```

2. Add the dependency (once the mycelium PR merges):
   ```clojure
   ;; deps.edn
   io.github.mycelium-clj/mycelium-absurd {:git/url "https://github.com/mycelium-clj/mycelium-absurd"
                                           :git/sha "..."}
   ```

3. Create a queue and worker:
   ```clojure
   (require '[mycelium-absurd.core :refer [absurd-queue]]
            '[mycelium.core :as myc]
            '[mycelium.store :as store])

   (def ds (hikari-cp:make-datasource {...}))

   ;; Create a Postgres-backed queue
   (def q (absurd-queue ds "my-workflows"))

   ;; Start a worker with halt/resume support
   (def worker
     (store/start-worker-with-store
       q {:my-wf compiled-workflow} resources store
       {:heartbeat-ms 60000}))  ;; heartbeat for long-running tasks

   ;; Enqueue a task
   (def task-id (myc/enqueue-workflow q :my-wf compiled {:input "data"}))
   ```

## How it works

`absurd-queue` is a thin mapping over Absurd's stored procedures (called via
`next.jdbc`). The procedures own the transactional state machine — task/run
synchronization, expired-lease recovery, retry/backoff, and dead-lettering —
so the adapter does not hand-roll SQL against Absurd's internal tables:

| Protocol method | Absurd stored procedure |
|----------------|-----------------|
| `enqueue!` | `spawn_task` (+ `available_at` update for `:run-at`) |
| `claim!` | `claim_task` (sweeps expired leases, then `FOR UPDATE SKIP LOCKED`) |
| `complete!` | `complete_run` |
| `fail!` | `fail_run` (retry with backoff via `retry_strategy`, else dead-letter) |
| `heartbeat!` | `extend_claim` |
| `claimed?` | run lookup: `state = 'running'`, owner + live lease |
| `queue-depth` | `COUNT` of `pending` + `running` + `sleeping` tasks |
| `dead-lettered` | query `failed` tasks (one row per task) |

### Identity mapping

Absurd separates a logical `task_id` from per-attempt `run_id`s. The protocol's
`task-id` maps to Absurd's **`task_id`**, so the id returned by `enqueue!`
equals the id returned by `claim!`. This preserves Mycelium's deterministic
halt/resume correlation (`session-id = (str task-id)`). `complete!`/`fail!`/
`heartbeat!` resolve the currently-running run for the task and act on it, and
no-op when called by a non-owner or after the lease has expired.

### Serialization

Task data and results are stored with **Transit-over-JSON** (held as a JSONB
scalar string) so Clojure values — keywords, namespaced keys, sets, nested
structures — round-trip without loss. Plain JSON would silently coerce keyword
values to strings, corrupting workflow data such as `{:reason :review}`.

### Retry backoff

`enqueue!` sets an exponential `retry_strategy` (1s, 2s, 4s, … capped at 60s),
matching Mycelium's in-memory queue. `fail_run` applies it on each retry.

## Testing

```bash
clojure -M:test
```

Tests use Testcontainers to spin up a real Postgres 16 instance. No external database setup needed.

To run against an existing Postgres instead (e.g. when Docker socket
autodetection is unavailable), set a full JDBC URL:

```bash
MYCELIUM_ABSURD_JDBC_URL="jdbc:postgresql://localhost:5432/test?user=test&password=test" \
  clojure -M:test
```

## License

Apache 2.0, same as Mycelium.
