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

`absurd-queue` calls Absurd's stored procedures directly via `next.jdbc`:

| Protocol method | Absurd operation |
|----------------|-----------------|
| `enqueue!` | `INSERT` into `t_<queue>` and `r_<queue>` tables |
| `claim!` | `SELECT ... FOR UPDATE SKIP LOCKED` on pending runs |
| `complete!` | `UPDATE` run state to `completed` |
| `fail!` | Mark run failed, create new run with backoff or mark task failed |
| `heartbeat!` | `UPDATE` `claim_expires_at` |
| `claimed?` | Check `state = 'running'` with valid lease |
| `queue-depth` | `COUNT` pending + running tasks |
| `dead-lettered` | Query failed tasks |

Task data and results are serialized as JSONB.

## Testing

```bash
clojure -M:test
```

Tests use Testcontainers to spin up a real Postgres 16 instance. No external database setup needed.

## License

Apache 2.0, same as Mycelium.
