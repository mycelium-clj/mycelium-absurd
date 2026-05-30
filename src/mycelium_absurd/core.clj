(ns mycelium-absurd.core
  "Postgres-backed WorkQueue implementation using Absurd stored procedures.

  Absurd (https://github.com/earendil-works/absurd) is a Postgres-native
  durable workflow system using SELECT ... FOR UPDATE SKIP LOCKED for
  atomic claim semantics.

  This namespace implements mycelium.queue/WorkQueue by calling Absurd's
  stored procedures (spawn_task, claim_task, complete_run, fail_run,
  extend_claim) rather than poking its internal tables directly. The
  procedures already implement the full transactional state machine —
  task/run synchronization, expired-lease recovery, retry/backoff via
  retry_strategy, and dead-lettering — so the adapter is a thin mapping
  layer over them.

  Identity mapping: Absurd separates a logical `task_id` from per-attempt
  `run_id`s. The WorkQueue protocol's `task-id` maps to Absurd's *task_id*
  (not run_id), so the id returned by `enqueue!` equals the id returned by
  `claim!`. This preserves mycelium's deterministic halt/resume correlation
  (session-id = (str task-id)). `complete!`/`fail!`/`heartbeat!` resolve the
  currently-running run for the task and act on it.

  Serialization: task data and results are stored with Transit-over-JSON
  (held as a JSONB scalar string) so Clojure values — keywords, sets,
  namespaced keys — round-trip without loss. Plain JSON (cheshire) would
  silently coerce keyword values to strings.

  Setup:
    1. Apply absurd.sql to your Postgres database
    2. Call (absurd-queue datasource \"my-queue\") to create a queue
    3. Pass it to mycelium.core/start-worker"
  (:require [mycelium.queue :as mq]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [cheshire.core :as json]
            [cognitect.transit :as transit])
  (:import [java.util UUID]
           [java.io ByteArrayInputStream ByteArrayOutputStream]
           [java.time Instant]))

;; ===== Serialization (Transit over JSON, lossless for Clojure data) =====

(defn- encode
  "Serializes a Clojure value to a Transit/JSON string."
  [data]
  (let [out (ByteArrayOutputStream.)]
    (transit/write (transit/writer out :json) data)
    (.toString out "UTF-8")))

(defn- decode
  "Deserializes a Transit/JSON string back to a Clojure value. nil-safe."
  [s]
  (when s
    (transit/read (transit/reader (ByteArrayInputStream. (.getBytes ^String s "UTF-8")) :json))))

(defn- coerce-uuid [v]
  (cond
    (uuid? v)    v
    (string? v)  (UUID/fromString v)
    :else        v))

;; ===== Absurd helpers =====

(def ^:private default-claim-timeout-ms 300000)

;; Backoff matching mycelium's in-memory queue: 1s, 2s, 4s, ... capped at 60s.
;; fail_run computes delay = base_seconds * factor^(attempt-1), so base=1,
;; factor=2 yields 1s for the first retry (attempt 1), 2s for the second, etc.
(def ^:private retry-strategy
  {:kind "exponential" :base_seconds 1 :factor 2 :max_seconds 60})

;; Queue name is interpolated into generated table identifiers (t_<queue>,
;; r_<queue>), so it cannot be a bound parameter. Constrain it to a safe
;; identifier charset (and Absurd's 57-byte limit) to prevent SQL injection.
(def ^:private safe-queue-name #"[A-Za-z_][A-Za-z0-9_]*")

(defn- validate-queue-name! [queue-name]
  (when-not (and (string? queue-name)
                 (re-matches safe-queue-name queue-name)
                 (<= (count (.getBytes ^String queue-name "UTF-8")) 57))
    (throw (ex-info (str "Invalid queue name: " (pr-str queue-name)
                         " (must match [A-Za-z_][A-Za-z0-9_]* and be <= 57 bytes)")
                    {:queue-name queue-name})))
  queue-name)

(defn- ensure-queue!
  [ds queue-name]
  (jdbc/execute! ds ["SELECT absurd.create_queue(?::text)" queue-name])
  nil)

(defn- claim-seconds [claim-timeout-ms]
  (max 1 (int (/ claim-timeout-ms 1000))))

(defn- active-run
  "Returns {:run_id ...} for the task's currently-running run, but only if it
   is held by worker-id with a live lease. nil otherwise (so wrong-worker /
   expired-lease callers become no-ops, matching the protocol contract)."
  [ds queue-name task-id worker-id]
  (jdbc/execute-one! ds
    [(str "SELECT run_id FROM absurd.r_" queue-name
          " WHERE task_id = ?::uuid"
          "   AND state = 'running'"
          "   AND claimed_by = ?"
          "   AND claim_expires_at > NOW()")
     (str task-id) worker-id]
    {:builder-fn rs/as-unqualified-lower-maps}))

;; ===== WorkQueue implementation =====

(defn absurd-queue
  ([ds queue-name]
   (absurd-queue ds queue-name {}))
  ([ds queue-name {:keys [claim-timeout-ms]
                   :or {claim-timeout-ms default-claim-timeout-ms}}]
   (validate-queue-name! queue-name)
   (ensure-queue! ds queue-name)
   (reify mq/WorkQueue

     (enqueue! [this workflow-name data]
       (mq/enqueue! this workflow-name data nil))

     (enqueue! [_ workflow-name data {:keys [run-at max-attempts]}]
       (let [opts {:max_attempts   (or max-attempts 1)
                   :retry_strategy retry-strategy}
             row (jdbc/execute-one! ds
                   ["SELECT task_id, run_id FROM absurd.spawn_task(?::text, ?::text, to_jsonb(?::text), ?::jsonb)"
                    queue-name (name workflow-name) (encode data) (json/generate-string opts)]
                   {:builder-fn rs/as-unqualified-lower-maps})]
         ;; Absurd's spawn_task makes the first run available immediately;
         ;; honor :run-at by pushing the run's availability into the future.
         (when run-at
           (jdbc/execute! ds
             [(str "UPDATE absurd.r_" queue-name
                   " SET available_at = ?::timestamptz WHERE run_id = ?::uuid")
              (str (Instant/ofEpochMilli run-at)) (str (:run_id row))]))
         (coerce-uuid (:task_id row))))

     (claim! [_ worker-id]
       ;; claim_task performs the expired-lease sweep + cancellation checks,
       ;; then atomically claims the next available run via FOR UPDATE SKIP LOCKED.
       (let [row (jdbc/execute-one! ds
                   [(str "SELECT c.task_id, c.attempt, c.task_name,"
                         "       c.params #>> '{}' AS params_text"
                         " FROM absurd.claim_task(?::text, ?::text, ?::integer, 1) c")
                    queue-name worker-id (claim-seconds claim-timeout-ms)]
                   {:builder-fn rs/as-unqualified-lower-maps})]
         (when row
           {:task-id       (coerce-uuid (:task_id row))
            :workflow-name (keyword (:task_name row))
            :data          (or (decode (:params_text row)) {})
            ;; Absurd attempts are 1-based; mycelium's contract is 0-based.
            :attempt       (max 0 (dec (int (:attempt row))))
            :worker-id     worker-id})))

     (complete! [_ task-id worker-id result]
       (when-let [run (active-run ds queue-name task-id worker-id)]
         (jdbc/execute! ds
           ["SELECT absurd.complete_run(?::text, ?::uuid, to_jsonb(?::text))"
            queue-name (str (:run_id run)) (encode result)])
         true))

     (fail! [_ task-id worker-id error]
       (when-let [run (active-run ds queue-name task-id worker-id)]
         ;; p_retry_at = NULL → fail_run applies the task's retry_strategy
         ;; (backoff) and creates a new run, or dead-letters when exhausted.
         (jdbc/execute! ds
           ["SELECT absurd.fail_run(?::text, ?::uuid, ?::jsonb, NULL)"
            queue-name (str (:run_id run))
            (json/generate-string {:message (ex-message error)})])
         true))

     (heartbeat! [_ task-id worker-id]
       (when-let [run (active-run ds queue-name task-id worker-id)]
         (jdbc/execute! ds
           ["SELECT absurd.extend_claim(?::text, ?::uuid, ?::integer)"
            queue-name (str (:run_id run)) (claim-seconds claim-timeout-ms)]))
       nil)

     (claimed? [_ task-id worker-id]
       (some? (active-run ds queue-name task-id worker-id)))

     (queue-depth [_]
       ;; pending + running + sleeping (sleeping = waiting out a retry backoff
       ;; or a future run-at); completed/failed/cancelled are terminal.
       (:count (jdbc/execute-one! ds
                 [(str "SELECT COUNT(*) AS count FROM absurd.t_" queue-name
                       " WHERE state IN ('pending', 'running', 'sleeping')")]
                 {:builder-fn rs/as-unqualified-lower-maps})))

     (dead-lettered [_]
       (mapv (fn [row]
               {:task-id       (some-> (:task_id row) coerce-uuid)
                :workflow-name (keyword (:task_name row))
                :data          (or (decode (:params_text row)) {})
                :error         (:error row)
                :failed-at     (some-> (:failed_at row) str)})
             (jdbc/execute! ds
               [(str "SELECT t.task_id, t.task_name,"
                     "       t.params #>> '{}' AS params_text,"
                     "       r.failed_at,"
                     "       r.failure_reason ->> 'message' AS error"
                     " FROM absurd.t_" queue-name " t"
                     " LEFT JOIN absurd.r_" queue-name " r"
                     "   ON r.run_id = t.last_attempt_run"
                     " WHERE t.state = 'failed'"
                     " ORDER BY r.failed_at DESC NULLS LAST"
                     " LIMIT 1000")]
               {:builder-fn rs/as-unqualified-lower-maps}))))))
