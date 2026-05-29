(ns mycelium-absurd.core
  "Postgres-backed WorkQueue implementation using Absurd stored procedures.

  Absurd (https://github.com/earendil-works/absurd) is a Postgres-native
  durable workflow system using SELECT ... FOR UPDATE SKIP LOCKED for
  atomic claim semantics.

  This namespace implements mycelium.queue/WorkQueue by calling Absurd's
  stored procedures via JDBC. Task data is serialized as JSONB.

  Absurd uses separate task_id (logical unit of work) and run_id (individual
  execution attempt). This adapter maps mycelium's task-id to Absurd's run_id
  internally, since the WorkQueue protocol treats each claim as a distinct
  lifecycle.

  Setup:
    1. Apply absurd.sql to your Postgres database
    2. Call (absurd-queue datasource \"my-queue\") to create a queue
    3. Pass it to mycelium.core/start-worker"
  (:require [mycelium.queue :as mq]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [cheshire.core :as json])
  (:import [java.util UUID]))

;; ===== JSON helpers =====

(defn- ->json [x]
  (json/generate-string x))

(defn- <-json [s]
  (when s (json/parse-string s true)))

;; ===== Absurd helpers =====

(def ^:private default-claim-timeout-ms 300000)

(defn- ensure-queue!
  [ds queue-name]
  (jdbc/execute! ds [(str "SELECT absurd.create_queue('" queue-name "')")])
  nil)

(defn- run-lookup
  [ds queue-name task-id]
  (jdbc/execute-one! ds
    [(str "SELECT run_id, attempt, claimed_by"
          " FROM absurd.r_" queue-name
          " WHERE run_id = ?::uuid"
          " AND state = 'running'")
     (str task-id)]
    {:builder-fn rs/as-unqualified-lower-maps}))

(defn- task-lookup
  [ds queue-name task-id]
  (jdbc/execute-one! ds
    [(str "SELECT t.task_id, t.max_attempts"
          " FROM absurd.t_" queue-name " t"
          " JOIN absurd.r_" queue-name " r USING (task_id)"
          " WHERE r.run_id = ?::uuid")
     (str task-id)]
    {:builder-fn rs/as-unqualified-lower-maps}))

(defn- backoff-seconds
  [attempt]
  (min (long (Math/pow 2 attempt)) 60))

(defn- dead-letter-rows
  [ds queue-name]
  (jdbc/execute! ds
    [(str "SELECT r.run_id, t.task_name, t.payload, r.failed_at"
          " FROM absurd.t_" queue-name " t"
          " JOIN absurd.r_" queue-name " r USING (task_id)"
          " WHERE t.state = 'failed'"
          " ORDER BY r.failed_at DESC NULLS LAST LIMIT 1000")]
    {:builder-fn rs/as-unqualified-lower-maps}))

;; ===== WorkQueue implementation =====

(defn absurd-queue
  ([ds queue-name]
   (absurd-queue ds queue-name {}))
  ([ds queue-name {:keys [claim-timeout-ms]
                   :or {claim-timeout-ms default-claim-timeout-ms}}]
   (ensure-queue! ds queue-name)
   (reify mq/WorkQueue

     (enqueue! [this workflow-name data]
       (mq/enqueue! this workflow-name data nil))

     (enqueue! [_ workflow-name data {:keys [run-at max-attempts]}]
       (let [task-id (UUID/randomUUID)
             payload (->json data)
             run-at-str (when run-at
                          (str (java.time.Instant/ofEpochMilli run-at)))]
         (jdbc/execute! ds
           [(str "INSERT INTO absurd.t_" queue-name
                 " (task_id, task_name, payload, max_attempts, state)"
                 " VALUES (?::uuid, ?, ?::jsonb, ?, 'pending')")
            (str task-id)
            (name workflow-name)
            payload
            (or max-attempts 1)])
         (jdbc/execute! ds
           [(str "INSERT INTO absurd.r_" queue-name
                 " (run_id, task_id, attempt, state, available_at)"
                 " VALUES (uuid_generate_v4(), ?::uuid, 0, 'pending',"
                 (if run-at-str
                   "?::timestamptz)"
                   "NOW())"))
            (str task-id)
            (when run-at-str run-at-str)])
         task-id))

     (claim! [_ worker-id]
       (let [claim-seconds (int (/ claim-timeout-ms 1000))
             result (jdbc/execute-one! ds
                      [(str "WITH next_run AS ("
                            "  SELECT run_id, task_id, attempt"
                            "  FROM absurd.r_" queue-name
                            "  WHERE state = 'pending'"
                            "    AND available_at <= NOW()"
                            "  ORDER BY available_at, created_at"
                            "  LIMIT 1"
                            "  FOR UPDATE SKIP LOCKED"
                            ")"
                            "UPDATE absurd.r_" queue-name " r"
                            " SET state = 'running',"
                            "     claimed_by = ?,"
                            "     claim_expires_at = NOW() + INTERVAL '"
                            claim-seconds " seconds',"
                            "     started_at = NOW()"
                            " FROM next_run nr"
                            " WHERE r.run_id = nr.run_id"
                            " RETURNING r.run_id, r.attempt,"
                            "           t.task_name, t.payload"
                            " FROM absurd.t_" queue-name " t"
                            " WHERE t.task_id = nr.task_id")
                      worker-id]
                     {:builder-fn rs/as-unqualified-lower-maps})]
         (when result
           {:task-id       (UUID/fromString (:run_id result))
            :workflow-name (keyword (:task_name result))
            :data          (or (<-json (:payload result)) {})
            :attempt       (int (:attempt result))
            :worker-id     worker-id})))

     (complete! [_ task-id worker-id result]
       (when-let [run (run-lookup ds queue-name task-id)]
         (when (= worker-id (:claimed_by run))
           (jdbc/execute! ds
             [(str "UPDATE absurd.r_" queue-name
                   " SET state = 'completed',"
                   "     completed_at = NOW(),"
                   "     result = ?::jsonb"
                   " WHERE run_id = ?::uuid")
              (->json result) (str task-id)])
           true)))

     (fail! [_ task-id worker-id error]
       (when-let [run (run-lookup ds queue-name task-id)]
         (when (= worker-id (:claimed_by run))
           (when-let [task (task-lookup ds queue-name task-id)]
             (let [next-attempt (inc (int (:attempt run)))]
               (if (< next-attempt (:max_attempts task))
                 ;; Retry — mark old run failed, create new run
                 (do
                   (jdbc/execute! ds
                     [(str "UPDATE absurd.r_" queue-name
                           " SET state = 'failed',"
                           "     failed_at = NOW(),"
                           "     failure_reason = ?::jsonb"
                           " WHERE run_id = ?::uuid")
                      (->json {:message (ex-message error)})
                      (str task-id)])
                   (jdbc/execute! ds
                     [(str "INSERT INTO absurd.r_" queue-name
                           " (run_id, task_id, attempt, state, available_at)"
                           " VALUES (uuid_generate_v4(), ?::uuid, ?, 'pending',"
                           "  NOW() + INTERVAL '"
                           (backoff-seconds next-attempt) " seconds')")
                      (str (:task_id task))
                      next-attempt]))
                 ;; Exhausted — mark run and task as failed
                 (do
                   (jdbc/execute! ds
                     [(str "UPDATE absurd.r_" queue-name
                           " SET state = 'failed',"
                           "     failed_at = NOW(),"
                           "     failure_reason = ?::jsonb"
                           " WHERE run_id = ?::uuid")
                      (->json {:message (ex-message error)})
                      (str task-id)])
                   (jdbc/execute! ds
                     [(str "UPDATE absurd.t_" queue-name
                           " SET state = 'failed',"
                           "     completed_payload = ?::jsonb"
                           " WHERE task_id = ?::uuid")
                      (->json {:error (ex-message error)})
                      (str (:task_id task))]))))
             true))))

     (heartbeat! [_ task-id worker-id]
       (when-let [run (run-lookup ds queue-name task-id)]
         (when (= worker-id (:claimed_by run))
           (jdbc/execute! ds
             [(str "UPDATE absurd.r_" queue-name
                   " SET claim_expires_at = NOW() + INTERVAL '"
                   (int (/ claim-timeout-ms 1000)) " seconds'"
                   " WHERE run_id = ?::uuid")
              (str task-id)])))
       nil)

     (claimed? [_ task-id worker-id]
       (some? (jdbc/execute-one! ds
                [(str "SELECT 1 FROM absurd.r_" queue-name
                      " WHERE run_id = ?::uuid"
                      " AND state = 'running'"
                      " AND claimed_by = ?"
                      " AND claim_expires_at > NOW()")
                 (str task-id) worker-id])))

     (queue-depth [_]
       (:count (jdbc/execute-one! ds
                 [(str "SELECT COUNT(*) as count FROM absurd.t_" queue-name
                       " WHERE state IN ('pending', 'running')")]
                 {:builder-fn rs/as-unqualified-lower-maps})))

     (dead-lettered [_]
       (mapv (fn [row]
               {:task-id       (some-> (:run_id row) UUID/fromString)
                :workflow-name (keyword (:task_name row))
                :data          (or (<-json (:payload row)) {})
                :failed-at     (some-> (:failed_at row) str)})
             (dead-letter-rows ds queue-name))))))
