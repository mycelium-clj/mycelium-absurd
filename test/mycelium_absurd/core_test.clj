(ns mycelium-absurd.core-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [mycelium-absurd.core :as absurd]
            [mycelium.queue :as mq]
            [next.jdbc :as jdbc]
            [clojure.java.io :as io])
  (:import [org.testcontainers.containers PostgreSQLContainer]
           [com.zaxxer.hikari HikariDataSource HikariConfig]))

;; ===== Datasource: external DB via env, else Testcontainers =====
;;
;; Set MYCELIUM_ABSURD_JDBC_URL (a full JDBC URL with credentials, e.g.
;; "jdbc:postgresql://localhost:5455/test?user=test&password=test") to run
;; against an existing Postgres. Otherwise a throwaway Postgres 16 is started
;; via Testcontainers (used in CI).

(defonce ^:private pg-container
  (delay
    (doto (PostgreSQLContainer. "postgres:16-alpine")
      (.withDatabaseName "mycelium_absurd_test")
      (.withUsername "test")
      (.withPassword "test")
      (.start))))

(defn- env-datasource []
  (when-let [url (System/getenv "MYCELIUM_ABSURD_JDBC_URL")]
    (HikariDataSource.
      (doto (HikariConfig.)
        (.setJdbcUrl url)
        (.setMaximumPoolSize 3)))))

(defonce ^:private datasource
  (delay
    (or (env-datasource)
        (let [pg @pg-container]
          (HikariDataSource.
            (doto (HikariConfig.)
              (.setJdbcUrl (.getJdbcUrl pg))
              (.setUsername (.getUsername pg))
              (.setPassword (.getPassword pg))
              (.setMaximumPoolSize 3)))))))

(defn- apply-absurd-schema! []
  ;; absurd.sql uses `create function` (not `create or replace`), so it is not
  ;; idempotent. Drop the schema first so reruns against a persistent external
  ;; DB start clean (harmless on a fresh Testcontainers instance).
  (jdbc/execute! @datasource ["DROP SCHEMA IF EXISTS absurd CASCADE"])
  (jdbc/execute! @datasource [(slurp (io/resource "sql/absurd.sql"))]))

;; Each test uses its own queue; drop+recreate so reruns against a persistent
;; external DB start clean. (Testcontainers is already fresh per run.)
(defn- fresh-queue
  ([name] (fresh-queue name {}))
  ([name opts]
   (jdbc/execute! @datasource ["SELECT absurd.drop_queue(?)" name])
   (absurd/absurd-queue @datasource name opts)))

(defn- setup-fixture [f]
  (apply-absurd-schema!)
  (f))

(use-fixtures :once setup-fixture)

;; ===== Basic lifecycle =====

(deftest enqueue-claim-complete-test
  (testing "enqueue -> claim -> complete lifecycle"
    (let [q (fresh-queue "test_queue_1")]
      (let [task-id (mq/enqueue! q :my-workflow {:x 1})]
        (is (uuid? task-id) "Returns a UUID")
        (is (= 1 (mq/queue-depth q)) "Queue has one task"))
      (let [task (mq/claim! q "worker-1")]
        (is (some? task) "Task is claimed")
        (is (= :my-workflow (:workflow-name task)))
        (is (= {:x 1} (:data task)))
        (is (uuid? (:task-id task)))
        (is (= 0 (:attempt task)) "First attempt is 0")
        (is (= 1 (mq/queue-depth q)) "Still counted while running")
        (mq/complete! q (:task-id task) "worker-1" {:result "done"}))
      (is (= 0 (mq/queue-depth q)) "Queue empty after completion"))))

(deftest enqueue-task-id-matches-claim-task-id-test
  (testing "task-id from enqueue! equals task-id from claim! (halt/resume correlation)"
    (let [q (fresh-queue "test_queue_corr")
          enq-id (mq/enqueue! q :wf {:x 1})
          task   (mq/claim! q "w1")]
      (is (= enq-id (:task-id task))
          "Deterministic correlation: enqueue id == claim id == (str session-id)"))))

(deftest claim-empty-queue-test
  (testing "claim! on empty queue returns nil"
    (let [q (fresh-queue "test_queue_2")]
      (is (nil? (mq/claim! q "worker-1"))))))

;; ===== Retry / backoff =====

(deftest fail-and-retry-test
  (testing "fail! re-queues the task with backoff"
    (let [q (fresh-queue "test_queue_3")]
      (mq/enqueue! q :wf {:x 1} {:max-attempts 3})
      (let [task (mq/claim! q "worker-1")]
        (mq/fail! q (:task-id task) "worker-1" (ex-info "boom" {}))
        (is (nil? (mq/claim! q "worker-2")) "Not claimable during backoff")
        (Thread/sleep 1100) ;; first retry backoff = 1s
        (let [retried (mq/claim! q "worker-2")]
          (is (some? retried) "Task re-queued after backoff")
          (is (= 1 (:attempt retried)) "Attempt incremented"))))))

(deftest fail-max-attempts-test
  (testing "fail! after max-attempts dead-letters"
    (let [q (fresh-queue "test_queue_7")]
      (mq/enqueue! q :wf {:x 1} {:max-attempts 2})
      (let [t1 (mq/claim! q "w1")]
        (is (= 0 (:attempt t1)))
        (mq/fail! q (:task-id t1) "w1" (ex-info "boom1" {})))
      (Thread/sleep 1100) ;; backoff before retry becomes claimable
      (let [t2 (mq/claim! q "w1")]
        (is (= 1 (:attempt t2)))
        (mq/fail! q (:task-id t2) "w1" (ex-info "boom2" {})))
      (is (nil? (mq/claim! q "w3")) "Task exhausted retries")
      (is (= 0 (mq/queue-depth q)) "No pending work after dead-letter")
      (let [dls (mq/dead-lettered q)]
        (is (= 1 (count dls)) "One dead-letter entry (not one per run)")
        (is (= {:x 1} (:data (first dls))) "Data preserved")
        (is (= "boom2" (:error (first dls))) "Last failure message preserved")
        (is (some? (:failed-at (first dls))) "Timestamp present")))))

;; ===== Lease / fencing =====

(deftest heartbeat-test
  (testing "heartbeat! and claimed? fencing"
    (let [q (fresh-queue "test_queue_4")]
      (mq/enqueue! q :wf {:x 1})
      (let [task (mq/claim! q "worker-1")]
        (is (mq/claimed? q (:task-id task) "worker-1") "Claim active")
        (is (not (mq/claimed? q (:task-id task) "worker-2")) "Other worker sees no claim")
        (mq/heartbeat! q (:task-id task) "worker-1")
        (is (mq/claimed? q (:task-id task) "worker-1") "Still claimed after heartbeat")))))

(deftest complete-wrong-worker-is-noop-test
  (testing "complete!/fail! from a non-owner are no-ops"
    (let [q (fresh-queue "test_queue_fence")]
      (mq/enqueue! q :wf {:x 1})
      (let [task (mq/claim! q "worker-a")]
        (mq/complete! q (:task-id task) "worker-b" {:stolen true})
        (is (= 1 (mq/queue-depth q)) "Wrong-worker complete! was a no-op")
        (mq/complete! q (:task-id task) "worker-a" {:ok true})
        (is (= 0 (mq/queue-depth q)) "Owner can complete")))))

(deftest lease-expiry-recovery-test
  (testing "an expired lease is reclaimed by another worker (crashed-worker recovery)"
    (let [q (fresh-queue "test_queue_lease" {:claim-timeout-ms 1000})]
      (mq/enqueue! q :wf {:x 1} {:max-attempts 3})
      (let [task (mq/claim! q "dead-worker")]
        (is (some? task) "Claimed by first worker")
        ;; First worker never heartbeats/completes — lease lapses.
        (Thread/sleep 1100) ;; lease (1s) expires
        ;; claim_task runs the expired-lease sweep, which re-queues the run with
        ;; retry backoff — so this first reclaim triggers recovery but returns nil.
        (is (nil? (mq/claim! q "live-worker")) "Sweep re-queued with backoff")
        (Thread/sleep 1100) ;; wait out the retry backoff
        (let [reclaimed (mq/claim! q "live-worker")]
          (is (some? reclaimed) "Expired lease reclaimed — task not stranded")
          (is (= (:task-id task) (:task-id reclaimed)) "Same task")
          (is (mq/claimed? q (:task-id reclaimed) "live-worker")))))))

;; ===== Scheduling =====

(deftest delayed-enqueue-test
  (testing "enqueue! with :run-at schedules for the future"
    (let [q (fresh-queue "test_queue_5")
          future-time (+ (System/currentTimeMillis) 3600000)]
      (let [task-id (mq/enqueue! q :wf {:x 1} {:run-at future-time})]
        (is (uuid? task-id))
        (is (= 1 (mq/queue-depth q)) "Counts as pending")
        (is (nil? (mq/claim! q "worker-1")) "Future task not claimable")))))

;; ===== Isolation =====

(deftest multiple-queues-test
  (testing "Multiple queues don't interfere"
    (let [q1 (fresh-queue "queue_a")
          q2 (fresh-queue "queue_b")]
      (mq/enqueue! q1 :wf-a {:n 1})
      (mq/enqueue! q2 :wf-b {:n 2})
      (is (= 1 (mq/queue-depth q1)))
      (is (= 1 (mq/queue-depth q2)))
      (let [task (mq/claim! q1 "w1")]
        (is (= :wf-a (:workflow-name task)))
        (is (= {:n 1} (:data task))))
      (let [task (mq/claim! q2 "w1")]
        (is (= :wf-b (:workflow-name task)))
        (is (= {:n 2} (:data task)))))))

;; ===== Queue name validation (SQL-injection defense) =====

(deftest queue-name-validation-test
  (testing "unsafe queue names are rejected at construction"
    (is (thrown-with-msg? Exception #"Invalid queue name"
          (absurd/absurd-queue @datasource "bad; drop table")))
    (is (thrown-with-msg? Exception #"Invalid queue name"
          (absurd/absurd-queue @datasource "with-dash")))
    (is (thrown-with-msg? Exception #"Invalid queue name"
          (absurd/absurd-queue @datasource "")))))

;; ===== Serialization fidelity =====

(deftest data-roundtrip-fidelity-test
  (testing "Clojure values (keywords, namespaced keys, sets, nested) survive round-trip"
    (let [q (fresh-queue "test_queue_fidelity")
          data {:status :pending
                :mycelium/halt {:reason :review}
                :tags #{:a :b :c}
                :nested {:k [1 2 {:deep :value}]}
                :count 42}]
      (mq/enqueue! q :wf data)
      (let [task (mq/claim! q "w1")]
        (is (= data (:data task))
            "Keyword values, namespaced keys, and sets are preserved (not coerced to strings)")))))
