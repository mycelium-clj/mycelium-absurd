(ns mycelium-absurd.core-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [mycelium-absurd.core :as absurd]
            [mycelium.queue :as mq]
            [next.jdbc :as jdbc]
            [clojure.java.io :as io])
  (:import [org.testcontainers.containers PostgreSQLContainer]
           [com.zaxxer.hikari HikariDataSource HikariConfig]))

;; ===== Testcontainer helpers =====

(defonce ^:private pg-container
  (delay
    (doto (PostgreSQLContainer. "postgres:16-alpine")
      (.withDatabaseName "mycelium_absurd_test")
      (.withUsername "test")
      (.withPassword "test")
      (.start))))

(defonce ^:private datasource
  (delay
    (let [pg @pg-container
          config (doto (HikariConfig.)
                   (.setJdbcUrl (.getJdbcUrl pg))
                   (.setUsername (.getUsername pg))
                   (.setPassword (.getPassword pg))
                   (.setMaximumPoolSize 3))]
      (HikariDataSource. config))))

(defn- apply-absurd-schema!
  "Applies the absurd.sql schema to the test database."
  []
  (let [sql (slurp (io/resource "sql/absurd.sql"))]
    (jdbc/execute! @datasource [sql])
    nil))

(defn- setup-fixture [f]
  (apply-absurd-schema!)
  (f))

(use-fixtures :once setup-fixture)

;; ===== Basic queue tests =====

(deftest enqueue-claim-complete-test
  (testing "enqueue -> claim -> complete lifecycle"
    (let [q (absurd/absurd-queue @datasource "test_queue_1")]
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

(deftest claim-empty-queue-test
  (testing "claim! on empty queue returns nil"
    (let [q (absurd/absurd-queue @datasource "test_queue_2")]
      (is (nil? (mq/claim! q "worker-1"))))))

(deftest fail-and-retry-test
  (testing "fail! makes task available again"
    (let [q (absurd/absurd-queue @datasource "test_queue_3")]
      (mq/enqueue! q :wf {:x 1} {:max-attempts 3})
      (let [task (mq/claim! q "worker-1")]
        (mq/fail! q (:task-id task) "worker-1" (ex-info "boom" {}))
        (let [retried (mq/claim! q "worker-2")]
          (is (some? retried) "Task re-queued after failure")
          (is (= 1 (:attempt retried)) "Attempt incremented"))))))

(deftest heartbeat-test
  (testing "heartbeat! extends lease"
    (let [q (absurd/absurd-queue @datasource "test_queue_4")]
      (mq/enqueue! q :wf {:x 1})
      (let [task (mq/claim! q "worker-1")]
        (is (mq/claimed? q (:task-id task) "worker-1") "Claim active")
        (is (not (mq/claimed? q (:task-id task) "worker-2")) "Other worker sees no claim")
        (mq/heartbeat! q (:task-id task) "worker-1")
        (is (mq/claimed? q (:task-id task) "worker-1") "Still claimed after heartbeat")))))

(deftest delayed-enqueue-test
  (testing "enqueue! with :run-at schedules for future"
    (let [q (absurd/absurd-queue @datasource "test_queue_5")
          future-time (+ (System/currentTimeMillis) 3600000)]
      (let [task-id (mq/enqueue! q :wf {:x 1} {:run-at future-time})]
        (is (uuid? task-id))
        (is (nil? (mq/claim! q "worker-1")) "Future task not claimable")))))

(deftest multiple-queues-test
  (testing "Multiple queues don't interfere"
    (let [q1 (absurd/absurd-queue @datasource "queue_a")
          q2 (absurd/absurd-queue @datasource "queue_b")]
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

(deftest fail-max-attempts-test
  (testing "fail! after max-attempts dead-letters"
    (let [q (absurd/absurd-queue @datasource "test_queue_7")]
      (mq/enqueue! q :wf {:x 1} {:max-attempts 2})
      (let [t1 (mq/claim! q "w1")]
        (mq/fail! q (:task-id t1) "w1" (ex-info "boom1" {})))
      (let [t2 (mq/claim! q "w1")]
        (is (= 1 (:attempt t2)))
        (mq/fail! q (:task-id t2) "w1" (ex-info "boom2" {})))
      (is (nil? (mq/claim! q "w3")) "Task exhausted retries")
      (is (seq (mq/dead-lettered q)) "Dead-letter has entry"))))