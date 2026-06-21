(ns peer.db-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [datomic.api :as d]
            [peer.db :as db]))

(def ^:private test-uri "datomic:mem://peer-db-test")

(defn- db-fixture [f]
  (d/create-database test-uri)
  (let [conn (d/connect test-uri)]
    (db/ensure-schema! conn)
    (f))
  (d/delete-database test-uri))

(use-fixtures :each db-fixture)

(deftest write-returns-id-and-value
  (testing "write! persists entity and returns generated UUID and original value"
    (let [conn (d/connect test-uri)
          result (db/write! conn "hello")]
      (is (uuid? (:id result)))
      (is (= "hello" (:value result))))))

(deftest read-by-id-returns-entity
  (testing "read-by-id retrieves a previously written entity"
    (let [conn (d/connect test-uri)
          {:keys [id]} (db/write! conn "world")
          found (db/read-by-id (d/db conn) (str id))]
      (is (= "world" (:value found)))
      (is (= (str id) (:id found))))))

(deftest read-by-id-returns-nil-for-unknown
  (testing "read-by-id returns nil when entity does not exist"
    (let [conn (d/connect test-uri)
          result (db/read-by-id (d/db conn) (str (java.util.UUID/randomUUID)))]
      (is (nil? result)))))
