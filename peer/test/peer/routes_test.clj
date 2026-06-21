(ns peer.routes-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [io.pedestal.test :refer [response-for]]
            [io.pedestal.http :as http]
            [cheshire.core :as json]
            [datomic.api :as d]
            [peer.db :as db]
            [peer.routes :as routes]))

(def ^:private test-uri "datomic:mem://routes-test")

(defn- test-service [conn]
  (-> {::http/routes (routes/build conn nil)}
      http/default-interceptors
      http/service-fn
      ::http/service-fn))

(defn- db-fixture [f]
  (d/create-database test-uri)
  (let [conn (d/connect test-uri)]
    (db/ensure-schema! conn)
    (f conn))
  (d/delete-database test-uri))

(deftest post-entity-creates-and-returns-entity
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :post "/entities"
                                   :headers {"Content-Type" "application/json"}
                                   :body (json/generate-string {:value "test-value"}))]
        (is (= 201 (:status response)))
        (let [body (json/parse-string (:body response) true)]
          (is (string? (:id body)))
          (is (= "test-value" (:value body))))))))

(deftest get-entity-returns-existing-entity
  (db-fixture
    (fn [conn]
      (let [{:keys [id]} (db/write! conn "fetch-me")
            svc          (test-service conn)
            response     (response-for svc :get (str "/entities/" id))]
        (is (= 200 (:status response)))
        (let [body (json/parse-string (:body response) true)]
          (is (= (str id) (:id body)))
          (is (= "fetch-me" (:value body))))))))

(deftest get-entity-returns-404-for-unknown
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :get
                                   (str "/entities/" (java.util.UUID/randomUUID)))]
        (is (= 404 (:status response)))))))

(deftest health-check-returns-200
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :get "/health")]
        (is (= 200 (:status response)))))))

(deftest post-entity-returns-400-when-value-missing
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :post "/entities"
                                   :headers {"Content-Type" "application/json"}
                                   :body (json/generate-string {}))]
        (is (= 400 (:status response)))
        (let [body (json/parse-string (:body response) true)]
          (is (= "value is required" (:error body))))))))

(deftest post-entity-returns-400-when-value-blank
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :post "/entities"
                                   :headers {"Content-Type" "application/json"}
                                   :body (json/generate-string {:value "   "}))]
        (is (= 400 (:status response)))
        (let [body (json/parse-string (:body response) true)]
          (is (= "value is required" (:error body))))))))

(deftest get-entity-returns-404-for-invalid-uuid
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :get "/entities/not-a-valid-uuid")]
        (is (= 404 (:status response)))))))
