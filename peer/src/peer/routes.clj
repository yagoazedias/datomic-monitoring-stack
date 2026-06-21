(ns peer.routes
  (:require [io.pedestal.http :as http]
            [io.pedestal.http.route :as route]
            [io.pedestal.http.body-params :as body-params]
            [cheshire.core :as json]
            [datomic.api :as d]
            [peer.db :as db]
            [peer.messaging :as messaging]))

(defn- json-response [status body-map]
  {:status  status
   :headers {"Content-Type" "application/json"}
   :body    (json/generate-string body-map)})

(defn- post-entity-interceptor [conn producer]
  {:name  ::post-entity
   :enter (fn [{:keys [request] :as ctx}]
            (let [value (get-in request [:json-params :value])]
              (if (or (nil? value) (clojure.string/blank? value))
                (assoc ctx :response (json-response 400 {:error "value is required"}))
                (let [entity (db/write! conn value)]
                  (when producer
                    (messaging/produce! producer "entities" (str (:id entity)) entity))
                  (assoc ctx :response (json-response 201 entity))))))})

(defn- get-entity-interceptor [conn]
  {:name  ::get-entity
   :enter (fn [{:keys [request] :as ctx}]
            (let [id     (get-in request [:path-params :id])
                  result (try
                           (db/read-by-id (d/db conn) id)
                           (catch IllegalArgumentException _
                             nil))]
              (if result
                (assoc ctx :response (json-response 200 result))
                (assoc ctx :response (json-response 404 {:error "not found"})))))})


(defn- health-interceptor []
  {:name  ::health
   :enter (fn [ctx]
            (assoc ctx :response {:status 200
                                   :headers {"Content-Type" "text/plain"}
                                   :body    "ok"}))})

(defn build
  "Returns a Pedestal route table. producer may be nil (routes still work; no Kafka events emitted)."
  [conn producer]
  (route/expand-routes
    #{["/entities"     :post [(body-params/body-params) (post-entity-interceptor conn producer)]
       :route-name ::post-entity]
      ["/entities/:id" :get  [(get-entity-interceptor conn)]
       :route-name ::get-entity]
      ["/health"       :get  [(health-interceptor)]
       :route-name ::health]}))
