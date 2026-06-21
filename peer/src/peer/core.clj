(ns peer.core
  (:require [datomic.api :as d]
            [io.pedestal.http :as http]
            [peer.db :as db]
            [peer.messaging :as messaging]
            [peer.routes :as routes])
  (:gen-class))

(defn- env [k default]
  (or (System/getenv k) default))

(defn -main [& _]
  (let [db-uri     (env "DATOMIC_DB_URI"
                        "datomic:sql://monitoring?jdbc:postgresql://postgres:5432/datomic?user=datomic&password=datomic")
        kafka-srv  (env "KAFKA_BOOTSTRAP_SERVERS" "kafka:29092")
        port       (Integer/parseInt (env "PORT" "8080"))]

    (println "Connecting to Datomic:" db-uri)
    (d/create-database db-uri)
    (let [conn     (d/connect db-uri)
          _        (db/ensure-schema! conn)
          producer (messaging/make-producer kafka-srv)
          consumer (messaging/make-consumer kafka-srv "peer-consumer")]

      (println "Starting Kafka consumer on" kafka-srv)
      (messaging/start-consumer! consumer ["entities"]
                                  (fn [k v]
                                    (println "Consumed entity:" k)))

      (.addShutdownHook (Runtime/getRuntime)
                        (Thread. #(messaging/stop-consumer! consumer)))

      (println "Starting API on port" port)
      (-> {::http/routes (routes/build conn producer)
           ::http/type   :jetty
           ::http/port   port
           ::http/join?  true}
          http/create-server
          http/start))))
