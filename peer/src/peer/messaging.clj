(ns peer.messaging
  (:require [cheshire.core :as json])
  (:import [org.apache.kafka.clients.producer KafkaProducer ProducerRecord]
           [org.apache.kafka.clients.consumer KafkaConsumer]
           [org.apache.kafka.common.errors WakeupException]
           [java.util Properties Collections]
           [java.time Duration]))

(defn make-producer [bootstrap-servers]
  (KafkaProducer.
    (doto (Properties.)
      (.put "bootstrap.servers" bootstrap-servers)
      (.put "key.serializer"   "org.apache.kafka.common.serialization.StringSerializer")
      (.put "value.serializer" "org.apache.kafka.common.serialization.StringSerializer")
      (.put "acks"             "1"))))

(defn produce! [^KafkaProducer producer topic key value-map]
  (.send producer (ProducerRecord. topic key (json/generate-string value-map))))

(defn make-consumer [bootstrap-servers group-id]
  (KafkaConsumer.
    (doto (Properties.)
      (.put "bootstrap.servers"  bootstrap-servers)
      (.put "group.id"           group-id)
      (.put "key.deserializer"   "org.apache.kafka.common.serialization.StringDeserializer")
      (.put "value.deserializer" "org.apache.kafka.common.serialization.StringDeserializer")
      (.put "auto.offset.reset"  "earliest"))))

(defn start-consumer! [^KafkaConsumer consumer topics handler-fn]
  (.subscribe consumer (Collections/unmodifiableList topics))
  (future
    (try
      (loop []
        (let [records (.poll consumer (Duration/ofMillis 1000))]
          (doseq [record records]
            (handler-fn (.key record)
                        (json/parse-string (.value record) true))))
        (recur))
      (catch WakeupException _
        (println "Consumer stopping..."))
      (catch Exception e
        (println "Consumer error:" (.getMessage e)))
      (finally
        (.close consumer)
        (println "Consumer closed.")))))

(defn stop-consumer! [^KafkaConsumer consumer]
  (.wakeup consumer))
