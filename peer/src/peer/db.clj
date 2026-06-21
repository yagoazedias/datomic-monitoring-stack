(ns peer.db
  (:require [datomic.api :as d]))

(def ^:private schema
  [{:db/ident       :entity/id
    :db/valueType   :db.type/uuid
    :db/cardinality :db.cardinality/one
    :db/unique      :db.unique/identity}
   {:db/ident       :entity/value
    :db/valueType   :db.type/string
    :db/cardinality :db.cardinality/one}])

(defn ensure-schema! [conn]
  @(d/transact conn schema))

(defn write! [conn value]
  (let [id (java.util.UUID/randomUUID)]
    @(d/transact conn [{:entity/id    id
                        :entity/value value}])
    {:id id :value value}))

(defn read-by-id [db id-str]
  (let [uuid (java.util.UUID/fromString id-str)
        result (d/q '[:find ?v
                      :in $ ?id
                      :where [?e :entity/id ?id]
                             [?e :entity/value ?v]]
                    db uuid)]
    (when (seq result)
      {:id id-str :value (ffirst result)})))
