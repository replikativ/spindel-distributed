(ns org.replikativ.spindel.distributed.cross-runtime-durable-client
  (:require [cljs.core.async :as a :include-macros true]
            [is.simm.partial-cps.core-async :as cps]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [konserve.node-filestore]
            [konserve-sync.core :as ks]
            [org.replikativ.spindel.distributed.cross-runtime-common :as c]
            [org.replikativ.spindel.distributed.cross-runtime-durable-common :as durable]
            [org.replikativ.spindel.distributed.signal-sync :as ss]
            [org.replikativ.spindel.core :as core]
            [superv.async :refer [S]]
            [yggdrasil.convergent :as yc]
            [yggdrasil.convergent.gset :as g]))

(defn- open-gset []
  (cps/->chan
   (g/gset durable/gid {:store-config {:backend :file :path durable/client-path
                                       :id durable/client-store-id}}
           {:sync? false})))

(defn -main [url _mode]
  (let [deadline (a/timeout 25000)]
    (a/go
      (let [result
            (try
              (let [[v] (a/alts! [(open-gset) deadline])
                    store (cps/unwrap-result v)
                    client (peer/client-peer S durable/client-id c/mw
                                             (durable/wire-middleware (:storage store)))
                    w (core/world)
                    signal (binding [core/*world* w] (core/signal store))
                    nodes-ready (a/promise-chan)
                    updated (a/promise-chan)]
                (try
                  (let [[id] (a/alts! [(remote/connect S client url) deadline])]
                    (assert (= durable/server-id id)))
                  (ks/subscribe-store! client durable/store-topic (:kv-store store)
                                       (assoc durable/nodes-only-opts :on-complete #(a/put! nodes-ready true)))
                  (let [[ready?] (a/alts! [nodes-ready deadline])] (assert ready?))
                  ;; The empty local replica is only the destination for the join.
                  (ss/subscribe-signal! client durable/value-topic :atom signal
                                        :state-fn (constantly nil)
                                        :merge-fn #(yc/-join %1 %2 {:sync? false})
                                        :on-update #(a/put! updated %))
                  (let [[value] (a/alts! [updated deadline])]
                    (assert value)
                    (let [[els] (a/alts! [(cps/->chan (g/elements value {:sync? false})) deadline])]
                      (assert (= #{:alpha :beta} (cps/unwrap-result els)))))
                  (let [[v] (a/alts! [(open-gset) deadline])
                        reopened (cps/unwrap-result v)
                        [els] (a/alts! [(cps/->chan (g/elements reopened {:sync? false})) deadline])]
                    (assert (= #{:alpha :beta} (cps/unwrap-result els))))
                  (a/alts! [(ss/unsubscribe-signal! client durable/value-topic) deadline])
                  (a/alts! [(ks/unsubscribe-store! client durable/store-topic) deadline])
                  :ok
                  (finally
                    (peer/disconnect! client)
                    (core/release! signal)
                    (core/release-world! w))))
              (catch :default e (js/console.error e) :failed))]
        (println (if (= result :ok) "CLIENT-OK" "CLIENT-FAILED"))
        (js/process.exit (if (= result :ok) 0 1))))))
