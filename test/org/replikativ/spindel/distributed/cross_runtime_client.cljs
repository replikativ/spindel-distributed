(ns org.replikativ.spindel.distributed.cross-runtime-client
  (:require [cljs.core.async :as a :include-macros true]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.cross-runtime-common :as c]
            [org.replikativ.spindel.distributed.signal-sync :as ss]
            [org.replikativ.spindel.core :as core :include-macros true]
            [superv.async :refer [S]]))

(defn- outcome [h]
  (let [out (a/promise-chan)]
    (core/value-async h (fn [v err?]
                          (core/release! h)
                          (a/put! out [v err?])))
    out))

(defn -main [url mode]
  (let [sessions (a/promise-chan)
        client (peer/client-peer S c/client-id (c/rpc-mw sessions))
        w (core/world)
        signal (binding [core/*world* w] (core/signal #{}))
        ready (a/promise-chan)
        values (c/when-value signal #(contains? % :jvm))
        confirmed (c/when-value signal #(contains? % :server-confirmed))
        deadline (a/timeout 20000)
        fork? (= mode "fork")]
    (a/go
      (let [result
            (try
              (let [[id] (a/alts! [(remote/connect S client url) deadline])]
                (assert (= c/server-id id))
                (let [[session] (a/alts! [sessions deadline])]
                  (assert session)
                  (dist/activate-session! session c/smoke-principal))
                (dist/set-system-peer! client)
                (let [scope (if fork? [id :fork] id)
                      [reply] (a/alts! [(outcome (binding [core/*world* w] (c/calculate scope 41))) deadline])
                      [[error failed?]] (a/alts! [(outcome (binding [core/*world* w] (c/calculate scope -1))) deadline])]
                  (assert (= [[42 (if fork? :fork :root)] false] reply))
                  (assert (and failed? (= ::c/negative (:remote-type (ex-data error))))))
                (c/sync-values! client signal false #(a/put! ready %))
                (let [[topic] (a/alts! [ready deadline])
                      [value] (a/alts! [(:port values) deadline])]
                  (assert (= c/topic topic))
                  (assert (= #{:jvm} value)))
                (swap! signal conj :cljs)
                (let [[value] (a/alts! [(:port confirmed) deadline])]
                  (assert (= #{:jvm :cljs :server-confirmed} value)))
                (let [[_ port] (a/alts! [(ss/unsync-signal! client c/topic signal) deadline])]
                  (assert (not= deadline port)))
                :ok)
              (catch :default e (js/console.error e) :failed)
              (finally
                ((:stop values))
                ((:stop confirmed))
                (peer/disconnect! client)
                (dist/set-system-peer! nil)
                (core/release! signal)
                (core/release-world! w)))]
        (println (if (= result :ok) "CLIENT-OK" "CLIENT-FAILED"))
        (js/process.exit (if (= result :ok) 0 1))))))
