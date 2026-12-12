(ns org.replikativ.spindel.distributed.cross-streams-client
  (:require [cljs.core.async :as a :include-macros true]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [konserve.core :as k]
            [konserve.node-filestore]
            [org.replikativ.spindel.core :as sp :include-macros true]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.cross-runtime-common :as c]
            [org.replikativ.spindel.distributed.stream-sync :as net]
            [org.replikativ.spindel.streams :as log]
            [superv.async :refer [S]]))

(defn- outcome [h]
  (let [out (a/promise-chan)]
    (sp/value-async h (fn [v error?]
                        (sp/release! h)
                        (a/put! out [v error?])))
    out))

(defn -main [url mode]
  (let [sessions (a/promise-chan)
        client (peer/client-peer S c/client-id (c/rpc-mw sessions))
        w (sp/world)
        start (if (= mode "resume") 80 0)
        end (+ start 80)
        path (aget (.-env js/process) "SPINDEL_DURABLE_STORE_DIR")
        opts {:sync? true}
        open-store (if (pos? start) k/connect-store k/create-store)
        checkpoint-config {:backend :file :path (str path "/checkpoints")
                           :id #uuid "e193c21d-d1ac-423f-8c60-4e7b9f063dc6"}
        replica-config {:backend :file :path (str path "/replica")
                        :id #uuid "45bff28d-d9e7-40bf-a332-9d723b41aa31"}
        checkpoints (open-store checkpoint-config opts)
        store (open-store replica-config opts)
        local (log/replica store)]
    (a/go
      (let [result
            (try
              (when (pos? start)
                (assert (= start (:end (log/snapshot local))))
                (assert (= [[79 79]] (log/read-page local (assoc (log/snapshot local) :offset 79 :limit 1)))))
              (assert (= c/server-id (a/<! (remote/connect S client url))))
              (let [session (a/<! sessions)
                    _ (dist/activate-session! session c/smoke-principal)
                    updates (a/chan 4)
                    [initial failed?] (a/<! (sp/with-world w (outcome (net/remote-snapshot session 'demo/read :timeline))))
                    remote (net/reader session 'demo/read :timeline)
                    seen (atom [])
                    _ (when failed? (throw initial))
                    subscribed (a/<! (net/replicate! client :timeline store #(a/put! updates %)))
                    _ (assert (:ok subscribed))
                    _ (assert (= initial (a/<! updates)))
                    _ (assert (= (dec end) (:end initial)))
                    [head error?] (a/<! (sp/with-world w
                                         (outcome (sp/task (sp/await-op (dist/remote-op session 'demo/advance {}))))))]
                (when error? (throw head))
                (assert (= end (:end head)))
                (assert (= head (a/<! updates)))
                (let [[state err?] (a/<! (sp/with-world w
                                           (outcome (log/project remote head checkpoints :sum
                                                                 (fn [acc x] (swap! seen conj x) (+ acc x)) 0))))]
                  (when err? (throw state))
                  (assert (= (vec (range start end)) @seen))
                  (assert (= (reduce + (range end)) (:value state)))
                  (assert (= end (:offset state))))
                (let [[rows err?] (a/<! (sp/with-world w (outcome (sp/into [] (log/position local head)))))]
                  (when err? (throw rows))
                  (assert (= (vec (range end)) rows)))
                (a/<! (net/stop-replication! client :timeline)))
              :ok
              (catch :default e (js/console.error e) :failed)
              (finally
                (peer/disconnect! client)
                (sp/release-world! w)
                (k/release-store replica-config store opts)
                (k/release-store checkpoint-config checkpoints opts)))]
        (println (if (= result :ok) "CLIENT-OK" "CLIENT-FAILED") start end)
        (js/process.exit (if (= result :ok) 0 1))))))
