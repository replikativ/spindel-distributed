(ns org.replikativ.spindel.distributed.stream-sync
  "Bounded reads via Spindel RPC and optional whole-store replication.
   The host owns worlds, sessions and Kabel topic access."
  (:require [org.replikativ.spindel.core :as sp :include-macros true]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.streams :as streams]
            [konserve-sync.transport.kabel-pubsub :as sync]
            [konserve-sync.walkers.pss :as walker]))

(defn register-reader!
  "Register a read-only RPC endpoint named by a qualified symbol. After
   authorization, (lookup topic) runs in the addressed world for each call.
   Keep lookup nonblocking. Store reads run outside the world gate."
  [endpoint lookup]
  (dist/register-remote-spin!
   endpoint
   (fn [{:keys [topic op query]}]
     (sp/task
      (let [source (lookup topic)]
        (when-not source
          (throw (ex-info "Unknown stream" {:topic topic})))
        (case op
          :snapshot (sp/offload #(streams/snapshot source))
          :page (sp/offload #(streams/read-page source query))))))))

(defn remote-snapshot
  "A task returning the current immutable head. Use an activated session,
   peer id, or [session-or-peer world-id] for scope."
  [scope endpoint topic]
  (sp/task
   (sp/await-op (dist/remote-op scope endpoint {:op :snapshot :topic topic}
                                {:read-only? true}))))

(defn reader
  "A remote page source for streams/position, records and project. Each
   demanded page uses the normal RPC timeout and cancellation path."
  [scope endpoint topic]
  (reify streams/PageReader
    (page-op [_ query]
      (dist/remote-op scope endpoint {:op :page :topic topic :query query}
                      {:read-only? true}))))

(def ^:private sync-options
  (assoc (walker/make-pss-sync-opts ::streams/branches (constantly ::streams/head) true :addresses)
         :always-send-mutable? true))

(defn publish!
  "Expose a dedicated partition via Konserve Sync. Returns teardown."
  [peer topic log]
  (sync/register-store! peer topic (:store log) sync-options)
  #(sync/unregister-store! peer topic))

(defn replicate!
  "Subscribe a local Konserve store to an entire log. After handshake or
   live head updates call on-head with the new snapshot. Returns a channel."
  [peer topic store on-head]
  (sync/subscribe-store! peer topic store
                         (assoc sync-options :on-key-update
                                (fn [key value _]
                                  (when (= key ::streams/head) (on-head value))))))

(defn stop-replication! [peer topic] (sync/unsubscribe-store! peer topic))
