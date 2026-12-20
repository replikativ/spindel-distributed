(ns org.replikativ.spindel.distributed.stream-sync
  "Bounded reads via Spindel RPC and optional whole-store replication.
   The host owns worlds, sessions and Kabel topic access."
  (:require #?(:clj [clojure.core.async :as a]
               :cljs [cljs.core.async :as a :include-macros true])
            [org.replikativ.spindel.core :as sp :include-macros true]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.streams :as streams]
            [konserve-sync.transport.kabel-pubsub :as sync]
            [konserve-sync.walkers.pss :as walker]))

(def ^:private max-wait-ms
  "The longest a page request may hold an empty follow read open."
  25000)

(defn- appended-op
  "An await-op start function that resolves true once `published` (a
   writer's end offset) passes `offset`, or false after `ms`. Whichever
   ends the wait first removes the watch and stops the timer."
  [published offset ms]
  (fn [resolve _reject]
    (let [id (random-uuid)
          done (atom false)
          stop (a/chan)
          finish! (fn [v]
                    (when (compare-and-set! done false true)
                      (remove-watch published id)
                      (a/close! stop)
                      (resolve v)))]
      ;; Watch before the cancel hook: a hook that runs at registration (the
      ;; op was already cancelled) then removes it.
      (add-watch published id (fn [_ _ _ end] (when (> end offset) (finish! true))))
      (sp/on-cancel! #(finish! false))
      ;; An append between the empty read and add-watch fired no watch.
      (when (> @published offset) (finish! true))
      (a/go (a/alts! [stop (a/timeout ms)]) (finish! false)))))

(defn register-reader!
  "Register a read-only RPC endpoint named by a qualified symbol. After
   authorization, (lookup topic) runs in the addressed world for each call.
   Keep lookup nonblocking. Store reads run outside the world gate.

   A follow read (a page query without :end) that finds no record and
   carries :wait-ms waits up to that long (at most 25 s) for the local
   writer's next append before it answers, so a caught-up remote follower
   makes one request per append or per wait instead of one per 100 ms."
  [endpoint lookup]
  (dist/register-remote-spin!
   endpoint
   (fn [{:keys [topic op query wait-ms]}]
     (sp/task
      (let [source (lookup topic)]
        (when-not source
          (throw (ex-info "Unknown stream" {:topic topic})))
        (case op
          :snapshot (sp/offload #(streams/snapshot source))
          :page (let [rows (sp/offload #(streams/read-page source query))
                      published (:published source)]
                  (if (and (empty? rows) (nil? (:end query)) published
                           (pos-int? wait-ms))
                    (if (sp/await-op (appended-op published (:offset query) (min wait-ms max-wait-ms)))
                      (sp/offload #(streams/read-page source query))
                      rows)
                    rows))))))))

(defn remote-snapshot
  "A task returning the current immutable head. Use an activated session,
   peer id, or [session-or-peer world-id] for scope."
  [scope endpoint topic]
  (sp/task
   (sp/await-op (dist/remote-op scope endpoint {:op :snapshot :topic topic}
                                {:read-only? true}))))

(defn- follow-wait
  "How long a follow read may ask the serving peer to hold it: `wait-ms`,
   but short enough that the answer arrives before the RPC deadline `ms`
   (a margin of a fifth of it, at least 1 s). nil when no wait fits."
  [wait-ms ms]
  (let [w (min wait-ms (- ms (max 1000 (quot ms 5))))]
    (when (pos? w) w)))

(defn reader
  "A remote page source for streams/position, records and project. Each
   demanded page uses the normal RPC timeout and cancellation path. With
   `:wait-ms`, a follow read that is caught up asks the writer's peer to
   hold the request until the next append or that long, shortened to end
   before the RPC deadline (`dist/*timeout-ms*`)."
  ([scope endpoint topic] (reader scope endpoint topic {}))
  ([scope endpoint topic {:keys [wait-ms]}]
   (reify streams/PageReader
     (page-op [_ query]
       (let [wait (when (and (pos-int? wait-ms) (nil? (:end query)))
                    (follow-wait wait-ms dist/*timeout-ms*))]
         (dist/remote-op scope endpoint (cond-> {:op :page :topic topic :query query}
                                          wait (assoc :wait-ms wait))
                         {:read-only? true}))))))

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
