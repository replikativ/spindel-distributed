(ns org.replikativ.spindel.distributed.signal-sync
  "Replicate Spindel signal values and convergent deltas through Kabel pub/sub."
  (:require #?(:clj [clojure.core.async :as a :refer [chan put! close!]]
               :cljs [cljs.core.async :as a :refer [chan put! close!] :include-macros true])
            [kabel.pubsub :as pubsub]
            [kabel.pubsub.protocol :as proto]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.core :as core]))

(defn- packet! [ch packet]
  (put! ch packet)
  (close! ch)
  ch)

(defn- read-value [signal]
  (let [ch (chan 1)]
    (if (core/handle? signal)
      (core/value-async signal (fn [value error?] (packet! ch [value error?])))
      (packet! ch [@signal false]))
    ch))

(defn- commit! [signal old new]
  (if (core/handle? signal)
    ;; CLJS handles support atomic swap!, but have no compare-and-set protocol.
    (let [matched? (volatile! false)]
      (swap! signal (fn [current]
                      (vreset! matched? (identical? old current))
                      (if @matched? new current)))
      @matched?)
    (compare-and-set! signal old new)))

(defn- integrate-value [integrate old sync?]
  (let [ch (chan 1)
        success (fn [value] (packet! ch [value false]))
        failure (fn [error] (packet! ch [error true]))]
    (try
      (let [result (integrate old)]
        (if sync? (success result) (result success failure)))
      (catch #?(:clj Throwable :cljs :default) e (failure e)))
    ch))

(defn- apply-incoming!
  [{:keys [signal-atom on-update-fn merge-fn apply-delta-fn sync? active?]
    :or {active? (constantly true)}} msg]
  (let [delta? (contains? msg :delta)
        hook (if delta? apply-delta-fn merge-fn)
        payload (if delta? (:delta msg) (:value msg))]
    (a/go
      (try
        (if (and (not hook) (or delta? apply-delta-fn))
          {:ok true :changed? false}
          (loop []
            (if (active?)
              (let [[old failed?] (a/<! (read-value signal-atom))]
                (when failed? (throw old))
                (let [[new failed?] (if hook
                                      (a/<! (integrate-value #(hook % payload) old sync?))
                                      [payload false])]
                  (when failed? (throw new))
                  (cond
                    (not (active?)) {:ok true :changed? false}

                    ;; Re-integrate a convergent update if another write won during
                    ;; suspension. Plain state updates use last-writer-wins.
                    (or (and (not hook) (do (reset! signal-atom new) true))
                        (commit! signal-atom old new))
                    (let [changed? (not (identical? old new))]
                      (when (and changed? on-update-fn) (on-update-fn new))
                      {:ok true :changed? changed?})

                    :else (recur))))
              {:ok true :changed? false})))
        (catch #?(:clj Throwable :cljs :default) e {:error e})))))

(declare handshake-snapshot)

(defrecord SignalSyncStrategy [signal-atom on-update-fn merge-fn apply-delta-fn sync? state-fn]
  proto/PSyncStrategy

  (-init-client-state [this]
    (a/go
      (let [[value failed?] (a/<! (read-value signal-atom))]
        (if failed?
          {:error value}
          (when-let [snapshot (handshake-snapshot this value)]
            (assoc snapshot :hash (hash snapshot)))))))

  (-handshake-items [this client-state]
    (a/go
      (let [[value failed?] (a/<! (read-value signal-atom))
            snapshot (when-not failed? (handshake-snapshot this value))]
        ;; Reply with the pre-integration snapshot. Its nodes may already have
        ;; been synchronized by the joiner, unlike the newly integrated value.
        (when (or (contains? client-state :delta) (contains? client-state :value))
          (a/<! (apply-incoming! this client-state)))
        (when (and snapshot (not= (hash snapshot) (:hash client-state)))
          (assoc snapshot :type :snapshot)))))

  (-apply-handshake-item [this item]
    (apply-incoming! this item))

  (-apply-publish [this msg]
    (apply-incoming! this msg)))

;; What a peer ships of its own state in the connect handshake: `{:delta (state-fn v)}`
;; with a state-fn, else `{:value v}` — except for an OP-only convergent strategy
;; (apply-delta-fn, no merge-fn): its raw value is a CRDT record that no receiver can
;; join (a convergent one ignores it, an LWW one would be reset to it), and that may not
;; even decode there (a durable value resolves its storage on read). It ships nothing;
;; its catch-up rides the δs.
(defn- handshake-snapshot [{:keys [merge-fn apply-delta-fn state-fn]} current]
  (when (some? current)
    (cond
      state-fn                            (when-some [d (state-fn current)] {:delta d})
      (and apply-delta-fn (not merge-fn)) nil
      :else                               {:value current})))

;; =============================================================================
;; Server-Side API
;; =============================================================================

;; A watch that ships the local δ (or full value) on every change — the publishing
;; half shared by export-signal! and sync-signal!.
(defn- attach-publish-watch! [peer topic signal wk delta-fn clear-delta-fn]
  (add-watch signal wk
             (fn [_ _ old-val new-val]
               (when (not= old-val new-val)
                 (if delta-fn
                   (when-let [d (delta-fn new-val)]
                     (when (if (coll? d) (seq d) true)
                       (pubsub/publish! peer topic {:delta d})
                       ;; Clear the δ we just shipped so it doesn't re-accrue + re-ship.
                       ;; `=`-preserving (δ lives in metadata) ⇒ this re-seat's watch
                       ;; fire short-circuits on the `(not= old new)` guard above.
                       (when clear-delta-fn (swap! signal clear-delta-fn))))
                   (pubsub/publish! peer topic {:value new-val}))))))

(declare sync-signal!)

(defn export-signal!
  "Export a Spindel signal as a Kabel pub/sub topic.

  When the signal's value changes, publishes to all subscribers.
  Subscribers receive the current value via handshake on connect.

  Args:
    peer     - Kabel peer atom
    topic    - Topic keyword (e.g., :agent/glm-status)
    signal   - Spindel signal (or any atom-like watchable)
    opts     - Optional map:
               :batch-size       - handshake batch size (default 20)
               :watch-key        - key for add-watch (default topic)
               :delta-fn         - extract the local δ to ship just the OP (else ship state)
               :clear-delta-fn   - drop the just-shipped δ from the signal (OP-path only): keeps
                                   the local δ bounded — without it deltas ACCRUE in the value's
                                   metadata, so every op re-ships the whole accumulated δ and memory
                                   grows unboundedly. Clearing is a pure metadata op (`=`-preserving),
                                   so the re-seat does NOT re-fire the watch.
               :merge-fn         - JOIN an incoming remote {:value} into the local one (convergent
                                   STATE-path). Pass it for CRDT signals so an incoming value is
                                   merged, never LWW-reset. (`sync-signal!` wires this for you.)
               :state-fn         - project the local value to a serializable snapshot for the
                                   connect handshake (a non-serializable CRDT value ships its
                                   plain-data projection as a δ instead of a raw value).
               :sync?            - run the strategy's apply path synchronously (JVM) vs async.

  Returns: topic"
  ;; export-signal! is publish-only `sync-signal!`: the owner of the topic, with no
  ;; apply-delta-fn (it ships δ/state out but does not OP-apply incoming δ — a
  ;; passed merge-fn still JOINs incoming {:value} on the STATE-path). Forwarding
  ;; keeps a SINGLE register-topic! + attach-publish-watch! path (see sync-signal!).
  [peer topic signal & opts]
  (apply sync-signal! peer topic signal :owner? true opts))

(defn sync-signal!
  "BIDIRECTIONAL convergent sync of a signal over a kabel pub/sub topic — the
   symmetric union of `export-signal!` (publish the local δ) and `subscribe-signal!`
   (apply a remote δ) on ONE shared `signal`. EVERY peer calls this; the kabel hub
   relays each peer's δ to all the others (`pubsub.cljc` applies an incoming publish
   to the local strategy AND, on the topic owner, re-fans it to the other
   subscribers), and each peer integrates it via `apply-delta-fn` (OP-path) or
   `merge-fn` (STATE-path / handshake).

   No runaway: the CRDT join is idempotent (an apply that adds nothing returns the
   receiver `identical?` → the publish watch sees no change), an
   integrated remote value carries no δ (`delta-fn` → nil → the watch publishes
   nothing), and `clear-delta-fn` bounds the shipped δ.

   TOPOLOGY: kabel.pubsub forwards only from the topic OWNER, so pass `:owner? true`
   on exactly ONE peer (the hub/server — it `register-topic!`s); every other peer
   omits it and `subscribe!`s. The owner still publishes + applies like everyone
   else; it is just additionally the relay.

   opts:
     :owner?          this peer owns the topic (register-topic!) vs subscribe!
     :merge-fn        STATE-path JOIN `(fn [cur incoming])` — used for the connect
                      handshake (catch-up); for a non-serializable CRDT value start
                      the signal at the empty replica and rely on the δ path instead.
     :apply-delta-fn  OP-path apply `(fn [cur δ])` (`c/-apply-delta`).
     :delta-fn        extract the local δ to ship just the op (else ship full value).
     :clear-delta-fn  drop the just-shipped δ (keeps it bounded).
     :sync?           true ⇒ hooks return a value (JVM/in-mem); absent ⇒ await a CPS.
     :on-handshake-complete  called with the topic when the subscriber is ready.
     :batch-size :watch-key  as in export-signal!."
  [peer topic signal & {:keys [owner? batch-size watch-key merge-fn apply-delta-fn delta-fn clear-delta-fn sync? state-fn on-handshake-complete]
                        :or {batch-size 20}}]
  (let [wk       (or watch-key (keyword "signal-sync" (name topic)))
        strategy (->SignalSyncStrategy signal nil merge-fn apply-delta-fn sync? state-fn)]
    (if owner?
      (pubsub/register-topic! peer topic {:strategy strategy :batch-size batch-size})
      (pubsub/subscribe! peer #{topic} {:strategies {topic strategy}
                                        :on-handshake-complete on-handshake-complete}))
    (attach-publish-watch! peer topic signal wk delta-fn clear-delta-fn)
    topic))

(defn unsync-signal!
  "Stop a bidirectional sync: remove the publish watch and detach the topic
   (unregister if owner, else unsubscribe)."
  [peer topic signal & {:keys [owner? watch-key]}]
  (let [wk (or watch-key (keyword "signal-sync" (name topic)))]
    (remove-watch signal wk)
    (if owner?
      (pubsub/unregister-topic! peer topic)
      (pubsub/unsubscribe! peer #{topic}))))

(defn unexport-signal!
  "Stop exporting a signal. Removes watch and unregisters topic.

  Args:
    peer   - Kabel peer atom
    topic  - Topic keyword
    signal - The signal that was exported"
  [peer topic signal & {:keys [watch-key]}]
  (let [wk (or watch-key (keyword "signal-sync" (name topic)))]
    (remove-watch signal wk)
    (pubsub/unregister-topic! peer topic)))

;; =============================================================================
;; Client-Side API
;; =============================================================================

(defn subscribe-signal!
  "Subscribe to a remote signal via Kabel pub/sub.

  Returns a plain atom kept in sync with the server's signal — a value holder.
  Pass a Spindel signal as `:atom` and use `core/track` to consume the remote value
  reactively. For change notifications use `:on-update`.

  Args:
    peer    - Kabel client peer atom
    topic   - Topic keyword to subscribe to
    opts    - Optional map:
              :initial-value  - Initial value before handshake (default nil)
              :on-update      - (fn [new-val]) callback on each update
              :on-handshake-complete - called with the topic once catch-up finishes
              :atom           - Hold state in this atom or Spindel signal instead of a fresh atom
              :merge-fn       - STATE-path JOIN for convergent values (else LWW)
              :apply-delta-fn - OP-path apply for live deltas (`{:delta δ}`)
              :sync?          - true ⇒ hooks return a value; absent ⇒ await a CPS
              :state-fn       - project to a serializable handshake snapshot

  Returns: the atom (or Spindel signal) holding the remote signal's value"
  [peer topic & {:keys [initial-value on-update atom merge-fn apply-delta-fn sync? state-fn on-handshake-complete]}]
  (let [;; Create local state holder
        local (or atom (clojure.core/atom initial-value))

        ;; Strategy: STATE-path (merge-fn) for full values + handshake, OP-path
        ;; (apply-delta-fn) for live deltas; `:sync? true` commits a value directly
        ;; (JVM / in-mem), absent/false awaits a CPS result (durable cljs).
        strategy (->SignalSyncStrategy local on-update merge-fn apply-delta-fn sync? state-fn)]

    ;; Subscribe via Kabel pub/sub
    (pubsub/subscribe! peer #{topic}
                       {:strategies {topic strategy}
                        :on-handshake-complete on-handshake-complete})

    local))

(defn unsubscribe-signal!
  "Unsubscribe from a remote signal.

  Args:
    peer  - Kabel client peer atom
    topic - Topic keyword"
  [peer topic]
  (pubsub/unsubscribe! peer #{topic}))

(defn- after-previous-subscription! [{:keys [peer closed]} topic subscribe!]
  ;; Kabel reserves one subscription per peer/topic. When a peer atom is
  ;; reused, the old connection's pub/sub loop may retire after RPC has closed.
  (let [available (chan)
        check #(when-not (pubsub/subscription peer topic) (close! available))]
    (add-watch peer available (fn [& _] (check)))
    (check)
    (a/go
      (try
        (let [[_ port] (a/alts! [closed available (a/timeout dist/*timeout-ms*)] :priority true)]
          (when (= port available) (subscribe!)))
        (finally (remove-watch peer available))))))

(defn subscribe-session-signal!
  "Resume a receive-only replica on an activated RPC session. Reuse the same
   signal and call once after each authentication. Repeated calls for its topic
   in this session leave the original subscription in place. The physical
   connection owns the subscription. :on-handshake-complete reports readiness."
  [session topic signal & {:keys [on-update merge-fn apply-delta-fn sync? on-handshake-complete]}]
  (when (dist/reserve-subscription! session topic)
    (let [current? #(dist/session-active? session)
          base (assoc (->SignalSyncStrategy signal on-update merge-fn apply-delta-fn sync? nil)
                      :active? current?)
          ready? (clojure.core/atom false)
          strategy (reify proto/PSyncStrategy
                     (-init-client-state [_] (doto (chan) close!))
                     (-handshake-items [_ _] (doto (chan) close!))
                     (-apply-handshake-item [_ item] (apply-incoming! base item))
                     (-apply-publish [_ item] (apply-incoming! base item)))]
      (after-previous-subscription!
       session topic
       (fn []
         (pubsub/direct-subscribe!
          (:peer session) #{topic}
          {:out (:out session)
           :strategies {topic strategy}
           :on-handshake-complete (fn [topic]
                                    (when (and on-handshake-complete (current?)
                                               (compare-and-set! ready? false true))
                                      (on-handshake-complete topic)))})))))
  signal)
