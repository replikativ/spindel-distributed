(ns org.replikativ.spindel.distributed.core
  "Spindel v2 RPC over the distributed-scope function registry and Kabel."
  (:require #?(:clj [clojure.core.async :as a]
               :cljs [cljs.core.async :as a :include-macros true])
            [is.simm.distributed-scope :as ds]
            [kabel.remote :as remote]
            [org.replikativ.spindel.v2.core :as v2 :include-macros true]))

(defonce ^:private worlds (atom {}))

(defn register-world!
  "Make an application-owned world addressable by id. The application owns its release."
  [world-id world]
  (swap! worlds assoc world-id world)
  world)

(defn unregister-world!
  "Remove a world's address. Calls that already acquired the world can finish."
  [world-id]
  (swap! worlds dissoc world-id)
  nil)

(defn get-world
  "Look up world-id, defaulting to :default."
  [world-id]
  (get @worlds (or world-id :default)))

(defn list-worlds
  "The registered world ids."
  []
  (keys @worlds))

(defonce ^:private system-peer (atom nil))

(defn set-system-peer!
  "Set the local Kabel peer for outbound calls. Pass nil on shutdown."
  [peer]
  (reset! system-peer peer))

(defn get-system-peer
  "Return the local Kabel peer or throw if it has not been configured."
  []
  (or @system-peer
      (throw (ex-info "Set the local Kabel peer with set-system-peer!"
                      {:type ::missing-peer}))))

(def ^:dynamic *timeout-ms*
  "Default RPC deadline in milliseconds. The receiver also bounds each call."
  30000)

(v2/convey *timeout-ms*)
(v2/convey ds/*principal*)

(def ^:private max-timeout-ms 300000)

(defn- valid-timeout? [ms]
  (and (integer? ms) (<= 1 ms max-timeout-ms)))

(defn- timeout-error [fn-name ms]
  (ex-info "Remote invocation timed out"
           {:type ::timeout :fn-name fn-name :timeout-ms ms}))

(defn- throwable? [x]
  (instance? #?(:clj Throwable :cljs js/Error) x))

(defn- failure [x]
  (if (throwable? x) x (ex-info "Remote body threw a non-error value" {:thrown x})))

(defn channel-op
  "An await-op start function for a single core.async take. A closed channel
   resolves to nil and a Throwable or JS Error rejects the operation."
  [ch]
  (fn [resolve reject]
    ;; The private port makes the pending take withdrawable without closing ch.
    (let [cancel (a/chan)]
      (v2/on-cancel! #(a/close! cancel))
      (a/go
        (let [[value port] (a/alts! [cancel ch] :priority true)]
          (cond
            (= port cancel) (resolve nil)
            (throwable? value) (reject value)
            :else (resolve value)))))))

;; Each call has a cancellation latch. A cancellation can win the race with
;; authorization of the original request. Keep that latch until the original
;; consumes it or its deadline expires. No engine objects are stored here.
(defonce ^:private calls (atom {}))

(defn- forget-call! [id slot]
  (swap! calls #(if (identical? slot (get % id)) (dissoc % id) %)))

(defn- cancel-call! [id ms]
  (let [new-slot {:cancel (a/chan) :started? false}
        [before after] (swap-vals! calls #(if (contains? % id) % (assoc % id new-slot)))
        slot (get after id)]
    (a/close! (:cancel slot))
    (when-not (contains? before id)
      (a/take! (a/timeout ms) (fn [_] (forget-call! id slot))))
    :cancelled))

(defn- claim-call! [id]
  (let [fresh (a/chan)
        [before after] (swap-vals! calls
                                   (fn [m]
                                     (let [slot (get m id)]
                                       (if (:started? slot)
                                         m
                                         (assoc m id {:cancel (or (:cancel slot) fresh)
                                                      :started? true})))))]
    (when-not (:started? (get before id))
      (get after id))))

(defn- start-body! [factory w args reply]
  (let [h (binding [v2/*world* w] (factory args))]
    (try
      (let [withdraw (v2/value-async h (fn [v err?] (a/put! reply [v err?])))]
        (fn []
          (try (withdraw) (finally (v2/release! h)))))
      (catch #?(:clj Throwable :cljs :default) e
        (v2/release! h)
        (throw e)))))

(defn- serve-call [id fn-name factory args ms]
  (if-let [{:keys [cancel] :as slot} (claim-call! id)]
    (let [deadline (a/timeout ms)
          principal ds/*principal*]
      (a/go
        (try
          (let [[_ port] (a/alts! [cancel] :default ::start)]
            (if (= port cancel)
              (ex-info "Remote invocation cancelled" {:type ::cancelled})
              (let [reply (a/promise-chan)
                    stop! (binding [ds/*principal* principal]
                            (start-body! factory
                                         (or (get-world (::world-id args))
                                             (throw (ex-info "No world registered for remote invocation"
                                                             {:type ::unknown-world
                                                              :world-id (::world-id args)})))
                                         args reply))]
                (try
                  (let [[[value failed?] port] (a/alts! [reply cancel deadline] :priority true)]
                    (cond
                      (= port cancel) (ex-info "Remote invocation cancelled" {:type ::cancelled})
                      (= port deadline) (timeout-error fn-name ms)
                      (or failed? (throwable? value)) (failure value)
                      :else {::value value}))
                  (finally (stop!))))))
          (catch #?(:clj Throwable :cljs :default) e (failure e))
          (finally (forget-call! id slot)))))
    (ex-info "Duplicate RPC request" {:type ::duplicate-request})))

(defn register-remote-spin!
  "Register a named (fn [args] …) that creates a v2 spin in the addressed world.
   The same registry and authorization gate serve starts and cancellations."
  [fn-name factory]
  (ds/register-remote-fn!
   fn-name
   (fn [args]
     (let [{:keys [request-id timeout-ms cancel?]} (::call args)]
       (if (and (uuid? request-id) (valid-timeout? timeout-ms))
         (let [id [fn-name (:sub ds/*principal*) request-id]]
           (if cancel?
             (cancel-call! id timeout-ms)
             (serve-call id fn-name factory args timeout-ms)))
         (ex-info "Invalid Spindel RPC control data" {:type ::invalid-request}))))))

(defn- invoke [peer remote-id fn-name args ms]
  (if (or (= remote-id (:id @peer)) (remote/connected? peer remote-id))
    (remote/invoke peer remote-id fn-name args {:timeout-ms ms})
    (throw (ex-info "Not connected to remote peer"
                    {:type :kabel.remote/not-connected :remote remote-id}))))

(defn remote-op
  "An await-op start function that invokes a registered remote spin.
   scope is a peer id or [peer-id world-id]. Cancelling sends a cancellation to
   the same authorized endpoint. The server deadline bounds orphaned work
   when the connection breaks."
  [scope fn-name args]
  (fn [resolve reject]
    (let [[remote-id world-id] (if (vector? scope) scope [scope nil])
          peer (get-system-peer)
          ms *timeout-ms*
          _ (when-not (valid-timeout? ms)
              (throw (ex-info "Invalid RPC deadline" {:type ::invalid-timeout :timeout-ms ms})))
          wire-args (assoc args ::world-id world-id
                           ::call {:request-id (random-uuid) :timeout-ms ms})
          cancel (a/chan)
          deadline (a/timeout ms)
          reply (invoke peer remote-id fn-name wire-args ms)]
      (v2/on-cancel! #(a/close! cancel))
      (a/go
        (try
          (let [[value port] (a/alts! [reply cancel deadline] :priority true)]
            (cond
              (= port reply)
              (cond
                (throwable? value) (reject value)
                (and (map? value) (contains? value ::value)) (resolve (::value value))
                :else (reject (ex-info "Remote invocation returned an invalid reply"
                                       {:type ::invalid-reply :fn-name fn-name})))

              (= port cancel)
              (do
                ;; The original response is produced after its demand and handle
                ;; are dropped. Wait only within the original deadline.
                (try
                  (invoke peer remote-id fn-name (assoc-in wire-args [::call :cancel?] true) ms)
                  (catch #?(:clj Throwable :cljs :default) _ nil))
                (a/alts! [reply deadline] :priority true)
                (resolve nil))

              :else (reject (timeout-error fn-name ms))))
          (catch #?(:clj Throwable :cljs :default) e (reject e)))))))
