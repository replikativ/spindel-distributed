(ns org.replikativ.spindel.distributed.core
  "Authenticated Spindel calls over a physical Kabel connection."
  (:require #?(:clj [clojure.core.async :as a]
               :cljs [cljs.core.async :as a :include-macros true])
            [is.simm.distributed-scope :as ds]
            [kabel.authorize :as authz]
            [org.replikativ.spindel.core :as core :include-macros true]
            [superv.async :as superv]))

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
  "Select the local Kabel peer used to resolve outbound peer ids. Pass nil on shutdown."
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

(def ^:dynamic *session* nil)

(defn current-session
  "Receiver-verified principal, peer id and epoch of the current invocation."
  []
  *session*)

(core/convey *timeout-ms*)
(core/convey *session*)
(core/convey ds/*principal*)

(def ^:private max-timeout-ms 300000)

(defn- valid-timeout? [ms]
  (and (integer? ms) (<= 1 ms max-timeout-ms)))

(defn- throwable? [x]
  (instance? #?(:clj Throwable :cljs js/Error) x))

(defn- packet! [ch packet]
  (a/put! ch packet)
  ch)

(defn channel-op
  "An await-op start function for a single core.async take. A closed channel
   resolves to nil and a Throwable or JS Error rejects the operation."
  [ch]
  (fn [resolve reject]
    (let [cancel (a/chan)]
      (core/on-cancel! #(a/close! cancel))
      (a/go
        (let [[value port] (a/alts! [cancel ch] :priority true)]
          (cond
            (= port cancel) (resolve nil)
            (throwable? value) (reject value)
            :else (resolve value)))))))

(defonce ^:private factories (atom {}))
(defonce ^:private endpoints (atom {}))

(defn register-remote-spin!
  "Register an endpoint factory (fn [args] task-handle) in the addressed world.
   The factory creates one owned task for each invocation. `:endpoint`
   names the endpoint for authorization (default: fn-name)."
  ([fn-name factory] (register-remote-spin! fn-name factory {}))
  ([fn-name factory {:keys [endpoint]}]
   (swap! endpoints assoc fn-name (or endpoint fn-name))
   (swap! factories assoc fn-name factory)
   fn-name))

(defrecord Session [peer out local-epoch remote-epoch remote-id remote-principal state closed done])

(defn session
  "Find the activated RPC session for a remote peer id."
  [peer remote-id]
  (get-in @peer [::sessions remote-id]))

(defn session-active?
  "True while outbound dispatch is enabled on this session."
  [session]
  (let [{:keys [subject closed?]} @(:state session)]
    (and (some? subject) (not closed?))))

(defn session-status
  "Snapshot of RPC lifecycle and handler counts for this connection."
  [session]
  (let [{:keys [pending incoming closed? subject]} @(:state session)]
    {:active? (and (some? subject) (not closed?))
     :closed? (boolean closed?)
     :pending (count pending)
     :incoming (count incoming)}))

(defn- check-drained! [{:keys [state done]}]
  (let [{:keys [retired? pending incoming]} @state]
    (when (and retired? (empty? pending) (empty? incoming))
      (a/close! done))))

(defn- forget! [session table id]
  (swap! (:state session) update table dissoc id)
  (check-drained! session))

(defn- with-peer [peer f]
  #?(:clj (locking peer (f))
     :cljs (f)))

(defn stop-session!
  "Close an RPC connection and signal its workers. Returns a channel that
   closes once pending calls and incoming tasks have drained. Idempotent."
  [{:keys [peer remote-id state closed out done] :as session}]
  (let [retire? (with-peer
                  peer
                  (fn []
                    (when-not (:closed? @state)
                      (swap! state #(-> % (assoc :closed? true) (dissoc :topics)))
                      (swap! peer (fn [p]
                                    (if (identical? session (get-in p [::sessions remote-id]))
                                      (update p ::sessions dissoc remote-id)
                                      p)))
                      true)))]
    (when retire?
      (a/close! closed)
      (a/close! out)
      (swap! state assoc :retired? true)
      (check-drained! session)))
  done)

(defn activate-session!
  "Activate outbound RPC after the embedder authenticates this connection.
   principal is the local principal accepted by the remote, with a :sub.
   Repeating activation for the same subject is idempotent."
  [{:keys [peer remote-id state] :as session} {:keys [sub]}]
  (when-not (some? sub)
    (throw (ex-info "Activate RPC with an authenticated subject" {:type ::authentication-required})))
  (let [old (with-peer
              peer
              (fn []
                (let [{:keys [subject closed?]} @state]
                  (cond
                    closed?
                    (throw (ex-info "RPC connection has closed" {:type ::disconnected}))

                    (nil? subject)
                    (let [previous (get-in @peer [::sessions remote-id])]
                      (swap! state assoc :subject sub)
                      (swap! peer assoc-in [::sessions remote-id] session)
                      previous)

                    (not= sub subject)
                    (throw (ex-info "A new subject requires a new connection" {:type ::wrong-principal}))))))]
    (when old
      (stop-session! old))
    session))

(defn ^:no-doc reserve-subscription!
  "Claim a signal topic for a single authenticated session."
  [{:keys [state]} topic]
  (let [[before after]
        (swap-vals! state
                    (fn [s]
                      (if (and (some? (:subject s)) (not (:closed? s)))
                        (update s :topics (fnil conj #{}) topic)
                        s)))]
    (and (contains? (:topics after) topic)
         (not (contains? (:topics before) topic)))))

(defn- frame [session kind id]
  {:type kind :request-id id
   :from (:local-epoch session) :to (:remote-epoch session)})

(defn- same-connection? [session msg]
  (and session
       (= (:local-epoch session) (:to msg))
       (= (:remote-epoch session) (:from msg))))

(defn- error-packet [type message]
  {:status :error :type type :message message})

(defn- local-error [type message data]
  (ex-info message (assoc data :type type)))

(defn- loss [kind type message]
  (if (= :mutation kind)
    (assoc (error-packet ::commit-unknown "Mutation outcome is unknown. Reconcile its authoritative state.")
           :cause type)
    (error-packet type message)))

(defn- remote-error [{:keys [encode-error]} ctx error]
  (let [packet (error-packet ::remote-error "Remote body failed")]
    (if encode-error
      (try
        (let [{:keys [message remote-type data] :as details} (encode-error ctx error)]
          (cond-> packet
            (string? message) (assoc :message message)
            (keyword? remote-type) (assoc :remote-type remote-type)
            (contains? details :data) (assoc :data data)))
        (catch #?(:clj Throwable :cljs :default) _ packet))
      (cond-> packet
        (keyword? (:type (ex-data error))) (assoc :remote-type (:type (ex-data error)))))))

(defn- stopped-packet [port deadline kind]
  (if (= port deadline)
    (loss kind ::timeout "Remote invocation timed out")
    (error-packet ::cancelled "Remote invocation cancelled")))

(defn- run-task [factory world ctx cancel closed deadline kind opts]
  (a/go
    (try
      (let [[_ port] (a/alts! [cancel closed deadline] :default nil)]
        (if (not= port :default)
          (stopped-packet port deadline kind)
          (let [{:keys [principal arg-map]} ctx
                h (core/with-world world
                    (binding [ds/*principal* principal
                              *session* (select-keys ctx [:principal :peer-id :epoch])]
                      (factory arg-map)))]
            (try
              (let [reply (a/promise-chan)
                    withdraw (core/value-async h (fn [v err?] (packet! reply [v err?])))]
                (try
                  (let [[[v err?] port] (a/alts! [cancel closed deadline reply] :priority true)]
                    (cond
                      (not= port reply) (do (core/cancel-task! h)
                                            (stopped-packet port deadline kind))
                      err? (remote-error opts ctx v)
                      :else {:status :ok :value v}))
                  (finally (withdraw))))
              (catch #?(:clj Throwable :cljs :default) error
                (core/cancel-task! h)
                (remote-error opts ctx error))
              (finally
                (let [joined (a/promise-chan)]
                  (core/on-joined h #(a/close! joined))
                  (a/<! joined)
                  (core/release! h)))))))
      (catch #?(:clj Throwable :cljs :default) error (remote-error opts ctx error)))))

(defn- invocation-result
  [{:keys [closed remote-id remote-epoch]}
   {:keys [request-id subject fn-name world-id arg-map timeout-ms kind]}
   principal cancel deadline {:keys [authorize] :as opts}]
  (a/go
    (let [ctx {:op :invoke :fn-name fn-name :endpoint (get @endpoints fn-name fn-name)
               :world-id (or world-id :default)
               :arg-map (when (map? arg-map) (dissoc arg-map :kabel/principal))
               :principal principal :peer-id remote-id :epoch remote-epoch}]
      (cond
        (not (and (uuid? request-id) (symbol? fn-name) (map? arg-map)
                  (valid-timeout? timeout-ms) (#{:read :mutation} kind)))
        (error-packet ::invalid-request "Invalid RPC request")

        (nil? (:sub principal))
        (error-packet ::authentication-required "Authentication required")

        (not= subject (:sub principal))
        (error-packet ::wrong-principal "Call subject differs from the authenticated subject")

        :else
        (let [decision (try
                         (when authorize (authorize ctx))
                         (catch #?(:clj Throwable :cljs :default) _ false))
              [allowed? port] (if (authz/channel? decision)
                                (a/alts! [cancel closed deadline decision] :priority true)
                                (a/alts! [cancel closed deadline] :default decision))]
          (cond
            (or (= port cancel) (= port closed) (= port deadline))
            (stopped-packet port deadline kind)

            (or (not allowed?) (throwable? allowed?))
            (error-packet ::not-authorized "Call denied")

            :else
            (if-let [world (get-world world-id)]
              (if-let [factory (get @factories fn-name)]
                (a/<! (run-task factory world ctx cancel closed deadline kind opts))
                (error-packet ::unknown-function "Unknown remote endpoint"))
              (assoc (error-packet ::unknown-world "Unknown RPC world")
                     :world-id (:world-id ctx)))))))))

(defn- receive-invoke!
  [{:keys [state closed out] :as session}
   {:keys [request-id subject timeout-ms] :as msg} principal opts]
  (let [cancel (a/chan)
        [_ after]
        (swap-vals! state
                    (fn [s]
                      (if (or (:closed? s) (contains? (:incoming s) request-id))
                        s
                        (assoc-in s [:incoming request-id] {:cancel cancel :subject subject}))))]
    (when (identical? cancel (get-in after [:incoming request-id :cancel]))
      (a/go
        (let [deadline (a/timeout (if (valid-timeout? timeout-ms) timeout-ms max-timeout-ms))]
          (try
            (let [result (a/<! (invocation-result session msg principal cancel deadline opts))]
              (a/alts! [closed [out (assoc (frame session ::result request-id) :result result)] deadline]
                       :priority true))
            (finally (forget! session :incoming request-id))))))))

(defn- receive-frame! [session {:keys [type request-id subject result] :as msg} opts]
  (when (same-connection? session msg)
    (case type
      ::result
      (when-let [reply (get-in @(:state session) [:pending request-id])]
        (packet! reply (if (map? result) result {})))

      ::invoke
      (receive-invoke! session msg ((:principal-fn opts) msg) opts)

      ::cancel
      (let [principal ((:principal-fn opts) msg)
            slot (get-in @(:state session) [:incoming request-id])]
        (when (and slot (some? subject) (= subject (:sub principal) (:subject slot)))
          (a/close! (:cancel slot)))))))

(defn middleware
  "Kabel middleware for Spindel RPC. Compose outside trusted auth ingress.
   :authorize receives the invocation context and returns a boolean or channel.
   :principal-fn extracts receiver-verified identity from a message. Use
   :kabel/principal after Kabel validation. By default messages are anonymous.
   :on-session receives a session handle on the remote hello.
   :encode-error receives the context and Throwable and returns wire-safe details."
  [{:keys [on-session] :as opts}]
  (let [opts (merge {:principal-fn (constantly nil)} opts)]
    (fn [[S peer [in out]]]
      (let [new-in (a/chan)
            current (volatile! nil)
            halted (a/chan)
            epoch (random-uuid)
            abort (superv/-abort S)]
        (a/put! out {:type ::hello :peer-id (:id @peer) :epoch epoch})
        (a/go
          (try
            (loop []
              (let [[msg port] (a/alts! [halted abort in] :priority true)]
                (when (and (= port in) msg)
                  (case (:type msg)
                    ::hello
                    (when (and (nil? @current) (uuid? (:epoch msg)) (some? (:peer-id msg)))
                      (let [session (->Session peer out epoch (:epoch msg) (:peer-id msg)
                                               ((:principal-fn opts) msg)
                                               (atom {}) halted (a/promise-chan))]
                        (vreset! current session)
                        (when on-session (on-session session))))

                    (::invoke ::cancel ::result) (receive-frame! @current msg opts)
                    (a/alts! [halted abort [new-in msg]] :priority true))
                  (recur))))
            (finally
              (if-let [s @current]
                (stop-session! s)
                (do (a/close! halted) (a/close! out)))
              (a/close! new-in))))
        [S peer [new-in out]]))))

(defn- enqueue! [{:keys [state]} id reply]
  (let [[_ after] (swap-vals! state
                              (fn [s]
                                (if (and (some? (:subject s)) (not (:closed? s)))
                                  (assoc-in s [:pending id] reply)
                                  s)))]
    (when (identical? reply (get-in after [:pending id]))
      (:subject after))))

(defn- wire-result [{:keys [status type message value] :as result} id fn-name]
  (let [data {:request-id id :fn-name fn-name}]
    (cond
      (and (= :ok status) (contains? result :value)) [:ok value]
      (and (= :error status) (keyword? type) (string? message))
      [:error (ex-info message (merge (dissoc result :status :message) data))]
      :else [:error (local-error ::invalid-reply "Invalid RPC reply" data)])))

(defn remote-op
  "An await-op start function for a remote spin. Scope is a peer id, a session,
   or [either world-id]. Mutations are the default."
  ([scope fn-name args] (remote-op scope fn-name args {}))
  ([scope fn-name args {:keys [read-only?]}]
   (fn [resolve reject]
     (let [[target world-id] (if (vector? scope) scope [scope nil])
           session (if (instance? Session target) target (session (get-system-peer) target))
           ms *timeout-ms*
           kind (if read-only? :read :mutation)
           id (random-uuid)
           data {:request-id id :fn-name fn-name}
           cancel (a/chan)
           reply (a/promise-chan)]
       (when-not (valid-timeout? ms)
         (throw (local-error ::invalid-timeout "Invalid RPC deadline" (assoc data :timeout-ms ms))))
       (core/on-cancel! #(a/close! cancel))
       (if-some [subject (when session (enqueue! session id reply))]
         (let [{:keys [closed out]} session
               deadline (a/timeout ms)
               request (assoc (frame session ::invoke id)
                              :subject subject :fn-name fn-name :world-id world-id
                              :arg-map args :kind kind :timeout-ms ms)]
           (a/go
             (let [[tag value]
                   (try
                     (let [[accepted? port] (a/alts! [cancel closed deadline [out request]] :priority true)]
                       (cond
                         (= port cancel) [:ok nil]
                         (= port deadline) [:error (local-error ::timeout "Call expired before dispatch" data)]
                         (not accepted?) [:error (local-error ::disconnected "RPC connection closed before dispatch" data)]
                         :else
                         (let [[result port] (a/alts! [reply cancel closed deadline] :priority true)]
                           (cond
                             (= port reply) (wire-result result id fn-name)
                             (= port cancel)
                             (do (a/put! out (assoc (frame session ::cancel id) :subject subject))
                                 [:ok nil])
                             :else
                             (do
                               (when (= port deadline)
                                 (a/put! out (assoc (frame session ::cancel id) :subject subject)))
                               (wire-result (if (= port closed)
                                              (loss kind ::disconnected "RPC connection closed before the result")
                                              (loss kind ::timeout "RPC call expired after dispatch"))
                                            id fn-name))))))
                     (catch #?(:clj Throwable :cljs :default) error [:error error])
                     (finally (forget! session :pending id)))]
               (if (= tag :ok) (resolve value) (reject value)))))
         (reject (local-error (if (and session (not (:closed? @(:state session))))
                                ::authentication-required
                                ::disconnected)
                              "No active RPC session" data)))))))
