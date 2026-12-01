(ns org.replikativ.spindel.distributed.acceptance
  (:require #?(:clj [clojure.core.async :as a]
               :cljs [cljs.core.async :as a :include-macros true])
            [is.simm.distributed-scope :as ds]
            [kabel.auth.websocket :as auth]
            [kabel.peer :as peer]
            [kabel.pubsub :as pubsub]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.macros :refer [defn-spin-remote] :include-macros true]
            [org.replikativ.spindel.distributed.signal-sync :as ss]
            [org.replikativ.spindel.core :as core :include-macros true]
            [org.replikativ.spindel.diagnostics :as diag]
            [superv.async :refer [S]])
  #?(:cljs (:require-macros [org.replikativ.spindel.distributed.acceptance :refer [take!]])))

(defn check [pass? label]
  (when-not pass?
    (throw (ex-info (str "Acceptance failed: " label) {:check label}))))

(defn error? [v]
  (instance? #?(:clj Throwable :cljs js/Error) v))

;; The exercise budget covers both epochs and the churn in between. Keep
;; individual channel observations bounded independently.
(def exercise-timeout-ms 60000)

#?(:clj
   (defmacro take! [ch & [timeout-ms]]
     `(let [ch# ~ch
            [result# port#] (~'a/alts! [ch# (~'a/timeout ~(or timeout-ms 12000))] :priority true)]
        (check (= ch# port#) ~(str "deadline waiting for " ch))
        (if (error? result#) (throw result#) result#))))

(defn- packet! [port value]
  (a/put! port value)
  port)

(def server-id #uuid "a027fbfc-66ac-4d89-a06f-a08515796b73")
(def client-id #uuid "b37d105e-6ccc-41a7-b306-3411611fc489")
(def anonymous-id #uuid "c450903f-d0f5-4879-897c-06c0a9dac08e")
(def server-principal {:sub "fixture-server" :role "server"})
(def client-principal {:sub "fixture-client" :role "member"})

(defn- counts [snapshot]
  (check (some? (:rows-by-kind snapshot)) "verification row counts are available")
  (select-keys snapshot [:worlds :watches :rows-by-kind]))

(defn census [w]
  ;; A host item, ordered after the world's earlier ingress.
  (counts (core/host-call! w #(diag/census w))))

(defonce ^:private fixtures (atom {}))

(defn- event [side key]
  (let [fresh (a/promise-chan)]
    (get (swap! (:events side) #(if (contains? % key) % (assoc % key fresh))) key)))

(defn- mark! [side key value]
  (packet! (event side key) value))

(defn- owner-topic [world-id]
  (keyword "acceptance" (name world-id)))

(defn side! [server?]
  (let [w (core/world {:verify-rows? true})
        id (if server? :server-world :client-world)
        side {:world w :world-id id :peer-id (if server? server-id client-id)
              :remote-id (if server? client-id server-id)
              :remote-world (if server? :client-world :server-world)
              :principal (if server? server-principal client-principal)
              :server? server? :events (atom {}) :sessions (a/chan 8)
              :anonymous (a/promise-chan) :wire-epoch (atom nil) :saved-result (atom nil)
              :mutations (atom 0) :unexpected-bodies (atom 0) :run-live? (atom true)
              :source (core/signal w 1) :replica (core/signal w nil)
              :updates (atom []) :handshakes (atom 0)}]
    (core/assoc-in-world! w [:fixture] id)
    (dist/register-world! id w)
    (swap! fixtures assoc id side)
    (assoc side :baseline (census w))))

(defn close-side! [{:keys [world world-id source replica]}]
  (swap! fixtures dissoc world-id)
  (dist/unregister-world! world-id)
  (core/release! source)
  (core/release! replica)
  (let [complete (a/promise-chan)]
    (core/release-world! world)
    (core/on-complete world
                      #(let [{:keys [worlds rows-by-kind]} (counts (diag/census world))]
                         (a/put! complete {:rows (dec (reduce + 0 (vals rows-by-kind)))
                                           :worlds worlds})))
    complete))

(defn- fixture []
  (get @fixtures (core/get-in-world (core/current-world) [:fixture])))

(defn- parked-op [side id]
  (fn [resolve _]
    (core/on-cancel! #(do
                        (mark! side [id :cancelling] true)
                        (a/take! (event side [id :cleanup]) (fn [_] (resolve nil)))))
    (mark! side [id :started] true)
    (a/take! (event side [id :finish]) (fn [value] (when (some? value) (resolve value))))))

(defn- parked [side id]
  ;; The channel used by the operation's normal completion is also closed when
  ;; cancellation starts, so the fixture leaves no parked test takes.
  (let [op (parked-op side id)]
    (fn [resolve reject]
      (core/on-cancel! #(a/close! (event side [id :finish])))
      (op resolve reject))))

(defn-spin-remote query [scope mode id value]
  ^:read-only
  (spin-remote scope [mode id value]
               (case mode
                 :identity (do (core/await-op (dist/channel-op (packet! (a/promise-chan) true)))
                               {:principal (ds/current-principal)
                                :session (dist/current-session)
                                :world (core/get-in-world (core/current-world) [:fixture])})
                 :echo value
                 :error (throw (ex-info "Private server error" {:type ::body-broke :private "secret"}))
                 (:park :stale) (core/await-op (parked (fixture) id))
                 (do (swap! (:unexpected-bodies (fixture)) inc)
                     (throw (ex-info "Fixture entered a denied or cancelled body" {:type ::unexpected-body}))))))

(defn-spin-remote mutate [scope id]
  (spin-remote scope [id]
               (let [side (fixture)]
                 (swap! (:mutations side) inc)
                 (core/await-op (parked side id)))))

(defn-spin-remote control [scope id op]
  ^:read-only
  (spin-remote scope [id op]
               (let [side (fixture)]
                 (case op
                   (:started :authorizing :cancelling)
                   (core/await-op (dist/channel-op (event side [id op])))
                   :finish (do (mark! side [id :finish] :fresh-result) true)
                   :cleanup (do (mark! side [id :cleanup] true) true)
                   :auth-allowed (do (mark! side [id :auth-decision] true) true)
                   :mutations @(:mutations side)
                   :run-live @(:run-live? side)))))

(defn-spin-remote cancel-run [scope room-id run-id]
  (spin-remote scope [room-id run-id]
               (reset! (:run-live? (fixture)) false)))

(defn- authorize [side {:keys [fn-name arg-map]}]
  (case (name fn-name)
    "spin-remote-query-0" (case (:mode arg-map)
                            :deny false
                            :auth-wait (do (mark! side [(:id arg-map) :authorizing] true)
                                           (event side [(:id arg-map) :auth-decision]))
                            true)
    "spin-remote-cancel-run-0" (= {:room-id :allowed-room :run-id :fixture-run} arg-map)
    ("spin-remote-control-0" "spin-remote-mutate-0") true
    false))

(defn- wire-fixture [side]
  (fn [[_ _ [in out] :as connection]]
    (let [forward (a/chan)]
      (a/go-loop []
        (if-let [msg (a/<! in)]
          (do
            (case (:type msg)
              ::dist/result (when (= :initial @(:wire-epoch side))
                              (reset! (:saved-result side) msg))
              ::dist/invoke (when (= :stale (get-in msg [:arg-map :mode]))
                              (a/>! out {:type ::inject :request-id (:request-id msg)}))
              nil)
            (if (= ::inject (:type msg))
              (do
                (a/>! forward (assoc @(:saved-result side) :request-id (:request-id msg)
                                     :result {:status :ok :value :stale-result}))
                (a/>! forward {:type ::barrier :at :injected}))
              (a/>! forward msg))
            (recur))
          (a/close! forward)))
      (assoc connection 2 [forward out]))))

(defn- barriers [side]
  (fn [[_ _ [in _] :as connection]]
    (let [forward (a/chan)]
      (a/go-loop []
        (if-let [msg (a/<! in)]
          (do
            (if (= ::barrier (:type msg))
              (mark! side [:barrier (:at msg)] true)
              (a/>! forward msg))
            (recur))
          (a/close! forward)))
      (assoc-in connection [2 0] forward))))

(defn middleware
  "The JVM validates the client JWT. The test client trusts its configured
   loopback authority and assigns that principal on inbound frames."
  [side socket-auth]
  (comp (barriers side)
        (pubsub/make-pubsub-peer-middleware
         {:authorize (fn [{:keys [principal]}]
                       (or (not (:server? side)) (= (:sub client-principal) (:sub principal))))})
        (dist/middleware
         {:on-session (fn [s]
                        (if (= anonymous-id (:remote-id s))
                          (packet! (:anonymous side) s)
                          (packet! (:sessions side) s)))
          :authorize #(authorize side %)
          :principal-fn (if (:server? side) :kabel/principal (constantly server-principal))
          :encode-error (fn [_ error]
                          {:message (ex-message error)
                           :remote-type (:type (ex-data error))})})
        (wire-fixture side)
        socket-auth))

(defn- observe! [h]
  (let [out (a/promise-chan)
        n (atom 0)
        stop (core/value-async h (fn [v error?]
                                   (swap! n inc)
                                   (packet! out [v error?])))]
    {:result out :count n :stop stop :handle h}))

(defn- settle! [{:keys [result handle count stop]}]
  (a/go
    (try
      (let [answer (take! result)]
        (check (= 1 @count) "exactly one result")
        answer)
      (catch #?(:clj Throwable :cljs :default) e e)
      (finally
        (stop)
        (core/release! handle)))))

(defn- call! [w f & args]
  (binding [core/*world* w] (settle! (observe! (apply f args)))))

(defn- expect-error [type [value failed?]]
  (check (and failed? (= type (:type (ex-data value))))
         (str "expected " type ", received " (pr-str (ex-data value))))
  (ex-data value))

(defn- joined [task]
  (let [done (a/chan)]
    (core/on-joined task #(a/close! done))
    done))

(defn- session-state [session ready?]
  (let [port (a/promise-chan)
        state (:state session)
        key (random-uuid)
        report #(when (ready? %) (packet! port true))]
    (add-watch state key (fn [_ _ _ value] (report value)))
    (report @state)
    (a/go (try (take! port)
               (catch #?(:clj Throwable :cljs :default) e e)
               (finally (remove-watch state key))))))

(defn before-dispatch! [w]
  (a/go
    (let [in (a/chan 1)
          out (a/chan)
          ready (a/promise-chan)
          local-peer (atom {:id (random-uuid)})]
      (try
        ((dist/middleware {:on-session #(packet! ready %)}) [S local-peer [in out]])
        (check (= ::dist/hello (:type (take! out))) "hello before blocking dispatch")
        (a/>! in {:type ::dist/hello :peer-id server-id :epoch (random-uuid)})
        (let [session (dist/activate-session! (take! ready) client-principal)
              task (binding [core/*world* w]
                     (core/task (core/await-op (dist/remote-op session 'fixture/blocked {}))))]
          (try
            (take! (session-state session #(seq (:pending %))))
            (core/cancel-task! task)
            (take! (joined task))
            (check (nil? (a/poll! out)) "withdrawal before dispatch sends no frame")
            (take! (dist/stop-session! session))
            (expect-error ::dist/disconnected (take! (call! w query session :echo nil nil)))
            (check (= 0 (:pending (dist/session-status session))) "blocked session drained")
            (finally (core/release! task))))
        true
        (catch #?(:clj Throwable :cljs :default) e e)
        (finally
          (a/close! in)
          (a/close! out))))))

(defn- disconnect-check [kind result]
  (expect-error (if (= :read kind) ::dist/disconnected ::dist/commit-unknown) result))

(defn- barrier! [side session phase]
  (a/go
    (try
      (let [arrival (event side [:barrier phase])
            out (:out session)]
        ;; The dialing side owns disconnect. It waits for the JVM to observe
        ;; its readiness before the JVM acknowledges the barrier.
        (when (:server? side) (take! arrival))
        (let [[sent? port] (a/alts! [[out {:type ::barrier :at phase}] (a/timeout 12000)])]
          (check (and (= out port) sent?) (str "send barrier " phase)))
        (when-not (:server? side) (take! arrival))
        true)
      (catch #?(:clj Throwable :cljs :default) e e))))

(defn attach-owner! [side peer]
  (ss/export-signal! peer (owner-topic (:world-id side)) (:source side)))

(defn detach-owner! [side peer]
  (ss/unexport-signal! peer (owner-topic (:world-id side)) (:source side)))

(defn handle-snapshot [h]
  (let [p (a/promise-chan)]
    (core/value-async h (fn [v failed?] (packet! p (if failed? v [v]))))
    (a/go
      (try (first (take! p))
           (catch #?(:clj Throwable :cljs :default) e e)))))

(defn- subscribe! [side session n]
  (let [topic (owner-topic (:remote-world side))
        ready (a/promise-chan)
        on-update (fn [value]
                    (swap! (:updates side) conj value)
                    (mark! side [:replica value] true))
        on-ready (fn [t]
                   (swap! (:handshakes side) inc)
                   (packet! ready t))]
    (dotimes [_ 2]
      (ss/subscribe-session-signal! session topic (:replica side)
                                    :on-update on-update
                                    :on-handshake-complete on-ready))
    (a/go
      (try
        (check (= topic (take! ready)) "signal handshake completed")
        (check (= n (take! (handle-snapshot (:replica side)))) "replica resumed with current snapshot")
        (check (= n @(:handshakes side)) "one handshake per epoch")
        true
        (catch #?(:clj Throwable :cljs :default) e e)))))

(defn- before-reconnect! [side session]
  (a/go
    (try
      (let [{:keys [world remote-world]} side
            scope [session remote-world]
            expected (:principal side)
            [id failed?] (take! (call! world query scope :identity nil nil))]
        (check (and (not failed?) (= expected (select-keys (:principal id) (keys expected))) (= remote-world (:world id))
                    (= {:principal (:principal id) :peer-id (:peer-id side) :epoch (:local-epoch session)}
                       (:session id))) (str "verified identity and named world after suspension "
                                            (pr-str (if failed? [(ex-message id) (ex-data id)] id))))
        (doseq [v [nil false :ok]]
          (check (= [v false] (take! (call! world query scope :echo nil v))) "wire value"))
        (expect-error ::dist/unknown-world (take! (call! world query [session :missing] :echo nil nil)))
        (expect-error ::dist/not-authorized (take! (call! world query scope :deny nil nil)))
        (check (= ::body-broke
                  (:remote-type (expect-error ::dist/remote-error (take! (call! world query scope :error nil nil)))))
               "structured remote failure")
        ;; Bypass the public activation API to exercise the wire subject check.
        (let [rid (random-uuid)
              reply (a/promise-chan)]
          (swap! (:state session) assoc-in [:pending rid] reply)
          (try
            (a/>! (:out session) {:type ::dist/invoke :request-id rid
                                  :from (:local-epoch session) :to (:remote-epoch session)
                                  :fn-name 'org.replikativ.spindel.distributed.acceptance/spin-remote-query-0
                                  :world-id remote-world :subject "different-user" :kind :read
                                  :timeout-ms 2000 :arg-map {:mode :echo :value true :kabel/principal {:sub "different-user"}}})
            (check (= ::dist/wrong-principal (:type (take! reply))) "wrong subject rejected")
            (finally (swap! (:state session) update :pending dissoc rid))))
        (doseq [[mode stage] [[:auth-wait :authorizing] [:park :started]]]
          (let [id (random-uuid)
                h (binding [core/*world* world] (query scope mode id nil))
                task (binding [core/*world* world] (core/task (core/await h)))]
            (try
              (check (= [true false] (take! (call! world control scope id stage))) "call parked before withdrawal")
              (core/cancel-task! task)
              (take! (joined task))
              ;; The task's join does not cover the call: h is a computation,
              ;; cancelled when it lost the task's demand, and its cancel frame
              ;; is sent asynchronously. The frame is queued before the call
              ;; leaves the pending table, so later frames reach the receiver
              ;; after it.
              (take! (session-state session #(empty? (:pending %))))
              (if (= mode :park)
                (do
                  (check (= [true false] (take! (call! world control scope id :cancelling)))
                         "receiver cancellation acknowledged by resource")
                  (check (= [true false] (take! (call! world control scope id :run-live)))
                         "withdrawing an RPC preserves the application Run")
                  (check (= [true false] (take! (call! world control scope id :cleanup))) "release delayed join"))
                (check (= [true false] (take! (call! world control scope id :auth-allowed)))
                       "authorization completion after withdrawal"))
              (finally
                (core/release! task)
                (core/release! h)))))
        (expect-error ::dist/not-authorized (take! (call! world cancel-run scope :other-room :fixture-run)))
        (check (= [false false] (take! (call! world cancel-run scope :allowed-room :fixture-run)))
               "separately authorized Run cancellation")
        true)
      (catch #?(:clj Throwable :cljs :default) e e))))

(defn- wait-pubsub-retired [peer topic]
  (let [p (a/promise-chan)
        key (random-uuid)
        check #(when-not (pubsub/subscription peer topic) (packet! p true))]
    (add-watch peer key (fn [& _] (check)))
    (check)
    (a/go
      (try (take! p)
           (catch #?(:clj Throwable :cljs :default) e e)
           (finally (remove-watch peer key))))))

(defn- initial! [side session]
  (let [{:keys [world remote-world source server?]} side
        scope [session remote-world]
        read-id :disconnect-read
        mutation-id :disconnect-mutation]
    (a/go
      (try
        (take! (subscribe! side session 1))
        (take! (before-reconnect! side session) exercise-timeout-ms)
        (let [read (binding [core/*world* world] (observe! (query scope :park read-id nil)))
              write (binding [core/*world* world] (observe! (mutate scope mutation-id)))]
          (try
            (doseq [id [read-id mutation-id]]
              (check (= [true false] (take! (call! world control scope id :started))) "request started before disconnect"))
            (take! (barrier! side session :disconnect))
            (when-not server? (peer/disconnect! (:peer session)))
            (disconnect-check :read (take! (settle! read)))
            (let [outcome (disconnect-check :mutation (take! (settle! write)))]
              (check (= ::dist/disconnected (:cause outcome)) "disconnect caused commit uncertainty"))
            (doseq [id [read-id mutation-id]]
              (take! (event side [id :cancelling])))
            (let [[_ port] (a/alts! [(:done session)] :default :open)]
              (check (= :default port) "session drain waits for remote task join"))
            (doseq [id [read-id mutation-id]]
              (mark! side [id :cleanup] true))
            (take! (dist/stop-session! session))
            (take! (dist/stop-session! session))
            (check (= {:active? false :closed? true :pending 0 :incoming 0}
                      (dist/session-status session)) "old epoch has zero handlers")
            (core/write! source 2)
            true
            (finally
              (doseq [id [read-id mutation-id]] (mark! side [id :cleanup] true))
              (core/release! (:handle read))
              (core/release! (:handle write)))))
        (catch #?(:clj Throwable :cljs :default) e e)))))

(defn- replacement! [side session]
  (a/go
    (try
      (let [{:keys [world remote-world source server?]} side
            scope [session remote-world]
            id (random-uuid)]
        (when-not server?
          (check (= [:routed false] (take! (call! world query [server-id remote-world] :echo nil :routed)))
                 "designated peer routes to the replacement epoch"))
        (take! (barrier! side session :replica-resume))
        (take! (subscribe! side session 2))
        (take! (barrier! side session :publish))
        (core/write! source 3)
        (take! (event side [:replica 3]))
        (check (= [1 2 3] @(:updates side)) "replica received one update per version")
        (check (= [1 false] (take! (call! world control scope nil :mutations))) "lost mutation committed once")
        (let [stale-test (binding [core/*world* world] (observe! (query scope :stale id nil)))]
          (try
            (take! (event side [:barrier :injected]))
            (check (nil? (a/poll! (:result stale-test))) "old epoch reply with new request id ignored")
            (check (= [true false] (take! (call! world control scope id :finish))) "release replacement call")
            (check (= [:fresh-result false] (take! (settle! stale-test))) "current epoch result won")
            (finally (core/release! (:handle stale-test)))))
        (let [calls (binding [core/*world* world]
                      (mapv #(observe! (query scope :echo nil %)) (range 32)))]
          (try
            (doseq [[i call] (map-indexed vector calls)]
              (check (= [i false] (take! (settle! call))) "parallel request settled exactly once"))
            (finally (doseq [call calls] (core/release! (:handle call))))))
        (take! (barrier! side session :finished))
        (when-not server? (peer/disconnect! (:peer session)))
        (take! (:closed session))
        (take! (dist/stop-session! session))
        (take! (wait-pubsub-retired (:peer session) (owner-topic remote-world)))
        (check (= {:active? false :closed? true :pending 0 :incoming 0}
                  (dist/session-status session)) "replacement epoch has zero handlers")
        (check (nil? (dist/session (:peer session) (:remote-id session))) "retired route was removed")
        (check (zero? @(:unexpected-bodies side)) "denied and withdrawn calls never entered their bodies")
        (check (= (:baseline side) (census world)) "world, watch and registered-row census after churn")
        true)
      (catch #?(:clj Throwable :cljs :default) e e))))

(defn exercise! [side next-session]
  (a/go
    (try
      (take! (before-dispatch! (:world side)) exercise-timeout-ms)
      (reset! (:wire-epoch side) :initial)
      (let [old (take! (next-session))]
        (check (= (:sub (if (:server? side) client-principal server-principal))
                  (:sub (:remote-principal old))) "authenticated principal on hello")
        (dist/activate-session! old (:principal side))
        (take! (initial! side old) exercise-timeout-ms)
        (reset! (:wire-epoch side) :replacement)
        (let [fresh (take! (next-session))]
          (dist/activate-session! fresh (:principal side))
          (take! (dist/stop-session! old))
          (check (identical? fresh (dist/session (:peer fresh) (:remote-id fresh)))
                 "stale teardown leaves the replacement route active")
          (check (and (not= (:local-epoch old) (:local-epoch fresh))
                      (not= (:remote-epoch old) (:remote-epoch fresh)))
                 "replacement negotiated new epochs")
          (take! (replacement! side fresh) exercise-timeout-ms)))
      :ok
      (catch #?(:clj Throwable :cljs :default) e e))))

(defn client-dialer [side url token]
  (let [clients (atom [])]
    {:clients clients
     :dial (fn []
             (a/go
               (try
                 (let [auth-result (a/promise-chan)
                       client (peer/client-peer
                               S client-id
                               (middleware side
                                           (auth/authenticate-middleware
                                            {:token token
                                             :on-auth #(packet! auth-result %)
                                             :on-error #(packet! auth-result (ex-info "JWT rejected" %))})))]
                   (swap! clients conj client)
                   (attach-owner! side client)
                   (take! (peer/connect S client url))
                   (check (= (:sub client-principal) (:sub (take! auth-result))) "client JWT authenticated")
                   (dist/set-system-peer! client)
                   (take! (:sessions side)))
                 (catch #?(:clj Throwable :cljs :default) e e))))}))

(defn- anonymous-call! [side url]
  (let [sessions (a/promise-chan)
        p (peer/client-peer S anonymous-id (dist/middleware {:on-session #(packet! sessions %)}))]
    (a/go
      (try
        (take! (peer/connect S p url))
        (let [s (dist/activate-session! (take! sessions) client-principal)]
          (expect-error ::dist/authentication-required
                        (take! (call! (:world side) query [s :server-world] :echo nil nil)))
          (take! (dist/stop-session! s))
          true)
        (catch #?(:clj Throwable :cljs :default) e e)
        (finally
          (peer/disconnect! p)
          (peer/unregister-peer! anonymous-id))))))

(defn run-client! [url token]
  (let [side (side! false)
        {:keys [clients dial]} (client-dialer side url token)]
    (a/go
      (let [result (try
                     (take! (anonymous-call! side url))
                     (take! (exercise! side dial) exercise-timeout-ms)
                     (catch #?(:clj Throwable :cljs :default) e e))]
        (doseq [p @clients]
          (detach-owner! side p)
          (peer/disconnect! p))
        (peer/unregister-peer! client-id)
        (dist/set-system-peer! nil)
        (try
          (check (= {:rows 0 :worlds 0} (take! (close-side! side)))
                 "client world closed with zero rows and registered worlds")
          (check (nil? (dist/get-world :client-world)) "client world deregistered")
          result
          (catch #?(:clj Throwable :cljs :default) e e))))))
