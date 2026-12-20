(ns org.replikativ.spindel.distributed.stream-sync-test
  "Long-polled follow reads and endpoint names in the authorization
   context, over a Kabel connection between two peers in this JVM."
  (:require [clojure.core.async :as a]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [is.simm.distributed-scope :as ds]
            [kabel.http-kit :as http-kit]
            [kabel.peer :as peer]
            [kabel.pubsub :as pubsub]
            [kabel.remote :as remote]
            [konserve.core :as k]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.integration-test :refer [await-port free-port]]
            [org.replikativ.spindel.distributed.macros :refer [defn-spin-remote spin-remote]]
            [org.replikativ.spindel.distributed.stream-sync :as net]
            [org.replikativ.spindel.streams :as streams]
            [superv.async :refer [S]]))

(def ^:private principal {:sub "stream-sync-test"})

(defn-spin-remote shout
  "Upper-cases s on the remote peer."
  [scope s]
  (spin-remote scope [s] (str/upper-case s)))

(defn-spin-remote whisper [scope s]
  (spin-remote scope [s] (str/lower-case s)))

(def ^:private allowed
  "A policy written as data: the endpoints a caller may invoke."
  #{`pages `shout})

(defn- mw [sessions authorize]
  (comp (pubsub/make-pubsub-peer-middleware {})
        ds/remote-middleware
        (dist/middleware {:principal-fn (constantly principal)
                          :authorize authorize
                          :on-session #(a/put! sessions %)})))

(defn- open-partition []
  (let [config {:backend :memory :id (random-uuid)}
        store (k/create-store config {:sync? true})]
    (streams/open! store)))

(defn- watches [source]
  (count (.getWatches ^clojure.lang.IRef (:published source))))

(defn- wait-until
  "Polls pred from this host thread until it holds or ms pass."
  [pred ms]
  (let [stop (+ (System/currentTimeMillis) ms)]
    (loop []
      (cond (pred) true
            (< stop (System/currentTimeMillis)) false
            :else (do (Thread/sleep 5) (recur))))))

(defn- outcome
  "Starts (f) in world w; a channel receiving [value error?]."
  [w f]
  (let [out (a/promise-chan)
        h (sp/with-world w (f))]
    (sp/value-async h (fn [v err?] (a/put! out [v err?])))
    [h out]))

(defn- with-peers
  "Runs f with a writer partition served as `pages`/:timeline by a server
   peer and an activated client session on it. :ctxs collects every
   authorization context the server saw."
  [f]
  (let [server-world (sp/world)
        client-world (sp/world)
        source (open-partition)
        ctxs (atom [])
        authorize (fn [ctx] (swap! ctxs conj ctx) (contains? allowed (:endpoint ctx)))
        url (str "ws://127.0.0.1:" (free-port))
        server-id (random-uuid)
        client-id (random-uuid)
        server-sessions (a/chan 4)
        client-sessions (a/chan 4)
        server (peer/server-peer S (http-kit/create-http-kit-handler! S url server-id)
                                 server-id (mw server-sessions authorize))
        client (peer/client-peer S client-id (mw client-sessions (constantly true)))]
    (try
      (dist/register-world! :default server-world)
      (net/register-reader! `pages {:timeline source})
      (await-port (peer/start server))
      (is (= server-id (await-port (remote/connect S client url))))
      (let [session (await-port client-sessions)]
        (dist/activate-session! session principal)
        (f {:source source :session session :server-session (await-port server-sessions)
            :client client :client-world client-world :ctxs ctxs}))
      (finally
        (peer/disconnect! client)
        (peer/unregister-peer! client-id)
        (await-port (peer/stop server))
        (peer/unregister-peer! server-id)
        (dist/unregister-world! :default)
        (sp/release-world! client-world)
        (sp/release-world! server-world)))))

(defn- follow-query [source]
  {:stream (:stream (streams/snapshot source)) :offset (:end (streams/snapshot source)) :limit 32})

(defn- page [w remote query]
  (outcome w #(sp/task (sp/await-op (streams/page-op remote query)))))

(deftest caught-up-read-returns-on-append
  (with-peers
    (fn [{:keys [source session client-world]}]
      (streams/append-batch! source [:a :b :c])
      (let [remote (net/reader session `pages :timeline {:wait-ms 10000})
            [_ out] (page client-world remote (follow-query source))]
        (is (wait-until #(= 1 (watches source)) 5000) "the server holds the read")
        (Thread/sleep 200)
        (is (nil? (a/poll! out)) "no answer before the append")
        (let [t0 (System/currentTimeMillis)]
          (streams/append! source :d)
          (is (= [[[3 :d]] false] (await-port out 5000)))
          (is (< (- (System/currentTimeMillis) t0) 2000) "answered at the append, not at the wait's end"))
        (is (wait-until #(zero? (watches source)) 2000))))))

(deftest caught-up-read-returns-empty-after-wait
  (with-peers
    (fn [{:keys [source session client-world]}]
      (streams/append! source :a)
      (let [remote (net/reader session `pages :timeline {:wait-ms 600})
            t0 (System/currentTimeMillis)
            [_ out] (page client-world remote (follow-query source))]
        (is (= [[] false] (await-port out 5000)))
        (is (<= 600 (- (System/currentTimeMillis) t0) 4000))
        (is (wait-until #(zero? (watches source)) 2000) "the timeout removes the watch")))))

(deftest reads-without-wait-or-with-end-answer-at-once
  (with-peers
    (fn [{:keys [source session client-world]}]
      (streams/append! source :a)
      (testing "no :wait-ms"
        (let [t0 (System/currentTimeMillis)
              [_ out] (page client-world (net/reader session `pages :timeline) (follow-query source))]
          (is (= [[] false] (await-port out 5000)))
          (is (< (- (System/currentTimeMillis) t0) 1000))))
      (testing "a bounded read is never held"
        (let [{:keys [stream end]} (streams/snapshot source)
              t0 (System/currentTimeMillis)
              [_ out] (page client-world (net/reader session `pages :timeline {:wait-ms 10000})
                            {:stream stream :offset end :end end :limit 32})]
          (is (= [[] false] (await-port out 5000)))
          (is (< (- (System/currentTimeMillis) t0) 1000)))))))

(deftest wait-ends-before-the-rpc-deadline
  (with-peers
    (fn [{:keys [source session client-world]}]
      (streams/append! source :a)
      (let [remote (net/reader session `pages :timeline {:wait-ms 20000})
            t0 (System/currentTimeMillis)
            [_ out] (binding [dist/*timeout-ms* 2000]
                      (page client-world remote (follow-query source)))]
        (is (= [[] false] (await-port out 5000)) "an empty page, not an RPC timeout")
        (is (<= 1000 (- (System/currentTimeMillis) t0) 1900))))))

(deftest append-racing-the-registration-is-not-lost
  (let [w (sp/world)
        source (open-partition)]
    (try
      (dist/register-world! :default w)
      (net/register-reader! `pages {:timeline source})
      (let [factory (get @@#'dist/factories `pages)
            stream (:stream (streams/snapshot source))]
        (testing "an append between the empty read and the watch"
          (let [offset (:end (streams/snapshot source))
                op (#'net/appended-op (:published source) offset 10000)]
            (streams/append! source :late)
            (let [[_ out] (outcome w #(sp/task (sp/await-op op)))]
              (is (= [true false] (await-port out 1000))))))
        (testing "appends concurrent with the request"
          (dotimes [i 200]
            (let [offset (:end (streams/snapshot source))
                  go (java.util.concurrent.CountDownLatch. 1)
                  writer (future (.await go) (streams/append! source i))
                  [_ out] (outcome w #(do (.countDown go)
                                          (factory {:topic :timeline :op :page :wait-ms 10000
                                                    :query {:stream stream :offset offset :limit 32}})))]
              @writer
              (is (= [[[offset i]] false] (await-port out 2000)) (str "iteration " i)))))
        (is (wait-until #(zero? (watches source)) 2000)))
      (finally
        (dist/unregister-world! :default)
        (sp/release-world! w)))))

(deftest cancelled-read-is-released
  (with-peers
    (fn [{:keys [source session server-session client-world]}]
      (streams/append! source :a)
      (let [remote (net/reader session `pages :timeline {:wait-ms 20000})
            [h _] (page client-world remote (follow-query source))]
        (is (wait-until #(= 1 (watches source)) 5000))
        (sp/cancel-task! h)
        (is (wait-until #(zero? (watches source)) 2000) "the watch is removed")
        (is (wait-until #(zero? (:incoming (dist/session-status server-session))) 2000)
            "the server task ended")))))

(deftest disconnected-read-is-released
  (with-peers
    (fn [{:keys [source session server-session client client-world]}]
      (streams/append! source :a)
      (let [remote (net/reader session `pages :timeline {:wait-ms 20000})
            [_ out] (page client-world remote (follow-query source))]
        (is (wait-until #(= 1 (watches source)) 5000))
        (peer/disconnect! client)
        (is (wait-until #(zero? (watches source)) 5000) "the watch is removed")
        (is (wait-until #(:closed? (dist/session-status server-session)) 5000))
        (let [[v err?] (await-port out 5000)]
          (is err?)
          (is (= ::dist/disconnected (:type (ex-data v)))))))))

(deftest authorization-names-the-endpoint
  (with-peers
    (fn [{:keys [session client-world ctxs]}]
      (is (= "Upper-cases s on the remote peer." (:doc (meta #'shout))))
      (is (= ["HI" false] (await-port (second (outcome client-world #(shout session "hi"))) 5000)))
      (let [ctx (last @ctxs)]
        (is (= `shout (:endpoint ctx)))
        (is (= `spin-remote-shout-0 (:fn-name ctx))))
      (testing "an endpoint the data policy leaves out is refused"
        (let [[v err?] (await-port (second (outcome client-world #(whisper session "HI"))) 5000)]
          (is err?)
          (is (= ::dist/not-authorized (:type (ex-data v))))
          (is (= `whisper (:endpoint (last @ctxs))))))
      (testing "register-remote-spin! without an endpoint names the wire name"
        (await-port (second (outcome client-world
                                     #(sp/task (sp/await-op (dist/remote-op session `pages {:op :snapshot :topic :timeline}
                                                                            {:read-only? true}))))) 5000)
        (is (= `pages (:endpoint (last @ctxs)) (:fn-name (last @ctxs))))))))
