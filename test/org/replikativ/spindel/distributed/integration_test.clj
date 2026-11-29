(ns org.replikativ.spindel.distributed.integration-test
  (:require [clojure.core.async :as a]
            [clojure.test :refer [deftest is testing]]
            [is.simm.distributed-scope :as ds]
            [kabel.http-kit :as http-kit]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.macros :refer [defn-spin-remote]]
            [org.replikativ.spindel.v2.core :as v2]
            [org.replikativ.spindel.v2.rows :as rw]
            [superv.async :refer [S]])
  (:import (java.net ServerSocket)))

(defn await-port
  ([ch] (await-port ch 10000))
  ([ch ms]
   (let [[v port] (a/alts!! [ch (a/timeout ms)] :priority true)]
     (cond
       (not= port ch) (throw (ex-info "Test channel timed out" {:timeout-ms ms}))
       (instance? Throwable v) (throw v)
       :else v))))

(defn free-port []
  (with-open [s (ServerSocket. 0)] (.getLocalPort s)))

(defn- authenticated-remote-middleware [[supervisor peer [in out]]]
  (let [authenticated (a/chan 128 (map #(assoc % :kabel/principal {:sub :test-caller})))]
    (a/pipe in authenticated)
    (ds/remote-middleware [supervisor peer [authenticated out]])))

(defn-spin-remote compute [scope x y]
  (spin-remote scope [x y] (+ x y)))

(defn-spin-remote echo [scope value]
  (spin-remote scope [value] value))

(defn-spin-remote fail-remotely [scope]
  (spin-remote scope [] (throw (ex-info "server failure" {:type ::server-failure}))))

(defn-spin-remote read-world [scope]
  (spin-remote scope [] (v2/get-in-world (v2/current-world) [:name])))

(defn-spin-remote read-principal [scope]
  (spin-remote scope [] (ds/current-principal)))

(defonce ^:private runs (atom {}))

(defn- stalled-op [id]
  (fn [resolve _]
    (let [{:keys [started cancelled]} (get @runs id)]
      (v2/on-cancel! #(do (deliver cancelled true) (resolve nil)))
      (deliver started true))))

(defn-spin-remote stall [scope id]
  (spin-remote scope [id] (v2/await-op (stalled-op id))))

(defn- stalled []
  (let [id (random-uuid)
        state {:id id :started (promise) :cancelled (promise)}]
    (swap! runs assoc id state)
    state))

(defn- result [h]
  (try (v2/value h 10000 ::test-timeout)
       (catch Throwable e e)
       (finally (v2/release! h))))

(defn- observed [h]
  (let [p (promise)]
    (v2/value-async h #(deliver p [%1 %2]))
    p))

;; Same W-REG census used in Spindel's v2 census-test. Count handles explicitly.
(defn- rows [w]
  (let [rows (vals (aget ^objects w rw/W-REG))
        row-type #(aget ^objects % rw/TYPE)
        debtors (filter #(#{rw/T-COMP rw/T-SOURCE rw/T-TASK} (row-type %)) rows)]
    [(frequencies (map row-type rows))
     (reduce + 0 (map #(aget ^objects % rw/HANDLES) debtors))]))

(defn- observed-world []
  (let [census (atom nil)
        w (v2/world {:verify? true :hook (fn [w _] (reset! census (rows w)))})]
    [w census (v2/call-in! w #(rows w))]))

(defn- await-state [state expected]
  (let [done (promise)
        k (random-uuid)
        check #(when (= expected %) (deliver done true))]
    (add-watch state k (fn [_ _ _ value] (check value)))
    (try (check @state)
         (deref done 10000 ::test-timeout)
         (finally (remove-watch state k)))))

(deftest real-websocket-rpc-lifetime
  (let [[server-world server-census server-base] (observed-world)
        [client-world client-census client-base] (observed-world)
        sid (random-uuid)
        cid (random-uuid)
        url (str "ws://127.0.0.1:" (free-port))
        server (peer/server-peer S (http-kit/create-http-kit-handler! S url sid)
                                 sid authenticated-remote-middleware)
        client (peer/client-peer S cid ds/remote-middleware)
        service (remote/serve server {:authorize-fn
                                      (fn [principal f _]
                                        (and (= :test-caller (:sub principal))
                                             (= (namespace f)
                                                "org.replikativ.spindel.distributed.integration-test")))})]
    (try
      (dist/register-world! :default server-world)
      (dist/register-world! :named server-world)
      (v2/assoc-in-world! server-world [:name] :server)
      (dist/set-system-peer! client)
      (await-port (peer/start server))
      (is (= sid (await-port (remote/connect S client url))))
      (binding [v2/*world* client-world]
        (testing "world routing and ordinary and exceptional outcomes"
          (is (= 7 (result (compute sid 3 4))))
          (doseq [value [nil false :org.replikativ.spindel.distributed.core/nil-value]]
            (is (= value (result (echo sid value)))))
          (is (= :server (result (read-world [sid :named]))))
          (is (= {:sub :test-caller} (result (read-principal sid))))
          (is (= :org.replikativ.spindel.distributed.core/unknown-world
                 (:type (ex-data (result (read-world [sid :missing]))))))
          (is (= ::server-failure (:type (ex-data (result (fail-remotely sid))))))
          (is (= :kabel.remote/not-connected
                 (:type (ex-data (result (compute (random-uuid) 1 2)))))))
        (testing "parallel invocations settle once and release their graph rows"
          (let [handles (mapv #(compute sid % 9) (range 80))]
            (try
              (let [outcomes (mapv observed handles)]
                (is (= (mapv #(vector (+ % 9) false) (range 80))
                       (mapv #(deref % 10000 ::test-timeout) outcomes))))
              (finally (run! v2/release! handles)))))
        (testing "caller task cancellation withdraws remote demand"
          (let [{:keys [id started cancelled]} (stalled)
                call (stall sid id)
                h (v2/task (v2/await call))]
            (try
              (is (= true (deref started 10000 ::test-timeout)))
              (v2/cancel-task! h)
              (is (= true (v2/await-joined h 10000 ::test-timeout)))
              (is (v2/cancelled? (try (v2/value h 3000 ::test-timeout) (catch Throwable e e))))
              (is (= true (deref cancelled 10000 ::test-timeout)))
              (finally
                (v2/release! h)
                (v2/release! call)))))
        (testing "an unanswered call has a deadline on both sides"
          (let [{:keys [id started cancelled]} (stalled)
                h (binding [dist/*timeout-ms* 1000] (stall sid id))]
            (is (contains? #{:org.replikativ.spindel.distributed.core/timeout :kabel.remote/timeout}
                           (:type (ex-data (result h)))))
            (is (= true (deref started 10000 ::test-timeout)))
            (is (= true (deref cancelled 10000 ::test-timeout)))))
        (testing "transport disconnect rejects in-flight calls and allows a new connection"
          (let [{:keys [id started cancelled]} (stalled)
                h (binding [dist/*timeout-ms* 2000] (stall sid id))
                p (observed h)]
            (try
              (is (= true (deref started 10000 ::test-timeout)))
              (peer/disconnect! client)
              (let [[e failed?] (deref p 10000 [nil false])]
                (is failed?)
                (is (= :kabel.remote/disconnected (:type (ex-data e)))))
              (is (= true (deref cancelled 10000 ::test-timeout)))
              (is (= sid (await-port (remote/connect S client url))))
              (is (= 3 (result (compute sid 1 2))))
              (peer/disconnect! client)
              (finally (v2/release! h))))))
      (is (= true (await-state server-census server-base)))
      (is (= true (await-state client-census client-base)))
      (is (= true (await-state (var-get #'dist/calls) {})))
      (is (empty? (get-in @client [::remote/state :pending])))
      (finally
        (peer/disconnect! client)
        (peer/unregister-peer! cid)
        ((:stop! service))
        (await-port (peer/stop server))
        (dist/set-system-peer! nil)
        (dist/unregister-world! :default)
        (dist/unregister-world! :named)
        (reset! runs {})
        (doseq [w [server-world client-world]]
          (let [remaining (v2/release-world! w)]
            (is (= true (v2/await-complete w 10000 ::test-timeout)))
            (is (zero? (remaining)))))))
    (is (empty? (dist/list-worlds)))))
