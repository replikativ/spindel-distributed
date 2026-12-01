(ns org.replikativ.spindel.distributed.signal-sync-test
  (:require #?(:clj [clojure.core.async :as a]
               :cljs [cljs.core.async :as a :include-macros true])
            [kabel.pubsub.protocol :as proto]
            [org.replikativ.spindel.distributed.signal-sync :as ss]
            [org.replikativ.spindel.core :as core]
            #?(:clj [clojure.test :refer [deftest is]]
               :cljs [cljs.test :refer-macros [async deftest is]])))

(defn- read-signal [signal]
  (let [out (a/promise-chan)]
    (core/value-async signal #(a/put! out [%1 %2]))
    out))

(defn- check-sync [check-done]
  (let [w (core/world)
        signal (binding [core/*world* w] (core/signal #{:initial}))]
    (a/go
      (try
        (let [seen (atom [])
              calls (atom 0)
              integration-started (a/promise-chan)
              resume (a/promise-chan)
              apply-delta (fn [old delta]
                            (let [first? (= 1 (swap! calls inc))]
                              (fn [resolve _]
                                (if first?
                                  (do (a/put! integration-started true)
                                      (a/take! resume (fn [_] (resolve (into old delta)))))
                                  (resolve (into old delta))))))
              strategy (ss/->SignalSyncStrategy signal #(swap! seen conj %)
                                                nil apply-delta false identity)
              [snapshot] (a/alts! [(proto/-init-client-state strategy) (a/timeout 3000)])
              applied (proto/-apply-publish strategy {:delta #{:remote}})
              [started?] (a/alts! [integration-started (a/timeout 3000)])]
          (is (= #{:initial} (:delta snapshot)))
          (is (= true started?))
          (swap! signal conj :local)
          (a/put! resume true)
          (let [[result] (a/alts! [applied (a/timeout 3000)])
                [[value error?]] (a/alts! [(read-signal signal) (a/timeout 3000)])]
            (is (= {:ok true :changed? true} result))
            (is (false? error?))
            (is (= #{:initial :local :remote} value))
            (is (= [value] @seen))
            (is (= 2 @calls)))
          (let [lww (ss/->SignalSyncStrategy signal nil nil nil true nil)
                [result] (a/alts! [(proto/-apply-handshake-item lww {:value false}) (a/timeout 3000)])
                [packet] (a/alts! [(read-signal signal) (a/timeout 3000)])]
            (is (= {:ok true :changed? true} result))
            (is (= [false false] packet))))
        (finally
          (core/release! signal)
          (core/release-world! w)
          (check-done))))))

(deftest signal-handshake-and-async-merge
  #?(:clj (let [done (promise)]
            (check-sync #(deliver done true))
            (is (= true (deref done 15000 ::timeout))))
     :cljs (async done (check-sync done))))
