(ns org.replikativ.spindel.distributed.bridge-test
  (:require #?(:clj [clojure.core.async :as a]
               :cljs [cljs.core.async :as a :include-macros true])
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.v2.core :as v2 :include-macros true]
            #?(:clj [clojure.test :refer [deftest is]]
               :cljs [cljs.test :refer-macros [async deftest is]])))

(defn- channel-packet [input]
  (let [w (v2/world)
        h (binding [v2/*world* w]
            (v2/spin (v2/await-op (dist/channel-op input))))
        out (a/promise-chan)]
    (v2/value-async h (fn [v error?] (a/put! out [v error?])))
    {:packet out :stop #(do (v2/release! h) (v2/release-world! w))}))

(defn- check-bridge [check-done]
  (a/go
    (let [error (ex-info "channel failed" {})
          cases [[42 [42 false]] [false [false false]] [nil [nil false]] [error [error true]]]]
      (try
        (doseq [[input expected] cases]
          (let [port (a/chan 1)
                {:keys [packet stop]} (channel-packet port)]
            (try
              (when (some? input) (a/put! port input))
              (a/close! port)
              (let [[result] (a/alts! [packet (a/timeout 3000)])]
                (is (= expected result)))
              (finally (stop)))))
        (finally (check-done))))))

(deftest channels-settle-v2-operations
  #?(:clj (let [done (promise)]
            (check-bridge #(deliver done true))
            (is (= true (deref done 15000 ::timeout))))
     :cljs (async done (check-bridge done))))
