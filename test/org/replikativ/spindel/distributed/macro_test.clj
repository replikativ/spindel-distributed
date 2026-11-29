(ns org.replikativ.spindel.distributed.macro-test
  (:require [clojure.test :refer [deftest is]]
            [is.simm.distributed-scope :as ds]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.macros :refer [defn-spin-remote spin-remote]]
            [org.replikativ.spindel.v2.core :as v2]))

(defn-spin-remote add [scope a b]
  (spin-remote scope [a b] (+ a b)))

(deftest explicit-registration
  (let [id 'org.replikativ.spindel.distributed.macro-test/spin-remote-add-0]
    (is (fn? (get @ds/remote-fn-registry id)))
    (is (thrown-with-msg? Exception #"must be used inside"
                          (spin-remote :peer [] nil)))))

(deftest rejects-implicit-captures
  (binding [*ns* (the-ns 'org.replikativ.spindel.distributed.macro-test)]
    (let [cause (try (macroexpand-1 '(defn-spin-remote bad [peer captured]
                                         (spin-remote peer [] captured)))
                     (catch Exception e (or (ex-cause e) e)))]
      (is (= #{'captured} (:missing (ex-data cause)))))))

(deftest world-routing
  (let [w (v2/world)]
    (try
      (is (identical? w (dist/register-world! :default w)))
      (is (identical? w (dist/get-world nil)))
      (is (some #{:default} (dist/list-worlds)))
      (finally
        (dist/unregister-world! :default)
        (v2/release-world! w)))
    (is (nil? (dist/get-world :default)))))
