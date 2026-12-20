(ns org.replikativ.spindel.distributed.macro-test
  (:require [clojure.test :refer [deftest is]]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.macros :refer [defn-spin-remote spin-remote]]
            [org.replikativ.spindel.core :as core]))

(defn-spin-remote add [scope a b]
  (spin-remote scope [a b] (+ a b)))

(defn-spin-remote documented
  "Adds one."
  [scope a]
  (spin-remote scope [a] (inc a)))

(deftest docstring-and-endpoint-name
  (is (= "Adds one." (:doc (meta #'documented))))
  (is (= 'org.replikativ.spindel.distributed.macro-test/documented
         (get @@#'dist/endpoints 'org.replikativ.spindel.distributed.macro-test/spin-remote-documented-0)))
  (is (= 'org.replikativ.spindel.distributed.macro-test/add
         (get @@#'dist/endpoints 'org.replikativ.spindel.distributed.macro-test/spin-remote-add-0))))

(deftest explicit-registration
  (is (thrown-with-msg? Exception #"must be used inside"
                        (spin-remote :peer [] nil))))

(deftest rejects-implicit-captures
  (binding [*ns* (the-ns 'org.replikativ.spindel.distributed.macro-test)]
    (let [cause (try (macroexpand-1 '(defn-spin-remote bad [peer captured]
                                       (spin-remote peer [] captured)))
                     (catch Exception e (or (ex-cause e) e)))]
      (is (= #{'captured} (:missing (ex-data cause)))))))

(deftest world-routing
  (let [w (core/world)]
    (try
      (is (identical? w (dist/register-world! :default w)))
      (is (identical? w (dist/get-world nil)))
      (is (some #{:default} (dist/list-worlds)))
      (finally
        (dist/unregister-world! :default)
        (core/release-world! w)))
    (is (nil? (dist/get-world :default)))))
