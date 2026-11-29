(ns org.replikativ.spindel.distributed.integration-test
  (:require [clojure.core.async :as a]
            [clojure.test :refer [deftest is]]
            [org.replikativ.spindel.distributed.acceptance :as acceptance]
            [org.replikativ.spindel.distributed.acceptance-server :as server]
            [org.replikativ.spindel.distributed.core :as dist]))

(def await-port server/await-port)
(def free-port server/free-port)

(deftest authenticated-websocket-rpc
  (let [ready (a/promise-chan)
        server (a/thread
                 (try
                   (server/run-server! (fn [url token] (a/put! ready [url token])))
                   :ok
                   (catch Throwable e e)))
        [url token] (await-port ready)]
    (is (= :ok (await-port (acceptance/run-client! url token)
                           (+ acceptance/exercise-timeout-ms 24000))))
    (is (= :ok (await-port server)))
    (is (empty? (dist/list-worlds)))))
