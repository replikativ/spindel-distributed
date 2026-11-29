(ns org.replikativ.spindel.distributed.acceptance-client
  (:require [cljs.core.async :as a :include-macros true]
            [org.replikativ.spindel.distributed.acceptance :as acceptance]))

(defn- report [result]
  (if (= :ok result)
    "CLIENT-OK"
    (str "CLIENT-FAILED " (ex-message result) " " (pr-str (ex-data result)) "\n" (.-stack result))))

(defn -main [url token]
  (a/take! (acceptance/run-client! url token)
           (fn [result]
             (println (report result))
             (js/process.exit (if (= :ok result) 0 1)))))

(defn ^:export run [url token]
  (js/Promise.
   (fn [resolve _reject]
     (a/take! (acceptance/run-client! url token) #(resolve (report %))))))
