(ns org.replikativ.spindel.distributed.acceptance-server
  (:require [clojure.core.async :as a]
            [kabel.auth.jwt :as jwt]
            [kabel.auth.websocket :as auth]
            [kabel.http-kit :as http-kit]
            [kabel.peer :as peer]
            [org.replikativ.spindel.distributed.acceptance :as acceptance]
            [org.replikativ.spindel.distributed.core :as dist]
            [superv.async :refer [S]])
  (:import [java.net ServerSocket]))

(defn await-port
  ([ch] (await-port ch 12000))
  ([ch ms]
   (let [[value port] (a/alts!! [ch (a/timeout ms)] :priority true)]
     (acceptance/check (= ch port) "JVM driver deadline")
     (if (instance? Throwable value) (throw value) value))))

(defn free-port []
  (with-open [s (ServerSocket. 0)] (.getLocalPort s)))

(defn run-server! [ready]
  (let [side (acceptance/side! true)
        url (str "ws://127.0.0.1:" (free-port))
        secret (str (random-uuid) (random-uuid))
        principal (assoc acceptance/client-principal :exp (+ (quot (System/currentTimeMillis) 1000) 300))
        token (jwt/sign-hs256 secret principal)
        server (peer/server-peer S (http-kit/create-http-kit-handler! S url acceptance/server-id)
                                 acceptance/server-id
                                 (acceptance/middleware
                                  side (auth/validate-middleware {:jwt {:secret secret :alg :HS256}})))]
    (try
      (acceptance/attach-owner! side server)
      (await-port (peer/start server))
      (ready url token)
      (let [anonymous (await-port (:anonymous side))]
        (await-port (:closed anonymous))
        (await-port (dist/stop-session! anonymous)))
      (acceptance/check (= :ok (await-port (acceptance/exercise! side (constantly (:sessions side)))
                                           acceptance/exercise-timeout-ms))
                        "JVM-to-client acceptance")
      (println "SERVER-OK")
      (finally
        (acceptance/detach-owner! side server)
        (await-port (peer/stop server))
        (peer/unregister-peer! acceptance/server-id)
        (acceptance/check (= {:rows 0 :worlds 0} (await-port (acceptance/close-side! side)))
                          "server world closed with zero rows and registered worlds")
        (acceptance/check (nil? (dist/get-world :server-world)) "server world deregistered")))))

(defn -main [ready-file]
  (try
    (run-server! (fn [url token] (spit ready-file (str url "\n" token "\n"))))
    (System/exit 0)
    (catch Throwable e
      (.printStackTrace e)
      (System/exit 1))))
