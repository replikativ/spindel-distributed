(ns org.replikativ.spindel.distributed.cross-runtime-server
  (:require [clojure.core.async :as a]
            [kabel.http-kit :as http-kit]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.cross-runtime-common :as c]
            [org.replikativ.spindel.distributed.integration-test :refer [await-port free-port]]
            [org.replikativ.spindel.distributed.signal-sync :as ss]
            [org.replikativ.spindel.core :as core]
            [superv.async :refer [S]]))

(defn -main [& [mode ready-file]]
  (let [w (core/world)
        fork? (= "fork" mode)
        signal (binding [core/*world* w] (core/signal #{:jvm}))
        _ (core/assoc-in-world! w [:kind] :root)
        child (when fork? (core/fork! w))
        url (c/url (free-port))
        server (peer/server-peer S (http-kit/create-http-kit-handler! S url c/server-id)
                                 c/server-id (c/rpc-mw (a/chan (a/sliding-buffer 1))))
        [_ bus-out] (get-in @server [:volatile :chans])
        disconnected (a/chan 1)
        subscribed (c/when-value signal #(contains? % :cljs))
        service (remote/serve server)]
    (try
      (dist/register-world! :default w)
      (when child
        (core/assoc-in-world! child [:kind] :fork)
        (dist/register-world! :fork child))
      (a/sub bus-out ::remote/closed disconnected)
      (await-port (peer/start server))
      (c/sync-values! server signal true nil)
      (if ready-file (spit ready-file (str url "\n")) (println "READY" url))
      (flush)
      (assert (= #{:jvm :cljs} (await-port (:port subscribed) 30000)))
      (swap! signal conj :server-confirmed)
      (assert (= c/client-id (:remote (await-port disconnected 30000))))
      (println "SERVER-OK")
      (finally
        ((:stop subscribed))
        (ss/unexport-signal! server c/topic signal)
        (a/unsub bus-out ::remote/closed disconnected)
        ((:stop! service))
        (await-port (peer/stop server))
        (dist/unregister-world! :default)
        (dist/unregister-world! :fork)
        (core/release! signal)
        (when child (core/release-world! child))
        (core/release-world! w)))))
