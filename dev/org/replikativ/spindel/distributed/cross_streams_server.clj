(ns org.replikativ.spindel.distributed.cross-streams-server
  (:require [clojure.core.async :as a]
            [kabel.http-kit :as http-kit]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [konserve.core :as k]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.cross-runtime-common :as c]
            [org.replikativ.spindel.distributed.integration-test :refer [await-port free-port]]
            [org.replikativ.spindel.distributed.stream-sync :as net]
            [org.replikativ.spindel.streams :as log]
            [superv.async :refer [S]]))

(defn -main [_ ready-file]
  (let [dir (System/getenv "SPINDEL_DURABLE_STORE_DIR")
        config {:backend :file :path (str dir "/origin")
                :id #uuid "86878b53-79ac-484e-82f1-923c65c0cd3d"}
        opts {:sync? true}
        store (if (k/store-exists? config opts)
                (k/connect-store config opts)
                (k/create-store config opts))
        source (log/open! store)
        start (:end (log/snapshot source))
        w (sp/world)
        url (c/url (free-port))
        server (peer/server-peer S (http-kit/create-http-kit-handler! S url c/server-id)
                                 c/server-id (c/rpc-mw (a/chan (a/sliding-buffer 1))))
        [_ out] (get-in @server [:volatile :chans])
        closed (a/chan 1)]
    (try
      (log/append-batch! source (range start (+ start 79)))
      (dist/register-world! :default w)
      (net/register-reader! 'demo/read {:timeline source})
      ;; The client requests the last value only after its replica is ready.
      (dist/register-remote-spin! 'demo/advance
                                  (fn [_] (sp/task (sp/offload #(log/append! source (+ start 79))))))
      (a/sub out ::remote/closed closed)
      (await-port (peer/start server))
      (let [stop (net/publish! server :timeline source)]
        (try
          (spit ready-file (str url "\n"))
          (assert (= c/client-id (:remote (await-port closed 45000))))
          (println "SERVER-OK" start)
          (finally (stop))))
      (finally
        (a/unsub out ::remote/closed closed)
        (await-port (peer/stop server))
        (dist/unregister-world! :default)
        (sp/release-world! w)
        (k/release-store config store opts)))))
