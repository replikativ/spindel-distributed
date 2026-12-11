(ns org.replikativ.spindel.distributed.cross-runtime-durable-server
  (:require [clojure.core.async :as a]
            [clojure.java.io :as io]
            [kabel.http-kit :as http-kit]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [konserve-sync.core :as ks]
            [org.replikativ.spindel.distributed.cross-runtime-common :as c]
            [org.replikativ.spindel.distributed.cross-runtime-durable-common :as durable]
            [org.replikativ.spindel.distributed.integration-test :refer [await-port free-port]]
            [org.replikativ.spindel.distributed.signal-sync :as ss]
            [org.replikativ.spindel.core :as core]
            [superv.async :refer [S]]
            [yggdrasil.convergent.gset :as g]))

(defn -main [& [_ ready-file]]
  (let [store (-> (g/gset durable/gid
                          {:store-config {:backend :file :path durable/server-path :id (random-uuid)}}
                          {:sync? true})
                  (g/conj :alpha) (g/conj :beta))
        w (core/world)
        signal (binding [core/*world* w] (core/signal store))
        url (c/url (free-port))
        id durable/server-id
        server (peer/server-peer S (http-kit/create-http-kit-handler! S url id)
                                 id c/mw (durable/wire-middleware (:storage store)))
        [_ bus-out] (get-in @server [:volatile :chans])
        disconnected (a/chan 1)]
    (try
      (a/sub bus-out ::remote/closed disconnected)
      (await-port (peer/start server))
      (ks/register-store! server durable/store-topic (:kv-store store) durable/nodes-only-opts)
      (ss/export-signal! server durable/value-topic signal)
      (if ready-file (spit ready-file (str url "\n")) (println "READY" url))
      (assert (= durable/client-id (:remote (await-port disconnected 30000))))
      (println "SERVER-OK")
      (finally
        (a/unsub bus-out ::remote/closed disconnected)
        (ss/unexport-signal! server durable/value-topic signal)
        (ks/unregister-store! server durable/store-topic)
        (await-port (peer/stop server))
        (core/release! signal)
        (core/release-world! w)
        (doseq [f (reverse (file-seq (io/file durable/server-path)))] (.delete f))))))
