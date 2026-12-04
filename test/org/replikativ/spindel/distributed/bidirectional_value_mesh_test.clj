(ns org.replikativ.spindel.distributed.bidirectional-value-mesh-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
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
            [yggdrasil.convergent :as yc]
            [yggdrasil.convergent.gset :as g]))

(deftest two-peers-prior-writes-converge-via-value-and-nodes
  (let [base (io/file ".internal/distributed" (str "mesh-" (random-uuid)))
        cfg (fn [s] {:backend :file :path (str (io/file base s)) :id (random-uuid)})
        a-cfg (cfg "a")
        b-cfg (cfg "b")
        open #(g/gset "mesh" {:store-config %} {:sync? true})
        a (g/conj (open a-cfg) :a)
        b (g/conj (open b-cfg) :b)
        w (core/world)
        [a-sig b-sig] (binding [core/*world* w] [(core/signal a) (core/signal b)])
        url (c/url (free-port))
        aid (random-uuid)
        a-peer (peer/server-peer S (http-kit/create-http-kit-handler! S url aid)
                                 aid c/mw (durable/wire-middleware (:storage a)))
        b-peer (peer/client-peer S (random-uuid) c/mw (durable/wire-middleware (:storage b)))
        a-ready (promise)
        b-ready (promise)
        mesh-ready (promise)
        union? #(= #{:a :b} (g/elements %))
        a-value (c/when-value a-sig union?)
        b-value (c/when-value b-sig union?)
        opts {:merge-fn yc/-join :sync? true}]
    (try
      (await-port (peer/start a-peer))
      (is (= aid (await-port (remote/connect S b-peer url))))
      (ks/register-store! a-peer :nodes/a (:kv-store a) durable/nodes-only-opts)
      (ks/register-store! b-peer :nodes/b (:kv-store b) durable/nodes-only-opts)
      (await-port (ks/subscribe-store! a-peer :nodes/b (:kv-store a)
                                       (assoc durable/nodes-only-opts :on-complete #(deliver a-ready true))))
      (await-port (ks/subscribe-store! b-peer :nodes/a (:kv-store b)
                                       (assoc durable/nodes-only-opts :on-complete #(deliver b-ready true))))
      (is (= true (deref a-ready 10000 ::timeout)))
      (is (= true (deref b-ready 10000 ::timeout)))
      (ss/sync-signal! a-peer :mesh/value a-sig (assoc opts :owner? true))
      (ss/sync-signal! b-peer :mesh/value b-sig
                       (assoc opts :on-handshake-complete #(deliver mesh-ready %)))
      ;; A converged value can arrive before Kabel has finished the snapshot.
      (is (= :mesh/value (deref mesh-ready 10000 ::timeout)))
      (is (union? (await-port (:port a-value))))
      (is (union? (await-port (:port b-value))))
      (is (union? (open a-cfg)))
      (is (union? (open b-cfg)))
      (finally
        ((:stop a-value))
        ((:stop b-value))
        (await-port (ss/unsync-signal! b-peer :mesh/value b-sig))
        (ss/unsync-signal! a-peer :mesh/value a-sig :owner? true)
        (await-port (ks/unsubscribe-store! b-peer :nodes/a))
        (await-port (ks/unsubscribe-store! a-peer :nodes/b))
        (ks/unregister-store! b-peer :nodes/b)
        (ks/unregister-store! a-peer :nodes/a)
        (peer/disconnect! b-peer)
        (peer/unregister-peer! (:id @b-peer))
        (await-port (peer/stop a-peer))
        (run! core/release! [a-sig b-sig])
        (core/release-world! w)
        (doseq [f (reverse (file-seq base))] (.delete f))))))
