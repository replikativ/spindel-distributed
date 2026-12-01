(ns org.replikativ.spindel.distributed.bidirectional-sync-test
  (:require [clojure.test :refer [deftest is]]
            [clojure.java.io :as io]
            [kabel.http-kit :as http-kit]
            [kabel.peer :as peer]
            [kabel.remote :as remote]
            [org.replikativ.spindel.distributed.cross-runtime-common :as c]
            [org.replikativ.spindel.distributed.integration-test :refer [await-port free-port]]
            [org.replikativ.spindel.distributed.signal-sync :as ss]
            [org.replikativ.spindel.core :as core]
            [superv.async :refer [S]]
            [yggdrasil.convergent :as yc]
            [yggdrasil.convergent.cdvcs :as cd]
            [yggdrasil.convergent.gset :as g]))

(def ^:private topic :signals/convergent)

(defn- await-value [signal pred]
  (let [{:keys [port stop]} (c/when-value signal pred)]
    (try (await-port port) (finally (stop)))))

(defn- on-topic! [peer signal owner? opts]
  (let [ready (promise)]
    (ss/sync-signal! peer topic signal
                     (merge opts {:owner? owner?
                                  :on-handshake-complete #(deliver ready %)}))
    (when-not owner?
      (is (= topic (deref ready 10000 ::timeout))))))

(defn- with-mesh [values f]
  (let [w (core/world)
        signals (binding [core/*world* w] (mapv core/signal values))
        url (c/url (free-port))
        sid (random-uuid)
        hub (peer/server-peer S (http-kit/create-http-kit-handler! S url sid) sid c/mw)
        clients (mapv (fn [_] (peer/client-peer S (random-uuid) c/mw)) (rest values))]
    (try
      (await-port (peer/start hub))
      (doseq [client clients] (is (= sid (await-port (remote/connect S client url)))))
      (f hub clients signals)
      (finally
        (doseq [[client signal] (map vector clients (rest signals))]
          (await-port (ss/unsync-signal! client topic signal))
          (peer/disconnect! client)
          (peer/unregister-peer! (:id @client)))
        (ss/unsync-signal! hub topic (first signals) :owner? true)
        (await-port (peer/stop hub))
        (run! core/release! signals)
        (core/release-world! w)))))

(defn- mem-gset [id]
  (g/gset id {:store-config {:backend :memory :id (random-uuid)}}))

(defn- delta-opts [project]
  {:delta-fn yc/delta-of
   :clear-delta-fn yc/clear-delta
   :apply-delta-fn yc/-apply-delta
   :state-fn project
   :sync? true})

(deftest prior-writes-fan-in-and-live-deltas
  (with-mesh [(g/conj (mem-gset "server") :s0)
              (g/conj (mem-gset "client-a") :a0)
              (mem-gset "client-b")]
    (fn [hub [a-peer b-peer] [server a b :as signals]]
      (let [opts (delta-opts g/elements)]
        (on-topic! hub server true opts)
        (on-topic! a-peer a false opts)
        (on-topic! b-peer b false opts)
        (doseq [signal signals]
          (is (= #{:s0 :a0} (g/elements (await-value signal #(= #{:s0 :a0} (g/elements %))))))))
      (doseq [[signal x] [[server :s1] [a :a1] [b :b1]]]
        (swap! signal g/conj x))
      (let [expected #{:s0 :a0 :s1 :a1 :b1}]
        (doseq [signal signals]
          (let [value (await-value signal #(and (= expected (g/elements %))
                                                (empty? (yc/delta-of %))))]
            (is (= expected (g/elements value)))))))))

(deftest server-export-applies-only-ops
  (with-mesh [nil (mem-gset "subscriber")]
    (fn [hub [client] [s c]]
      (ss/export-signal! hub topic s :delta-fn yc/delta-of :clear-delta-fn yc/clear-delta)
      (let [ready (promise)]
        (ss/subscribe-signal! client topic :atom c :apply-delta-fn yc/-apply-delta
                              :sync? true :on-handshake-complete #(deliver ready %))
        (is (= topic (deref ready 10000 ::timeout))))
      (reset! s (g/conj (mem-gset "publisher") :first))
      (is (= #{:first} (g/elements (await-value c #(= #{:first} (g/elements %))))))
      (swap! s g/conj :second)
      (is (= #{:first :second}
             (g/elements (await-value c #(= #{:first :second} (g/elements %))))))
      (is (empty? (yc/delta-of (core/value s 10000 ::timeout)))))))

(defn- mem-cdvcs [author]
  (cd/cdvcs "doc" {:author author :store-config {:backend :memory :id (random-uuid)}}
            {:sync? true}))

(deftest cdvcs-resolves-on-both-peers
  (with-mesh [(cd/commit (mem-cdvcs "server") "server" [[:assoc :s 1]])
              (cd/commit (mem-cdvcs "client") "client" [[:assoc :c 1]])]
    (fn [hub [client] [s c]]
      (let [frontier (into (cd/heads (core/value s 10000 ::timeout))
                           (cd/heads (core/value c 10000 ::timeout)))
            opts (delta-opts cd/full-delta)]
        (is (= 2 (count frontier)))
        (on-topic! hub s true opts)
        (on-topic! client c false opts)
        (doseq [signal [s c]]
          (is (= frontier (cd/heads (await-value signal #(= frontier (cd/heads %))))))))
      (swap! s #(cd/merge % "server" %))
      (let [resolved (cd/heads (core/value s 10000 ::timeout))]
        (is (= 1 (count resolved)))
        (is (= resolved (cd/heads (await-value c #(= resolved (cd/heads %))))))))))

(deftest durable-gset-persists-after-sync
  (let [base (io/file ".internal/distributed" (str "gsets-" (random-uuid)))
        cfg (fn [id] {:backend :file :path (str (io/file base id)) :id (random-uuid)})
        s-cfg (cfg "server")
        c-cfg (cfg "client")
        open #(g/gset %1 {:store-config %2} {:sync? true})]
    (try
      (with-mesh [(open "server" s-cfg) (open "client" c-cfg)]
        (fn [hub [client] [s c]]
          (let [opts (delta-opts g/elements)]
            (on-topic! hub s true opts)
            (on-topic! client c false opts))
          (swap! s g/conj :s)
          (swap! c g/conj :c)
          (doseq [signal [s c]]
            (let [value (await-value signal #(= #{:s :c} (g/elements %)))]
              (g/flush! value)
              (is (= #{:s :c} (g/elements value)))))))
      (is (= #{:s :c} (g/elements (open "server" s-cfg))))
      (is (= #{:s :c} (g/elements (open "client" c-cfg))))
      (finally (doseq [f (reverse (file-seq base))] (.delete f))))))
