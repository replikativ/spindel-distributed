(ns org.replikativ.spindel.distributed.cross-runtime-common
  (:require #?(:clj [clojure.core.async :as a]
               :cljs [cljs.core.async :as a :include-macros true])
            [is.simm.distributed-scope :as ds]
            [org.replikativ.spindel.distributed.core :as dist]
            [kabel.pubsub :as pubsub]
            [org.replikativ.spindel.distributed.macros :refer [defn-spin-remote] :include-macros true]
            [org.replikativ.spindel.distributed.signal-sync :as ss]
            [org.replikativ.spindel.core :as core :include-macros true]))

(def server-id #uuid "cccccccc-0000-0000-0000-000000000001")
(def client-id #uuid "cccccccc-0000-0000-0000-000000000002")
(def topic :cross-runtime/values)

(def mw (comp (pubsub/make-pubsub-peer-middleware {}) ds/remote-middleware))

(def smoke-principal {:sub "smoke-test"})

(defn rpc-mw [sessions]
  (comp (pubsub/make-pubsub-peer-middleware {})
        ds/remote-middleware
        (dist/middleware {:principal-fn (constantly smoke-principal)
                          :authorize (constantly true)
                          :on-session #(a/put! sessions %)})))

(defn sync-values! [peer signal owner? on-ready]
  (ss/sync-signal! peer topic signal
                   :owner? owner? :on-handshake-complete on-ready
                   :merge-fn into :sync? true))

(defn when-value [signal pred]
  (let [port (a/promise-chan)
        k (random-uuid)
        check (fn [v] (when (pred v) (a/put! port v)))]
    (add-watch signal k (fn [_ _ _ new] (check new)))
    (core/value-async signal (fn [v err?] (when-not err? (check v))))
    {:port port :stop #(remove-watch signal k)}))

(defn-spin-remote calculate [scope n]
  (spin-remote scope [n]
               (if (neg? n)
                 (throw (ex-info "negative value" {:type ::negative}))
                 [(inc n) (core/get-in-world (core/current-world) [:kind])])))

(defn url [port] (str "ws://127.0.0.1:" port))
