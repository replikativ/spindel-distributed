(ns stream-browser
  "Two in-process Kabel peers with Transit framing. Run under Node or in a browser."
  (:require [cljs.core.async :as a]
            [kabel.middleware.transit :refer [transit]]
            [kabel.peer :as peer]
            [konserve.memory :as mem]
            [konserve-sync.transport.kabel-pubsub :as kp]
            [org.replikativ.spindel.core :as sp]
            [org.replikativ.spindel.streams :as streams]
            [org.replikativ.spindel.distributed.stream-sync :as net]
            [superv.async :as sv]))

(defn element [id] (.getElementById js/document id))
(defn display [id v]
  (when (exists? js/document) (set! (.-textContent (element id)) (str v))))

(defn main []
  (let [w (sp/world)
        memory #(mem/new-mem-store (atom {}) {:sync? true})
        log (streams/open! (memory))
        store (memory)
        replica (streams/replica store)
        sup (sv/dummy-supervisor)
        wire (kp/server-middleware)
        server (peer/client-peer sup (random-uuid) wire)
        client (peer/client-peer sup (random-uuid) wire)
        topic (random-uuid)
        up (a/chan 8)
        down (a/chan 8)
        browser? (exists? js/document)
        append (fn []
                 (display "origin" (:end (streams/append! log (:end (streams/snapshot log))))))
        render (fn [{:keys [end] :as head}]
                 (sp/with-world w
                   (sp/value-async
                    (sp/into [] (streams/position replica head {:from (max 0 (- end 8))}))
                    (fn [rows err?]
                      (when (or err? (not= rows (vec (range (max 0 (- end 8)) end))))
                        (throw (js/Error. (str "Invalid replica " rows))))
                      (display "copy" end)
                      (display "values" (pr-str rows))
                      (when-not browser?
                        (println "Replica" end rows)
                        (if (= end 100) (js/setTimeout append 0) (js/process.exit 0)))))))
        join #(net/replicate! client topic store render)]
    (peer/drain (wire (transit [sup server [up down]])))
    (peer/drain (wire (transit [sup client [down up]])))
    (display "origin" (:end (streams/append-batch! log (range 100))))
    (net/publish! server topic log)
    (if browser?
      (let [toggle (element "toggle")
            connected (atom false)
            switch (fn []
                     (set! (.-disabled toggle) true)
                     (a/take! (if @connected (net/stop-replication! client topic) (join))
                              (fn [res]
                                (if (or @connected (:ok res))
                                  (display "toggle" (if (swap! connected not) "Pause" "Reconnect"))
                                  (display "toggle" "Retry"))
                                (set! (.-disabled toggle) false))))]
        (set! (.-onclick (element "append")) append)
        (set! (.-onclick toggle) switch)
        (switch))
      (do (js/setTimeout #(js/process.exit 1) 15000) (join)))))
