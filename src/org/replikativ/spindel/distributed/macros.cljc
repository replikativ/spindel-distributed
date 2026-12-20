(ns org.replikativ.spindel.distributed.macros
  "Define Spindel RPC functions with explicit wire arguments."
  (:require [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.core :as core :include-macros true]
            #?@(:clj [[clojure.tools.analyzer.jvm :as ana.jvm]
                      [cljs.analyzer :as ana.js]
                      [clojure.walk :as walk]]))
  #?(:cljs (:require-macros [org.replikativ.spindel.distributed.macros])))

#?(:clj
   (defn- free-variables [env args body]
     (let [free (atom #{})
           form `(fn [~@args] ~@body)]
       (if (:ns env)
         (binding [ana.js/*cljs-warning-handlers*
                   [(fn [kind _ {:keys [suffix]}]
                      (when (= kind :undeclared-var) (swap! free conj suffix)))]]
           (ana.js/analyze (assoc env :locals {}) form))
         (ana.jvm/analyze
          form (ana.jvm/empty-env)
          {:passes-opts
           {:validate/unresolvable-symbol-handler
            (fn [_ s _]
              (swap! free conj s)
              {:op :const :env {} :type :nil :literal? true
               :val nil :form nil :top-level true :o-tag nil :tag nil})}}))
       @free)))

(defn spin-remote
  "A remote block inside defn-spin-remote. Scope is a peer id, a session,
   or [either world-id]."
  [_scope _args & _body]
  (throw (ex-info "spin-remote must be used inside defn-spin-remote" {})))

#?(:clj
   (defmacro defn-spin-remote
     "Define a function returning a spin. Each (spin-remote scope [args] body)
      registers body as an RPC task, and passes only the listed arguments
      to it. An optional docstring follows the name. The authorization
      context names the defining function as :endpoint (the wire name,
      :fn-name, also numbers the spin-remote blocks). Set ^:no-validate on
      the function name to skip free-variable analysis."
     {:style/indent [1 :form [1]]}
     [fn-name & decl]
     (let [[doc [args & body]] (if (string? (first decl)) [(first decl) (rest decl)] [nil decl])
           registrations (atom [])
           ns-name (or (get-in &env [:ns :name]) (ns-name *ns*))
           rewrite
           (fn [form]
             (if (and (seq? form)
                      (symbol? (first form))
                      (or (= 'spin-remote (first form))
                          (= `spin-remote (first form))))
               (let [[_ scope explicit-args & remote-body] form]
                 (when-not (and (vector? explicit-args) (every? simple-symbol? explicit-args))
                   (throw (ex-info "spin-remote requires a vector of explicit argument symbols"
                                   {:form form})))
                 (when-not (:no-validate (meta fn-name))
                   (when-let [missing (seq (free-variables &env explicit-args remote-body))]
                     (throw (ex-info "spin-remote uses variables outside its argument vector"
                                     {:missing (set missing) :form form}))))
                 (let [id (symbol (str ns-name) (str "spin-remote-" (name fn-name) "-" (count @registrations)))
                       arg-map (into {} (map (juxt keyword identity)) explicit-args)]
                   (swap! registrations conj
                          `(dist/register-remote-spin!
                            '~id (fn [{:keys ~explicit-args}] (core/task ~@remote-body))
                            {:endpoint '~(symbol (str ns-name) (name fn-name))}))
                   `(core/await-op (dist/remote-op ~scope '~id ~arg-map
                                                   {:read-only? ~(boolean (:read-only (meta form)))}))))
               form))
           body (walk/postwalk rewrite (cons 'do body))]
       `(do
          ~@@registrations
          (defn ~fn-name ~@(when doc [doc]) ~args (core/spin ~body))))))
