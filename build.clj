(ns build
  (:require [clojure.tools.build.api :as b]))

(def lib 'org.replikativ/spindel-distributed)

(defn jar [{:keys [version] :or {version "0.1.0-SNAPSHOT"}}]
  (let [class-dir "target/classes"
        basis (b/create-basis {:project "deps.edn"})
        jar-file (str "target/spindel-distributed-" version ".jar")]
    (b/delete {:path class-dir})
    (b/write-pom {:class-dir class-dir :lib lib :version version
                  :basis basis :src-dirs ["src"]})
    (b/copy-dir {:src-dirs ["src"] :target-dir class-dir})
    (b/jar {:class-dir class-dir :jar-file jar-file})
    {:jar-file jar-file}))
