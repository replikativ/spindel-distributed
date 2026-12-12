(ns build
  (:require [clojure.tools.build.api :as b]
            [borkdude.gh-release-artifact :as gh]
            [deps-deploy.deps-deploy :as dd]))

(def org "replikativ")
(def lib 'org.replikativ/spindel-distributed)
(def current-commit (b/git-process {:git-args "rev-parse HEAD"}))
(def version (format "0.1.%s" (b/git-count-revs nil)))
(def class-dir "target/classes")
(def basis (delay (b/create-basis {:project "deps.edn"})))
(def jar-file (format "target/%s-%s.jar" (name lib) version))

(defn clean [_]
  (b/delete {:path class-dir}))

(defn jar [_]
  (clean nil)
  (let [url (str "https://github.com/replikativ/" (name lib))]
    (b/write-pom {:class-dir class-dir :lib lib :version version
                  :basis @basis :src-dirs ["src"]
                  :scm {:url url :connection (str "scm:git:" url ".git")
                        :tag (str "v" version)}
                  :pom-data [[:description "Spindel RPC, signal sync and durable stream replication over Kabel"]
                             [:url url]
                             [:licenses [:license
                                         [:name "Apache License 2.0"]
                                         [:url "https://www.apache.org/licenses/LICENSE-2.0"]]]]}))
  (b/copy-dir {:src-dirs ["src"] :target-dir class-dir})
  (b/jar {:class-dir class-dir :jar-file jar-file})
  {:jar-file jar-file})

(defn deploy
  "Deploy to Clojars. Requires CLOJARS_USERNAME and CLOJARS_PASSWORD env vars."
  [_]
  (jar nil)
  (dd/deploy {:installer :remote
              :artifact jar-file
              :pom-file (b/pom-path {:lib lib :class-dir class-dir})})
  (println "Deployed to Clojars:" lib version))

(defn install [_]
  (jar nil)
  (b/install {:basis @basis
              :lib lib
              :version version
              :jar-file jar-file
              :class-dir class-dir})
  (println "Installed to local Maven repo"))

(defn release
  "Publish the JAR on GitHub after the same revision has reached Clojars."
  [_]
  (jar nil)
  (gh/overwrite-asset {:org org :repo (name lib)
                       :tag (str "v" version)
                       :commit current-commit :file jar-file
                       :content-type "application/java-archive"
                       :draft false}))
