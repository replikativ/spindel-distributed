#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

# Resolve both runtimes before starting any socket deadlines.
clojure -P -M:streams:cljs
clojure -P -M:streams:test
clojure -J-Xmx1g -M:format
clojure -J-Xmx1g -X:test
test/scripts/acceptance.sh node
test/scripts/acceptance.sh browser
clojure -J-Xmx1g -M:cljs -m shadow.cljs.devtools.cli release ci
node out/ci-tests.js
test/scripts/cross-runtime.sh
test/scripts/cross-runtime-fork.sh
test/scripts/cross-runtime-durable.sh
test/scripts/cross-runtime.sh streams
