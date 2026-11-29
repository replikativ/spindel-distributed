#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

mode=${1:-}
case "$mode" in
  jvm|node|browser) ;;
  *) echo "Usage: $0 jvm|node|browser" >&2; exit 2 ;;
esac

run_jvm() {
  if [[ -n ${SPINDEL_JVM_RUNNER:-} ]]; then
    "$SPINDEL_JVM_RUNNER" "$@"
  else
    local limit=$2
    shift 2
    timeout --kill-after=15s "$limit" clojure -J-Xmx1g "$@"
  fi
}

mkdir -p .internal/auth
out=$(mktemp -d ".internal/auth/$mode.XXXXXX")
echo "Acceptance logs at $out"
if [[ $mode == jvm ]]; then
  run_jvm auth-jvm 300s -X:test :nses '[org.replikativ.spindel.distributed.integration-test]' >"$out/jvm.log" 2>&1
  cat "$out/jvm.log"
  exit
fi

if [[ ${SPINDEL_SKIP_CLIENT_BUILD:-} != 1 ]]; then
  run_jvm "auth-$mode-build" 600s -M:cljs -m shadow.cljs.devtools.cli release "acceptance-$mode" >"$out/build.log" 2>&1
fi

fifo=$out/ready
mkfifo "$fifo"
server_pid=
cleanup() {
  if [[ -n $server_pid ]]; then
    # This is our own server, launched with a hard deadline.
    wait "$server_pid" || true
  fi
  rm -f "$fifo"
}
trap cleanup EXIT
run_jvm "auth-$mode-server" 180s -M:test:acceptance-server "$fifo" >"$out/server.log" 2>&1 &
server_pid=$!
ready=$(timeout 120s cat "$fifo")
mapfile -t endpoint <<<"$ready"

if [[ $mode == node ]]; then
  timeout 90s node target/acceptance-node.js "${endpoint[0]}" "${endpoint[1]}" >"$out/client.log" 2>&1
else
  timeout 100s node test/scripts/acceptance-browser.mjs "${endpoint[0]}" "${endpoint[1]}" "$out" >"$out/client.log" 2>&1
fi
wait "$server_pid"
server_pid=
cat "$out/client.log"
