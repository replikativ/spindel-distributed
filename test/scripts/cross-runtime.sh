#!/usr/bin/env bash
# Compile the Node client, then run it against a JVM Kabel server.
set -euo pipefail
cd "$(dirname "$0")/../.."

mode=${1:-rpc}
case "$mode" in
  rpc) alias=cross-server; build=cross-runtime-client ;;
  fork) alias=cross-fork-server; build=cross-runtime-fork-client ;;
  streams) alias=streams:cross-streams-server; build=cross-streams-client ;;
  durable) alias=cross-durable-server; build=cross-runtime-durable-client ;;
  *) echo "Unknown cross-runtime mode $mode" >&2; exit 2 ;;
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

mkdir -p .internal/distributed
out=$(mktemp -d ".internal/distributed/$mode.XXXXXX")
echo "Cross-runtime logs at $out"
export SPINDEL_DURABLE_STORE_DIR="$PWD/$out"
if [[ ${SPINDEL_SKIP_CLIENT_BUILD:-} != 1 ]]; then
  compiler=cljs
  if [[ $mode == streams ]]; then compiler=streams:cljs; fi
  run_jvm "distributed-$mode-build" 600s -M:"$compiler" -m shadow.cljs.devtools.cli compile "$build" >"$out/compile.log" 2>&1
fi

fifo=$out/ready
mkfifo "$fifo"
server_pid=
cleanup() {
  if [[ -n $server_pid ]]; then
    # This is our own background function. The JVM runner has a wall deadline.
    wait "$server_pid" || true
  fi
  rm -f "$fifo"
}
trap cleanup EXIT
args=(-M:test:"$alias")
if [[ $mode != fork ]]; then args+=("$mode"); fi
run_round() {
  local phase=$1
  run_jvm "distributed-$mode-server" 240s "${args[@]}" "$fifo" >"$out/$phase-server.log" 2>&1 &
  server_pid=$!
  local url
  url=$(timeout 180s head -n 1 "$fifo")
  timeout 35s node "target/$build.js" "$url" "$phase" >"$out/$phase-client.log" 2>&1
  wait "$server_pid"
  server_pid=
  cat "$out/$phase-server.log" "$out/$phase-client.log"
}
run_round "$mode"
if [[ $mode == streams ]]; then
  # Both processes restart. The JVM appends another batch before reconnect.
  run_round resume
fi
