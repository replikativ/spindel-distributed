# Distributed RPC, signals and streams

The [module README](../README.md) covers installation, authenticated RPC and
the session lifecycle.

## Signal sync

Use `org.replikativ.spindel.distributed.signal-sync` with Kabel pub/sub
middleware. Call `export-signal!` on the topic owner and
`subscribe-signal!` on the other peer. Pass `:atom my-signal`, a Spindel signal, to
`subscribe-signal!` and use `core/track` to read it from a body. Without
`:atom`, the function returns a regular atom. Use `:on-handshake-complete`
to receive the subscribed topic once catch-up finishes.

For bidirectional sync, call `sync-signal!` on every peer with
`:owner? true` on the topic owner. Set `:merge-fn` for state joins or
`:apply-delta-fn`, `:delta-fn` and `:clear-delta-fn` for operation deltas.
Use `:state-fn` to project a serializable catch-up snapshot. Set
`:sync? true` for hooks returning a value. Async hooks return a
partial-cps function that takes success and failure continuations.

Detach using `unexport-signal!`, `unsubscribe-signal!` or
`unsync-signal!` before releasing the signal and its world.

## Durable streams

Use [Spindel Streams](https://github.com/replikativ/spindel-streams) to
retain a single-writer log. The distributed adapter supports two independent
ways to consume it.

| Need | Use | Local storage |
|---|---|---|
| Replay part of a timeline or resume a projection | Authenticated page RPC | Only a checkpoint if needed |
| Keep reading offline or reopen after a restart | Konserve Sync replica | Dedicated copy of the partition |
| Display just the latest state | [Signal sync](#signal-sync) | A signal |

### Read pages over RPC

Add the dependencies shown in the [README](../README.md#read-a-persistent-stream).
On the server, register the endpoint once. The lookup runs under the
verified principal in the world addressed by the call. It must return an
existing source without doing blocking I/O. The adapter offloads storage
reads and returns at most 256 records per page.

```clojure
(require '[konserve.core :as k]
         '[org.replikativ.spindel.streams :as log]
         '[org.replikativ.spindel.distributed.stream-sync :as net])

(def config {:backend :file :path "events"
             :id #uuid "86878b53-79ac-484e-82f1-923c65c0cd3d"})
(def opts {:sync? true})
(def store (if (k/store-exists? config opts)
             (k/connect-store config opts)
             (k/create-store config opts)))
(def events (log/open! store))
(log/append-batch! events [:created :edited])
(net/register-reader! 'rooms/read {:town-square events})
```

Register the world and install the usual RPC middleware first. Authorize
`'rooms/read` for both `:snapshot` and `:page` using the principal,
world and `:topic` in `:arg-map`. The example map is shared across worlds.
For isolated worlds supply a lookup function that selects a source for
the current world. Keep the writer outside speculative forks.
On shutdown, stop serving requests and call
`(k/release-store config store opts)` after outstanding reads finish.

On the receiver, use an activated `session` and a client world `w`.
The head fixes the exclusive end offset for this read. The sequence
requests a page only when a consumer demands a value.

```clojure
(require '[org.replikativ.spindel.core :as sp]
         '[org.replikativ.spindel.streams :as log]
         '[org.replikativ.spindel.distributed.stream-sync :as net])

(sp/with-world w
  (let [remote (net/reader session 'rooms/read :town-square)
        result (sp/task
                (let [head (sp/await (net/remote-snapshot session 'rooms/read :town-square))]
                  (sp/await (sp/into [] (log/position remote head {:limit 32})))))]
    (sp/value-async result
                    (fn [value failed?]
                      (try (println (if failed? :error :events) value)
                           (finally (sp/release! result)))))))
```

For live input, pass `{:follow? true :from offset}` and use a streaming
consumer. A live reader rechecks an empty remote page after a 100 ms
Spindel timer. Each page uses the RPC deadline and cancellation protocol.
A disconnected request fails. Reauthenticate, build a reader for the new
session and resume using the same stream ID and next offset. A new stream
ID at the same topic requires an explicit restart.

### Resume a projection

`(log/project remote head checkpoint-store :event-count (fn [n _] (inc n)) 0)`
creates a fork-local task. Await it in the owning world. The task stores
the stream ID, projection key, next offset and accumulator together after
each event. Reusing that checkpoint with a later snapshot processes only
the suffix. Give each projection one writer and use a pure reducer. A
crash may cause the last step to run again.

### Replicate a partition

Whole-store replication uses Kabel pub/sub separately from RPC. Configure
topic access before calling `publish!`. Restrict subscriptions to peers
allowed to receive the **entire store** and deny inbound publishes to the
single-writer origin. The RPC authorization hook only covers RPC calls.
Keep unrelated data and checkpoints in other stores.

```clojure
;; Owner, with a configured Kabel peer
(def stop-export (net/publish! server-peer :town-square events))

;; Receiver, with a dedicated synchronous Konserve store
(def local (log/replica store))
(def ready (net/replicate! client-peer :town-square store
                           (fn [head] (println :published (:end head)))))
```

Take the handshake result from `ready` and check `:ok` before using the
replica. The callback reports newly written heads. Read a fixed prefix with
`(log/position local (log/snapshot local))` in a Spindel world. On reconnect
reuse the store and subscribe again. The immutable PSS nodes can be reused.
Stop with `(net/stop-replication! client-peer :town-square)` and call
`(stop-export)` on the owner.

### Run the examples

`test/scripts/cross-runtime.sh streams` runs a JVM writer and a Node
reader over a loopback WebSocket. Each run syncs a batch, observes a live
append, reads pages and checkpoints a sum. Both processes restart. The
second run checks the original replica before reconnecting and resumes
the projection from offset 80. The harness uses a fixed test principal.

For an in-tab demo run these commands in the distributed checkout.

```sh
npm ci
clojure -M:streams:cljs -m shadow.cljs.devtools.cli compile stream-browser
python3 -m http.server 8080 --bind 127.0.0.1 --directory dev/public
```

Open [the demo](http://127.0.0.1:8080/), pause the replica, append a few
values and reconnect. Both peers use memory stores in the same tab.

## Migration from the bundled module

Use the world registry in place of the execution-context registry.
The macro and generated wire symbol names stay the same. Convert remote
body effects and local awaits to `org.replikativ.spindel.core` (`core`
below). Replace `(await (chan->spin ch))` with
`(core/await-op (dist/channel-op ch))` for a raw core.async channel. Use
`core/value-async` at the host boundary.

## Simmis integration

The [Simmis integration test](https://github.com/replikativ/simmis/blob/main/runtime/optional/is/simm/desktop/distributed_test.clj)
uses in-process channels. It checks a workspace read, withdrawal while that
read is suspended, refusal of a subsequent call and a fresh grant. The
desktop currently uses HTTP for observations and Kabel for live simulations.
The test does not exercise browser authentication or a queued network reply.

For a desktop adapter, keep one owner for the subscription.

- Register the server world with `dist/register-world!`. Supply a trusted
  `:principal-fn`, an `:authorize` check for the world, endpoint and arguments,
  and a wire-safe `:encode-error` to `dist/middleware`. Resolve the actor
  from the verified session. Keep action and room checks in Simmis.
- Bind `:on-session` to the specific connection. After authentication call
  `dist/activate-session!`. An explicit session and world ID identify the
  target of `dist/remote-op`. Mark observations read-only. Reconnecting a
  reader must never replay a business command.
- Check the current session and grants again before releasing data. If the
  adapter queues a result, check at the final handoff out of that queue.
  Authorization at invocation alone cannot cover a later withdrawal.
- Discard results from replaced connections. For receive-only signals, wait
  for the matching `subscribe-session-signal!` handshake before exposing the
  replica. On replacement or logout call `dist/stop-session!` and await its
  drain channel. Unregister the server world with `dist/unregister-world!`
  and release it only after all serving sessions have drained.

## Checks

```sh
npm ci
clojure -M:format
clojure -X:test
test/scripts/acceptance.sh jvm
test/scripts/acceptance.sh node
CHROMIUM=google-chrome test/scripts/acceptance.sh browser
clojure -M:cljs -m shadow.cljs.devtools.cli compile test
node target/test.js
test/scripts/cross-runtime.sh
test/scripts/cross-runtime-fork.sh
test/scripts/cross-runtime-durable.sh
clojure -T:build jar
```

The acceptance scripts exercise the same bidirectional contract on JVM,
Node and headless Chromium. Use Node 24 for the Node and browser drivers.
Acceptance logs are under `.internal/auth/`.

The smoke scripts compile a Node client and then start a JVM server
on a loopback port. They keep the build, server and client logs under
`.internal/distributed/`. Set `SPINDEL_JVM_RUNNER` to use a runner that accepts
a slot label, wall-clock limit and Clojure CLI arguments. Set
`SPINDEL_SKIP_CLIENT_BUILD=1` to run a client already compiled by Shadow CLJS.

The legacy workspace reflection, peer sync and inspector live under
[the archive](../archive), outside the library and test classpaths.
