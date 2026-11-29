# Distributed RPC and signal sync

## RPC

Configure Kabel peers with `is.simm.distributed-scope/remote-middleware`.
Start serving on the receiving peer with
`is.simm.distributed-scope/invoke-on-peer`. Use its `:authorize-fn` option to
apply the application's policy to calls received over the network. Before
making an outbound call, set the local peer with `dist/set-system-peer!`.

```clojure
(ns example.rpc
  (:require [org.replikativ.spindel.distributed.core :as dist]
            [org.replikativ.spindel.distributed.macros :refer [defn-spin-remote]]
            [org.replikativ.spindel.v2.core :as v2]))

(defn-spin-remote double-on [scope x]
  (spin-remote scope [x] (* 2 x)))
```

Load the namespace on both peers. On the receiver, use
`(dist/register-world! :default server-world)`. A scope of the form
`[peer-id world-id]` targets a named world. The arguments in the
`spin-remote` vector cross the wire. The body runs under the target world
and uses v2 effects such as `v2/await`, `v2/track` and `v2/offload`.

The local function returns a v2 computation. Bind the caller world when
creating it, then use `v2/await` in a body or
`(v2/value-async handle (fn [value error?] ...))` on the host. The host can
release an owned handle with `v2/release!`. On shutdown, unregister the
world with `dist/unregister-world!`, release it with `v2/release-world!`
and clear the peer with `(dist/set-system-peer! nil)`.

Calls use `dist/*timeout-ms*`, which defaults to 30 seconds and accepts
1–300,000 milliseconds. Bind it when creating the calling computation to
choose a different deadline. Cancelling the caller's task withdraws the
local demand and sends cancellation to the same registered endpoint, with
the same wire arguments and authorization policy. The receiver withdraws
its demand and releases its handle. If the connection disappears, the
caller gets a Kabel transport error and the receiver cancels on its own
deadline. Use an application idempotency key if a mutation may be retried.

The registered function symbol keeps the
`namespace/spin-remote-function-name-index` spelling. The library returns
errors through Kabel, so applications can still wrap
`is.simm.distributed-scope/remote-fn-registry` to sanitize server errors and
interpret the wire error via `ex-data` on the caller.

## Signal sync

Use `org.replikativ.spindel.distributed.signal-sync` with Kabel pub/sub
middleware. Call `export-signal!` on the topic owner and
`subscribe-signal!` on the other peer. Pass `:atom my-v2-signal` to
`subscribe-signal!` and use `v2/track` to read it from a v2 body. Without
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

## Migration from the bundled module

Use the world registry in place of the execution-context registry.
The macro and generated wire symbol names stay the same. Convert remote
body effects and local awaits to the v2 equivalents. Replace
`(await (chan->spin ch))` with `(v2/await-op (dist/channel-op ch))` for
a raw core.async channel. Use `v2/value-async` at the host boundary.
