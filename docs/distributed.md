# Distributed RPC and signal sync

The [module README](../README.md#api) describes authenticated RPC, the
session lifecycle, result types and Simmis call sites.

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
