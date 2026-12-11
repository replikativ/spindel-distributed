# Distributed RPC and signal sync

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

## Migration from the bundled module

Use the world registry in place of the execution-context registry.
The macro and generated wire symbol names stay the same. Convert remote
body effects and local awaits to `org.replikativ.spindel.core` (`core`
below). Replace `(await (chan->spin ch))` with
`(core/await-op (dist/channel-op ch))` for a raw core.async channel. Use
`core/value-async` at the host boundary.

## Simmis integration

- Register and unregister the server world with
  `dist/register-world!` and `dist/unregister-world!`. Release it after
  draining the sessions that serve it.
- Compose Kabel JWT validation and `dist/middleware` in `runtimes/web.clj`.
  Compose Kabel's generic remote middleware alongside it when serving other
  registered endpoints. Adapt `access/authorize-remote` to the `:authorize`
  context map. Preserve
  per-room and per-Run authorization in `cancel-room-run!`. Adapt the
  `rpc-errors` sanitizer via `:encode-error`, which returns a wire-safe
  `{:message ... :remote-type ... :data ...}` map.
- In the desktop connection owner, associate `:on-session` and Kabel's
  auth result with the physical socket epoch. Call `dist/activate-session!`
  and `dist/set-system-peer!` after auth. Stop the outgoing handle with
  `dist/stop-session!` on replacement or logout and clear the system peer
  on shutdown.
- Resume receive-only signals with `subscribe-session-signal!`. Associate
  replica readiness with the matching handshake callback in the connection
  owner before exposing replicas from the new epoch.
- Use `core/value-async` at host call sites. Interpret `:type` in `ex-data` for
  reauthentication, denial and reconciliation. Keep the generated
  `defn-spin-remote` endpoint names and mark reads with `^:read-only`.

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
