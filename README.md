# Spindel Distributed

`org.replikativ/spindel-distributed` provides peer RPC and Kabel pub/sub signal
replication for Spindel engine v2. The module pins Spindel's `engine-v2` commit
as a Git dependency until a v2 Maven release is available. The pin includes
the ClojureScript `await-op` fix.

Use `{:local/root "../spindel-distributed"}` under
`org.replikativ/spindel-distributed` in a sibling application's `deps.edn`.
Until the pinned engine commit is reachable from the upstream repository,
add `org.replikativ/spindel {:local/root "../spindel-v2-distributed"}` to that
application's dependencies. See [Distributed RPC and signal sync](docs/distributed.md)
for setup and the v1 migration.

## API

Compose `dist/middleware` after trusted authentication in Kabel's inbound
pipeline and before Kabel pub/sub. Set `:principal-fn :kabel/principal` to
read the principal stamped by Kabel's JWT validation. The hook can instead
read a different trusted identity from the transport. By default, inbound
calls are anonymous. Configure
`:authorize` as a function of `{:op :invoke :principal p :world-id w
:fn-name f :arg-map args :peer-id peer-id :epoch epoch}` that returns a boolean
or channel. The receiver runs the body only after authentication and
authorization pass.

The middleware's `:on-session` callback receives one handle per connection.
After the remote accepts your identity, call
`(dist/activate-session! session authenticated-principal)`. The handle and
authentication acknowledgement can arrive in either order. Associate them
with the same socket. Set the local Kabel peer with `dist/set-system-peer!`
to address calls by remote peer ID. You can also pass an activated session
directly. Use `dist/stop-session!` on the outgoing handle when replacing the
peer or logging out. This idempotent call returns a channel that closes when
this side's RPC handlers have drained. Socket closure starts the same
retirement. Watch the handle's `:closed` channel for the start of retirement
and use `:local-epoch` to tag connection-scoped state. Reauthenticate and
activate on the replacement socket.

Use `dist/register-world!` to make an application world addressable. A scope
can be the peer ID, the session or `[peer-or-session world-id]`. A bare scope
selects `:default`. Inside `defn-spin-remote`, `spin-remote` captures its listed
arguments. The receiver binds the verified principal for
`is.simm.distributed-scope/current-principal`. `dist/current-session` also
provides the caller's peer ID and epoch.

```clojure
(defn-spin-remote find-feed [scope]
  ^:read-only
  (spin-remote scope []
    (feed-for (ds/current-principal))))
```

The calling function returns a v2 computation. Await it with `v2/await` in
a body or `v2/value-async` on the host and release the handle with
`v2/release!`. Successful nil invokes the host callback with `nil` and
`false`. Failure invokes it with an exception and `true`. Exception
`:type` values are qualified by `org.replikativ.spindel.distributed.core`.

| Type | Meaning |
| --- | --- |
| `::authentication-required` | The socket has no authenticated caller or outbound activation is pending. |
| `::wrong-principal` | The asserted subject differs from the receiver's verified subject. |
| `::not-authorized` | Application policy denied the endpoint or arguments. |
| `::unknown-world` | The authorized request named an unregistered world. |
| `::remote-error` | The remote task failed. See optional `:remote-type` and application-sanitized `:data`. |
| `::disconnected` | Dispatch was unavailable or the connection closed during a read. |
| `::timeout` | The deadline elapsed before dispatch or while awaiting a read. |
| `::commit-unknown` | A mutation may have reached the receiver. Reconcile against authoritative state using the application operation ID. The `:cause` distinguishes disconnect and timeout. |

RPC defaults to mutation and a 30-second deadline. Bind `dist/*timeout-ms*`
when creating the computation to override it, within 1–300,000 milliseconds.
Annotate read-only blocks with `^:read-only`. The module dispatches each call
at most once. Reconciling an uncertain mutation is the caller's responsibility.

Caller withdrawal prevents pending dispatch or sends a cancellation on the
original connection. The local await can settle while the receiver's task
is still retiring. The receiver cancels and joins its RPC task before
dropping the handle. Stop application Runs through a separate authorized
mutation with a room and Run ID.

For receive-only signal sync, reuse your replica and call
`signal-sync/subscribe-session-signal!` after each authenticated activation.
It reserves one subscription per topic per connection, and
`:on-handshake-complete` signals replica readiness. Use
`export-signal!` and `unexport-signal!` on the owner. See
[Distributed RPC and signal sync](docs/distributed.md) for bidirectional sync.

### Simmis integration

- Register and unregister the v2 server world with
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
- Use `v2/value-async` at host call sites. Interpret `:type` in `ex-data` for
  reauthentication, denial and reconciliation. Keep the generated
  `defn-spin-remote` endpoint names and mark reads with `^:read-only`.

## Checks

To run these checks against the unpublished commit, point Git at the
sibling worktree from a shell in this repository. This uses a separate
Git dependency cache.

```sh
export GITLIBS="$PWD/.internal/distributed/gitlibs"
export GIT_CONFIG_COUNT=1
export GIT_CONFIG_KEY_0="url.file://$(cd ../spindel-v2-distributed && pwd).insteadOf"
export GIT_CONFIG_VALUE_0=https://github.com/replikativ/spindel.git
```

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
[`archive/`](archive). That directory is outside the library and test classpaths.
