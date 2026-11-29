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
clojure -X:test
clojure -M:cljs -m shadow.cljs.devtools.cli compile test
node target/test.js
test/scripts/cross-runtime.sh
test/scripts/cross-runtime-fork.sh
test/scripts/cross-runtime-durable.sh
clojure -T:build jar
```

The cross-runtime scripts compile a Node client and then start a JVM server
on a loopback port. They keep the build, server and client logs under
`.internal/distributed/`. Set `SPINDEL_JVM_RUNNER` to use a runner that accepts
a slot label, wall-clock limit and Clojure CLI arguments. Set
`SPINDEL_SKIP_CLIENT_BUILD=1` to run a client already compiled by Shadow CLJS.

The legacy workspace reflection, peer sync and inspector live under
[`archive/`](archive). That directory is outside the library and test classpaths.
