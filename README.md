# Spindel Distributed

[![Clojars Project](https://img.shields.io/clojars/v/org.replikativ/spindel-distributed.svg)](https://clojars.org/org.replikativ/spindel-distributed)
[![CircleCI](https://circleci.com/gh/replikativ/spindel-distributed.svg?style=shield)](https://circleci.com/gh/replikativ/spindel-distributed)
[![Slack](https://img.shields.io/badge/slack-join_chat-brightgreen.svg)](https://clojurians.slack.com/archives/CB7GJAN0L)

Spindel Distributed adds authenticated peer RPC, signal replication and
optional durable stream replication to [Spindel](https://github.com/replikativ/spindel). It runs on
Clojure and ClojureScript.

## Install

Add [Spindel Distributed from Clojars](https://clojars.org/org.replikativ/spindel-distributed)
to `deps.edn`, or use `org.replikativ/spindel-distributed {:local/root "../spindel-distributed"}`
for a sibling checkout. To pin a Git revision instead, replace
`<commit-sha>` with its full commit SHA.

```clojure
{:deps {org.replikativ/spindel-distributed
        {:git/url "https://github.com/replikativ/spindel-distributed.git"
         :git/sha "<commit-sha>"}}}
```

Spindel Distributed depends on the published `org.replikativ/spindel` release
`0.2.212`. The dependency is also listed in the POM when you build a JAR.

## Call a remote function

Define the endpoint in a namespace loaded by the caller and the serving peer.
The vector in `spin-remote` specifies which arguments cross the connection.

```clojure
(ns example.rpc
  (:require [org.replikativ.spindel.core :as sp :include-macros true]
            [org.replikativ.spindel.distributed.macros
             :refer [defn-spin-remote] :include-macros true]))

(defn-spin-remote add [scope x y]
  ^:read-only
  (spin-remote scope [x y] (+ x y)))

(defn add-async! [world session callback]
  (let [result (sp/with-world world
                 (add [session :calculator] 20 22))]
    (sp/value-async result
                    (fn [value failed?]
                      (try
                        (callback value failed?)
                        (finally
                          (sp/release! result)))))))
```

On the serving peer, register the world as `:calculator` with
`dist/register-world!`. On the caller, pass an activated session to
`add-async!`. The callback receives `42` and `false` on success or an exception
and `true` on failure. A successful nil result also passes `false`. Inside a
Spindel body, call the same endpoint and use `sp/await` on the resulting spin.

Here and below, `dist` is `org.replikativ.spindel.distributed.core`. A scope can
also be a remote peer ID when a local Kabel peer has been set with
`dist/set-system-peer!`. A bare peer ID or session selects the `:default` world.

### Set up the connection

1. In Kabel's inbound pipeline, run trusted authentication before
   `dist/middleware` and RPC middleware before pub/sub. Set
   `:principal-fn :kabel/principal` to read the identity stamped by Kabel's JWT
   validator. Without a trusted principal hook, incoming calls are anonymous.
2. Configure `:authorize` to return a boolean or channel for the invocation
   context. It receives `:op`, `:principal`, `:world-id`, `:fn-name`, `:arg-map`,
   `:peer-id` and `:epoch`. The endpoint can read the verified caller via
   `is.simm.distributed-scope/current-principal` and the peer ID and epoch via
   `dist/current-session`.
3. Match the `:on-session` handle and remote authentication acknowledgement to
   the same socket. They can arrive in either order. Once both arrive, call
   `(dist/activate-session! session authenticated-principal)`. Authenticate and
   activate again for each replacement socket.
4. On logout or replacement, use `dist/stop-session!` on the outgoing handle.
   The operation is idempotent and returns a channel that closes after local
   RPC handlers drain. The session's `:closed` channel signals the start of
   retirement. Drain serving sessions before unregistering and releasing their
   world.

### Handle deadlines, cancellation and errors

RPC defaults to a mutation with a 30-second deadline. Mark reads with
`^:read-only` and bind `dist/*timeout-ms*` while creating the spin to override the
deadline (1–300,000 ms). Each call is dispatched at most once. If the receiver
may have committed a mutation, reconcile against authoritative state using
your application's operation ID.

Host wait withdrawal can prevent pending dispatch or send cancellation on
the original socket. The receiver cancels and joins its task before releasing
the handle, so the caller can settle while remote cleanup is still running.
Application operations that must explicitly stop a Run need their own
authorized RPC.

Inspect the exception's `:type` in `ex-data`. These keywords are in the
`org.replikativ.spindel.distributed.core` namespace.

| Type | Meaning |
| --- | --- |
| `::missing-peer` | Peer-ID routing requires a configured local Kabel peer. |
| `::authentication-required` | The caller is unauthenticated or outbound activation is pending. |
| `::wrong-principal` | The asserted subject differs from the verified subject. |
| `::not-authorized` | Application policy denied the endpoint or arguments. |
| `::unknown-world` | The authorized request named an unregistered world. |
| `::remote-error` | The remote task failed. An application `:encode-error` hook can supply sanitized details. |
| `::disconnected` | Dispatch was unavailable or the connection closed during a read. |
| `::timeout` | The deadline elapsed before dispatch or while awaiting a read. |
| `::commit-unknown` | The mutation may have reached the receiver. Inspect `:cause` for disconnect or timeout and reconcile before retrying. |

## Replicate a signal

Use `org.replikativ.spindel.distributed.signal-sync` to export a signal with
`export-signal!` on the owner. For a receive-only replica that survives
reconnect, reuse its signal and call `subscribe-session-signal!` after each
authenticated activation. The library reserves one subscription per topic per
connection. Use `:on-handshake-complete` to mark the new replica ready.

## Read a persistent stream

Use bounded RPC pages for a room timeline, or keep a full Konserve replica
to read offline. The optional adapter lives in
`org.replikativ.spindel.distributed.stream-sync`. Add these entries to the
application's dependencies alongside Spindel Distributed.

```clojure
org.replikativ/spindel-streams {:mvn/version "0.1.4"}
org.replikativ/konserve-sync {:mvn/version "0.1.43"}
```

In this checkout the `:streams` alias supplies these dependencies.
See [Durable streams](docs/distributed.md#durable-streams) for authorization,
live reads, checkpoint recovery and the browser demo.

The [distributed guide](docs/distributed.md) covers bidirectional sync,
migration from the bundled module, Simmis integration and the test commands.

## Build and release

With Java 25, Clojure CLI, Node 24 and Chrome installed, run `npm ci`,
`test/scripts/verify.sh` and `clojure -T:build jar`. CircleCI runs the checks on branches. Successful builds on
`main` deploy `org.replikativ/spindel-distributed` to Clojars, then publish
the JAR on GitHub Releases. Version `0.1.N` uses the Git revision count for N.
