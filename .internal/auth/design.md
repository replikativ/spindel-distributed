# Authenticated RPC and reconnect

## Boundary

Kabel owns WebSocket transport, codecs and socket authentication. The embedder
composes authenticated ingress before Spindel RPC, e.g. Kabel's JWT validation
on the JVM, and provides the endpoint authorization policy. The RPC middleware
requires an explicit `:principal-fn` to admit authenticated requests. With
Kabel validation use `:principal-fn :kabel/principal`, which reads the envelope
entry that trusted ingress overwrites or strips on every message. The hook can
instead resolve identity from an authenticated transport, for example
when a browser trusts the server of an authenticated application connection.
The outbound side activates an epoch with its own subject after it authenticates.
The subject in each request is an assertion compared to the receiver's trusted
subject. Captured arguments are independent of the assertion. The module binds
the full receiver-verified principal to `distributed-scope/*principal*` and
exposes the associated peer and epoch through `current-session`. It resolves the
named world after identity and endpoint authorization pass. Application policy
can inspect the world name and captured arguments. An optional error encoder
lets the application expose sanitized error details.

Kabel's generic RPC on the pinned version drops the connection association
when delivering a result and its server worker never receives the physical
connection close signal. Its asynchronous invoke may wait for a replacement
route between connected? and dispatch. The old Spindel code also used a global
cancellation table without physical connection ownership and withdrew a
computation wait without a join. Spindel RPC will use connection middleware
alongside other Kabel protocols, keeping the existing generated endpoint names.

## Epoch and lifecycle

Each physical connection exchanges a fresh local UUID, plus its peer ID. Both
epoch IDs are present on every RPC frame. The middleware consumes frames from
one inbound channel and sends only to its paired outbound channel. A session
handle is created by the middleware and can be used directly or located by
peer ID through the designated system peer. Applications see a session
announcement before outbound activation. Activation is idempotent for the
same subject. Switching subjects requires a new connection. The application
waits for auth and announcement independently. Only activation publishes a route. Activating a connection for the same peer
ID closes the old connection, and stale teardown can remove only the route it
owns. The candidate includes the principal stamped on the hello, if one was
authenticated at that point. The application explicitly stops the old
session when it replaces the entire peer. A session close rejects waiters
and signals workers. Drained is a separate milestone and waits for worker
joins and pending handler removal. It does not release application worlds.

Before the transport accepts a request, withdrawal wins without dispatch.
After dispatch withdrawal sends a cancellation on the same session and
settles the local await operation. The server reserves the request before
waiting on authorization and can cancel even during that wait. Cancellation
must match the original subject and request on the physical connection.
The server creates an owned v2 task, cancels it on cancellation, disconnect
or deadline, awaits on-joined, and releases its handle before returning a
terminal response. Cleanups that take time keep the server session draining.
An application Run owner controls Run cancellation, via a separate mutation
with explicit room, Run ID and permission policy.

## Wire and outcomes

Frames use namespaced types in distributed.core. Hello carries peer ID and
epoch. Request carries source and target epoch, request UUID, function symbol,
world, asserted subject, read or mutation classification, deadline duration
and captured args. Cancel uses the epoch pair, request UUID and subject.
Response uses the reversed epoch pair, request UUID and either
`{:status :ok :value v}` or `{:status :error :type k ...}`. No credentials or
trusted principal claims come from arguments. Result correlation and terminal
claim belong to the original session. Closing the wire is an explicit error,
including before dispatch. A read lost after dispatch gets disconnected or
timeout. A mutation lost after dispatch gets commit-unknown, with a cause
and request ID for diagnostics. Callers reconcile by reading authoritative
state or looking up an application idempotency key. A receiver deadline during
a mutation is also commit-unknown. Mutation is the conservative default.
Reads can annotate a spin-remote block with ^:read-only. Every dispatch is
one-shot. Authentication-required, wrong-principal, not-authorized,
unknown-world and remote-error remain distinct.

The embedder reuses application-owned replica state and calls the
session-aware signal subscribe API after authenticated activation. This
reserves each topic once in that session, uses Kabel's handshake for catch-up
and signals replica readiness separately. If a peer atom is reused, the new
subscription waits for Kabel to retire the previous topic reservation. The managed subscriber uses the
exact connection and is retired with it. Owner exports and existing Kabel
pub/sub authorization remain independent of RPC.

## Acceptance

Exercise the public macros, socket middleware and signal sync on JVM,
Node and Chromium. Authenticate real client JWTs at the JVM. Coordinate via
channels or wire acknowledgements and bound all test waits. Cover values,
errors, identity and policy failures, cancellation during authorization and
after dispatch with delayed cleanup, disconnect with a committed mutation and
a read in flight, authenticated replacement, injection of an old response at
the replacement ingress, subscription catch-up and live updates, and row
reclamation after churn. Exercise JVM to Node and Node to JVM. Chromium uses
a served page and the DevTools protocol to retrieve its outcome.
