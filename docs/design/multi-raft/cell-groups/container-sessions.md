<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Container sessions on shared groups

Purpose: Define provider-owned process, port and egress sessions for shared-group containers, and why admission refuses them today.

Status: design for CG17-07 and
[formal case 11](primitive-acceptance-cases.md#11-primitives_container_restart_and_fencing),
`primitives_container_restart_and_fencing`. No shared provider implements this
contract yet, so the shared-group APIs below keep refusing before any effect.
Fleet containers keep their existing contract and implementation. Bounded
`Container::exec_output` and the other shared Container calls are unchanged.

## Contract

The public API does not change. A shared-group session is a live process stream,
port connection or egress route that spans several provider calls. It follows the
[shared execution and proof contract](qualification.md#shared-execution-and-proof-contract).

| Public API | Fleet | Shared group, designed | Shared group, today |
| --- | --- | --- | --- |
| `Container::exec`, `Exec` methods | Activation- and run-owned process | Invocation-scoped provider session | Refuses |
| `Container::port`, `Port::connect`, `connect_websocket`, `upgrade_websocket` | Direct engine address | Invocation-scoped provider session | Refuses |
| `Port::fetch`, `Port::wait_ready` | Direct engine address | One bounded mutation, or one observation | Refuses |
| `intercept_outbound_http`, `intercept_all_outbound_http`, `intercept_outbound_https` | Run-owned route through the `runc` network helper | Claim-bound provider route and replicated route row | Refuses |
| `supports_outbound_http`, `supports_outbound_https` | Engine configuration | Provider capability | `false` |

Process memory, unread output and uninterrupted TCP connections are not
replicated, matching CG-17's out-of-scope list. No session state enters a cell's
command receipt, Raft image or archive, except the route rows that interception
adds. The provider's controller keeps only the opening operation's receipt.

## Session owner

The provider's execution backend owns every live session. It holds the attached
process streams, the port connection or forward, the egress rule, their bounded
buffers and the task that keeps them. A Cellar node never owns a container
transport for a shared-group cell. The transport ends inside the provider's
isolation boundary, which is the only place where a stale process can be stopped.

The leader that runs the opening invocation holds only a handle. A handle names
the provider session, the exact execution claim and its opening invocation.
Every other invocation refuses the handle, including a later invocation of the
same cached activation. Activation caches are not replayable state, and the
provider ends session custody at the opening deadline anyway.

This differs from [WebSocket increment 1](websocket-sessions.md), where the
leader's node holds the client's socket. There the transport ends at Cellar
ingress; here it ends at the provider.

## Identity

Each session opens with one controller mutation of kind `Execute`. Opening calls
are `exec`, `Port::connect`, `connect_websocket` and `upgrade_websocket`. The
mutation uses the invocation's next automatic operation ID from
`ExecutionGrant::next_operation`. That 16-byte ID hashes the resource key, the
source client and sequence, and an invocation-wide ordinal. The operation keeps
the invocation's original deadline. Its completed receipt names the session,
which the provider derives from the resource key and the operation ID. A
same-ID retry or receipt lookup returns that session. It never starts a second
process or connection.

Session calls are not controller receipts. Today the controller and the Docker
backend keep every operation receipt without reclamation. The controller holds
at most `max_operations_per_incarnation` per incarnation, 4,096 by default, and
each backend slot at most `max_operations`. A receipt per stream chunk would
exhaust a binding permanently. Session state therefore lasts only as long as its
session. Losing it is a transport loss, not an unknown mutation.

Each session call carries the exact claim, the opening operation ID and one of:

| Call | Identity | Retry |
| --- | --- | --- |
| Read stdout, stderr or socket bytes | Stream and byte offset | Same offset returns the same bytes while they remain in the bounded window |
| Write, close stdin, resize, signal, close socket | Next per-session sequence | The provider applies each sequence at most once and repeats its answer to a duplicate |
| Wait, info | None; observation | Free |
| Release | Final sequence | Idempotent |

Bytes below a stream's retained window refuse with a typed error and are never
re-read from another source. Sessions per binding, window bytes and call bytes
are bounded by the provider's declared limits and `max_body_bytes`.

## Fencing and revocation

The provider checks every session call against its active high-water claim for
the resource key, and against the session's opening claim. A call under any
other claim fails with `StaleClaim`. Before a higher claim becomes active, the
provider must:

1. close every session of older claims;
2. stop and join the processes those sessions started; the Docker backend
   already stops the container's entire process namespace, including detached
   children;
3. join the session custody tasks.

`ExecutionFenceAuthority::activate` already requires revoking open handles. The
cell's local checks only decide whether a result may be published.

A session call also passes the handle's local checks. The opening invocation is
still executing, and its activation fence and claim row are current. Every call
that sends bytes or signals first passes `ProviderAuthority::before_effect`. That
proves the invocation's writes at the namespace minimum. Reads release no effect,
but their bytes reach application code only under the same invocation authority.

The claim's owner digest includes the group's leader term. A new leader's first
fenced container call therefore reserves a higher claim, and its activation
revokes every session of the old term. Until then the old claim remains active
at the provider. That is the window bounded calls have today. The old leader
still needs its local authority, and a minority leader cannot commit or prove new
writes, so it can only continue an invocation it already holds.

The provider bounds that continuation. Session custody ends at the opening
operation's original deadline, when the provider closes the session's streams.
A process that outlives its streams becomes an ordinary detached container
process. The next revocation or `destroy` stops it. A binding change, such as a
replacing `start` or `destroy`, reserves a new claim and revokes sessions in the
same way. Backend shutdown closes and joins every session.

## Reconnect

Nothing reconnects or resumes transparently. After revocation, expiry or the end
of the opening invocation, handle calls refuse. The provider returns
`StaleClaim`, or the cell returns a typed ownership error. Unread output, process
memory and connections are lost. Files under the provider's workspace volume
follow its separate volume contract.

To continue, application code opens a new process or connection in a later
invocation, which runs under the current claim. This is the same resume contract
as Fleet after an ownership change, and as WebSocket increment 1.

## Unknown outcomes

An unknown opening operation follows the existing controller rule. It blocks
later mutations of the binding until `pending` and `reconcile` return its original
receipt. It is never replayed and never receives a new ID. A reconciled session
whose handle was never returned stays unreachable, and closes at its deadline.

A session call whose reply is lost is retried with the same offset or sequence
while its session lives. If the session is gone, a lost write's delivery stays
unknown. The handle reports a typed ambiguous failure and refuses further writes.
It never resends under a new sequence. The process can no longer be driven
through that handle, so the ambiguity cannot grow.

## Ports

A port session forwards only to the granted port inside the container's network
namespace. It returns redirects without following them. The provider must reach
that port without exposing it on a shared network. Options are a backend-owned
relay inside the namespace, or a private network that only the backend can route.

`Port::wait_ready` is an observation. `Port::fetch` is one bounded mutation with
a receipt, since an HTTP request may have effects. A lost reply reconciles from
that receipt and is never resent. `connect`, `connect_websocket` and
`upgrade_websocket` open sessions under the rules above.

## Outbound interception

Interception reverses the direction: the container's request must reach the
cell. Installing a route stages a replicated framework row in the invocation. The
row holds a route ID, the target pattern, the deployment route captured from the
`Fetcher`, and the exact claim. After `before_effect`, one `Configure` operation
installs the provider's egress rule. The provider owns that rule. For HTTPS it
also owns a per-run CA whose key never leaves the provider. Revoking the claim
removes both.

Each intercepted request enters Cellar as a framework command on the cell,
authenticated as the provider of that binding. The cell's leader loads the route
row and checks that its claim and deployment generation are current. It then
proves the cell's committed state at the namespace minimum and dispatches through
the recorded route. This is the shared counterpart of the Fleet ownership gate,
which every intercepted request passes today. Rows of earlier claims are stale,
and the next framework command purges them. Delivery to the target keeps the
at-least-once and unknown-outcome contract of arbitrary HTTP. Cellar adds no
deduplication.

## Current provider

No shared provider implements these contracts. The only fenced shared provider is
the [Docker controller profile](../../../../crates/cellar-container/docker.md),
`docker-exec`:

| Requirement | `docker-exec` today |
| --- | --- |
| Session custody across calls, closed and joined on revocation, expiry and shutdown | Each physical call is a job whose Engine I/O is joined within its own deadline; no stream outlives it |
| Receipt-free, claim-checked session calls through the controller, its endpoints and the TLS wire | Not in `ExecutionControllerBackend`, `ControllerEndpoint` or the remote protocol |
| Interactive process I/O | Execs attach stdout and stderr only, without stdin or a terminal; terminal options refuse |
| Per-process signals | The Engine API has no exec kill. The scaffold guarantees only `/bin/sleep`, not the shell and verified PID that native signalling uses |
| Port reachability | `NetworkMode: none` and no relay |
| Egress rule, proxy, per-run CA and provider-to-cell requests | None |

CG-17's stop condition applies: a provider that cannot enforce execution fencing
or reconcile ambiguous operations keeps admission refused.

## Admission until a provider qualifies

On a shared-group `Container`, after the handle's ownership check:

- `exec`, `port` and the three `intercept_*` methods refuse with
  `CommandFailure::UnsupportedCapability`. They refuse before any source proof,
  lifecycle admission, adapter preparation, route capture or provider I/O.
  Interception refuses before parsing its target. The invocation continues if
  application code handles the error, and its writes commit normally.
- `supports_outbound_http` and `supports_outbound_https` return `false`.
- No Fleet engine, native activation or local network is consulted.
- `exec_output` remains the supported command path.

Named provider sessions, which the language facades use, refuse in the same way.
`ControllerProvider` does not advertise these operations, so `Session::execute`
refuses them with `Validation` before authority or effects.

These are missing adapters, not documented unsupported methods. The `container`
entry of [`primitive-inventory.json`](primitive-inventory.json) lists them with
an empty `refusals` map. The acceptance validator therefore cannot accept a
refusal as their final behavior, and CG-17 stays open.

## Increments

1. **Interactive exec on the Docker profile.** Add a session call to the
   controller, its local and remote endpoints and the backend trait, refusing by
   default. In the Docker backend, add stdin and terminal execs with custody,
   positional output windows, sequenced writes, resize, wait, deadline-bounded
   streams, and close-and-join on revocation and shutdown. Add shared `Exec`
   handles to the SDK. Signals require a verified PID, as in native.
2. **Ports.** Add a fenced port path to the provider's isolation profile. Then
   add bounded `fetch` and `wait_ready`, and TCP and WebSocket sessions.
3. **Interception.** Add replicated route rows, a provider egress proxy and CA,
   and the authenticated provider-to-cell framework command.

## Qualification

Each increment needs public SDK paths on actual RF3 with the real Docker provider,
in both image modes and both durability minima. The evidence must show:

- stale-claim session calls refused after leader SIGKILL and transfer;
- processes stopped and joined before the successor's claim activates;
- custody ending at the opening deadline;
- reconnect through a new session under the new claim;
- an unknown opening operation reconciled without replay.

The CG17-08 lifecycle matrix and the coverage ledger are also required. The
refusal tests for the current contract are component evidence. They accept no
formal case and no part of the Container family.
