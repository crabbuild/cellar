<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Container sessions on shared groups

This design defines provider-owned process, port and egress sessions for
shared-group containers.

Status: design for CG17-07 and
[formal case 11](primitive-acceptance-cases.md#11-primitives_container_restart_and_fencing),
`primitives_container_restart_and_fencing`. The Docker profile supplies
[interactive exec](#increment-1-interactive-exec) and the
[port relay](#increment-2-ports), including invocation-owned connections and
leased upgrades. Its opt-in outbound profile stages a service route and owns
the offline helper and proxy. Real-provider verification is pending.

## Contract

The public API does not change. A shared-group session is a live process stream,
port connection or egress route that spans several provider calls. It follows the
[shared execution and proof contract](qualification.md#shared-execution-and-proof-contract).

| Public API | Fleet | Shared group, designed | Shared group, today |
| --- | --- | --- | --- |
| `Container::exec`, `Exec` methods | Activation- and run-owned process | Invocation-scoped provider session | Docker profile: invocation-scoped provider session; other adapters refuse |
| `Container::port` | Direct engine address | Port capability | Docker profile: capability through the port relay; other adapters refuse |
| `Port::connect`, `connect_websocket`, `upgrade_websocket` | Direct engine address | Invocation-owned connections and leased upgrades | [Shared-group port sessions](container-port-sessions.md) |
| `Port::fetch`, `Port::wait_ready` | Direct engine address | One bounded mutation, or one observation | Docker profile: one bounded mutation through the port relay, or one observation; other adapters refuse |
| `intercept_outbound_http`, `intercept_all_outbound_http`, `intercept_outbound_https` | Run-owned route through the `runc` network helper | Claim-bound provider route and replicated route row | Opt-in Docker profile |
| `supports_outbound_http`, `supports_outbound_https` | Engine configuration | Provider capability | Reflects the pinned provider policy |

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
source client and sequence, and an invocation-wide ordinal. A new operation
expires at the earlier of the original invocation deadline and the controller's
configured operation limit measured from allocation. Its completed receipt
keeps the original operation and names the session, which the provider derives
from the resource key and operation ID. A same-ID retry or receipt lookup
returns that session. It never starts a second process or connection.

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
Docker provider publishes an inactive high-water mark and closes and joins
older invocation custody. A leader move with the same running binding record
keeps the process namespace. A replacing `start`, `destroy`, history revocation
and backend shutdown also stop and join the entire namespace, including
detached children. This is [decision D1](container-port-sessions.md#decisions).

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
process. It remains until it exits or its namespace ends. A binding change,
such as a replacing `start` or `destroy`, reserves a new claim and revokes
sessions. Backend shutdown closes and joins every session.

## Reconnect

Nothing reconnects or resumes transparently. After revocation, expiry or the end
of the opening invocation, handle calls refuse. The provider returns
`StaleClaim`, or the cell returns a typed ownership error. Unread output and
invocation-scoped connections are lost. A generation change also discards
process memory. Files under the provider's workspace volume follow its separate
volume contract.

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
[Long-lived port sessions](container-port-sessions.md) design how
`upgrade_websocket` outlives its opening invocation and leader moves.

The Docker profile uses the relay. `NetworkMode: none` leaves the container only
its loopback interface, so the backend starts a relay inside the container's
namespace through the Engine's exec API. The relay connects to `127.0.0.1` on the
granted port, and its stdin and stdout travel on the backend's own exec stream.
Nothing listens on any host or container network. The relay is an ordinary process
of the container, so revocation stops it with the rest of the namespace, and the
existing fencing applies unchanged. It works the same through a local or a remote
Engine socket.

A private network would need the backend to route into a Docker network from
wherever it runs. Behind a remote Engine or a VM-hosted daemon, such as colima on
macOS, that bridge is not routable from the backend's host. Keeping other tenants
off it would need host firewall rules that the backend does not own, and
revocation would have to remove routes as well as processes.

The relay's cost is an image requirement: `/bin/busybox` with `nc` and `cat`, as
in the scaffold's Alpine base. Without it, `wait_ready` and `fetch` refuse with
`UnsupportedCapability` before any effect, as signals do without `/bin/sh`.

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

The shared SDK stages the canonical target, deployment route and exact claim
in a private SQLite row. A trusted adapter declares an enforcing authority per
protocol. It receives an opaque ingress capability during preparation and
retains it with the authenticated provider transport for that rule. Callback
access requires this capability, which holds a weak reference to the
installing node and term. Loss of that term requires rule installation under a
fresh claim.

The SDK checks the group, term, binding and deployment around rule installation.
The callback uses a private receipt sequence for the cell and matches the
proxy's original socket destination against the retained rule. It uses a fresh
command for each request and proves the source at the namespace minimum before
the deployed service receives the HTTP request. Replacing a rule invalidates
its old route ID. Advancing the binding record or its execution claim clears
the previous routes. The Docker adapter opts in with a pinned helper image.

The controller can carry bounded proxy requests and responses on receipt-free
calls over its authenticated endpoint. A receipted `Configure` installs one
rule. Each later call checks the published original `Configure` receipt and
its exact active claim before returning a request or accepting its response.
The helper can install the route while the provider is still syncing the
receipt. During that interval the mailbox cannot dispatch a callback.
The node-side adapter owns the ingress capability and passes the proxy's
original destination and request deadline through to the cell. A provider
mailbox can reoffer a delivery whose poll reply was lost. After handling the
delivery, the adapter can retry its acknowledgement by delivery ID without
dispatching HTTP again.
Revocation closes the mailbox and releases the proxy's waiters. The helper
acknowledges an empty target revision before a successor can install its rules
in a retained namespace. The Docker backend associates each mailbox with the
original `Configure` operation. The helper attaches before the application
joins its namespace and blocks direct inbound and outbound bridge traffic.
HTTPS uses an ephemeral provider-owned CA for the current proxy activation.
The application receives the public PEM at `CELLAR_EGRESS_CA`. A new claim
joins old proxy connections, drops their CA and replaces the public PEM before
it admits successor rules. The real Docker and RustFS fixtures exercise HTTP,
HTTPS and a leader transfer in both image modes and durability minima.
The helper keeps `127.0.0.1` available for the in-namespace port relay and
intercepts resolved HTTP targets on its separate synthetic address.

Reopening the original provider store durably deactivates its claims and joins
its old application and helper processes before any reactivation. An entered
mutation with no recorded outcome still requires proof of that operation.

## Current provider

The only fenced shared provider is the
[Docker controller profile](../../../../crates/cellar-container/docker.md),
`docker-exec`. It implements process sessions and fenced port relays:

| Requirement | `docker-exec` today |
| --- | --- |
| Session custody across calls, closed and joined on revocation, expiry and shutdown | One custody task per exec session; see [Increment 1](#increment-1-interactive-exec) |
| Receipt-free, claim-checked session calls through the controller, its endpoints and the TLS wire | `ExecutionControllerBackend::session`, `ExecutionController::session`, `ControllerEndpoint::session` and the `session` TLS action |
| Interactive process I/O | Stdin, separate or combined output and terminals with resize |
| Per-process signals | Only to a PID verified by the native shell handshake. The scaffold guarantees only `/bin/sleep`; an image without `/bin/sh` has no verified PID, and signals refuse |
| Port reachability | Loopback relay inside the app's network namespace, with a fenced helper namespace when egress is enabled. See [Increment 2](#increment-2-ports) |
| Port connections and WebSockets | Invocation-owned TCP and polled WebSockets, plus leased WebSocket upgrades. See [Container port sessions](container-port-sessions.md) |
| Egress rule, proxy, per-run CA and provider-to-cell requests | Opt-in `DockerOptions.outbound`. The HTTP and HTTPS leader-transfer fixture passed in-process RF3 with a real Docker Engine, both with native object storage and with RustFS |

CG-17's stop condition applies: a provider that cannot enforce execution fencing
or reconcile ambiguous operations keeps admission refused.

## Admission until a provider qualifies

On a shared-group `Container`, after the handle's ownership check:

- Without an interception authority for the requested protocol, the three
  `intercept_*` methods refuse with `CommandFailure::UnsupportedCapability`
  before parsing the target or starting an effect. `exec` and `port` require
  `ContainerAdapter::supports_sessions`.
  A port's `connect` and `connect_websocket` require
  `ContainerAdapter::supports_port_connections`, and `upgrade_websocket`
  requires `ContainerAdapter::supports_port_websocket`. Missing adapter support
  refuses before source proof, lifecycle admission or provider I/O. The
  invocation continues if application code handles the error.
- `supports_outbound_http` and `supports_outbound_https` reflect the pinned
  provider profile. The default profile refuses both.
- No Fleet engine, native activation or local network is consulted.
- `exec_output` remains the bounded command path.

Named provider sessions, which the language facades use, refuse in the same way,
including `exec` and port calls: they have no session-call path. `ControllerProvider` does not
advertise these operations, so `Session::execute` refuses them with `Validation`
before authority or effects.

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
   Implemented; see [Increment 1](#increment-1-interactive-exec).
2. **Ports.** Add a fenced port path to the provider's isolation profile. Then
   add bounded `fetch` and `wait_ready`, and TCP and WebSocket sessions. The
   relay, `fetch` and `wait_ready` are implemented. The shared owners for port
   connections and upgrades are described in [Container port sessions](container-port-sessions.md).
3. **Interception.** Add replicated route rows, a provider egress proxy and CA,
   and the authenticated provider-to-cell framework command.

## Increment 1: interactive exec

The implementation follows the rules above. These are its concrete boundaries.

**Calls.** `ExecutionControllerBackend::session` and `ControllerEndpoint::session`
take the exact claim, the opening operation ID and an opaque payload, and refuse
by default with `UnsupportedCapability`. `ExecutionController::session` requires
that ID to name a completed `Execute` receipt of this exact active claim, and the
call to arrive before that operation's original deadline; otherwise it returns
`StaleClaim`. It records nothing, shares the observations' reserved capacity and
releases the binding's admission before backend entry, so a waiting call cannot
delay revocation. Typed backend refusals pass through; any other failure makes
the call's outcome unknown. The TLS protocol carries the same call as its
`session` action.

**Opening.** `ContainerAdapter::supports_sessions` opts an adapter in; the native
adapter does so only for `docker-exec`. `Container::exec` then sends
`ContainerRequest::Exec` through the ordinary gate and lifecycle admission as one
`Execute` mutation. Its receipt holds the session's name, the verified PID and
the terminal flag. The returned `ContainerSession` keeps a grant without
lifecycle admission, so Destroy and Start stay available. The Docker backend
charges `DockerOptions::max_sessions` per binding before journaling the opening.

**Custody.** One task per session owns the Engine stream. It alone reads output,
writes stdin and applies resize and signals, so joining it ends every effect of
the session. It ends at the opening deadline, on close, or once both streams
were read to their end and the exit was observed. A consumed session holds no
stream or charge but still answers retries until its deadline. Revocation of
the binding, history revocation and backend shutdown close sessions, stop and
join the process namespace, join any opening still in flight and then join
custody, before a successor can activate. A failed mutation's quarantine closes
them and stops the namespace; the next revocation joins them.

**Windows and controls.** Each stream retains at most `max_body_bytes` of unread
output; a full window stops reading the Engine stream, which blocks the process.
Only the PID handshake's remainder can exceed it once. A read at an offset
releases the bytes below it and returns the same bytes for a repeated offset;
an offset below the window returns `Released`, which the handle reports as
`SessionFailure::Released`. Controls carry the next sequence, starting at 1.
The provider applies each at most once, queues it to custody and answers a
duplicate with the original `Applied`, `Refused` or `Uncertain` answer. A
control interrupted by closure is `Uncertain`; one custody never started had no
effect and refuses with `StaleClaim`.

**Handles.** The SDK `Exec` checks the container handle and the opening
invocation's authority on every call, so every other invocation refuses it
without contacting the provider. Writes, stdin closure, resize and signals first
pass `ProviderAuthority::before_effect`. Reads and waits use the invocation's
observation dispatch. A handle retries a lost reply only with the same offset or
sequence. If the session is gone after an unknown outcome, the call fails with
`SessionFailure::Ambiguous` and later controls refuse. Signals without a verified
PID refuse with `UnsupportedCapability` before any effect. Output and controls
are bounded by the adapter's `max_body_bytes` and the controller's payload and
result limits; a larger write is split into sequenced chunks.

The owning tests are the Docker session custody tests, the controller and TLS
session tests, and the RF3 driver
[`cell_group_docker_exec_sessions.rs`](../../../../crates/cellar/tests/support/cell_group_docker_exec_sessions.rs).
Their results are recorded in [progress](progress.md); none accepts formal case 11.

## Increment 2: ports

These are its concrete boundaries on the Docker profile, through the relay
described in [Ports](#ports).

**Relay.** Before any port effect, the backend inspects the image for
`/bin/busybox` through the Engine's archive API. Without it, the operation's
receipt records `relay`, which the adapter reports as `UnsupportedCapability`.

**Observation.** `Port::wait_ready` sends `ContainerRequest::WaitPort` as one
`Inspect` operation. The backend reads `/proc/net/tcp` and `/proc/net/tcp6` in
the container's namespace through short execs, without connecting to the
application or starting a stopped container. It answers once a listener on the
port appears, or `false` at the requested timeout or the operation's deadline,
whichever comes first.

**Fetch.** `Port::fetch` sends `ContainerRequest::FetchPort` as one `Execute`
mutation under lifecycle admission, proven with the invocation's writes. The
request body must already be in hand; a request stream refuses with
`UnsupportedCapability` before any effect. The backend starts a relay and runs
one HTTP/1.1 exchange over it, with `Host: 127.0.0.1:<port>` and
`Connection: close`. Redirects are returned, never followed. Response headers
and body together are bounded by `max_body_bytes`. The exchange ends 500 ms
before the operation's deadline, so its outcome is always a value, recorded as
the receipt: the response, or the failure `oversized`, `timeout` or `transport`.
The adapter reports a failure as an error that says the request may have
arrived. A lost reply reconciles from the receipt, and the request is never sent
again.

**Connections and WebSockets.** `connect`, `connect_websocket` and
`upgrade_websocket` still refuse. `Port::connect` returns the ordinary `Socket`,
whose shared-group owner is the invocation since
[auxiliary increment 4](auxiliary-apis.md#increment-4-tcp-sockets); that owner
still dials only TCP and TLS. The WebSocket host likewise dials its own
transport. Behind such an owner, a connection can be a session of the relay, as
[provider streams behind a socket](auxiliary-apis.md#provider-streams-behind-a-socket)
describes: its opening one `Execute` mutation, its bytes the session's stdout
and stdin, with the custody, windows and sequenced writes of
[Increment 1](#increment-1-interactive-exec). `upgrade_websocket` also hands its
socket to a client that can outlive the opening invocation, while provider
custody ends at the opening deadline; compare
[WebSocket sessions](websocket-sessions.md).

The owning tests are the relay unit tests, the provider-profile test and the RF3
driver
[`cell_group_docker_ports.rs`](../../../../crates/cellar/tests/support/cell_group_docker_ports.rs).
Their results are recorded in [progress](progress.md); none accepts formal case 11.

## Qualification

Each increment needs public SDK paths on actual RF3 with the real Docker provider,
in both image modes and both durability minima. The evidence must show:

- stale-claim session calls refused after leader SIGKILL and transfer;
- processes stopped and joined before the successor's claim activates. By
  [decision D1](container-port-sessions.md#decisions), this holds for
  generation changes; at leader moves, older-term sessions are closed and
  joined and their calls refused;
- custody ending at the opening deadline;
- reconnect through a new session under the new claim;
- an unknown opening operation reconciled without replay;
- for ports, a redirect returned rather than followed, an old-claim fetch
  refused after leader SIGKILL and transfer, and a lost fetch reply reconciled
  without a resend.

The CG17-08 lifecycle matrix and the coverage ledger are also required. The
refusal tests for the current contract are component evidence. They accept no
formal case and no part of the Container family.
