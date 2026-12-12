<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Long-lived container port sessions on shared groups

Purpose: Define an owner that keeps a container port WebSocket open beyond its opening invocation and across leader moves, and how dialed WebSockets and TCP connections share its provider path.

Status: generation and term fencing, leased relay custody and the shared
`Port::upgrade_websocket` adapter implemented for CG17-07 and formal cases
[10](primitive-acceptance-cases.md#10-primitives_websocket_reconnect_and_stale_owner)
and [11](primitive-acceptance-cases.md#11-primitives_container_restart_and_fencing).
It follows the user's 2026-12-02 decision: on shared groups,
`Port::upgrade_websocket` gets a long-lived session instead of a documented
refusal.

It builds on these designs:

- [container sessions](container-sessions.md): provider custody, positional
  windows and sequenced controls, from increment 1 (#253);
- the port relay of container increment 2 (#264);
- [WebSocket sessions](websocket-sessions.md): process owners, two-phase output,
  leases and renewals, from increments 2 to 4 (#228, #242, #255).

On 2026-12-02 the user accepted this design and each recommendation as a
[decision](#decisions), D1 to D6. Invocation-scoped port connections remain
increment 4.

## What a long-lived port connection needs

Two rules of the original contract motivated this design:

1. **Custody.** A provider session ends at its opening operation's original
   deadline; see [fencing and revocation](container-sessions.md#fencing-and-revocation).
   A long-lived session needs custody that outlives its opening invocation.
2. **Fencing.** The execution claim's owner digest includes the group's leader
   term, so every leader move activates a higher claim. The original Docker
   implementation stopped the namespace at each activation. Increment 1 keeps
   the namespace on a term change so the server can keep its connections.

The first rule is a custody change. The second changes the provider's fencing
contract; [decision D1](#decisions) settles it.

## Public API

The public API does not change.

| Public API | Fleet | Shared group, this design |
| --- | --- | --- |
| `Port::upgrade_websocket` | A cell socket that retains its activation and delivers `WebSocketOpen`, `WebSocketMessage` and `WebSocketClose` invocations | A long-lived port session: a process owner with invocation delivery. It outlives its opening invocation and survives leader moves (D1) |
| `Port::connect_websocket` | A socket that its event polls, living while that event runs | Invocation-scoped: a polled WebSocket on an invocation-owned transport, with no continuity across leader moves |
| `Port::connect` | An event-owned TCP socket | Invocation-scoped: the invocation-owned transport of [auxiliary increment 4](auxiliary-apis.md#contract), with no continuity across leader moves |
| A port WebSocket returned as a fetch handler's upgrade response | The engine connects the client to the container | Refused at first; see D4 |

## Owners compared

The session needs two things. One is a cell-facing owner that turns frames into
invocations and delivers staged output. The other is a container-facing
transport inside the provider's isolation boundary. Three placements are
possible:

- **A. Provider owner.** The provider backend is the session owner in the
  [WebSocket session](websocket-sessions.md) sense, and holds the transport.
- **B. Cellar owner bridged to the relay.** A Cellar process owns the session
  exactly as a [cell-dialed session](websocket-sessions.md#cell-dialed-sessions)
  does. The transport is a provider relay session that the owner reads and
  writes through receipt-free session calls.
- **C. Hybrid.** A Cellar process owns the session, as in B. The provider runs
  the WebSocket codec and exposes message-level session calls.

| Requirement | A. Provider owner | B. Cellar owner, relay bytes | C. Hybrid |
| --- | --- | --- | --- |
| Session row, event token, and the `Open`, message and close events | The provider submits framework commands to the cell, authenticated as the binding's provider | The owner submits `__cellar_websocket` commands, unchanged from #242 | As B |
| [Two-phase output](websocket-sessions.md#outbound-frames-two-phase-delivery): prepare, proof, fence, release | New leader-to-provider exchanges in the controller protocol | The existing [leader-to-owner channel](websocket-sessions.md#leader-to-owner-channel); the owner writes released frames to the relay | As B; the owner sends messages, not bytes |
| Refusing an older term's output | At the provider, which must track terms per cell | At the owner, unchanged | At the owner |
| [Leases](websocket-sessions.md#leases-and-owner-loss), [renewals](websocket-sessions.md#node-level-prober), lost rows and 1006 callbacks | The leader probes and renews the provider | Unchanged; the owner also renews the provider session's lease | As B |
| Unknown event outcomes, resolved by command identity | The provider retries commands | Unchanged | Unchanged |
| Container transport | Provider relay and a provider WebSocket codec | Provider relay bytes, with #253's custody, positional windows and sequenced writes; the codec runs at the owner | Provider relay and codec; message-level windows and sequences |
| New mechanisms | A provider-to-cell command path, an owner state machine and a codec in the provider | Leased custody for relay sessions, and a byte-stream transport at the owner | Leased custody, a provider codec and message-level session calls |
| Failures that end the session | The provider | The owner process or the provider | The owner process or the provider |
| Shared with `Port::connect` and `connect_websocket` | No | Yes: the same relay byte stream | Partly |

**Decision D2: B.** It reuses everything the cell sees from #228, #242 and
#255 without change: rows, tokens, events as commands, two-phase output with
term refusal, leases, renewals and lost-outcome resolution. It reuses #253's
provider custody for the container leg; only that custody's end condition
changes, from the opening deadline to a lease. The provider stays
protocol-agnostic, and the same relay byte stream serves TCP and polled
WebSockets.

B costs a second failure domain, the owner process, and one extra hop. A would
remove both, but it needs a provider-to-cell command path. Interception
(container increment 3) needs that same path for intercepted requests. A is
worth revisiting once that path exists; see D2.

## Design

### Opening

`Port::upgrade_websocket(url, headers)` runs inside an invocation:

Use `Port::upgrade_websocket_with_tags(url, headers, tags)` on a shared Raft
cell to assign tags when opening. Cellar validates the tags before submitting
the provider upgrade and stores them in the same row as the session. The open
callback and later leaders can look up the live session by tag.

1. **One `Execute` mutation, `container.port.connect_websocket`.** This is the
   bridge vocabulary's existing opening, and its result already records either
   the upgrade, with protocol and headers, or the declined response. It takes
   the invocation's next automatic operation ID, under lifecycle admission and
   the ordinary gate, so the invocation's writes are proven before any byte
   leaves.
   - The provider starts a relay to the granted port and sends the HTTP upgrade
     over it, with `Host: 127.0.0.1:<port>` and the application's headers and
     subprotocols.
   - The receipt records either the declined response, bounded like
     `Port::fetch`, or the 101 head and a leased relay session: its name and a
     lease token.
   - Its input names the custody: leased, for `upgrade_websocket`, or ending
     at the opening deadline, for `connect_websocket`.
   - A lost reply reconciles from that receipt, so the upgrade is never sent
     twice.
2. **A declined response** returns `UpgradeResponse::Declined` and creates no
   session.
3. **A 101** stages a session row as a cell-dialed session does.
   - The row names the executing process as owner, the hash of a fresh event
     token and the negotiated protocol, and it arms `websocket-lease`.
   - As framework data, the row also names the provider session and the
     binding generation.
   - The owner leaves the relay unread and unwritten until release.
4. **Release** installs the transport at the owner. The owner submits one
   `Open` event, then the inbound frames.
5. **A failed or aborted invocation**, or one whose outcome is unknown, makes
   the owner release the provider session. A reconciled opening that no owner
   adopted ends when its provider lease expires.

### The provider's leased relay session

The container leg is a relay byte stream with #253's custody. One task owns the
Engine stream. Unread bytes stay in a positional window of at most
`max_body_bytes`; a full window applies backpressure. Writes and the close are
sequenced controls, applied at most once.

Two rules differ from an invocation-scoped session:

- **Lease.** Only the holder of the lease token can call the session, and every
  read or write renews the lease. An idle owner renews it every 10 seconds.
  The provider closes and joins the relay within 90 seconds of the last
  renewal. It reserves the final three seconds for the physical join. Each
  renewal refreshes the full window, which matches the owner's lease toward
  the cell.
- **Fence.** Calls are checked against the session name, the lease token and the
  binding generation, not against the opening claim. A generation change,
  history revocation, `destroy` or backend shutdown closes the session. A leader
  move does not (D1).

Leased sessions count against `DockerOptions::max_sessions`, like
invocation-scoped ones; see D5.

### How events reach the cell

The owner reads relay bytes with long-polled positional reads and decodes
WebSocket frames. It answers pings and keeps the replicated auto-response pair,
as an owner does for an accepted session.

Each message is submitted as a `__cellar_websocket` command carrying the event
token. The owner waits for each receipt before submitting the next message.
The current leader runs `Invocation::WebSocketMessage` only while the row is
live and the token matches.

A close frame, or the relay's end, submits the close event with its code and
clean flag; a relay that ends without a close frame reports 1006. The owner then
releases the provider session.

An event with an unknown outcome is retried under its own command identity
until its original deadline, and under an S3 minimum it waits for its archive
proof. This is the [WebSocket contract](websocket-sessions.md#contract),
unchanged.

### How output leaves only after proof

An invocation stages `send_text`, `send_binary` and `close` frames. Delivery is
the existing two-phase rule:

1. Before its final checkpoint, the leader prepares a batch at the owner.
2. A checkpoint proves the invocation's writes at the namespace minimum.
3. The leader checks that its fence is still current, and only then releases
   the batch.

Only after release does the owner encode the frames and write them to the relay
session as sequenced writes. An owner refuses batches from terms below the
highest it accepted, so a stale leader cannot send.

A write whose provider outcome is unknown, on a session that can no longer
answer, is ambiguous. The owner closes the session with 1011 and submits a
close event; nothing is resent under a new sequence. A failed proof, a stale
fence and a discarded pending batch close as the WebSocket design already
specifies.

### What ends or keeps a session

| Event | Session row | Owner | Provider session | Container |
| --- | --- | --- | --- | --- |
| Opening invocation ends | Kept | Keeps the transport | Kept, leased | Runs |
| Opening deadline passes | Kept | Unaffected | Kept: the lease replaces the opening deadline | Runs |
| Leader move, a term-only claim change (D1) | Kept; the new leader's first release, probe or renewal carries the higher term | Refuses older-term output | Kept | Namespace kept |
| Generation change: a replacing `start`, or `destroy` | Close callback with 1006 | Sees the session closed | Closed and joined | Stopped and joined |
| History revocation or disaster fence | Ends with its incarnation | Gone or refused | Closed | Stopped |
| Owner process lost | Marked lost by the lease probe; close callback with 1006 | Gone | Lease expires within 90 seconds; relay closed | Runs |
| Owner partitioned from the leader | Lost after three failed lease probes; close callback with 1006 | After 90 seconds without a renewal, closes the transport and releases the provider session | Released, or expired | Runs |
| Provider backend shutdown or restart | Close callback with 1006 after the owner sees the session gone | Submits the close | Closed and joined; custody is process memory | Stopped, as shutdown does today |

### Fencing by generation and by term (D1)

To keep a port open across leader moves, the provider separates two fences that
today's claim combines:

- **Generation fence:** the binding's generation and resource and the history
  incarnation. These change on a replacing `start`, `destroy`, history
  revocation and disaster fencing. Activation closes every session and stops
  and joins the namespace, exactly as today.
- **Term fence:** the leader term in the claim's owner digest. A higher term
  with the same generation:
  - persists the new high-water claim;
  - refuses every operation and session call under older claims;
  - closes and joins the invocation-scoped sessions of older claims, whose
    invocations can no longer act;
  - keeps the namespace and the leased sessions.

Execution under a revoked claim is still refused. That is formal case 11's
requirement that "revoked execution is refused".

What changes is process lifetime. A process that an older term started keeps
running until its generation ends. This extends the existing detached-process
rule from opening deadlines to generations.

[Container sessions](container-sessions.md#fencing-and-revocation) and the #253
qualification require processes to be stopped and joined before a successor's
claim activates. By decision D1, that requirement holds for generation changes.
For leader moves it becomes: older-term sessions closed and joined, and
older-term calls refused.

### Dialed and TCP variants

`Port::connect` and `Port::connect_websocket` use the same relay byte stream,
with #253's invocation-scoped custody, which ends at the opening deadline. The
invocation owns them through the invocation-owned transport of auxiliary
increment 4:

- That increment's contract applies. Each write leaves only after the
  invocation's preceding writes are proven, and there is no continuity across
  leader moves.
- Under D1, a term change closes these sessions because they are
  invocation-scoped.
- `Port::connect` returns the ordinary `Socket` over that transport. The
  opening waits for the relay's TCP connect acknowledgement, and every write
  waits for the provider's control receipt.
- `connect_websocket` returns a polled WebSocket owned by the opening
  invocation. The read task carries bounded inbound frames. Application sends
  and protocol replies use the invocation's effect gate. No session row or
  callback is registered for this endpoint.

So the provider offers one relay primitive with two custody modes, an opening
deadline or a lease. The Cellar side offers two owners: the invocation, or a
process with invocation delivery.

### Proxying a port WebSocket to a client (D4)

In Fleet, a fetch handler can return the upgraded port socket as its response,
and the engine connects the client to the container. On shared groups, the
client's session belongs to its ingress process and the port session to its
own owner. Joining them without per-frame invocations would need a direct
owner-to-owner path, authorized by the leader and fenced by both leases.

Until that is designed, returning a port WebSocket as an upgrade response
refuses with `UnsupportedCapability`. Applications can relay instead: accept
the client with `accept_hibernating`, open the port session, and forward frames
in each side's message invocations.

## Increments

1. **Generation and term fencing** (D1, implemented). Leader moves keep the namespace and
   close older-term invocation-scoped sessions. Generation changes still stop
   and join. This updates #253's contract and its RF3 oracles.
2. **Leased relay sessions** (provider path implemented). The `container.port.connect_websocket` opening
   carries the handshake in its receipt. Also: lease custody and generation-scoped calls,
   counted against `max_sessions`. Component tests cover lease expiry,
   reconciliation and backpressure.
3. **Long-lived `Port::upgrade_websocket`** (adapter implemented). The Cellar owner (B) bridges the
   relay to cell-dialed session machinery: `Open`, messages, close, attachments,
   tags, auto-responses, leases and renewals.
4. **Invocation-scoped `Port::connect` and `connect_websocket`** use the
   invocation-owned transport from auxiliary increment 4. RF3 qualification
   covers opening, duplex I/O, close and refusal after invocation retirement.
5. **Proxying to a client upgrade** (D4), only if relaying through invocations
   proves too costly.

## Qualification

Each increment needs public SDK paths on actual RF3 with the real Docker
provider, in both image modes and both durability minima. It follows the
[shared execution and proof contract](qualification.md#shared-execution-and-proof-contract).
The evidence for increments 1 to 3 must show:

- an upgrade opened and a declined upgrade returned;
- messages in both directions, in order and at most once;
- attachments, tags and close callbacks from both sides;
- the session outliving its opening invocation and that invocation's original
  deadline.
- Leader transfer and leader stop, with the owner on a surviving node. Transfer
  leadership away from the owner's node before stopping the leader. The
  evidence must show:
  - frames continue in order;
  - `docker top` shows the same server process;
  - a stale leader's release is refused at the owner;
  - older-term exec sessions are closed, and their calls refused.
- Owner loss: the lease probe runs the 1006 close callback, and the provider
  lease removes the relay process within 90 seconds;
- a generation change, from a replacing `start` and from `destroy`, closing the
  session and joining the relay and the server;
- a lost `container.port.connect_websocket` reply reconciled without a second
  upgrade, counted by the server;
- an inbound event with an unknown outcome resolved by command identity, and
  under an S3 minimum, events waiting for their archive proof;
- a provider backend restart closing its sessions, whose rows become lost with
  1006.

Increment 4 repeats the port checks of #264 for `connect` and `connect_websocket`
within one invocation. It also shows that a term change closes them.

The CG17-08 lifecycle matrix and the coverage ledger are also required. The
evidence of an increment covers only its listed behavior; it accepts no formal
case.

## Decisions

On 2026-12-02 the user accepted each recommendation below as a decision.

| Decision | Options considered | Decided |
| --- | --- | --- |
| D1. Do leader moves keep the container's processes? | Keep today's stop-and-join at every claim change, so port sessions close at leader moves; or split generation and term fencing, so processes and leased sessions survive leader moves while older-term calls are refused | Split the fences. It is the only way to meet "survive leader moves", and it keeps case 11's refusal of revoked execution. Generation changes keep stop-and-join, and #253's qualification wording changes for leader moves. |
| D2. Who owns the session? | A provider owner; a Cellar owner bridged to relay bytes; or a hybrid with a provider codec | The Cellar owner bridged to relay bytes (B) now. Revisit the provider owner (A) once interception's provider-to-cell command path exists and a measured cost justifies the move. |
| D3. Which Cellar process owns it? | The process that executed the opening invocation, as #242 does; or a designated owner node per provider binding | The executing process. It matches #242 and needs no new placement state. The session survives leader moves, but not the loss of that process. |
| D4. Can a port WebSocket be returned as a client's upgrade response? | Refuse, with relaying through invocations; or a leader-authorized splice between the two owners | Refuse at first, and design a splice only if relaying through invocations proves too costly. |
| D5. Limits | Count leased sessions against `DockerOptions::max_sessions` and the cell's 1,024 sessions; or add a separate bound | Share the existing bounds. No new configuration. |
| D6. Provider lease | 90 seconds with 10-second renewals, matching the owner's cell lease; or a separate value | Match the owner's lease, so both sides of a lost owner end within the same bound. |
