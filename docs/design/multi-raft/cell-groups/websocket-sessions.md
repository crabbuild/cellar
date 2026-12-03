<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# WebSocket sessions on shared groups

Purpose: Define shared-group WebSocket session ownership, replicated socket state, fenced output and delivery increments.

Status: design for CG17-07 and formal case 10,
`primitives_websocket_reconnect_and_stale_owner`. Increment 1 (co-located
sessions) is delivered. Increments 2 (ingress-owned sessions, #228) and 3
(cell-dialed sessions, #242) are implemented; increment 2 replaces increment
1's ownership rule. Increment 4 (the node-level prober and reconciliation of
unknown event outcomes) is implemented. JavaScript cells cannot yet run on
shared groups, so the JavaScript path remains open. No increment qualifies the
formal case or any complete primitive family. Ordinary Fleet WebSockets keep
their existing contract and implementation.

## Contract

The public API does not change. A shared-group cell keeps the Fleet hibernation
model: the cell instance is not pinned while a socket is open, and each inbound
frame or close starts an ordinary invocation. Process-local transports never
enter a command receipt, replicated image or archive.

| Public API | Shared-group behavior |
| --- | --- |
| `Context::websocket_pair` | Available in a fetch invocation of a class that declares `RaftClass::durable_callbacks` and then `RaftClass::cell_websockets`; session leases run on the durable callback scheduler. The server id is a random nonzero `u64` that is unique among the cell's sessions. |
| `WebSocket::accept_hibernating(tags)` | Stages a session row in the invocation's private transaction. The row names the ingress process that holds the upgrade's transport and becomes visible only when that command commits. |
| `Upgrade::into_response` | Returns the 101 response. The command receipt records the accepted session id, protocol and response headers, never a transport. |
| `send_text`, `send_binary`, `close` | Stage frames in the invocation, at most 512 KiB of frame bytes per invocation; more refuses with `Overloaded`. Frames leave only under the delivery rule below. |
| `serialize_attachment`, `deserialize_attachment`, `tags` | Read and write the replicated row, transactionally with the invocation's other state. |
| `Context::websockets(tag)`, `Context::websocket(id)` | Return the cell's live rows, wherever their owners are. Rows marked lost are skipped. |
| `set_websocket_auto_response`, `websocket_auto_response` | The pair is replicated and delivered to every session owner of the cell. Owners answer matching frames without an invocation. |
| `auto_response_timestamp` | Kept by the session owner, which reports it with each inbound event and lease probe. The leader returns the latest reported value. |
| `Invocation::WebSocketOpen`, `Invocation::WebSocketMessage`, `Invocation::WebSocketClose` | One framework command per open of a dialed socket, inbound frame or close, executed by the cell's current leader. |
| `Context::connect_websocket`, `Context::upgrade_websocket` | Dial from the executing leader's process during the invocation; that process owns the session. See [cell-dialed sessions](#cell-dialed-sessions). |
| `Context::accept_websocket`, `WebSocket::next`, `WebSocket::closed`, `WebSocket::accept`, `WebSocket::accept_polled` | Shared invocation-delivered sockets refuse with `UnsupportedCapability`. An invocation-owned port client can poll `next` and `closed`. See [polled endpoints](#polled-endpoints). |

Inbound frames are delivered in order per socket and at most once. An event
whose outcome is unknown, for example because the leader moved before its
reply, is resolved by its own command identity: the owner retries the same
command and input until the event's original deadline. A committed event
returns its original receipt, and an uncommitted one runs once. A definite
leadership or readiness refusal is retried the same way. The transport closes
only when the outcome is still unknown at the deadline or the cell refuses the
event for overload; the frame is never resubmitted under a new identity. Under
an S3 minimum an event also waits for its archive proof. Outbound frames reach
a client in staged order or its session closes; a client never observes a gap.
Durable replay of frames is not promised, matching the Fleet API.

## Session identity and replicated state

Each live session is one row in the cell's private image, owned by framework
code and unavailable to application SQL:

| Field | Meaning |
| --- | --- |
| `id` | Server socket id; primary key |
| `owner` | Node id, disk lineage and process generation of the ingress process that holds the transport |
| `token` | SHA-256 of the session's event token |
| `protocol`, `tags` | Negotiated subprotocol; at most 10 tags of 1 to 256 bytes each |
| `attachment` | Encoded structured value, at most 16 KiB |
| `opened_ms` | Captured invocation time |
| `lost` | Set when the owner no longer holds the transport; the row awaits its close callback |

A second framework table counts consecutive failed lease probes per owner. A
cell holds at most 1,024 sessions. The replicated auto-response pair keeps the
existing 2,048-byte request and response bounds. Oversize values refuse before
commit with a typed error. They are never truncated or moved out of the
replicated image.

The owner names a process, not a leader term, so a session survives leader
moves. A restarted node is a new process: its former sessions are lost.

## Opening a session

A WebSocket upgrade enters through the ordinary stateless native ingress
(`native_ingress::fetch`) and the existing `cell_fetch` command, on any node:

1. The ingress reserves the request's ingress nonce in its process-local session
   owner and draws a random 32-byte event token. It submits the command with an
   upgrade descriptor: the nonce, its own process identity and the token's
   hash. The descriptor is framework data that application code never sees.
2. The cell's leader runs the fetch handler. The handler accepts one
   hibernatable socket and returns its 101 response. The row names the
   descriptor's owner and token hash and commits with the handler's other
   writes.
3. Delivery (below) prepares the open at the owner before the proof and
   releases it after. A released open installs the transport for the
   reservation.
4. After the proven 101 receipt returns, the ingress claims the installed
   transport and completes the HTTP upgrade. A receipt whose open was never
   released, because its leader failed in between, refuses the upgrade with 503.
   That row becomes lost under the lease rules.
5. If the client disconnects before the upgrade completes, the ingress submits
   a close command with code 1006, so the handler observes transport loss.

Only the leader executes commands; followers apply its committed images. The
descriptor travels in the replicated command input, so every replica decides
from the same owner.

## Inbound frames and close

The session owner submits each inbound text or binary frame as the framework
`__cellar_websocket` command through the ordinary ingress command path, with its
original deadline and admission. It waits for that receipt before submitting the
next frame, retrying an unresolved outcome under the same identity as the
[contract](#contract) describes. Peer close and transport loss submit the same command with the close
code, reason and clean flag. Each command carries the event token and the
owner's latest auto-response timestamp for the session. The leader runs the
handler only when the row is live and the token hashes to the row's token.
Executing a close removes the row after the handler returns. A refused command
invokes no handler, and the session owner closes the transport with 1012.

## Outbound frames: two-phase delivery

Each owner process keeps, per cell, the highest leader term it has accepted and
at most one pending batch. A leader numbers its batches per cell and owner
within its term. An invocation's staged frames, opens and auto-response change
leave as follows:

1. The handler returned successfully. A failed or cancelled invocation discards
   its staged output.
2. Prepare. Before its final checkpoint, the leader sends each owner its batch
   with the leader term. The owner refuses a term lower than the highest it
   accepted. Otherwise it keeps the batch pending without delivering it. A
   failed or unanswered prepare marks that owner's targeted sessions lost in
   the invocation's own transaction, so a committed state never lists a
   session that may have missed committed output.
3. Proof. A framework checkpoint (`confirm_checkpoint`) proves every write the
   invocation made, at the namespace minimum. A Quorum minimum needs quorum; an
   S3 minimum also needs the archive proof.
4. Fence. The activation fence that executed the invocation is still current
   for the group's leader term.
5. Release. The leader tells each prepared owner to deliver its batch. The
   owner installs opens and queues frames in staged order.

A failed proof aborts the prepared batches and closes their targeted sessions
with 1011, as Fleet does when it cannot prove a write durable. A stale fence
aborts them and closes their targeted sessions with 1012. An owner that receives
a higher term, or a new prepare, while a batch is still pending cannot tell
whether that batch committed. It discards the batch and closes its targeted
sessions with 1012. A slow client that exceeds 256 queued frames closes with
1008.

## Leader-to-owner channel

Delivery and probes use a dedicated Raft control-lane exchange, authenticated
like the other control exchanges and bound to its TLS session. The source is the
leader replica of the cell's group and the target is the owner's exact process.
The leader resolves the owner's endpoint from the namespace command-origin grant
that admits the owner's commands, or from its peer pool, and requires the same
process generation. The owner accepts an exchange only for its own process and
only from a replica that its routing view lists for the cell's group. It binds
each cell to the group of its first delivery and refuses another group. A
session owned by the leader's own process uses the same state machine without
the network.

| Exchange | Effect at the owner |
| --- | --- |
| Prepare | Keep one batch pending: opens, frames, auto-response change |
| Release | Deliver the pending batch with the same term and number |
| Abort | Discard the pending batch; optionally close its targeted sessions with a code |
| Probe | Adopt the term, renew the cell's lease, close unlisted sessions, report held ids and timestamps |
| Renew | Adopt the term, renew the cell's lease and report held ids, leaving pending batches and unlisted sessions alone |

One exchange carries at most 512 KiB of frames and 1,024 ids, which fits the
transport's per-peer control budget.

## Leases and owner loss

Opening a session arms the framework work reason `websocket-lease`. Its lease
command probes each owner with the ids of its live rows and the replicated
auto-response pair. It runs every 60 seconds, every 10 seconds while an owner
has failed probes, and at once on a lease event from the
[node-level prober](#node-level-prober):

- The owner adopts the term, renews its lease for the cell, closes its local
  sessions of the cell that the probe does not list with 1012, and replies with
  the ids it holds.
- Rows that a reachable owner does not hold become lost.
- An owner whose exact process is no longer granted, after a restart or
  removal, loses all its rows.
- An owner that fails three consecutive probes loses all its rows.

One lost session per work command then receives its close callback with code
1006 and `was_clean` false, and its row is deleted. The work re-arms at once
while lost rows remain, after 10 seconds while an owner has failed probes and
after 60 seconds while sessions remain. Measure those intervals from the
start of the current probe, including time spent waiting for its result. A
new leader without an index can wait up to 60 seconds to start the first
probe. Two failed-probe intervals and the final five-second exchange then
consume up to 85 seconds in total before the close callback and its proof.
When no sessions remain, the work completes without re-arming.

An owner that receives no release, probe or renewal for a cell within
90 seconds closes that cell's sessions with 1012 and submits their close
commands with 1006, best effort. That exceeds the lease command interval, so a
cell whose current leader has not yet indexed it for renewal keeps its
sessions. A partitioned owner therefore closes its transports, and the leader
reports their loss, in bounded time.

## Node-level prober

The node-level prober (increment 4) moves routine renewal rounds out of
consensus while keeping loss reporting in commands:

1. Each leader process indexes the cells it leads that have sessions: the
   leader fence and each owner's live ids. A cell's first session event in a
   leader term, every lease command and every command that opens, dials,
   removes or loses a session refresh its entry from the rows. An entry is
   dropped once its fence is no longer current, an owner reports a newer
   term, or the cell has no live rows. A process indexes at most 16,384 cells;
   a cell past that bound is renewed only by its lease command.
2. Every 10 seconds the prober sends each indexed owner a `Renew` exchange
   with its listed ids, without a command, at most 16 at a time. `Renew`
   adopts the term, renews the owner's lease for the cell and reports held ids
   with their auto-response times. It never resolves a pending batch, revokes
   an unlisted session or changes the pair: it may overlap a command's
   delivery, and the index may lag that command's rows. An owner that holds no
   transport of the cell answers without creating any state. Only lease
   commands, which run between the cell's commands, probe authoritatively.
3. A missing id, a replaced process or a failed renewal submits a lease event
   to the cell: a session-free `__cellar_websocket` event that arms its lease
   work for now, at most once per cell and renewal interval. The lease command
   then probes, marks rows lost and runs close callbacks as above. A renewal
   that this process could not send, for lack of transport capacity or while
   closing, says nothing about the owner and wakes nothing. A forged lease
   event can only run a lease early.
4. The lease work re-arms every 60 seconds while sessions remain, so a cell
   whose leader has no entry yet, for example just after a leader move, is
   still probed. Owners keep a 90-second lease.

A cell with sessions then costs one lease command per minute instead of six.
An unreachable owner is lost after three failed lease probes 10 seconds apart,
which its first failed renewal starts: well under a minute after its last
contact, as with the earlier 10-second probes. A replaced process or a missing
id is reported by the first lease probe.

Owners learn the replicated auto-response pair from each released batch that
changes it, from each batch that opens a session there and from each lease
probe. Renewals do not carry the pair, because a renewal can overlap a command
that changes it. Each renewal is one control exchange per cell and owner, as a
probe is; renewing a group's cells at one owner in a single exchange is a
possible follow-up.

## Cell-dialed sessions

`Context::connect_websocket` and `Context::upgrade_websocket` dial from the
process that executes the invocation, under the class's egress policy. That
process owns the resulting session, exactly as an ingress process owns an
accepted one:

1. The dial completes inside the invocation. A declined HTTP upgrade returns
   its ordinary response and creates no session. A failed dial refuses with
   its typed error.
2. The invocation stages a session row that names the dialing process and the
   hash of a fresh event token, and arms the lease like an accepted session.
   The connection stays unread and unwritten until the open is released.
3. Release installs the transport. The owner then submits one `Open` event,
   which runs `Invocation::WebSocketOpen` with the negotiated protocol, before
   any inbound frame. A failed or aborted invocation closes the connection
   with 1001; an unknowable outcome closes it with 1012.
4. Inbound frames, closes, output, leases and leader moves follow the rules
   above. The dialed connection survives a leader move while its owner lives.

Frames the remote peer sends before release wait in the connection's receive
buffer. They are submitted in order after the `Open` event.

## Polled endpoints

Shared-group server endpoints use invocation delivery. The following server
endpoints refuse with `UnsupportedCapability`:

- `WebSocket::accept` pins a resident activation, which a shared cell does not
  have.
- `WebSocket::accept_polled` needs its opening event to keep running after its
  101 response. A shared-group command ends when its response returns.
- `Context::accept_websocket` consumes an upgrade in process. In a shared-group
  deployment that upgrade comes from another shared-group session, whose
  transport belongs to its own owner process and cannot be bound to the
  consuming invocation.

[`Port::connect_websocket`](container-port-sessions.md#dialed-and-tcp-variants)
opens a client that can poll `next` and `closed` in its opening invocation.
Its transport is retired when the invocation ends. Sends wait for proof of the
invocation's preceding writes.

## Ownership change and transport loss

Leader moves do not move sessions. The new leader reads the same rows, and its
first release or probe carries its higher term. Owners then refuse output from
older terms. A stale executor cannot send: its fence fails before release, and
its writes cannot commit. A leader that fails during delivery closes only the
sessions with a pending batch. A client of any other session keeps its
connection, attachment and tags, and later output reaches it in order.

Owner process loss ends its transports. Its rows become lost under the lease
rules, and the current leader runs their close callbacks with 1006. A draining
node closes the transports it owns with 1012 and submits their close commands
with 1006, best effort; the lease covers a command that cannot be admitted.

## Increments

1. **Co-located sessions** (delivered). Replicated session rows and
   auto-response pair, framework open, message and close commands, gated and
   fenced output, and closing on ownership change, with native RF3 tests in
   both image modes. Upgrades that reached a node that did not lead the cell's
   group received 503.
2. **Ingress-owned sessions** (implemented). Upgrades from any node, the
   process owner and event token, two-phase delivery over the leader-to-owner
   channel, owner-side term refusal, leases with 1006 close callbacks, and RF3
   tests through leader moves and owner loss. This increment addresses the
   case 10 requirement that attachments survive a leader kill.
3. **Cell-dialed sessions** (implemented). Dialed sessions owned by the
   dialing process with an `Open` event, and typed refusals for
   activation-pinned, event-polled and in-process consumed endpoints.
4. **Node-level prober** (implemented). Routine renewals without commands,
   lease events for detected loss, a 60-second lease work interval, and
   reconciliation of unknown event outcomes by command identity.

## Qualification

Case 10 needs ordinary native and Axum ingress, upgrades, message and close
callbacks, attachments, tags, auto-responses and hibernation through actual RF3
leader kill and move, reconnect, stale-executor send refusal and reported
transport loss, in both image modes and both durability minima. The case also
needs the CG17-08 lifecycle matrix and a complete coverage ledger. Increment
evidence covers only its listed behavior; an increment pass establishes no
case 10 acceptance.
