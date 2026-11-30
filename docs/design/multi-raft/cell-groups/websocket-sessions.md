<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# WebSocket sessions on shared groups

Purpose: Define shared-group WebSocket session ownership, replicated socket state, fenced output and delivery increments.

Status: design for CG17-07 and formal case 10,
`primitives_websocket_reconnect_and_stale_owner`. Increment 1 below is the
first implementation target. No increment qualifies the formal case or any
complete primitive family. Ordinary Fleet WebSockets keep their existing
contract and implementation.

## Contract

The public API does not change. A shared-group cell keeps the Fleet hibernation
model: the cell instance is not pinned while a socket is open, and each inbound
frame or close starts an ordinary invocation. Process-local transports never
enter a command receipt, replicated image or archive.

| Public API | Shared-group behavior |
| --- | --- |
| `Context::websocket_pair` | Available in a fetch invocation of a class that declares `RaftClass::cell_websockets`. The server id is a random nonzero `u64` that is unique among the cell's live sessions. |
| `WebSocket::accept_hibernating(tags)` | Stages a session row in the invocation's private transaction. The row becomes visible only when that command commits. |
| `Upgrade::into_response` | Returns the 101 response. The command receipt records the accepted session id, protocol and response headers, never a transport. |
| `send_text`, `send_binary`, `close` | Stage frames in the invocation. Frames leave only under the output rule below. |
| `serialize_attachment`, `deserialize_attachment`, `tags` | Read and write the replicated row, transactionally with the invocation's other state. |
| `Context::websockets(tag)`, `Context::websocket(id)` | Return only rows owned by the executing leader term. |
| `set_websocket_auto_response`, `websocket_auto_response`, `auto_response_timestamp` | The pair is replicated. The session owner answers matching frames without an invocation and keeps the timestamp in memory. |
| `Invocation::WebSocketMessage`, `Invocation::WebSocketClose` | One framework command per inbound frame or close, executed by the cell's current leader. |
| `accept`, `accept_polled`, `next`, `closed`, `Context::accept_websocket`, `connect_websocket`, `upgrade_websocket` | Refuse with `UnsupportedCapability`. They pin an activation or need an outbound session owner; see the increments below. |

Inbound frames are delivered in order per socket and at most once. An
ambiguous command outcome closes the transport instead of resubmitting the
frame under a new identity. A same-identity retry still returns the original
receipt. Durable replay of frames is not promised, matching the Fleet API.

## Session identity and replicated state

Each live session is one row in the cell's private image, owned by framework
code and unavailable to application SQL:

| Field | Meaning |
| --- | --- |
| `id` | Server socket id; primary key |
| `owner` | SHA-256 of the group history, leader member and leader term that accepted the session |
| `protocol`, `tags` | Negotiated subprotocol; at most 10 tags of 1 to 256 bytes each |
| `attachment` | Encoded structured value, at most 16 KiB |
| `opened_ms` | Captured invocation time |

A cell holds at most 1,024 live sessions in increment 1. The replicated
auto-response pair keeps the existing 2,048-byte request and response bounds.
Oversize values refuse before commit with a typed error. They are never
truncated or moved out of the replicated image.

The owner digest binds a session to one leadership term. The executing
invocation computes its own owner digest from its activation fence. Rows with a
different owner are stale: listing and lookup skip them, sends to them refuse,
and the next framework command on that cell deletes them. That command runs on
the current leader, so the deletion is replicated like any other write.

## Opening a session

A WebSocket upgrade enters through the ordinary stateless native ingress
(`native_ingress::fetch`) and the existing `cell_fetch` command. Increment 1
requires the session owner and the executing leader to be on the same node:

1. The ingress registers the request's existing ingress nonce in its node-local
   session registry before submitting the command.
2. The leader runs the fetch handler only when its own node registry holds that
   nonce. Otherwise it returns a 503 response without invoking application code.
3. The handler accepts one hibernatable socket and returns its 101 response.
   The command commits the session row with the handler's other writes.
4. After the proven receipt returns, the ingress claims the registered session
   and completes the HTTP upgrade. The transport binds to the leader's
   activation fence.
5. If the client disconnects before the upgrade completes, the ingress submits
   a close command with code 1006, so the handler observes transport loss.

Only the leader executes commands; followers apply its committed images. The
node-local nonce check therefore cannot diverge between replicas.

## Inbound frames and close

The session owner submits each inbound text or binary frame as the framework
`__cellar_websocket` command through the ordinary ingress command path, with its
original deadline and admission. It waits for that receipt before submitting the
next frame. Peer close and transport loss submit the same command with the close
code, reason and clean flag. Executing a close removes the row after the handler
returns. A command that finds a stale or missing row refuses before invoking the
handler, and the session owner closes the transport with 1012.

## Outbound frames: durability gate and term fence

An invocation's staged frames leave only when all of the following hold:

1. The handler returned successfully. A failed or cancelled invocation discards
   its staged frames, because its writes may not commit.
2. A framework checkpoint (`confirm_checkpoint`) proved every write the
   invocation made, at the namespace minimum. A Quorum minimum needs quorum; an
   S3 minimum also needs the archive proof.
3. The activation fence that executed the invocation is still current for the
   group's leader term, and each target row is owned by that term.
4. The node's session registry still holds a transport for the session under
   the same owner digest.

Frames for one socket keep their staged order. A failed checkpoint closes the
cell's sessions on that node with 1011, as Fleet does when it cannot prove a
write durable. A stale fence discards the frames and closes those sessions with
1012. Delivery after release is ordinary best-effort transport I/O.

## Ownership change and transport loss

In increment 1 a session lives on its leader's node. When that node loses the
group's leader term, its parked, closed or reclaimed replica retires, or the
cell's activation retires, the registry closes the cell's local sessions with
1012 (service restart). The new leader sees their rows as stale. A client then
reconnects through ordinary routing, which is the same resume contract Fleet
offers after an ownership change. Durable cell state survives through consensus.
Attachments of the lost sessions are discarded with them.

Node shutdown closes the node's replicas, which ends their leader terms. Its
sessions then close with 1012 through the same fence check.

## Increments

1. **Co-located sessions.** Replicated session rows and auto-response pair,
   framework open, message and close commands, gated and fenced output, and
   closing on ownership change, with native RF3 tests in both image modes.
   Upgrades that reach a node that does not lead the cell's group receive 503.
2. **Ingress-owned sessions.** The node holding the transport becomes the
   session owner for any leader. The owner digest names the owner node and its
   lease rather than the leader term. A leader-to-owner frame RPC carries the
   leader term, and the owner refuses an older term. Sessions then survive leader
   moves; owner loss expires the lease and starts close callbacks with 1006.
   This increment satisfies the case 10 requirement that attachments survive a
   leader kill.
3. **Polled and outbound sockets.** Event-owned server sockets and cell-dialed
   outbound sockets need an invocation-scoped owner that ends with its event.

## Qualification

Case 10 needs ordinary native and Axum ingress, upgrades, message and close
callbacks, attachments, tags, auto-responses and hibernation through actual RF3
leader kill and move, reconnect, stale-executor send refusal and reported
transport loss, in both image modes and both durability minima. The case also
needs the CG17-08 lifecycle matrix and a complete coverage ledger. Increment 1
evidence covers only its listed behavior; an increment-1 pass establishes no
case 10 acceptance.
