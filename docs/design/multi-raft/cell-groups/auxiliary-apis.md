<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Auxiliary APIs on shared groups

Purpose: Define shared-group behavior and delivery increments for the auxiliary APIs that still refuse through the Fleet-only turn guard.

Status: design for CG17-07 and formal case 12,
`primitives_stateless_bindings_and_ephemeral_resources`. Increment 1 is delivered
in [#229](https://github.com/crabbuild/cellar/pull/229); see its
[checkpoint](progress.md#shared-group-critical-sections-and-html-rewriting--2026-11-29).
Increment 2, abort timers and streams, is delivered in
[#256](https://github.com/crabbuild/cellar/pull/256); see its
[checkpoint](progress.md#cg-17-shared-group-abort-timers-and-streams-auxiliary-increment-2).
Increment 3, the Worker Loader, is delivered in
[#263](https://github.com/crabbuild/cellar/pull/263); see its
[checkpoint](progress.md#cg-17-shared-group-worker-loader-auxiliary-increment-3).
Increment 4, TCP sockets, is delivered in
[#270](https://github.com/crabbuild/cellar/pull/270); see its
[checkpoint](progress.md#cg-17-shared-group-tcp-sockets-auxiliary-increment-4).
Server-sent events are delivered in [#321](https://github.com/crabbuild/cellar/pull/321)
and, for JavaScript and Python, [#325](https://github.com/crabbuild/cellar/pull/325).
Native facets are delivered in [#322](https://github.com/crabbuild/cellar/pull/322)
and [#325](https://github.com/crabbuild/cellar/pull/325) under the [facets design](facets.md).
No increment qualifies the formal case or any complete primitive family.
Ordinary Fleet behavior is unchanged.

## Shared execution facts

These contracts reuse the existing shared command model; none adds a consensus
path:

- One invocation of a cell holds that cell's writer while it runs. A pending
  invocation can park the writer only when it has no unproven private writes
  and every active framework task of its command is proven external I/O
  (`ActiveCommand::can_park`).
- A command finishes only after its root callback returns and every framework
  task it scheduled has joined. A failed task fails the command
  (`CellRpcTurn::poll`).
- An unreferenced task is polled with the command's work, also while the
  writer is parked, but it never counts as work: it cannot keep the writer or
  extend the command. It is dropped when the root callback returns.
- External I/O enters only through `RaftDispatch::schedule_io` or
  `schedule_read`, after the invocation's exact source checkpoint and inside its
  original deadline. While the writer is parked, only that owned I/O and
  unreferenced tasks run; the application continuation waits for the writer.
- A shared `cell_fetch` response is part of the command receipt. A streamed
  response drains into that receipt, so no byte leaves before it.

## Contract

| Public API | Shared-group behavior | Increment |
| --- | --- | --- |
| `Context::block_concurrency_while` | Runs the callback as joined framework work of the current invocation. While it runs the command cannot park, so the cell writer stays held across SDK waits and no other invocation of the cell enters. Its writes commit with the invocation. Nested blocks finish before their parent returns, and a constructor's blocks finish before any handler of that instance runs. The 30-second limit and the invocation's original deadline both apply. A failure or timeout fails the invocation, discarding its private writes, and the instance is never reused, as Fleet resets the object. | 1 |
| `HtmlRewriter::transform` and its handlers | The rewriter pump is joined framework work. Handlers run inside the invocation with its storage and authority. Read the rewritten body inside the invocation, or return it from a fetch handler, which drains it into the receipt. | 1, 2 |
| `Context::abort_timeout` | An unreferenced timer task. It can end a parked SDK call that takes the signal, never extends the command and ends with the root callback. | 2 |
| `*_with_signal` SDK calls | The owned I/O task observes the signal, so an abort ends a call whose writer is parked. HTTP and service I/O stops; a cell binding still completes its admitted child. | 2 |
| `Request::with_byte_stream`, `Context::wait_until_byte_stream`, `write_stream_chunk`, `finish_stream` | The producer is joined work. The sending call reads the whole request body before its source proof, within the checkpoint bound. | 2 |
| `Response::into_http` with a streamed body | Admitted. A fetch invocation drains the body into its receipt, within the result bound and the original deadline. | 2 |
| `Context::loader` and Worker Loader calls | An activation-owned loader on the shared activation, admitted by deployment validation. Every load, `fetch` and RPC enters through proven owned I/O, as service bindings do. Loaded workers retire with their activation. | 3 |
| `Context::connect` (TCP) | An invocation-owned transport that closes when the invocation ends or its fence changes. Each write leaves only after the invocation's preceding writes are proven. There is no continuity across leader moves. A provider-backed byte stream can sit behind the same `Socket` later. | 4 |
| `Context::facets` | Shared cells. Child databases live inside the replicated parent image and commit atomically with it ([layout](facets.md), [#322](https://github.com/crabbuild/cellar/pull/322), [#325](https://github.com/crabbuild/cellar/pull/325)). JavaScript and Python cells open children supporting Fetch, JSON RPC, alarms and upgrades through `ctx.facets` ([language facets](facets.md#javascript-and-python-cells)); Fleet language cells refuse them. Acceptance steps remain in [facets](facets.md#movement-recovery-and-acceptance). | Facets |
| `Context::assets` | Delivered in [#220](https://github.com/crabbuild/cellar/pull/220) by the shared Assets owner. | — |
| `Context::open_sse` (server-sent events) | Native cells declare `RaftClass::cell_sse`; JavaScript `openSse` and Python SSE sessions use the same owner ([#321](https://github.com/crabbuild/cellar/pull/321), [#325](https://github.com/crabbuild/cellar/pull/325)). Sessions follow the shared WebSocket lease protocol, described [below](#streamed-responses). A stream survives a leader move while its ingress lives; the client reconnects after owner loss. | SSE |
| Other long-lived response streams | Unsupported: no other response stream outlives its invocation. A stream that does not end fails at the deadline. | Follow-up |

An API whose increment has not landed keeps refusing with
`UnsupportedCapability` before any effect.

## Increment 1: joined invocation work

`block_concurrency_while` schedules its callback through the command's framework
work queue, as asynchronous `Storage::transaction` already does. That work is
not external I/O, so it keeps the writer installed. It is scheduled
immediately, before the returned future is first polled, and joins before the
receipt even if that future is dropped. The command's existing work bound
(`max_pending_transactions`, 32 by default) limits concurrently active blocks.
The 64-level nesting limit is unchanged. Another invocation of the same cell,
including a recursive call from inside the block, cannot enter until the block
finishes, as with Fleet's closed input gate.

Constructor blocks are recorded while the shared factory creates an instance.
That instance's invocations wait for them before calling the handler, as with
Fleet's initialization blocks.

`HtmlRewriter::transform` runs its pump as joined framework work instead of
`wait_until`. Shared output bypasses Fleet's response channel gate, because its
bytes can leave only through the invocation's proven receipt.

## Increment 2: abort timers and streams

### Abort timers

`Context::abort_timeout` schedules an unreferenced task on the invocation's
command. Its delay runs from the call. The SQL owner polls it with the
command's work, so it fires even while the writer is parked or held by another
invocation. It never extends the command and is dropped when the root callback
returns.

| Case | Behavior |
| --- | --- |
| Timer after the root returns | Dropped with the root; the signal never aborts, even while joined work still runs. Fleet keeps timers while background work runs. |
| Abort listeners | Run when the timer fires. A listener that runs while the writer is parked cannot use Storage. A throwing listener is reported and does not fail the invocation. |
| Bound | At most the command's work bound (`max_pending_transactions`) of pending timers; more refuse with `Overloaded`. |
| Refusals | `UnsupportedCapability` after the root returns or in a synchronous command; a stale context refuses as other SDK calls do. |

While the writer is parked, the application continuation is not polled, so
only owned I/O can observe an abort. These calls pass their signal into that
I/O, which keeps each call's existing abort contract:

| Calls | Owned I/O on abort |
| --- | --- |
| `Context::fetch_with_signal`, `service::Fetcher::fetch_with_signal`, `service::Fetcher::rpc_with_signal` | Stops the external call, as the original deadline and a dropped caller do. |
| `Context::fetch_cell_with_signal`, `cells::Stub::fetch_with_signal`, `rpc_with_signal`, `call_with_signal` | Requests the parked writer, so the caller's root returns the abort with the child's identity. The binding still completes its admitted child, and the parent's receipt waits for it, as when the caller is not parked. |

An aborted binding call reports an ambiguous outcome to its caller, although
the child itself continues. Reconcile it as any other unknown outcome.

### Request streams

A shared request body produced by `Request::with_byte_stream` is read by the
call that sends it. The call reads inside the invocation with the writer held
and before its source proof, so that proof covers every write the producer
made. The body is bounded by the source checkpoint bound less the request's
route, method, URL and headers, and by the original deadline.

- `Context::fetch`, `service::Fetcher::fetch` and cell fetch bindings
  materialize their bodies. Assets drop a body without reading it, as before.
- A body over its bound refuses with `Overloaded`. A body still unfinished at
  the deadline fails with `DeadlineExceeded`. Neither sends any request byte.
- A cell fetch binding reserves its child ordinal when called, so child
  identities keep the program order of the calls.
- `wait_until_byte_stream` registers the producer as joined invocation work:
  it holds the writer while it runs, and the command finishes only after it
  does. Its failure reaches the stream's consumer, as on Fleet.
- `write_stream_chunk` and `finish_stream` await no Fleet output gate. A
  shared stream's bytes leave only behind the invocation's own proof: the
  source proof of a request or the receipt of a response.

### Streamed responses

Decided on 2026-12-01. A shared fetch handler may return a streamed response.
Before encoding the receipt, the invocation drains the body into it, within
the cell's result bound and the invocation's original deadline. No byte leaves
before the receipt, so a client receives the complete body only after the
whole invocation is proven.

| Outcome | Result |
| --- | --- |
| Body fits the result bound by the deadline | The receipt carries it as a buffered body; replay returns the same bytes. |
| Body over the result bound | The invocation fails with `CommandFailure::Overloaded`. |
| Body unfinished at the original deadline | The invocation fails with `RuntimeError::DeadlineExceeded`. |
| Stream error | The invocation fails with that error. |

A failure fails the invocation, not only its response. The bounded body
collectors from [#211](https://github.com/crabbuild/cellar/pull/211) and
[#212](https://github.com/crabbuild/cellar/pull/212) refuse the call that
collects, and here that caller is the invocation itself. A buffered response
over the result bound already fails it. Private writes since the last proven
checkpoint roll back, and no partial or substituted response is committed.
Before the invocation stages any checkpoint, that rollback is complete: the
failure is a known non-commit, and a calling cell receives it without a retry.

Native shared cells with `RaftClass::cell_sse` enabled can open server-sent events
with `Context::open_sse` on a GET that explicitly accepts `text/event-stream`.
The cell commits the opening response's headers and session identity. The
ingress node claims the session only after the opening receipt is proven. The
session uses the same bounded delivery and lease protocol as shared WebSocket
sessions, and later invocations resolve it using their current cell context.
They release each message only after proving their own writes. A leader move
preserves the stream while its ingress process remains live. The client starts
a fresh stream after a disconnect or owner loss. The opening receipt carries
no event backlog.

## Increment 3: Worker Loader

A deployment's `worker_loaders` bindings are admitted for shared classes.
Deployment validation checks each name against the class's other bindings and
vars and adds the sorted names to the configuration digest, so a cell group
refuses a deployment whose loaders differ from the ones its cells were
admitted with. A configuration without loaders keeps its digest.

The cell's shared activation owns its loader. `Context::loader` returns a
loader for a declared binding; the handles it creates belong to that
activation. A named load is shared by later invocations of the same
activation while a handle keeps it alive, as on Fleet. Every loaded worker
retires with the activation, for example after its leader term ends, and a
new activation, such as one on a new leader, loads again. There is no
continuity across activations.

| Operation | Shared-group behavior |
| --- | --- |
| `Loader::load`, `Loader::get` | The returned handle is usable at once. The code callback runs as joined work of the invocation: it holds the cell writer and can use Storage. The worker is then admitted and started as owned I/O, after the source proof of every preceding write, including the callback's. The command joins the load before its receipt. A failed load fails later calls to that worker, as on Fleet, not the invocation. |
| `Entrypoint::fetch`, `fetch_with_tail`, `rpc` | Owned I/O after the source proof, as service bindings. A request is bounded by the source checkpoint bound less its route, which adds the entrypoint's name and properties; a streamed body is read inside the invocation first. Responses and RPC results are bounded by the result bound, and the original deadline applies. A request over its bound refuses with `Overloaded` before anything is sent; a response or result over its bound fails the call with `Overloaded`. |
| `Entrypoint::rpc_with_signal` | The owned I/O observes the signal, so an abort ends a call whose writer is parked. |
| Ending a call | An abort, the deadline or a dropped caller ends the owned I/O and cancels the loaded event. |
| `Worker::dispose`, `Worker::wait_ready` | As on Fleet. Disposal releases the load at once and sends nothing outside the group. |
| Environment and outbound service fetchers | Route through the deployment generation that serves the invocation's own service bindings. |
| `Worker::cell_class` | Refused with `Context::facets`. |

Loaded code runs as an ordinary worker outside the cell group, like a service
binding's target. Its own effects are not part of the invocation's receipt;
the invocation receives a call's response inside the bounds above.

Like other owned I/O, a load or call refuses inside an open Storage
transaction. Because the load's owned I/O starts from joined work after its
callback, a load whose callback finishes while the root holds a transaction
open fails, and later calls to that worker report the failure.

## Increment 4: TCP sockets

The invocation owns every socket it opens. Its command holds each transport
and closes it when the command ends: after it commits, when it fails or is
cancelled, and when its fence changes, which fails the invocation. A socket
handle that outlives its invocation refuses later use with an ownership error,
also in another invocation of the same activation. Nothing continues across a
leader move: the new leader's invocations connect anew.

| Operation | Shared-group behavior |
| --- | --- |
| `Context::connect` | Egress policy as on Fleet. The dial and any TLS handshake run as owned I/O after the source proof of the invocation's preceding writes. |
| Writer `write` and `close`, `Socket::close`, `start_tls` | Owned I/O after a proven checkpoint of the invocation's preceding writes; an unchanged proof is reused. Accepted and ordered at call time, they run even if their answers are dropped, as on Fleet. |
| Reader `read` and `read_into` | Owned I/O that may reuse an unchanged source proof. A pending read lets the writer park. A read whose answer is dropped ends without taking bytes, so it cannot keep the command open. |
| `opened`, `closed`, locks and half-open behavior | As on Fleet. |

Every operation keeps the invocation's original deadline and fails with
`DeadlineExceeded` past it. Like other owned I/O, socket operations refuse
inside an open Storage transaction. Application bytes reach the peer only
behind the proof. Closing at the end of the invocation or at a fence change
sends no application bytes; after a failed invocation, the peer only sees the
connection end, as it would after a leader loss.

### Provider streams behind a socket

The owner does not depend on where the bytes travel. It owns a socket ID in
the host TCP registry, proves sends, orders operations and closes the ID with
the invocation. Only the opening is transport-specific: this increment's
opening dials TCP or TLS and publishes the stream under the ID.

A container port connection can open a relay session instead and publish a
stream adapter under the same `Socket`. The
[long-lived port session design](container-port-sessions.md#dialed-and-tcp-variants)
plans this for `Port::connect`, and for `Port::connect_websocket` with a polled
WebSocket on top. The opening is one `Execute` mutation that starts the
[port relay](container-sessions.md#increment-2-ports) as a session. The
adapter's writes are session calls with the next per-session sequence, its reads
are offset reads within the relay's window, and its shutdown and close are the
session's close and release calls, reusing the custody, windows and sequencing
of [interactive exec](container-sessions.md#increment-1-interactive-exec). The
owner's proof precedes each sending call, which is what the provider's
`ProviderAuthority::before_effect` requires. The provider's custody ends at the
opening operation's deadline, and a leader move closes the session; the handle
still closes with its invocation. A write whose reply is lost becomes the
socket's write error, which refuses later writes, as the session design
requires. The registry needs one addition: a sibling of `host_tcp::connect_in`
that publishes any byte stream under the socket's ID. Nothing else in the owner
changes.

## Qualification

Increment 1 requires owning unit tests and native RF3 tests in both image modes
and both durability minima. They cover writer exclusion across a pending wait,
dropped-future joins, nested and constructor ordering, failure retirement, and
rewritten bodies whose handlers read and write storage. Formal case 12 also
needs the CG17-08 lifecycle matrix and a complete coverage ledger.

Increment 2 adds owning unit tests for unreferenced work and the bounded
request collector, and the native RF3 test
`shared_abort_timers_and_streams_stay_inside_their_invocation` in both image
modes and both durability minima. It covers:

- an abort ending a parked HTTP call while another invocation holds the writer;
- an abort ending a parked binding call while its admitted child still
  commits;
- timers that never fire after their root returns;
- request streams under and over the checkpoint bound;
- drained streamed and rewritten responses;
- responses over the result bound and past the deadline.

Increment 3 adds the owning unit test for loader binding admission and the
native RF3 test `shared_worker_loads_and_calls_are_owned_io_of_the_activation`
in both image modes and both durability minima. It covers:

- a named load whose callback writes Storage, reused by a later invocation of
  the same activation, with its environment and entrypoint properties;
- fetch, fetch with tail, RPC and a streamed request body;
- requests over the checkpoint bound, refused before loaded code runs, and a
  response and an RPC result over the result bound;
- an abort that ends a parked loaded RPC and cancels its event;
- disposal, which releases the loaded application before a new load;
- at the S3 minimum, an archive outage that refuses before a load starts or a
  call reaches loaded code;
- leader moves: each new activation loads again, and a retired activation's
  loaded worker is released.

Increment 4 adds an owning unit test for resources that a command owns until it
ends, and the native RF3 test
`shared_tcp_sockets_belong_to_their_invocation_and_send_after_proof` in both
image modes and both durability minima, against a local plaintext TCP peer. It
covers:

- an exchange after a Storage write, then an explicit close;
- a socket kept past its invocation, which closes when that invocation ends
  and refuses a later invocation's write;
- a pending read that parks the writer while another invocation of the cell
  runs;
- a leader move that closes a waiting invocation's socket at the fence change;
- at the S3 minimum, an archive outage that refuses before the dial.

TLS and STARTTLS keep their Fleet tests only.
