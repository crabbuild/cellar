<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Auxiliary APIs on shared groups

Purpose: Define shared-group behavior and delivery increments for the auxiliary APIs that still refuse through the Fleet-only turn guard.

Status: design for CG17-07 and formal case 12,
`primitives_stateless_bindings_and_ephemeral_resources`. Increment 1 is delivered
in [#229](https://github.com/crabbuild/cellar/pull/229); see its
[checkpoint](progress.md#shared-group-critical-sections-and-html-rewriting--2026-11-29).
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
- External I/O enters only through `RaftDispatch::schedule_io` or
  `schedule_read`, after the invocation's exact source checkpoint and inside its
  original deadline. A shared invocation reads an unconsumed body stream through
  that owned, bounded reader.
- A shared `cell_fetch` response is part of the command receipt. A streamed
  response refuses in `Response::into_http`, because streaming needs its own
  session owner.

## Contract

| Public API | Shared-group behavior | Increment |
| --- | --- | --- |
| `Context::block_concurrency_while` | Runs the callback as joined framework work of the current invocation. While it runs the command cannot park, so the cell writer stays held across SDK waits and no other invocation of the cell enters. Its writes commit with the invocation. Nested blocks finish before their parent returns, and a constructor's blocks finish before any handler of that instance runs. The 30-second limit and the invocation's original deadline both apply. A failure or timeout fails the invocation, discarding its private writes, and the instance is never reused, as Fleet resets the object. | 1 |
| `HtmlRewriter::transform` and its handlers | The rewriter pump is joined framework work. Handlers run inside the invocation with its storage and authority. Read the rewritten body inside the invocation, for example with `Response::bytes`. Returning it as a streamed response keeps the existing refusal. | 1 |
| `Context::abort_timeout` | Needs an unreferenced task kind that is polled while the writer is parked, never extends the command and is dropped when the root callback returns. Owned SDK I/O must also observe the signal, so an abort can end a parked call. | 2 |
| `Request::with_byte_stream`, `write_stream_chunk`, `finish_stream` | Request bodies are materialized within the checkpoint bound before source proof. Response streams follow the streamed-response decision below. | 2 |
| `Context::loader` and Worker Loader calls | An activation-owned loader on the shared activation, admitted by deployment validation. Every load, `fetch` and RPC enters through proven owned I/O, as service bindings do. | 3 |
| `Context::connect` (TCP) | An invocation-owned transport that closes when the invocation ends or its fence changes. Each write leaves only after the invocation's preceding writes are proven. There is no continuity across leader moves. | 4 |
| `Context::facets` | Facets own separate SQLite databases. Shared groups need a reviewed layout for child databases inside the replicated cell image, its archive and its recovery closure. Refused until that design is accepted. | Design |
| `Context::assets` | Delivered in [#220](https://github.com/crabbuild/cellar/pull/220) by the shared Assets owner. | — |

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

## Open decision: streamed responses

A shared fetch handler could also return a streamed response if the invocation
drained it, within the result bound and original deadline, before encoding its
receipt. That reverses the current refusal, which the fetch conformance test
asserts, and changes the latency of every streamed response: no bytes leave
before the receipt. It needs an explicit contract review before implementation.

## Qualification

Increment 1 requires owning unit tests and native RF3 tests in both image modes
and both durability minima. They cover writer exclusion across a pending wait,
dropped-future joins, nested and constructor ordering, failure retirement, and
rewritten bodies whose handlers read and write storage. Formal case 12 also
needs the CG17-08 lifecycle matrix and a complete coverage ledger.
