<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# ADR 002: Preserve single-cell authority and output proof

Status: Accepted · Recorded 2026-10-12 · [Guide](../03-architecture.md) · [Code](../../crates/cellule/actor/mod.rs)

## Context

Every node can reach every cell's data, and any node can pause, lose its network or
restart. Two nodes that both act as the owner would split the cell's history. A reply that
leaves too early would promise a write that a failure can still erase.

## Decision

![A handler commits to SQLite. The commit is copied, ownership is checked, and only then does the output gate release the reply.](../diagrams/write-flow.svg)

- **One owner.** A conditional write to the object store gives each cell one owner and one
  epoch.
- **No authority from the past.** Completion events carry a version, so work from an
  earlier activation cannot authorize a later one.
- **Nothing visible without proof.** Replies, messages and outbound calls wait at the
  output gate until the write is durable and the node still owns the cell.
- **Recovery before takeover.** A new owner first accounts for the log of the previous one.

## Consequences

- Adapters do not decide ownership. No code may bypass the gate with its own database or
  network work.
- A cached route is a hint, never authority.
- A [fleet proof](../design/fleet-durability.md) can release a reply before the bucket
  holds the write. Its guarantee depends on the followers' disks until then.
- A caller that gets no reply cannot know the result. It needs a command ID and a receipt.
- The proof covers one cell. Work across cells, or in another system, needs receipts and
  coordination in the application.
- A change in this area must test old epochs, old handles, failed proofs and recovery.

## Alternatives

| Alternative | Why it does not fit |
| --- | --- |
| A second ownership service beside the object store | The two could disagree, and each would look correct |
| Reply first, replicate later | A failure could erase a write that the client was told about |
| Transactions across cells | Cells would wait for each other, and one lost node could block many |
