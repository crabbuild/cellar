<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Per-cell event log and job queue

Purpose: Define class-scoped storage, durable queue scheduling, and the evidence needed before SDK extraction.

The [repository example](../../examples/repository/README.md) validated the
event log in application-owned SQLite. The [Rust SDK event log](../06-storage-transactions.md#per-cell-event-log)
now provides the cell-local capability. The queue design remains a proposal.
The [filesystem contract](per-cell-filesystem-api.md) and
[durable callback design](multi-raft/cell-groups/event-stream-durable-work.md)
provide the registration, storage and recovery patterns.

## Cell ownership and proof

Enable each capability explicitly on a registered root cell class. Use the
existing `Registry` and `RaftClass` registration paths. Bind the canonical
policy and stored format to Raft class compatibility. Enforce class policy,
current owner and activation on every operation. A transaction view binds the
handle to its exact transaction, including savepoint lifetime. Capabilities for
stateless handlers and facets require independent contracts.

Expose read and transaction views on the owning cell's storage. Keep the
primitive's state in protected `__sys_` tables in that database. Use the
existing storage helpers, transaction boundary and WAL/LTX capture. A business
mutation, primitive change and command receipt commit together. Success follows
the existing output gate or an explicit proof barrier after commit. Release
transaction handles when the transaction ends. Define hard limits on payload,
row count and per-operation work. Handle capacity refusal as an ordinary error
that rolls back the caller's transaction.

## Event log

Start with synchronous append and bounded sequence reads. Store the sequence
and payload in the same transaction as the mutation. Return a cursor bound to
the cell incarnation and log identity in the SDK. Pick an explicit retention
policy and return a typed expired-cursor result with the retained boundary.
Read the boundary and page from a single committed snapshot. Make pruning work
bounded and account for it in the write proof and restore-size budget. Start
with pull-based reads. Live notifications and cross-cell dissemination can use
the existing [outbox and stream](../26-event-delivery.md).

The SDK implements one log per root cell, with bounded opaque byte payloads and
count-based retention. The first successful append creates the log and persists
its incarnation. Erasure clears that incarnation and appending afterward starts
a fresh sequence. The repository recipe demonstrates the original application
format with numeric route cursors and separately retained command receipts.

## Job queue and durable scheduling

1. Assign a stable job ID. Commit enqueue, any business change and the earliest
   due-wake obligation together. Use separate indexed ready and lease-expiry
   paths so scanning for one does not block the other. Recalculate the earliest
   due time when enqueue, claim, retry, settlement or cleanup changes it. Have
   the framework multiplex this wake with existing cell alarms and maintenance.
   Gate success on durable enqueue and wake discovery. Recover any incomplete
   wake publication from the proven source obligation.
2. Reuse the owner-side [durable wake path](../08-asynchronous-work.md#cell-alarms)
   to resume work across eviction and ownership changes. Claim bounded batches
   with a generation and exact receipt, then reach the required proof before
   starting external work. Keep I/O outside the write transaction. A stale
   owner, generation or receipt cannot settle a job.
3. Commit the result or retry and its next wake together. Lease expiry permits
   redelivery. Local effects can be made idempotent with the job ID in the same
   transaction. External effects need a stable receiver idempotency key or a
   reconciliation protocol. Cap attempts, retained terminal rows and cleanup
   work. Test competing claims, expired leases, ambiguous settlement, owner
   replacement and recovery when the cell was cold.

## Evidence before SDK extraction

Verify rollback across a business mutation, event and command receipt. Discard
a response, then replay its ID and check the event count. Exercise cursor expiry
and read both the first retained page and the tail. Restart on retained state
and take over from a killed owner using a separate runtime directory. Check old
receipts and the next append after recovery.

Compare issue and pull request writes on one hot repository with and without
the activity log. Report completed writes, p50/p95/p99 latency, admission and
proof timing where available, and the exact workload and durability profile.
Qualification for an SDK primitive also needs policy and handle-lifetime tests,
Raft proof and recovery tests, and measurement under skewed fleet load.

### Local validation

The repository smoke test passed HTTP rollback, replay after an unread response,
cursor expiry, bounded paging, and preserving restart. The two-node loopback
drill killed the owner after a bucket-proven write. A successor with a separate
runtime directory recovered the receipt and event, replayed the original ID and
appended at the next sequence. A fixture using the old example executable also
verified lazy activity-table installation with the previous receipt intact.

The [HTTP benchmark](../../examples/repository/benchmark.py) ran on one shared
workstation with a loopback development host and debug builds. Each sample used
one fresh hot repository, four concurrent clients, 20 warmup writes and 200
timed writes split equally between issues and pull requests. The candidate
example was linked against the checkout's cached Cellar SDK artifacts.

| Variant | Run | Writes/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 1 | 91.10 | 33.053 | 79.634 | 294.306 |
| Baseline | 2 | 20.86 | 102.236 | 542.906 | 1660.304 |
| Baseline | 3 | 114.46 | 31.803 | 57.167 | 71.626 |
| Activity | 1 | 103.60 | 33.199 | 62.242 | 79.649 |
| Activity | 2 | 96.19 | 35.797 | 84.101 | 105.293 |
| Activity | 3 | 104.33 | 34.687 | 77.567 | 86.219 |

The baseline spread exceeds the difference between variants. These local
samples leave the activity log's incremental write cost unresolved. Before
setting a capacity budget, repeat with interleaved variants on a quiet host and
capture transaction, proof and admission measurements separately.
