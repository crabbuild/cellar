<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Application building blocks

Applications use `cellar::sdk` for cell handlers, bindings and configuration.
The implementation lives here, alongside the runtime adapters that execute it.

Adapters can return `ApplicationOverloaded` when their own invocation budget is
full. Public HTTP ingress returns 503 with code `Overloaded` and outcome
`unknown`. A caller may propagate a nested refusal after committing its own
writes, so this classification does not authorize replay or prove rollback.
Native ownership and durability verdicts take precedence over a retained
application admission error.

| Component | Provides |
| --- | --- |
| `sql/` | Database bindings, prepared statements and request normalization |
| `kv/` | Namespace bindings, options, validation and structured-value encoding |
| `blob/` | Object storage, metadata, conditions, ranges and checksums |
| `queue/` | Producers, delivery settlement, message codecs and broker configuration |
| `fleet_command.rs` | Protected Fleet JSON commands and replayable receipts |
| `storage/` | Cell state, transactions, outbox emission and consumer inbox receipts |
| `event_stream/` | Durable event history, replay and resumable subscriptions |
| `outbox.rs` | Internal dispatch of committed events to their bound streams |
| `streams.rs` | Byte pipes, readers and writers for HTTP and I/O |
| `workflow/` | Durable steps, retries, checkpointed byte outputs and progress subscriptions |
| `cron/` | Scheduled occurrences and execution history |
| `limits.rs` | Resource budgets, validation and execution-domain lookup |
| `consensus/` | Restricted compiled Raft command/query definitions and replication contracts |

Use the SDK facade for application code:

```rust
use cellar::sdk::{
    blob::Range,
    workflow::{BindingSettings, Duration},
    CellLimits,
};

fn main() -> anyhow::Result<()> {
    CellLimits::default().validate()?;
    let range = Range::from_header("bytes=0-1023")?;
    assert_eq!(range.length, Some(1024));
    assert_eq!(Duration::from("1.5 seconds").milliseconds()?, 1500.0);
    BindingSettings::default().validate()?;
    Ok(())
}
```

For durable event delivery:

1. Commit business state and `tx.emit(&stream, event)` in one cell transaction.
2. The host dispatches the outbox to its bound stream asynchronously.
3. A named subscription leases a batch. Commit inbox receipts with local effects,
   call `Storage::sync`, then acknowledge the batch to advance its checkpoint.

Byte pipes in `streams` carry bytes; durable event streams in `event_stream`
retain records for replay and independent subscriptions. See the
[event delivery guide](../../../docs/26-event-delivery.md) and
[runnable example](../../../examples/durable-streams/README.md) for publication,
consumption, retries and their durability boundaries.

`Registry::raft_class` registers a `RaftClass` with direct callbacks. Synchronous
commands receive a borrowed transaction
and captured inputs; queries receive only a pinned read-only image. Operation
kind and contract digest are checked before callbacks. The namespace identity
also binds required command names/digests, while query compatibility is checked
per request. `NodeRaft::start_raft_cells` connects these definitions to node-owned producers and
bounded `RaftCellHandle` commands, stale queries, receipts and closure. A returned
future is admitted immediately; its deadline and cancellation cannot discard a
submitted producer. Native HTTP and Axum can call those same handles; see the
[Raft counter](../../../examples/raft-counter/README.md).

`CommandContext::storage()` opens the SDK's `Storage` view on the command's
private SQLite image. Initializers can acquire the same view from
`CommandTransaction::storage()`. SQL and KV changes join the command
transaction, including work inside `Storage::tx` savepoints. The view expires
with its callback. The cell handle returns the command receipt after the
required Quorum or S3 proof. Ordinary `Context` activation and the remaining
primitive adapters are tracked in the
[cell-group implementation plan](../../../docs/design/multi-raft/cell-groups/implementation-plan.md).

An ordinary Raft cell enables `Context::fs()` with
`RaftClass::filesystem(Policy)` before `Registry::raft_cell` registration. The
policy joins the namespace schema identity. Enrollment creates the filesystem;
file changes and business updates share the private transaction and its required
durability proof. Immutable queries can read that same filesystem through
`QueryContext::storage().fs()`. Descriptors expire with their invocation and
cannot enter another transaction. Bounded garbage collection uses the shared
durable callback scheduler, including after retained restart.
Filesystem views acquired by the cell constructor can be cached for that
activation; descriptor checks still require the exact executing invocation.

`Storage::inbox` also accepts records in a Raft command's transaction. Receipt
deduplication and local business effects commit or roll back together; the
command's required proof must precede external acknowledgement.

`Registry::raft_event_stream(Definition)` compiles trusted resource ownership and
exports managed broker/catalog classes. Explicit UUID bindings enable the usual
`Context::stream`, transactional `emit`, leased subscriptions and autonomous
outbox delivery. The source obligation and destination acceptance retain
independent durability proofs. Inbox effects must be synced before ack. See
[EventStream durable work](../../../docs/design/multi-raft/cell-groups/event-stream-durable-work.md)
for namespace admission, authority, bounded work and current qualification limits.

`QueryContext::storage()` reads SQL and KV from the immutable image selected
by the query's consistency policy. The view and the returned query version
describe the same image. KV reads on images with no KV schema return empty
results. SQL writes and Storage mutations fail, and the view expires with the
callback.

`Registry::raft_cell` binds a normal `Cell` factory to a Raft class.
`RaftClass::json_cell_rpc` routes a compiled command to
`Cell::invoke(Invocation::CellRpc)` with JSON bytes. A live native activation may reuse its instance while ownership remains valid;
retained restart can reconstruct it. Its factory and handler share
`Context::storage()` and one private transaction. Return
`Output::Rpc(RpcData::Json(...))`. The serialized reply follows the command's
applied receipt and required durability proof. A suspended handler retains
its private transaction under the original cell and route while the shared
worker serves other cells. Storage is installed only during its polls. The
worker rolls back on expiry or leadership loss before submission. Use an
explicit compiled query for committed reads. Broader primitive recovery and
backend conformance remain tracked by CG-17.

For ordinary shared-group cells, `Context::fetch`, declared
`Context::service` Fetch/RPC, Worker Loader loads and calls, and generated
`sdk::rpc` clients and routers use the same original invocation. HTTP and service I/O first prove the source checkpoint
at its requested Quorum or S3 minimum. Replies are buffered within the cell's
result bound. A streamed request body is read inside the invocation, within the
checkpoint bound, before that proof; a fetch handler's streamed response drains
into its receipt. WebSocket upgrades use their separate session owner. The
original deadline includes checkpoint preparation, network work and body
collection. Expiry, leader revocation or a caller's abort signal cancels owned
I/O; external effects with a lost reply remain uncertain. Arbitrary HTTP
providers must supply application idempotency and reconciliation when required.
A shared cell's activation owns its Worker Loader, and loaded workers retire
with it. `Context::connect` sockets belong to their invocation: each send
follows the same source proof, and the socket closes when the invocation ends
or its fence changes. See [auxiliary APIs](../../../docs/design/multi-raft/cell-groups/auxiliary-apis.md)
for abort timers, stream bounds, loaders and sockets.

Service declarations and RPC exposure/codec policy participate in the immutable
namespace definition. Provisioning accepts the deployment's `services` tuples.
A service handle resolves the exact compiled source definition to a nonzero
deployment generation; a missing or replaced generation refuses dispatch.
Generated provider methods registered with `Registry::rpc_service` automatically
become shared-group operations on the class registered with `Registry::raft_cell`.
The host validates typed envelopes before cold business construction, and child
calls retain the existing binding identities, durable receipts and recovery.
These configuration additions use a format-1 hard cutover; existing namespace
schemas cannot be silently reinterpreted.

Within each component, private modules separate values, codecs and validation
from runtime operations. Pass clocks and budgets explicitly to value helpers;
resolve execution-domain services in adapters. Binding operations require a
valid `Context` and retain the host's ownership, transaction and durability checks.

See the [API reference](../../../docs/22-api-reference.md) for bindings and the
[examples](../../../examples/README.md) for complete applications.

## Require per-cell bucket coverage

The native root cell handler opts in by calling `Context::fleet_command`.
Forward the entire `cellar::sdk::fleet_command::Command` in the request body.
Select a fixed document key in the application. Validate permissions before
dispatch. A pure synchronous transition returns the new JSON document and
a bounded JSON receipt.

```rust,no_run
use cellar::sdk::{Context, fleet_command::{Command, Minimum, Receipt}};
use serde_json::{json, Value};

async fn reserve(ctx: &Context, id: String) -> anyhow::Result<Receipt> {
    let command = Command {
        operation_id: id,
        payload: "reserve-v1".to_owned(),
        minimum: Minimum::Bucket,
    };
    ctx.fleet_command("reserved", command, |old, _, payload| {
        anyhow::ensure!(payload == "reserve-v1", "unsupported command");
        let previous = match old {
            None => 0,
            Some(value) => value.as_u64().ok_or_else(|| anyhow::anyhow!("bad count"))?,
        };
        let count = previous.checked_add(1).ok_or_else(|| anyhow::anyhow!("overflow"))?;
        Ok((json!(count), json!({"reservation": count})))
    }).await
}
```

Use a new operation ID for each intended change. After a lost response or
timeout, resend the same ID, key and payload. The original receipt and
mutation share one transaction. Requesting Bucket on a retry strengthens
the proof without running the transition again. Return or forward the result
only after the future succeeds. Never perform I/O in the transition or
offer another mutation path for those IDs. A failed call can have committed.

This API requires a protected Fleet deployment. It excludes facets, Raft,
stateless handlers and open storage transactions. Bucket covers the
individual cell. Recovery of its predecessor session can still block until
the required witness is available.
