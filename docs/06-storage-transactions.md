<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Storage, transactions and schema changes

Use `context.storage()` to read and update the current cell's SQLite state.
The storage API supports structured values, SQL, transactions, alarms and an
explicit `sync` durability wait. Commit related state, command receipts and
outbox events in one transaction.

A single lookup needs no explicit transaction. Keep read-only handlers out of
`transaction_sync` when they do not need a multi-statement boundary: its immediate
transaction reserves SQLite's writer lock and can contend with WAL capture.
Reads still pass through the framework's output proof and ownership checks.

A declared SQL binding addresses a separate database. Updating that binding and
the caller's cell storage does not form one transaction.

Use `Database::prepare_read_only(sql)` for an explicitly read-only binding
query. The returned `ReadOnlyStatement` supports `bind`, `bind_json`, `all`,
`first` and `raw`. SQLite refuses mutations, transaction control and
connection-changing PRAGMAs before execution. Each request contains one
statement. `first` stops after its first row; `all` and `raw` retain the
configured row and byte limits.

For an already enrolled Raft database, this API reads an immutable image
selected through a fresh linearizable quorum barrier. A stateful caller's
preceding writes retain their required proof before the query can run. Reads
through a follower still require a quorum; a cold database is refused without
enrolling or initializing it. Other durability backends use ordinary owner
routing with the same SQLite read-only checks.

`all` returns a `ReadResultSet` whose `ReadMeta` reports duration, rows read and
database size. It carries no writer or primary-status claim. Existing
`prepare`, sessions, batches and writable statements keep their contracts;
`prepare(...).first(...)` still completes the entire statement, including
every write in `INSERT ... RETURNING`.

Direct SQL errors retain their error family. Nested RPC/query admission
context includes its underlying cause in the message. A deadline or lost reply
still does not establish that a mutation rolled back.

Retained handles also require their original execution domain. Ordinary storage
access and commit recheck admission even within an already-entered callback.
Forced domain closure refuses new access and rolls back an unfinished transaction
at commit; cleanup may still roll back through the original connection.

![Business state, command receipts and outbox obligations share one cell transaction; separate SQL bindings and external APIs do not.](diagrams/transaction-boundaries.svg)

Only changes in the current cell's database share its transaction. A separate
SQL binding or external API needs an explicit coordination protocol.

For the complete producer/consumer contract and outcome handling, see
[outbox, streams and subscriptions](26-event-delivery.md).

## Local atomic updates

This handler fragment atomically records a command receipt and mutation. It
uses actual `Storage` methods; integrate it into your cell's authenticated
command handling and validate the command ID before use.

```rust
let storage = context.storage()?;
let receipt_key = format!("commands/{command_id}");
let result = storage.transaction_sync(|tx| {
    if let Some(result) = tx.get_json(&receipt_key)? {
        return Ok(result);
    }
    let current = tx.get_json("count")?
        .and_then(|v| v.as_u64()).unwrap_or(0);
    let next = current.checked_add(1)
        .ok_or_else(|| anyhow::anyhow!("counter overflow"))?;
    let result = serde_json::json!({"count": next});
    tx.put_json("count", &serde_json::json!(next))?;
    tx.put_json(&receipt_key, &result)?;
    Ok(result)
})?;
```

Store the request digest with the receipt in a real application. Reuse of one
ID with a different command must fail rather than return another command's
result. Define receipt retention longer than the supported client retry window.
Deleting deduplication state changes the replay guarantee.

Asynchronous transactions reserve root slots in call order; nested children
settle before the boundary commits or rolls back. Errors/panics roll back,
and escaped views refuse access after termination. Synchronous helpers cannot
start asynchronous transaction blocks. Use parameterized SQL and bound values
for untrusted inputs. Close or drop cursors promptly and cap scans.

For ordinary JSON cell RPC registered through `RaftClass::json_cell_rpc`,
`Storage::transaction(&context, callback)` schedules an owned async transaction.
Each root callback waits for its independently applied Raft checkpoint before
returning its value. Explicit S3 durability additionally waits for that exact
checkpoint's archive proof. Nested callbacks use savepoints within their root;
errors and panics roll back that root or savepoint.

Dropping the returned future leaves the callback owned by the invocation. The
RPC waits for its children before producing its final successful receipt.
Failure of a later transaction or the RPC preserves earlier committed roots.
After interruption, retrying the original command ID and input cannot rerun the
unfinished invocation. Its durable checkpoint remains an uncertain RPC outcome,
and receipt lookup cannot describe it as completed or absent.

Outside transaction callbacks, `Storage::sync()` owns a checkpoint in the same
call-order queue as root transactions. It waits for the RPC's quorum/S3 proof;
dropping its future leaves the queued boundary owned by the invocation. Calling
sync inside an open synchronous or async transaction refuses before scheduling.
Synchronous registered commands and immutable queries do not schedule these RPC
checkpoints.

Outstanding callbacks and explicit sync requests share
`ExecutionLimits::max_pending_transactions` (32 by default); excess requests
receive `Overloaded` before they run. The
remaining primitive adapters and complete qualification remain in the
[CG-17 implementation scope](design/multi-raft/cell-groups/remaining-work.md).

## Per-cell filesystem

The opt-in `context.fs()` primitive stores regular files and directories in this
cell's database. Within a transaction use `tx.fs()` to commit file changes with
local business state, receipts and alarms. Files use the existing WAL/LTX and
proof path. A separately bound KV/SQL/queue resource does not join that boundary.

The [filesystem guide](../crates/cellar/application/filesystem/README.md) covers
registration, POSIX-compatible operations, invocation/transaction-bound handles,
byte paths, quotas, short I/O and durability barriers. Guest code uses `ctx.fs`
and checked `storage.apply` file batches. The
[session agent](../examples/filesystem-agent/README.md) saves decisions before
executing atomic file tools. Qualification remains
[in progress](design/per-cell-filesystem-implementation-status.md); core file
access has no mounting or execution dependency.

## Opt-in cell storage handles

Register `cell_storage::Capabilities` against a root cell class to expose
`cell_kv()`, `cell_sql()`, or `cell_workflows()` on its `Context` and `Storage`.
Transaction callbacks receive a `TransactionStorage` view with `tx.kv()`,
`tx.sql()`, `tx.fs()`, and `tx.workflow()`.
Enable whichever handles the class needs. `Registry::cell_storage` takes the
name of an already registered native class. `RaftClass::cell_storage` adds the
declaration to the class compatibility digest. `Registry::filesystem` and
`RaftClass::filesystem` take the filesystem's own policy.

```rust
use cellar::sdk::{cell_storage::Capabilities, cell_workflow, filesystem};

let registry = registry
    .cell_storage("Repository", Capabilities {
        kv: true,
        sql: true,
        workflow: Some(cell_workflow::Policy::default()),
    })?
    .filesystem("Repository", filesystem::Policy::default())?;
```

KV shares the data accessed by existing `Storage` KV methods, and scoped SQL
uses the same application tables as `Storage::sql`. Call
`tx.storage().sql(query, bindings)` to use the direct SQL API, including schema
batches, inside the same transaction. Handle opt-in controls the scoped APIs.
The SQL handle offers read-only `query` and single-statement `execute` under the
existing authorizer and result limits. Files keep their filesystem quotas. The new
handles belong to their invocation and exact savepoint. Acquire them through
the `tx` passed into each callback, including nested callbacks.

```rust
let db = ctx.storage()?;
db.tx(|tx| {
    tx.kv()?.put_json("issue:42:state", &serde_json::json!("open"))?;
    tx.sql()?.execute("INSERT INTO issues (id) VALUES (?1)",
        vec![serde_json::json!(42)])?;
    tx.fs()?.write_file("/issue-42.txt", b"Open")?;
    tx.workflow()?.create("review:42", b"awaiting approval", None)?;
    Ok(())
})?;
db.sync().await?;
```

Each write uses the current cell's existing SQLite transaction and durability
proof. Registered Raft commands acquire handles from `context.storage()?`.
Registered Raft queries acquire them from `context.storage()` against the
selected committed image. Queries can read any enabled capability and refuse
mutations. Changing a Raft capability declaration changes its class digest.

## Per-cell event log

Enable one bounded event log per root cell instance in the Rust SDK. For a
registered native class use `Registry::event_log("Repository", Policy::default())`.
For a Raft definition use `RaftClass::event_log(Policy::default())` before
registering the class. The Raft class digest includes the policy and format.
`Policy` and the log types live in `cellar::sdk::event_log`.

```rust
let db = context.storage()?;
let event = serde_json::to_vec(&serde_json::json!({"issue": 42, "state": "closed"}))?;
let sequence = db.tx(|tx| {
    tx.put_json("issue:42:state", &serde_json::json!("closed"))?;
    Ok(tx.event_log()?.append(&event)?)
})?;
db.sync().await?;

let log = context.event_log()?;
let page = log.read(None, 50)?;
let resume = page.next.as_ref().map(|cursor| cursor.encode());
```

Acquire the log from the exact transaction view inside a `Storage` callback.
An outer handle cannot act inside a child savepoint, and child handles expire
when their savepoint ends. A handle acquired outside a transaction supports a
standalone append. Each append and its pruning use the same SQLite rollback
boundary and durability gate as the business transaction. A sequence or cursor
that includes pending writes stays provisional until those writes reach their
configured proof. Retain an application command receipt if a retry must avoid
duplicate business events.

Reads return up to 256 records per call, in ascending sequence order. The
default policy retains 128 records and accepts up to 4 KiB per record. An
unwritten log returns an empty page. Decode a saved `Cursor` and pass it to
`read` to resume, including after an empty tail read. `CursorExpired` reports
the first available sequence after retention. Start again with no cursor to
read the retained window. The cursor belongs to one log incarnation. Cell
erasure clears the log, and a subsequent append starts a new incarnation.

Registered Raft commands use `context.storage()?.event_log()` and registered
queries use `context.storage().event_log()`. A query reads the selected committed
SQLite image and refuses append. For cross-cell publication use the
[transactional outbox and stream bindings](26-event-delivery.md).

## Durability and external side effects

A local SQLite commit and an externally acknowledged durable result are
different events. LTX captures committed writes, and output gates prove the
required write position and ownership. Never bypass framework egress or return
a fabricated success when a gate/proof fails. Explore
[write durability](diagrams/write-flow.svg).

When several bucket proofs are ready, the actor handles higher durable
positions first in bounded batches. Writes in the same cell residency and
epoch can share an in-flight ownership read only up to the position already
durable when that read started. Each write keeps its own durability check
and deadline. A later proof cannot extend an earlier read, and a failed
verification still refuses the pending writes and resets the runtime.
Fleet proofs continue to use follower arbitration.

For an arbitrary external service, persist a uniquely identified intent with
the state mutation and preserve its idempotency key through delivery/recovery.
No atomic transaction spanning SQLite and an arbitrary external service is
established by this framework.

## Publish events with a state change

The repository implements a framework outbox for durable stream destinations.
It remains under development with open fleet/release qualification gates; see
the [implementation status](design/outbox-implementation-status.md) and the
[runnable stream example](../examples/durable-streams/README.md). A deployed
stream binding currently requires a bucket-backed node or fleet, replicated
storage and durable wake discovery. SQLite-only nodes without that recovery
infrastructure refuse activation.

Define a typed `Event` with a stable family/version and routing key, then resolve
its declared binding through `context.stream::<YourEvent>("EVENTS")`. Binding
flags authorize new publication and the receiver independently checks current
durable resource grants. The producer's short transaction API is:

```rust
let db = context.storage()?;
let events = context.stream::<OrderConfirmed>("EVENTS")?;
db.tx(|tx| {
    tx.put_json("order", &serde_json::to_value(&order)?)?;
    tx.emit(&events, order)?;
    Ok(())
})?;
```

`tx.emit` inserts a framework-owned obligation in the same cell database. It
does not contact the stream inside the transaction. Rollback removes business
state and the obligation together. The response's output gates prove state and
the recoverable obligation; eventual append is a separate result. Caller retries
still need business command receipts or another explicit idempotency guard.
The same atomicity applies to cell-local SQL through `tx.sql`. A separate SQL
binding is another database: updating it and emitting from the caller's outbox
would not form one atomic transaction.

Consumers obtain a subscription batch with `subscription.next`. Fetch does not
advance the checkpoint. Compose each local effect with its inbox receipt:

```rust
for record in &batch.records {
    db.tx(|tx| {
        if tx.inbox("order-projection-v1")?.accept(record)? {
            let event = record.event.decode::<OrderConfirmed>()?;
            // Apply validated business effects using this transaction.
            tx.put_json(&format!("orders/{}", event.order_id),
                &serde_json::to_value(event)?)?;
        }
        Ok(())
    })?;
}
db.sync().await?;
batch.ack(&context).await?;
```

The explicit sync proves local effects before the remote checkpoint changes.
Replay after a lost ack or retry sees retained receipts and suppresses those
effects. Ack uses the exact batch receipt; stale/reset/expired processing
authority has typed results. `batch.retry` releases a delivery for later
processing and `extend_until` uses an absolute bounded lease deadline. Local
inbox protection lasts while receipts are retained; explicit pruning ends it.
External effects still require their own idempotency protocol.

Host event RPC failures expose `DeliveryError`: `Unavailable` for refusal before
submission or a connection that never reached its peer, `OwnershipLost` for
fenced/stale authority, and `Ambiguous` when a submitted result is lost or its
output proof fails. Ownership loss does not undo a commit. Retain the same
operation, fetch or acknowledgment receipt when retrying under that protocol;
ordinary RPC does not automatically replay an ambiguous request.

Streams expose bounded reads and resumable cursors. Retention can expire
optional readers or backpressure producers behind required subscriptions.
Do not promise unlimited history or assume a sealed source proves that unseen
producers are quiescent. Use the [owner-routed controls](23-cli-reference.md) for
inspection, guarded retries, subscription changes and audited retirement.

## Migrations and data retention

Reserve `__sys_` for framework tables. Version application schemas explicitly.
For rolling releases:

1. Add the schema needed by both old and new code.
2. Deploy compatible readers and writers.
3. Backfill in bounded batches and verify the results.
4. Remove old fields only after the rollback window closes.

An old executable cannot safely roll back an incompatible data transformation.
Use the SQL binding's migration API where appropriate; cell-local migrations
need a tested application convention.

Bound payload sizes, command receipts, history and pending outbox rows. Record
growth rates and retention in the service contract. A small counter benchmark
does not establish large-database restore behavior. Never mutate persisted
SQLite behind a live owner: use SDK or authenticated owner-routed operator
commands. See [backup and restore](18-recovery-backup.md).

Sources: [storage](../crates/cellar/application/storage/mod.rs),
[transactions](../crates/cellar/application/storage/transaction.rs),
[SQL binding](../crates/cellar/application/sql/mod.rs), [LTX](../crates/cellar-ltx/README.md).
