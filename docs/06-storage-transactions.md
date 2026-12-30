<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Storage, transactions and schema changes

Every cell owns one SQLite database. Keep what must change together in it, and
commit those changes in one transaction.

![Business state, command receipts and outbox obligations share one cell transaction; separate SQL bindings and external APIs do not.](diagrams/transaction-boundaries.svg)

## Choose a storage API

| To store | Call | Lives in | Joins the cell's transaction |
| --- | --- | --- | --- |
| Values by key | `storage.put_json` | This cell | Yes |
| Rows you filter or join | `storage.sql` | This cell | Yes |
| Files and directories | `context.fs()` | This cell | Yes |
| Recent activity to page through | `context.event_log()` | This cell | Yes |
| Key-value data that many cells share | `context.kv("KV")` | A namespace cell | No |
| Tables that many cells share | `context.sql("DB")` | A database cell | No |
| Large objects | `context.blob("BLOBS")` | The object store | No |

Two calls look alike: `storage.sql(query, values)` runs in this cell, and
`context.sql("DB")` opens a binding to a different one.

## Read and write cell state

```rust
let storage = context.storage()?;
storage.put_json("status", &json!("open"))?;
let status = storage.get_json("status")?;

let (columns, rows, _) = storage.sql(
    "SELECT number, title FROM projects WHERE number > ? ORDER BY number LIMIT ?",
    &[json!(after), json!(50)],
)?;
```

- Bind untrusted values as parameters. Never paste them into SQL text.
- Read long results in pages. `SqlLimits` caps the rows and bytes of one result.
- Skip the transaction for a single read. Even a read-only transaction reserves
  SQLite's writer lock.
- Leave table names that begin with `__sys_` to Cellule.

## Change state in one transaction

`storage.tx` commits when its callback returns `Ok`. An error or a panic rolls
back every change inside it, files included:

```rust
storage.tx(|tx| {
    tx.put_json("entries", &json!(count + 1))?;
    let file = tx.fs()?.open(
        "/notes.txt",
        OpenOptions::write_only().create(true).append(true).mode(0o600),
    )?;
    file.write_all(&bytes)?;
    file.close()?;
    Ok(())
})?;
```

Use `storage.transaction(&context, callback)` when the callback must await:

| | `tx` | `transaction` |
| --- | --- | --- |
| Callback | Synchronous | Asynchronous |
| Other requests to this cell | Cannot run in between | Wait until it ends |
| Nested call | A savepoint | A savepoint |
| Dropped future | Not applicable | The transaction still runs |
| Runs too long | Bounded by the handler budget | Times out and resets the cell's instance |

- Use the `tx` argument inside the callback. Cellule refuses the outer handle
  while the callback runs, and refuses `tx` after it ends.
- Keep network calls outside. The cell serves nobody else while it waits.
- Start no asynchronous transaction inside `tx`.
- On a Raft class, each outer `transaction` commits and is proven by itself. A
  later failure of the call does not undo it.
- `ExecutionLimits::max_pending_transactions` bounds the waiting transactions of
  a Raft class. A call refused with `Overloaded` did not run.

## Make a command safe to retry

A client that loses a reply cannot tell whether the write committed. Give every
command an ID, and save its result under that ID in the same transaction:

```rust
let key = format!("command:{id}");
let digest = hex::encode(Sha256::digest(serde_json::to_vec(&command)?));
let result = storage.tx(|tx| {
    if let Some(receipt) = tx.get_json(&key)? {
        let receipt: Receipt = serde_json::from_value(receipt)?;
        if receipt.digest != digest {
            return Err(support::reject(409, "command id already belongs to a different command"));
        }
        return Ok(receipt.result);
    }
    let result = command.apply(tx)?;
    let receipt = Receipt { digest, result: result.clone() };
    tx.put_json(&key, &serde_json::to_value(receipt)?)?;
    Ok(result)
})?;
```

| The client sends | The cell |
| --- | --- |
| A new ID | Applies the command and saves the result |
| The same ID and command | Returns the saved result and changes nothing |
| The same ID with another command | Refuses it |

Keep receipts for longer than your clients retry. Deleting one lets a late retry
run the command again. The [repository example](../examples/repository/README.md)
runs this code, and [routing](07-routing-rpc.md) shows the exchange.

## Durability and external side effects

A commit is local. Cellule holds the reply until the write is proven durable and
this node still owns the cell.

![A command commits to SQLite, its write is captured and proven durable, and the output gate releases the result. A failed proof releases no success.](diagrams/write-flow.svg)

| You observe | You know |
| --- | --- |
| A successful reply | The write is durable, and its owner was still current |
| `storage.sync().await` returns `Ok` | The same, before your code continues |
| An error from a `tx` callback | That transaction rolled back |
| A timeout, a disconnect or a lost owner | Neither result. Retry with the same command ID |

The deployment decides what counts as proof:

| Setting | A write is proven when |
| --- | --- |
| `CELLULE_DURABILITY=fleet`, the default | Every follower holds it on disk, or its bucket upload finishes first |
| `CELLULE_DURABILITY=bucket` | The bucket holds it |
| A Raft class, at quorum | A majority of its group's voters hold it |
| A Raft class, at S3 | The quorum and the group's archive hold it |

See [fleet durability](design/fleet-durability.md) and
[multi-Raft](design/multi-raft/README.md) for the protocols.

No transaction spans a cell and an external service. Follow this order instead:

1. Commit the intended call and its idempotency key with the state change.
2. Await `storage.sync()`.
3. Call the service with that key.
4. Commit the outcome. After a crash, send the same key again.

For events, the [transactional outbox](26-event-delivery.md) does this for you:
`tx.emit(&stream, event)` commits the event with your state.

## Opt-in cell storage handles

A class can declare which storage features its code uses. Each handle works only
in the invocation and the exact transaction that acquired it, and returns typed
errors. Register the class first:

```rust
use cellule::sdk::{cell_storage::Capabilities, cell_workflow, filesystem};

let registry = registry
    .cell_storage("Repository", Capabilities {
        kv: true,
        sql: true,
        workflow: Some(cell_workflow::Policy::default()),
    })?
    .filesystem("Repository", filesystem::Policy::default())?;
```

| In a transaction | Outside one | Gives you |
| --- | --- | --- |
| `tx.kv()` | `context.cell_kv()` | The keys that `Storage` uses, with paged `list` |
| `tx.sql()` | `context.cell_sql()` | `query` for reads, and `execute` for one statement |
| `tx.workflow()` | `context.cell_workflows()` | Small state machines with deadlines |
| `tx.fs()` | `context.fs()` | The [cell filesystem](design/filesystem.md) |
| `tx.event_log()` | `context.event_log()` | The [event log](#per-cell-event-log) |

```rust
db.tx(|tx| {
    tx.kv()?.put_json("issue:42:state", &json!("open"))?;
    tx.sql()?.execute("INSERT INTO issues (id) VALUES (?1)", vec![json!(42)])?;
    tx.fs()?.write_file("/issue-42.txt", b"Open")?;
    tx.workflow()?.create("review:42", b"awaiting approval", None)?;
    Ok(())
})?;
```

`tx.storage().sql(query, values)` still reaches the direct SQL API, which also
accepts several statements at once. `RaftClass` has methods of the same names.
They join its compatibility digest, so a change there is a contract change.

## Per-cell event log

Keep a short activity history beside the state that it describes. Enable it with
`Registry::event_log("Repository", event_log::Policy::default())`.

```rust
let sequence = db.tx(|tx| {
    tx.put_json("issue:42:state", &json!("closed"))?;
    Ok(tx.event_log()?.append(&event)?)
})?;

let page = context.event_log()?.read(None, 50)?;
let resume = page.next.as_ref().map(|cursor| cursor.encode());
```

- [`Policy`](../crates/cellule/application/event_log.rs) sets how many records the
  log keeps. An append removes the oldest ones past that count.
- Save `resume` and pass the decoded cursor back later, even after an empty page.
- `CursorExpired` names the first sequence that remains. Read again without a
  cursor to start there.
- Erasing the cell ends its log and invalidates old cursors.
- Use [streams](26-event-delivery.md) to deliver events to other cells.

## Use shared KV, SQL and Blob

Declare each binding in the project file, then open it by name:

```json
{
  "bindings": [
    { "type": "kv", "name": "KV", "id": "native-kv-example-kv" },
    { "type": "sql", "name": "DB", "database_id": "native-sql-example-guestbook" },
    { "type": "blob_bucket", "name": "BLOBS", "bucket_name": "native-blob-example-blobs" }
  ]
}
```

```rust
let expiring = PutOptions { expiration_ttl: Some(60.0), ..Default::default() };
context.kv("KV")?.put_bytes(context, key, bytes, expiring).await?;

context.sql("DB")?
    .prepare("INSERT INTO guestbook(message) VALUES (?)")
    .bind_json([json!(message)])?
    .run(context)
    .await?;

let object = context.blob("BLOBS")?
    .put(context, key, bytes, WriteOptions::default())
    .await?;
```

- Each call commits by itself. Store a reference in the cell only after the call
  succeeds, and expect an unreferenced object after a crash.
- `Database::batch` runs several statements in one transaction of that database.
- `prepare(sql).first(..)` runs the whole statement. `INSERT ... RETURNING` still
  writes every row.
- `prepare_read_only(sql)` refuses writes. On a Raft database it needs a quorum,
  and refuses a database that is not enrolled yet.

Run the [KV](../examples/kv/README.md), [SQL](../examples/sql/README.md) and
[Blob](../examples/blob/README.md) examples. Large uploads have their own
[Blob guide](../crates/cellule/application/blob/README.md).

## Change a schema

Migrate a cell inside the transaction of its first command, so a cell upgrades
only when it is used:

```rust
let version = schema_version(tx)?;
if version == 0 {
    tx.storage().sql(include_str!("schema.sql"), &[])?;
}
if version < CURRENT_SCHEMA_VERSION {
    tx.storage().sql(include_str!("activity.sql"), &[])?;
    tx.put_json(SCHEMA_VERSION, &json!(CURRENT_SCHEMA_VERSION))?;
}
```

For a SQL binding, run `cellule sql migrations apply`. `Database::migrate` does the
same from code: it commits the SQL and its migration name together.

During a rolling release, old and new code share the data:

1. Add tables and columns that both versions can use.
2. Deploy code that reads and writes both shapes.
3. Backfill in bounded batches, and verify the result.
4. Drop the old shape after the rollback window closes.

An old executable cannot undo an incompatible data change. See
[packaging and rollback](12-packaging-deployment.md).

## Keep storage bounded

- Set ceilings with [`CellLimits`](../crates/cellule/application/limits.rs) before
  the host starts. [Configuration](11-configuration.md) explains how.
- Give receipts, history and pending events a retention rule. A cell's size
  decides how long its [recovery](18-recovery-backup.md) takes.
- Never edit the SQLite file of a live cell. Use the SDK or the
  [operator commands](23-cli-reference.md), which go through its owner.

## Code map

| Concern | Source |
| --- | --- |
| Cell state and transactions | [storage](../crates/cellule/application/storage/mod.rs), [transaction.rs](../crates/cellule/application/storage/transaction.rs) |
| Scoped handles and the event log | [cell_storage.rs](../crates/cellule/application/cell_storage.rs), [event_log.rs](../crates/cellule/application/event_log.rs) |
| Shared bindings | [kv](../crates/cellule/application/kv/mod.rs), [sql](../crates/cellule/application/sql/mod.rs), [blob](../crates/cellule/application/blob/mod.rs) |
| Files | [filesystem](../crates/cellule/application/filesystem/README.md) |
| Write capture | [cellule-ltx](../crates/cellule-ltx/README.md) |
