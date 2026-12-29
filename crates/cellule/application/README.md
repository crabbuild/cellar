<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Application building blocks

Write cell handlers, and give them storage, bindings and background work.

Applications import everything from `cellule::sdk`, which re-exports this module. The
guides explain [handlers](../../../docs/05-sdk-and-lifetimes.md),
[storage](../../../docs/06-storage-transactions.md) and
[calls](../../../docs/07-routing-rpc.md). This page covers how the pieces fit, and two
opt-in features.

## Write a cell and reach it

```rust,no_run
use cellule::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output, Registry};
use std::sync::Arc;

struct Account;

impl Cell for Account {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(_) = event else {
                return Ok(Output::Done);
            };
            let storage = context.storage()?;
            let balance = storage.get_json("balance")?.unwrap_or(serde_json::json!(0));
            Ok(Output::Http(Response::from_json(&balance)?.into_http(&context)?))
        })
    }
}

fn application() -> anyhow::Result<Registry> {
    Registry::new(|context, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let account = context.namespace("ACCOUNTS")?.get_by_name("alice");
            Ok(Output::Http(account.fetch(&context, request).await?))
        })
    })
    .cell("Account", |_, _| Ok(Arc::new(Account)))
}
```

`Registry` holds the code. The
[project file](../../../docs/12-packaging-deployment.md#describe-the-application) declares
the classes and bindings that a deployment uses. A deployment that names a class without
code is refused.

## How a handler reaches data

```text
 handler ── Context ──┬── storage, files, alarm ─────────► this cell's SQLite
                      ├── kv, sql, queue, workflow ──────► the cell that owns the data
                      ├── blob ──────────────────────────► the object store
                      └── fetch, connect, container ─────► the outside world

 Context checks that the event is still running and that its activation still owns
 the cell. The output gate then holds whatever leaves until earlier writes are durable.
```

| Component | Provides |
| --- | --- |
| [`cells`](cells.rs), [`service`](service/mod.rs), [`rpc`](rpc/mod.rs) | Namespaces, stubs, service bindings and typed calls |
| [`storage`](storage/mod.rs), [`filesystem`](filesystem/README.md), [`event_log`](event_log.rs) | State that commits with the cell |
| [`kv`](kv/mod.rs), [`sql`](sql/mod.rs), [`blob`](blob/README.md) | Data that many cells share |
| [`queue`](queue/mod.rs), [`cron`](cron/mod.rs), [`workflow`](workflow/mod.rs) | Work outside a request |
| [`event_stream`](event_stream/mod.rs) | Stored events that consumers can replay. The outbox feeds it. |
| [`http`](http/mod.rs), [`streams`](streams.rs), [`websocket`](websocket.rs), [`sockets`](sockets/mod.rs) | Bodies, byte pipes and live connections |
| [`containers`](containers/mod.rs), [`facets`](facets.rs), [`loader`](loader/mod.rs) | Processes, child cells and other compiled applications |
| [`limits`](limits.rs) | Size and count ceilings |
| [`consensus`](consensus/mod.rs) | Raft classes, commands and queries |

Values and limits need no node, so you can test them directly:

```rust
use cellule::sdk::{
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

## Replicate a class with Raft

**Experimental:** the interface and the stored format can change, and Raft classes are
not qualified for production.

A `RaftClass` copies each committed change to a majority of voters. You declare its
schema, its commands and its queries. The byte arrays are identities that you choose:

```rust,no_run
use cellule::sdk::RaftClass;

fn counter() -> anyhow::Result<RaftClass> {
    Ok(RaftClass::new("Counter", 1, [21; 32])?
        .initializer([24; 32], |_, sql| {
            sql.execute_batch(
                "CREATE TABLE counter(value INTEGER NOT NULL); INSERT INTO counter VALUES(0)",
            )?;
            Ok(())
        })?
        .command("Increment", [22; 32], |context, input| {
            let delta = i64::from_be_bytes(input.try_into()?);
            let value: i64 =
                context.sql().query_row("SELECT value FROM counter", [], |row| row.get(0))?;
            let value = value
                .checked_add(delta)
                .ok_or_else(|| anyhow::anyhow!("counter overflow"))?;
            context.sql().execute("UPDATE counter SET value=?1", [value])?;
            Ok(value.to_be_bytes().to_vec())
        })?
        .query("Get", [23; 32], |context, _| {
            let value: i64 =
                context.query_row("SELECT value FROM counter", [], |row| row.get(0))?;
            Ok(value.to_be_bytes().to_vec())
        })?)
}
```

| Part | Behavior |
| --- | --- |
| Command | A synchronous transaction on the leader, without network access. Followers copy the changed pages and never run your code. The reply leaves after the quorum or S3 proof. |
| Query | Reads one committed, read-only image |
| Digest | Choose a new one when the meaning of the schema or an operation changes. A call with another digest is refused before your code runs. |
| Stored data | Belongs to one schema version and one set of command digests. A class with others cannot serve it, and there is no automatic migration. |
| Retry | Before its retry deadline, repeat the command with the same ID and input. You get the stored receipt, and the command does not run again. |

To run an ordinary `Cell` handler on a Raft class, register it with `Registry::raft_cell`
and route its methods with `RaftClass::json_cell_rpc`, `cell_rpc` or `cell_fetch`.
[Multi-Raft](../../../docs/design/multi-raft/README.md) explains groups, durability and
hosting, and the [Raft counter](../../../examples/raft-counter/README.md) runs this class.

## Require bucket coverage for one command

In a [protected fleet](../../../docs/design/fleet-durability.md#protected-profile), one
command can wait for the bucket while the others use the fleet proof. Call
`Context::fleet_command` with a key, the command, and a function from the old document to
the new document and a receipt:

```rust,no_run
use cellule::sdk::{Context, fleet_command::{Command, Minimum, Receipt}};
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

- **Use a new operation ID for each intended change.** After a timeout or a lost reply,
  send the same ID, key and payload. A failed call can have committed.
- **A retry never runs the function twice.** It returns the stored receipt, and can raise
  its proof from fleet to bucket. The same ID with another key or payload is refused.
- **Keep the function pure.** It must do no I/O, and nothing else may change the document
  for those IDs.
- **Authorize first.** Choose the key in your code, and check the caller before the call.
- **Where it works:** in a native root cell of a protected fleet. Facets, Raft classes,
  stateless handlers and open transactions are refused.
- **What it covers:** this one cell. Recovery of the node that owned it can still wait for
  a follower that holds other writes.
- **Sizes:** an ID and a key have 1 to 128 characters, and the ID uses letters, digits, `-`
  and `_`. A payload and a receipt hold up to 64 KiB each.

## Change this module

- Keep values, validation and codecs in private modules, apart from the code that talks to
  the runtime.
- Pass clocks and budgets into value helpers. Only adapters look up the services of the
  execution domain.
- Give every binding operation a `Context`, and keep its ownership, transaction and
  durability checks.
- Return `ApplicationOverloaded` before a refused handler starts. Clients get a 503 with
  the outcome `unknown`, because a caller further up may already have written.
