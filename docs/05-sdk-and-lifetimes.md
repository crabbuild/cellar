<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# SDK handlers and lifetimes

Write a cell handler, keep its state correct while calls overlap, and know what is
left after a reply, a restart or a crash.

## Write a handler

A cell is a Rust type with one method. Cellule calls it for every event that the cell
receives, as in the [alarm example](../examples/alarm/README.md):

```rust
use cellule::sdk::{Cell, Context, HandlerFuture, Invocation, Output};
use std::sync::Arc;

pub struct Alarm;

impl Cell for Alarm {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let storage = context.storage()?;
            match event {
                Invocation::Fetch(_) => {
                    storage.transaction_sync(|tx| {
                        tx.put_json("status", &serde_json::json!("pending"))?;
                        tx.set_alarm(support::now_ms() + 500)
                    })?;
                    support::json(&context, serde_json::json!({ "status": "pending" }))
                }
                Invocation::Alarm { .. } => {
                    storage.put_json("status", &serde_json::json!("fired"))?;
                    Ok(Output::Done)
                }
                _ => Ok(Output::Done),
            }
        })
    }
}
```

Register the type with a factory. Cellule calls the factory each time it loads a cell:

```rust
let registry = Registry::new(root_handler).cell("Alarm", |_, _| Ok(Arc::new(Alarm)))?;
```

Each event expects one kind of output. Any other output is an error:

| Event | Goes to | Return |
| --- | --- | --- |
| `Fetch`: an HTTP request | Root handler, entrypoint or cell | `Output::Http` |
| `CellRpc`: a [structured call](07-routing-rpc.md) | Cell | `Output::Rpc` |
| `Alarm`: the cell's alarm is due | Cell | `Output::Done` |
| `WebSocketOpen`, `WebSocketMessage`, `WebSocketClose` | Cell | `Output::Done` |
| `Queue`: a batch of messages | Root handler | The result of `queue::dispatch` |
| `Scheduled`: a cron expression matched | Root handler | `Output::Done` |

> An `Err` from the root handler becomes a 500 reply that says `Worker failed`, and the
> node logs the error. Under `cellule dev` or `--expose-errors`, the reply also carries the
> error text. Return your own response for errors that a client should understand.

## Keep state correct while calls overlap

A cell runs one step at a time. A step is the code between two `.await` points. While
a handler waits, the cell starts other calls, so a value read before an `.await` can be
out of date after it:

```mermaid
sequenceDiagram
    participant A as Call A
    participant S as Cell state
    participant B as Call B
    A->>S: Read total, 100
    Note over A: Waits for a price
    B->>S: Read total, 100
    B->>S: Write total, 150
    A->>S: Write total, 130
    Note over S: The 50 that B added is lost
```

Wait first. Then read and write in one step:

```rust
// Other calls can run during these waits. `parse_price` is your own code.
let response = context.service("PRICES")?.fetch(&context, request).await?;
let price = parse_price(&context, response).await?;

// Nothing else runs in this cell until `tx` returns.
let total = context.storage()?.tx(|tx| {
    let total = tx.get_json("total")?.and_then(|v| v.as_i64()).unwrap_or(0) + price;
    tx.put_json("total", &serde_json::json!(total))?;
    Ok(total)
})?;
```

| To protect | Use | Other calls to the cell |
| --- | --- | --- |
| One read, or one write | A plain storage call | Run before or after it |
| A read and the write that depends on it | `storage.tx`, also named `transaction_sync` | Cannot run in between |
| The same, with an `.await` inside | `storage.transaction` | Wait until it ends |
| Setup that must finish before anything else | `context.block_concurrency_while` | Wait until it ends. An error, or 30 seconds, resets the cell's instance. |

[Storage and transactions](06-storage-transactions.md) covers rollback and nesting.

## Work after the reply

`wait_until` keeps a future running after the reply has left:

```rust
let background = context.clone();
context.wait_until(async move {
    let storage = background.storage()?;
    storage.put_json("last_seen", &serde_json::json!(now_ms))?;
    storage.sync().await
})?;
```

- The cell stays loaded until the work ends, and a normal shutdown waits for it.
- An error is recorded, but it cannot change a reply that has left.
- A crash loses the work. If it must happen, use an
  [alarm, a queue or a workflow](08-asynchronous-work.md).
- Cellule does not track tasks that you start yourself with `tokio::spawn`. It neither
  waits for them nor stops them.

## What lives how long

![An old invocation and its tracked background work continue after its response while a new application generation starts serving.](diagrams/sdk-lifetimes.svg)

| You hold | It is valid during | Then |
| --- | --- | --- |
| `Context`, request and response bodies | One event, with its `wait_until` work | Calls are refused. Never keep a `Context` in a field or a global. |
| The argument of a transaction callback | That callback | Calls are refused |
| Fields of your cell type | One activation, from load to eviction | They are gone. Eviction, a move, a restart and an upgrade all start with new fields. |
| A namespace or a stub | Many events on the same node | Pass the current `Context` to each call |
| Stored keys, rows, files and the alarm | Until you change or delete them | Acknowledged changes survive a restart and the loss of the owner |

Treat fields as a cache. Anything that a rule depends on belongs in storage.

## When a call ends early

| Cause | The handler | Its `wait_until` work | Committed writes |
| --- | --- | --- | --- |
| The client disconnects | `context.request_signal()` fires, then the handler stops where it waits | Continues | Stay |
| It exceeds `RuntimePolicy::handler_budget` | Stops where it waits, and the caller gets an error | Continues | Stay |
| The node shuts down normally | Can finish within the shutdown limit | Can finish within the same limit | Stay |
| The node crashes or loses ownership | Is gone | Is gone | Stay if they were proven durable. Others can be lost. |

To stop waiting for a slow cell, pass a signal:

```rust
let signal = context.abort_timeout(2_000.0)?;
let response = stub.fetch_with_signal(&context, request, signal).await?;
```

A cancelled call ends your wait. It does not undo what the other cell already did.

Next: [storage, transactions and schema changes](06-storage-transactions.md).
