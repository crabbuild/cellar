<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Background work

Answer the client first, then finish a short task in the same cell.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/async/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# The reply arrives before the work is done.
curl -sS -X POST http://127.0.0.1:9876/async/demo
# {"completed":0}

sleep 1
curl -sS http://127.0.0.1:9876/async/demo
# {"completed":1}
```

## The key code

`wait_until` hands the work to the event that is running, from [main.rs](main.rs):

```rust
let background = context.clone();
context.wait_until(async move {
    cellar::asyncrt::sleep(Duration::from_millis(100)).await;
    let storage = background.storage()?;
    let count = storage
        .get_json("completed")?
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    storage.put_json(
        "completed",
        &serde_json::json!(count
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("count overflow"))?),
    )?;
    storage.sync().await
})?;
```

## How it works

- The response leaves at once. The event stays open until the work finishes, so the
  cell stays in memory.
- A graceful shutdown waits for this work, up to its deadline.
- `storage.sync()` returns when the write is durable. The client never sees an error
  from this work, because it already has its response.
- A crash loses the work. Nothing starts it again.

## Adapt it

| Your work | Change |
| --- | --- |
| Must finish | Save the intent in the request's transaction, then use an [alarm](../alarm/README.md), a [queue](../queues/README.md) or a [workflow](../workflow/README.md). |
| Takes long | Move it to a queue. Background work keeps its request slot after the response. |
| Runs per request | Deduplicate by request ID. Every POST here adds one more task. |

[Asynchronous work](../../docs/08-asynchronous-work.md) compares the choices, and
[SDK and lifetimes](../../docs/05-sdk-and-lifetimes.md) explains what an event owns.
