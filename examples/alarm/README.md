<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Alarm

Wake a cell at a chosen time, even if the process restarts before then.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/alarm/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# Set an alarm for half a second from now. It prints the time in Unix milliseconds.
curl -sS -X POST http://127.0.0.1:9876/alarms/demo
# {"alarm":1766188800500,"status":"pending"}

sleep 1
curl -sS http://127.0.0.1:9876/alarms/demo
# {"alarm":null,"status":"fired"}
```

`DELETE` cancels a pending alarm, and leaves the status as it is.

## The key code

The cell sets its alarm in the transaction that records the work, then handles it,
from [main.rs](main.rs):

```rust
storage.transaction_sync(|tx| {
    tx.put_json("status", &serde_json::json!("pending"))?;
    tx.set_alarm(support::now_ms() + 500)
})?;
```

```rust
Invocation::Alarm { scheduled_ms } => {
    // Keep the effect and its deduplication marker in one transaction.
    storage.transaction_sync(|tx| {
        if tx.get_json("last")?.and_then(|v| v.as_i64()) != Some(scheduled_ms) {
            tx.put_json("last", &serde_json::json!(scheduled_ms))?;
            tx.put_json("status", &serde_json::json!("fired"))?;
        }
        Ok(())
    })?;
    Ok(Output::Done)
}
```

## How it works

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Alarm cell
    participant S as Scheduler
    C->>A: POST /alarms/demo
    Note over A: Commit "pending" and the alarm together
    A-->>C: pending
    Note over A,S: The alarm survives eviction and restart
    S->>A: Alarm with its scheduled_ms
    Note over A: Commit "fired" and the marker together
    A--xS: Crash before the handler returns
    S->>A: The same scheduled_ms again
    Note over A: The marker matches, so nothing changes
    A-->>S: Ok consumes the alarm
```

## Adapt it

| Concern | Change |
| --- | --- |
| Failing handlers | A retry after an error carries a new `scheduled_ms`. Key the marker on your own job ID instead. |
| Several deadlines | A cell has one alarm, and a new one replaces it. Store every deadline, and arm the earliest. |

Read [alarms](../../docs/08-asynchronous-work.md#alarms) for delivery, retries and
their limit.
