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
    let job = tx.get_json("job")?.and_then(|v| v.as_u64()).unwrap_or(0);
    tx.put_json("job", &serde_json::json!(job + 1))?;
    tx.put_json("status", &serde_json::json!("pending"))?;
    tx.set_alarm(support::now_ms() + 500)
})?;
```

```rust
Invocation::Alarm { .. } => {
    // The alarm can arrive again after a crash or an error. Commit
    // the effect and the ID of its job together.
    storage.transaction_sync(|tx| {
        let job = tx.get_json("job")?.unwrap_or_default();
        if tx.get_json("done")?.as_ref() != Some(&job) {
            tx.put_json("done", &job)?;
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
    Note over A: Commit "pending", the job ID and the alarm together
    A-->>C: pending
    Note over A,S: The alarm survives eviction and restart
    S->>A: The alarm
    Note over A: Commit "fired" and the job ID together
    A--xS: Crash, or an error after the commit
    S->>A: The alarm again
    Note over A: This job is done, so nothing changes
    A-->>S: Ok consumes the alarm
```

## Adapt it

| Concern | Change |
| --- | --- |
| An effect outside the cell | Send the job ID as its idempotency key. The marker protects only this cell's state. |
| Several deadlines | A cell has one alarm, and a new one replaces it. Store every deadline, and arm the earliest. |

Read [alarms](../../docs/08-asynchronous-work.md#alarms) for delivery, retries and
their limit.
