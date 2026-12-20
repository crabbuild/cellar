<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Transactional outbox

Save an order and the promise to publish it in one transaction.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/transactional-outbox/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS http://127.0.0.1:9876/outbox/shop -d '{"id":"order1","amount":10}'
# {"accepted":true,"id":"order1"}

# The second value becomes 1 when the order has been sent to the queue.
sleep 5
curl -sS http://127.0.0.1:9876/outbox/shop
# {"orders":[["order1",1]]}

# The consumer handled it once.
curl -sS http://127.0.0.1:9876/counters/queue-effects
# {"count":1}

# Reusing the ID with another amount returns status 409.
curl -sS http://127.0.0.1:9876/outbox/shop -d '{"id":"order1","amount":11}'
# {"error":"order id already used"}
```

## The key code

The alarm handler sends each unsent row under a stable key, then marks it, from
[main.rs](main.rs):

```rust
let key = format!("outbox:{}:{id}", entity.scope);
context
    .queue("JOBS")?
    .send(
        &context,
        Body::Json(json!({
            "id": key,
            "order": payload,
        })),
        SendOptions::default(),
    )
    .await?;
// A crash between send and update can redeliver; consumer dedup is required.
storage.sql("UPDATE orders SET sent=1 WHERE id=?", &[json!(id)])?;
```

## How it works

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Outbox cell
    participant J as JOBS queue
    participant E as Counter cell
    C->>O: POST order1
    Note over O: Commit the order and an alarm together
    O-->>C: 202 accepted
    O->>J: Alarm sends order1 with its key
    Note over O: Crash before the row is marked as sent
    O->>J: The next alarm sends the same key
    J->>E: Both copies reach the consumer
    Note over E: The key exists, so it counts once
```

## Adapt it

| Concern | Change |
| --- | --- |
| Consumers | Deduplicate by the event's key. Delivery is at least once. |
| Growth | Delete sent rows after your clients stop retrying. A retry after that creates the order again. |
| Less code | [Durable streams](../durable-streams/README.md) commits events with `tx.emit`, and Cellar delivers them. |

Read [event delivery](../../docs/26-event-delivery.md) for the guarantees.
