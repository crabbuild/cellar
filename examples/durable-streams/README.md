<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Durable streams

Confirm an order and publish its event in one transaction, then add it to a total in
another cell without counting it twice.

Event delivery is [experimental](../../docs/design/event-delivery.md). This example runs
one node on your machine, with a local SQLite file as its bucket.

## Run it

From the repository root:

```sh
cargo run -p cellule --bin cellule-example-streams --locked
```

When it prints `{"ready":"http://127.0.0.1:9876"}`, open a second terminal. To choose a
data directory and a port, add `-- DATA PORT`. The routes have no authentication, so
the host listens on loopback only.

## Try it

```sh
curl -sS -X POST 'http://127.0.0.1:9876/orders/a?amount_cents=1200'
# {"order":{"amount_cents":1200,"order_id":"a"},"receipt":null,"status":"created"}

# The event reaches the stream in the background. Repeat this until it appears.
curl -sS http://127.0.0.1:9876/events
# {"cursor":"v1...","records":[{"event":{"amount_cents":1200,"order_id":"a"},"offset":"1"}]}

# Apply the event, then release it without acknowledgment.
curl -sS -X POST http://127.0.0.1:9876/projection/retry
# {"fresh_effects":1,"projection":{"orders":1,"total_cents":1200},"status":"retried"}
curl -sS http://127.0.0.1:9876/subscription
# {"checkpoint":"0", ...}
```

The total is saved, but the checkpoint has not moved. Stop the host with Ctrl-C, start
it again with the same command, and process the event a second time:

```sh
curl -sS -X POST http://127.0.0.1:9876/projection/process
# {"fresh_effects":0,"projection":{"orders":1,"total_cents":1200},"status":"acknowledged"}
curl -sS http://127.0.0.1:9876/subscription
# {"checkpoint":"1", ...}
```

The event arrived twice and counted once. More to try:

| Request | Answer |
| --- | --- |
| The same order again | 200 and `duplicate`, with no second event |
| The same order with another amount | 409 and `conflict` |
| An amount that is not positive | 400 |
| `GET /orders/a` | The order and its outbox. `pending_rows` is `"0"` after delivery. |
| `GET /events?cursor=TOKEN` | Only the events after that cursor |
| `POST /projection/process` with nothing left | `empty` |

## How it works

```mermaid
sequenceDiagram
    participant Y as You
    participant O as Order cell
    participant S as Orders stream
    participant P as Projection cell
    Y->>O: POST /orders/a
    O->>O: Commit the order and its event together
    O-->>Y: 201 created
    O->>S: Append in the background
    Y->>P: POST /projection/retry
    P->>S: Lease the event
    P->>P: Commit the total and an inbox receipt together
    P->>S: Release without acknowledgment
    Y->>P: POST /projection/process
    P->>S: Lease the same event
    Note over P: The receipt exists, so the total stays
    P->>S: Acknowledge
```

| File | Shows |
| --- | --- |
| [application.rs](application.rs) | The event, the stream and its grants, the cell that publishes and the cell that consumes |
| [main.rs](main.rs) | A host that owns its executors, listeners, bucket and shutdown |
| [smoke.py](smoke.py) | The steps above as a test, with a restart |

## Test it

```sh
cargo build -p cellule --bin cellule-example-streams --locked
python3 examples/durable-streams/smoke.py --binary target/debug/cellule-example-streams
```

The test uses its own temporary data. Its last line starts with `PASS durable streams`.

## Break it

Each drill starts real processes and makes one step fail. Before anything is retried,
it compares what survived with what the client was told:

```sh
python3 examples/durable-streams/faults.py \
  --binary target/debug/cellule-example-streams --output /tmp/cellule-stream-faults
python3 examples/durable-streams/faults.py --audit /tmp/cellule-stream-faults/ledger.jsonl
```

The output directory must not exist. It keeps the ledger, the logs and `summary.json`.
`--audit` checks a saved ledger again without starting a process.

| Drill | What fails |
| --- | --- |
| `faults.py` | A source reply is lost. Later the node is killed with an event waiting, and again with an effect saved but not acknowledged. |
| `before_send.py` | The source is killed after its commit and before its first send. |
| `fleet_faults.py` | The stream's node is killed after an append, before the source sees the reply. |
| `fetch_faults.py`, `ack_faults.py` | The stream's node is killed, and the reply to a fetch or an acknowledgment is lost. |
| `follower_faults.py` | The source loses its disk while only followers hold its event. |
| `whole_fleet.py` | Every process is killed and every node directory is deleted. Only the bucket remains. |
| `live_owner.py`, `resumed_owner.py` | Another node takes over a source whose old process still runs, or wakes from a pause. |
| `consumer_owner.py`, `consumer_recovery.py` | The same takeover for the consumer, and its recovery after a lost disk. |
| `capacity.py`, `many_sources.py` | The stream is offline, or its consumer is slow, while one or many sources publish. |
| `census_smoke.py` | Nothing. It checks the operator inventory of live, empty and stopped cells. |

| Option | Effect |
| --- | --- |
| `--rustfs-image IMAGE` | Uses a private RustFS container as the bucket, and needs Docker. `faults.py` and `before_send.py` do not have it. |
| `--follower-only` | Refuses bucket uploads from the stream's node and deletes its disk, in `fleet_faults.py`, `fetch_faults.py` and `ack_faults.py`. |
| `--restart-followers` | Also kills the followers, then recovers from their disks. |

`census_smoke.py` always needs Docker, and `--cellule target/debug/cellule`.

The drills run on one machine. They do not cover power loss, a network split between
hosts, or the loss of the object store. They use test hooks in this binary, so never
point `--fault-harness` or `--fleet-fixture` at real data.

## Clean up

Stop the host, then delete its orders, its stream and its fleet secret:

```sh
rm -r examples/.cellule/durable-streams
```

## Learn more

- [Event delivery guide](../../docs/26-event-delivery.md): declare, publish, consume
  and recover
- [Event delivery design](../../docs/design/event-delivery.md): guarantees and limits
- [Transactional outbox](../transactional-outbox/README.md): the same idea, built by
  hand on a queue
