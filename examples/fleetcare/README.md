<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# FleetCare

A complete field-service application: devices report their health, customers open work
orders, and a workflow reserves parts and calls a technician. Read it to see how the
parts of Cellule work together.

[All examples](../README.md) · [Load and fault suite](../../tools/perf/fleetcare.md) · [Cell modeling](../../docs/04-cell-modeling.md) · [Code](src/application.rs)

```mermaid
flowchart LR
    client["Client"] --> book["Work order book"]
    book -->|"order event"| dispatch["Dispatch workflow"]
    dispatch -->|"reserve, then consume"| stock["Inventory"]
    dispatch -->|"HTTP"| technician["Technician service"]
    dispatch -->|"new status"| book
    device["Device"] -->|"queue"| reports["SQL reports"]
    book -->|"queue"| reports
    stock -->|"queue"| reports
```

## Run it

You need Docker, Colima and Python 3.11 or later. From the repository root:

```sh
python3 tools/perf/fleetcare_console.py up
```

This builds the application, starts three nodes with their own disks, an object store
and the [management console](../../docs/design/management-console.md), and adds sample
data. The first run takes a while. It prints the console's address and the file with
your login token.

## Try it

Node 1 listens on the port after the console's. Every call needs the application token
of the lab:

```sh
lab=.cellule/fleetcare-console/lab.json
auth="authorization: Bearer $(jq -r .app_token $lab)"
api="http://127.0.0.1:$(jq '.port + 1' $lab)/api/0"
```

Report a hot device, and send the same command twice. The second reply is the first
receipt again:

```sh
for attempt in 1 2; do
  curl -sS -H "$auth" "$api/devices/3" -d '{"command_id": "hot-1", "action": "telemetry",
    "payload": {"temperature": 92}}' | jq -c '[.receipt.result, .replay]'
done
# [{"health":"alerting","seq":1},false]
# [{"health":"alerting","seq":1},true]
```

Open an order. The workflow reserves a part, calls the technician and completes it:

```sh
curl -sS -H "$auth" "$api/books/1" -d '{"command_id": "order-1", "action": "create",
  "payload": {"order_id": "o1", "inventory_id": 0, "saga": true}}' | jq -r .receipt.result.status
# open
sleep 2
curl -sS -H "$auth" "$api/books/1/orders/o1" | jq -r .order.status
# completed
```

`python3 tools/perf/fleetcare_console.py stop` ends the lab and keeps its data.

## The key code

Every change goes through one function, [`state::apply`](src/state.rs). One transaction
holds the new state, its history, the receipt and the messages for other cells:

```rust
storage.transaction_sync(|tx| {
    if let Some(receipt) = receipt(tx, &command.command_id)? {
        ensure!(receipt.digest == digest, "command ID reused with another request");
        return Ok((receipt, true)); // Seen before: the first answer again.
    }
    // … change the state, then store the history and the receipt …
    insert_outbox(tx, &effect, now)?; // Message for the queue, not sent yet.
    schedule(tx, config, class, now)?; // An alarm sends what is still waiting.
    Ok((receipt, false))
})
```

A crash after the commit loses nothing, because the alarm reads the outbox again. A
crash before it leaves nothing behind.

## How it works

| Part | Its job | Built with |
| --- | --- | --- |
| `Device` | Latest reading, health, and an alarm when reports stop | Cell, alarm, WebSocket |
| `WorkOrderBook` | Orders, and which status may follow which | Cell |
| `Inventory` | Stock that is reserved, consumed, released or expired | Cell, alarm |
| `Dispatch` | Reserve, notify, finish, or undo | [Workflow](../workflow/README.md) |
| Reports | The latest version of each cell in SQL | [Queue](../queues/README.md), [SQL](../sql/README.md) |
| Attachments | Files for an order, checked before they are linked | [Blob](../blob/README.md) |

Three rules carry most of the design:

- **One cell for one thing that changes together.** Stock and its reservations share a
  cell. An order and the stock it needs do not, so a workflow connects them.
- **Every command has an ID.** A repeat returns the first receipt, also when the answer
  was a refusal. The same ID with other content is an error.
- **Undo is a step too.** If a step fails for good, the workflow releases the
  reservation and cancels the order. If the parts are already used, it asks for a
  person with the status `needs_review`.

## Three ways to host it

The same cells run in three programs. They differ in who owns the process and in
durability:

| Program | Host | Durability |
| --- | --- | --- |
| [`fleetcare-daemon`](src/bin/daemon.rs) | `Host::local`, the ordinary Cellule command line | Bucket or Fleet |
| [`fleetcare-embedded`](src/bin/embedded.rs) | An `sdk::Node` inside your own process | Bucket or Fleet |
| [`fleetcare-raft`](src/bin/raft.rs) | Voters of shared [cell groups](../../docs/design/multi-raft/README.md) | Quorum |

For the last one, use `python3 tools/perf/fleetcare_quorum.py up`. It leaves out the
`Reports` service, the diagnostics and the containers.

## Adapt it

| To change | Look at |
| --- | --- |
| Commands and rules of a cell | `mutate` in [state.rs](src/state.rs) |
| Steps and compensation of the workflow | `dispatch` in [asynchronous.rs](src/asynchronous.rs) |
| Bindings, queues and the cron job | [deployment.rs](src/deployment.rs) |
| Sizes, tokens and limits | [config.rs](src/config.rs) |

Run its tests with `cargo nextest run --locked -p fleetcare`. They need no Docker.

## Limits

One token opens every tenant, and the technician is a simulator. Add your own
[authentication](../../docs/14-security-tenancy.md) before you use this with real data.
