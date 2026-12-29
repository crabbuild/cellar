<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cell primitives

Purpose: Map everything a cell can use, and the contract that all of it shares.

Status: **Implemented** · [Usage](../05-sdk-and-lifetimes.md) · [Example](../../examples/README.md) · [Code](../../crates/cellule/application/mod.rs)

A handler receives one `Context`, and every primitive starts from it. The first
question to ask of a primitive is where its state lives, because that decides what
commits together:

```mermaid
flowchart LR
    H["Your handler"] --> C["This cell: state, files, alarm, outbox"]
    H --> R["Live resources: facets, containers, sockets"]
    H --> S["Other cells: KV, SQL, queues, workflows"]
    H --> X["Outside: Blob, HTTP services"]
    C --> T["One transaction, one proof"]
    S --> I["Separate commit: send a business key"]
    X --> I
    R --> A["Run beside the cell, on its owner"]
```

## Find a primitive

### In this cell

These share the cell's SQLite database, so one transaction covers them all.

| Primitive | Start with | Read | Code |
| --- | --- | --- | --- |
| Keys, JSON and SQL | `context.storage()` | [Storage guide](../06-storage-transactions.md) | [storage](../../crates/cellule/application/storage/mod.rs) |
| Cell queue | `tx.queue("jobs")` | [Cell queues](../08-asynchronous-work.md#cell-queues) | [cell_queue.rs](../../crates/cellule/application/cell_queue.rs) |
| Alarm | `storage.set_alarm` | [Alarms](../08-asynchronous-work.md#alarms) | [alarm.rs](../../crates/cellule-logic/alarm.rs) |
| Files | `context.fs()` | [Filesystem](filesystem.md) | [filesystem](../../crates/cellule/application/filesystem/mod.rs) |
| Event log | `context.event_log()` | [Event log](../06-storage-transactions.md#per-cell-event-log) | [event_log.rs](../../crates/cellule/application/event_log.rs) |
| Process checkpoints | `context.cell_workflows()` | [Storage handles](../06-storage-transactions.md#opt-in-cell-storage-handles) | [cell_workflow.rs](../../crates/cellule/application/cell_workflow.rs) |
| Outbox, to publish an event | `tx.emit` | [Event delivery](event-delivery.md) | [outbox.rs](../../crates/cellule/application/storage/outbox.rs) |
| Inbox, to consume an event once | `tx.inbox` | [Event delivery](event-delivery.md) | [inbox.rs](../../crates/cellule/application/storage/inbox.rs) |

### In other cells

Cellule runs these services as cells of their own. They get the same ownership,
durability and recovery as yours, and they commit separately from it.

| Primitive | Start with | Read | Code |
| --- | --- | --- | --- |
| Another cell | `context.namespace` | [Routing and RPC](../07-routing-rpc.md) | [cells.rs](../../crates/cellule/application/cells.rs) |
| Shared KV and SQL | `context.kv`, `context.sql` | [Storage guide](../06-storage-transactions.md) | [kv](../../crates/cellule/application/kv/mod.rs), [sql](../../crates/cellule/application/sql/mod.rs) |
| Queue | `context.queue` | [Queues](../08-asynchronous-work.md#queues) | [queue](../../crates/cellule/application/queue/mod.rs) |
| Workflow | `context.workflow` | [Workflows](../08-asynchronous-work.md#workflows) | [workflow](../../crates/cellule/application/workflow/mod.rs) |
| Event stream | `context.stream` | [Event delivery guide](../26-event-delivery.md) | [event_stream](../../crates/cellule/application/event_stream/mod.rs) |
| Cron schedule | `Invocation::Scheduled` | [Cron](../08-asynchronous-work.md#cron-schedules) | [cron](../../crates/cellule/application/cron/mod.rs) |

### Live resources

These run on the node that owns the cell. A crash or a move can end them, so save
what you need to start them again.

| Primitive | Start with | Read | Code |
| --- | --- | --- | --- |
| Facet, a child cell with its own database | `context.facets()` | [Facets example](../../examples/facets/README.md) | [facets.rs](../../crates/cellule/application/facets.rs) |
| Container | `context.container()` | [Containers](containers.md) | [containers](../../crates/cellule/application/containers/mod.rs) |
| WebSocket | `context.websocket_pair()` | [Streaming and WebSockets](../27-streaming-and-websockets.md) | [websocket.rs](../../crates/cellule/application/websocket.rs) |
| Server-sent events | `context.open_sse` | [Streaming and WebSockets](../27-streaming-and-websockets.md) | [sse.rs](../../crates/cellule/application/http/sse.rs) |
| TCP connection | `context.connect` | [Integrations](../09-integrations.md) | [sockets](../../crates/cellule/application/sockets/mod.rs) |

A facet is the exception. Its database is durable and recovers with the root cell.

### Outside the cells

| Primitive | Start with | Read | Code |
| --- | --- | --- | --- |
| Blob objects | `context.blob` | [Blob API](../../crates/cellule/application/blob/README.md) | [blob](../../crates/cellule/application/blob/mod.rs) |
| Outbound HTTP | `context.fetch` | [Integrations](../09-integrations.md) | [service](../../crates/cellule/application/service/mod.rs) |
| Another application in the deployment | `context.service` | [Service bindings](../07-routing-rpc.md#call-another-application) | [service](../../crates/cellule/application/service/mod.rs) |
| Static files | `context.assets` | [Static assets example](../../examples/static-assets/README.md) | [assets](../../crates/cellule/application/assets/mod.rs) |
| HTTP cache | `context.caches()` | [Integrations](../09-integrations.md) | [cache.rs](../../crates/cellule/application/cache.rs) |

## Use them together

An order, its invoice, a reminder and the event for other teams commit together, or
not at all:

```rust
let events = context.stream::<OrderConfirmed>("EVENTS")?;
context.storage()?.tx(|tx| {
    tx.put_json("order", &serde_json::to_value(&order)?)?;
    tx.fs()?.write_file("/invoice.txt", &invoice)?;
    tx.set_alarm(reminder_at_ms)?;
    tx.emit(&events, confirmed.clone())?;
    Ok(())
})?;
```

Nothing in the block calls another cell. `emit` records the event in this database,
and Cellule delivers it to the stream after the commit.

## The contract they share

| Rule | What it means for you |
| --- | --- |
| **Authority** | A call works only in its own invocation, on the current owner. A `Context` or handle that you keep for later is refused. |
| **Transaction** | A transaction covers one cell's database. It never spans two cells or an external service, and a facet has transactions of its own. |
| **Output gate** | A reply, a message or a call to another system leaves only after the writes before it are proven durable. |
| **Identity** | Alarms, messages and steps can arrive twice, and a lost reply does not say whether the work happened. Commit a business key with each effect. |
| **Limits** | Each primitive bounds size, count and waiting work, and refuses the excess with a typed error. |
| **Access** | A cell reaches a shared service only through a binding in its project file. |

## Limits

- `context.wait_until` is not a durable primitive. A crash loses its work, so use an
  alarm, a queue or a workflow for anything that must finish.
- Cell queues, files, the event log and process checkpoints need an opt-in when you register the
  class.
- A facet has no cell queues, files, event log, process checkpoints or container. Use those from
  its root cell.
- A cell queue runs in the owning cell. Use a [shared queue](../08-asynchronous-work.md#queues)
  when consumers should run separately.
- Classes hosted on Raft groups reach the same primitives through `RaftClass`, with
  their own commit path and limits. See
  [primitives on shared groups](multi-raft/primitives.md).

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Keep a cell's state, files, alarm and outbox in one database | One commit and one proof cover a whole business change | One storage service for each primitive |
| Run KV, SQL databases and queues as cells | They inherit ownership, recovery and operations | A second system to run beside the fleet |
| Deliver at least once, and give you stable keys | A crash between an effect and its settlement cannot be hidden | A promise of exactly-once effects |
| End a transaction at the cell | A cell never waits for the locks of another | Distributed transactions |
