<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Event delivery

Purpose: Commit an event with business state, deliver it in order, and let each consumer resume without applying it twice.

Status: **Experimental** · [Usage](../26-event-delivery.md) · [Example](../../examples/durable-streams/README.md) · [Code](../../crates/cellule/application/event_stream/mod.rs)

The path works end to end on a host with a bucket. Its tests do not cover every
follower, power, object-store and host failure, or sustained load, so do not rely on
it in production.

## How it works

Each record lives in the cell that decides about it:

```text
 Source cell                   Stream cell                   Consumer cell
┌─────────────────┐ append   ┌────────────────────────┐ next ┌────────────────┐
│ business state  │ ───────► │ ordered events         │ ───► │ effects        │
│ outbox events   │          │ last sequence per lane │      │ inbox receipts │
│ next sequence   │          │ checkpoints and leases │ ◄─── │                │
└─────────────────┘          └────────────────────────┘  ack └────────────────┘
                                         ▲
                   Catalog cell: stream names, identities and retirement
```

1. `tx.emit` stores the event and its sequence number beside the business change. One
   SQLite commit covers both.
2. The output gate proves that commit, and stores a durable wake, before the caller
   sees success. A new owner can then finish the delivery after a crash.
3. The dispatcher sends the oldest events of a lane, one batch at a time. A lane joins
   one incarnation of a source cell to one stream.
4. The stream appends the whole batch and records the lane's last sequence. It
   recognizes a repeated batch and does not append it again.
5. A subscription leases one batch. The consumer commits an inbox receipt with each
   effect, proves the commit, and acknowledges the exact lease.

```mermaid
stateDiagram-v2
    [*] --> Waiting
    Waiting --> Leased: next
    Leased --> Leased: the same fetch ID returns the same batch
    Leased --> Waiting: ack moves the checkpoint
    Leased --> Waiting: retry or expiry keeps the checkpoint
    Waiting --> Expired: unread history was removed
    Expired --> Waiting: reset
```

## Use it

```rust
// Source cell
db.tx(|tx| {
    tx.put_json("order", &encoded)?;
    tx.emit(&events, event.clone())?;
    Ok(())
})?;

// Consumer cell
db.tx(|tx| {
    if tx.inbox("order-projection-v1")?.accept(record)? {
        let event = record.event.decode::<OrderConfirmed>()?;
        tx.put_json("last_order", &json!(event.order_id))?;
    }
    Ok(())
})?;
db.sync().await?;
batch.ack(&context).await?;
```

The [example application](../../examples/durable-streams/application.rs) has both
sides in full.

## Guarantees

| Concern | Behavior |
| --- | --- |
| Atomic publication | The event exists only if the business change commits. `emit` outside a transaction is refused. |
| Order | Events from one source cell reach a stream in emit order, without gaps. An event that cannot be delivered holds back the later ones. |
| Delivery | A committed event is retried until the stream accepts it. No retry count drops one. Each subscription receives a retained event at least once. |
| Append deduplication | The stream remembers each lane's last sequence, even after it removes the events. A late repeat is never stored twice. |
| Effect deduplication | A kept inbox receipt suppresses a repeated local effect. External effects need their own idempotency key. |
| Acknowledgment | Settles one exact lease. A receipt from an expired, replaced or reset lease cannot move the checkpoint. |
| Clocks | An expired lease stays expired when a host clock moves back or the owner changes. |
| Retention | Required history waits for its required subscriptions. Bounded history removes the oldest events. |
| Backpressure | A full stream leaves events at the source. A full outbox refuses the business transaction. |
| Authority | The stream checks the caller's grant on every call. A binding cannot widen it. |

## Limits

- A stream has one partition, and a subscription has one live batch. Spread the load
  over several streams.
- Source, stream and consumer commit separately. Restoring one cell to an earlier
  time does not restore the others.
- The stream keeps one lane record for every source cell that ever published, so many
  short-lived sources can reach `max_producer_lanes`.
- Sources in shared Raft groups cannot be destroyed or recreated.

The [guide](../26-event-delivery.md#know-the-limits) lists what a host and a consumer need.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Store events in the source cell's database | One commit covers the state and the duty to deliver | A callback after the commit, which a crash can skip |
| Number the events of each lane | Deduplication does not depend on how long events are kept | A time window of event IDs |
| Keep queues separate | A queue deletes settled messages, but every subscriber needs its own history | Building streams on queues |
| Keep subscriptions in the stream cell | Checkpoints, leases and retention change in one transaction | One cell for each subscription |
| Build on cells and wakes | Ownership, recovery and operations stay the same, and a source needs an outbox in any case | Requiring an external broker |

## Code map

| Concern | Source |
| --- | --- |
| Public API | [event_stream](../../crates/cellule/application/event_stream/mod.rs) |
| Append, lease and retry decisions | [event_stream.rs](../../crates/cellule-logic/event_stream.rs), [subscription_lifecycle.rs](../../crates/cellule-logic/subscription_lifecycle.rs) |
| `emit`, seal and lane retry | [storage/outbox.rs](../../crates/cellule/application/storage/outbox.rs) |
| Outbox and inbox tables | [outbox.rs](../../crates/cellule/storage/sqlite/outbox.rs), [inbox.rs](../../crates/cellule/storage/sqlite/inbox.rs) |
| Dispatcher | [outbox.rs](../../crates/cellule/application/outbox.rs) |
| Stream history and subscriptions | [store.rs](../../crates/cellule/application/event_stream/store.rs), [subscription_store.rs](../../crates/cellule/application/event_stream/subscription_store.rs) |
| Names and retirement | [catalog.rs](../../crates/cellule/application/event_stream/catalog.rs), [retirement.rs](../../crates/cellule/application/event_stream/retirement.rs) |
| Deployment rules | [event_resources.rs](../../crates/cellule/deployment/event_resources.rs) |
| Source destruction | [source_destruction.rs](../../crates/cellule/runtime/source_destruction.rs) |
| Operator commands | [outbox_cli.rs](../../crates/cellule/cli/outbox_cli.rs), [stream_cli.rs](../../crates/cellule/cli/stream_cli.rs) |
| Shared-group cells | [raft.rs](../../crates/cellule/application/event_stream/raft.rs), [primitives](multi-raft/primitives.md) |
