<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Outbox, streams and subscriptions

Publish an event in the same transaction as your data, then let each consumer read
it in order, at its own pace, without applying it twice.

The [durable streams example](../examples/durable-streams/README.md) runs the whole path
on your machine. To hand each job to one worker, use a
[queue](08-asynchronous-work.md#queues) instead.

Event delivery is experimental. It works end to end, but its tests do not cover every
failure and load. The [design](design/event-delivery.md) explains its guarantees.

```mermaid
sequenceDiagram
    participant P as Source cell
    participant D as Dispatcher
    participant S as Stream
    participant C as Consumer cell
    P->>P: Commit state and event together
    P->>D: Durable wake
    D->>S: Append with the source sequence
    S-->>D: Accepted
    C->>S: next
    S-->>C: Leased batch with a receipt
    C->>C: Commit inbox receipt and effect together
    C->>C: sync proves the commit
    C->>S: ack the exact receipt
    S-->>C: Checkpoint advanced
```

A successful response from the source cell proves that the state and the event are
saved. The stream and its consumers receive the event later.

## Declare the stream

Give the event a family, a version and a key:

```rust
#[derive(Clone, Serialize, Deserialize)]
struct OrderConfirmed {
    order_id: String,
    amount_cents: i64,
}

impl Event for OrderConfirmed {
    const FAMILY: &'static str = "order-confirmed";
    const VERSION: u32 = 1;

    fn key(&self) -> &str {
        &self.order_id
    }
}
```

Then add the stream and a binding to the `primary` object of the project file:

```json
{
  "streams": [{
    "resource": { "tenant": "example", "application": "stream-example", "name": "orders",
      "family": "order-confirmed", "id": "00000000000000000000000000000100" },
    "revision": 1, "retention": "required",
    "max_bytes": 1048576, "max_records": 1000, "max_age_ms": 86400000,
    "grants": [
      { "id": "business", "principal": "stream-example",
        "publish": true, "read": true, "subscriptions": ["projection"] },
      { "id": "management", "principal": "stream-example", "administer": true }
    ],
    "subscriptions": [{ "name": "projection", "start": { "kind": "earliest" }, "required": true }]
  }],
  "stream_bindings": [{
    "environment": "EVENTS", "principal": "stream-example", "grant": "business",
    "resource": { "tenant": "example", "application": "stream-example",
      "name": "orders", "family": "order-confirmed" },
    "publish": true, "read": true, "subscriptions": ["projection"]
  }]
}
```

| Field | Rule |
| --- | --- |
| `resource.id` | The stream's permanent identity, 32 lowercase hexadecimal digits. A new stream with an old name never receives events meant for the old one. |
| `revision` | Starts at 1. Raise it with every change. |
| `max_records`, `max_bytes`, `max_age_ms` | How much history to keep. An event leaves when it is too old or when space is needed. |
| `grants` | What each `principal` (an application's `script_name`) may do. The stream checks them on every call. Give your own application `administer` in one of them. |
| `stream_bindings` | Names the stream in your code. The `principal` is always your own. Without `resource.id`, the name finds the stream at startup. |

Choose what happens when a consumer falls behind:

| `retention` | Keeps | When the stream is full |
| --- | --- | --- |
| `required` | Every event that a required subscription has not acknowledged, even while it is paused | Refuses new events with `StreamFull`. Sources keep theirs and retry. |
| `bounded` | The newest events within the limits. No subscription can be required. | Removes the oldest |

A subscription that is not required can lose history in either mode. It then gets
`CursorExpired` until you reset it.

## Publish with your data

```rust
let db = context.storage()?;
let events = context.stream::<OrderConfirmed>("EVENTS")?;
let outcome = db.tx(|tx| {
    if let Some(existing) = tx.get_json("order")? {
        return Ok(if existing == encoded { "duplicate" } else { "conflict" });
    }
    tx.put_json("order", &encoded)?;
    tx.emit(&events, event.clone())?;
    Ok("created")
})?;
```

`emit` writes only to the cell's own database, so a rollback removes the event too. A
full outbox fails with `OutboxFull` and rolls back the whole transaction.

Keep the check for an existing order. Without it, a client that repeats a lost request
publishes a second event.

## Consume and acknowledge

![Source commit, durable dispatch, stream lease, consumer transaction, local sync and exact-batch acknowledgment form separate stages.](diagrams/event-delivery.svg)

```rust
let subscription = events.subscription("projection")?;
let Some(batch) = subscription.next(&context, BatchOptions::default()).await? else {
    return Ok(());
};
for record in &batch.records {
    db.tx(|tx| {
        if !tx.inbox("order-projection-v1")?.accept(record)? {
            return Ok(()); // This inbox already applied the event.
        }
        let event = record.event.decode::<OrderConfirmed>()?;
        let total = tx.get_json("total_cents")?.and_then(|v| v.as_i64()).unwrap_or(0);
        tx.put_json("total_cents", &json!(total + event.amount_cents))
    })?;
}
db.sync().await?;
batch.ack(&context).await?;
```

- A subscription starts no background consumer. Call `next` from a cron schedule, an
  alarm, a workflow step or a request.
- `next` waits for an event. Set `wait_ms` to 0 in `BatchOptions` to return at once.
- Call `sync` before `ack`, so the checkpoint never passes an effect that can still
  be lost.
- Keep the inbox and the effect in one cell. Workers with separate databases do not
  share deduplication.
- Inbox receipts never expire. `Inbox::prune_before` removes old ones and ends their
  protection.
- For an external effect, send `record.event.id` as the idempotency key.
- There is no dead-letter queue. When an event can never be applied, save it in your
  own data and acknowledge it, or the subscription stops there.
- Workers can share a subscription, but only one batch is leased at a time.
  `batch.retry` releases it without acknowledgment. `batch.extend_until` keeps it
  longer.

To browse history without moving a checkpoint, use `Stream::read` and save `page.next`.

## Recover from a lost reply

![The delivery path from commit to acknowledgment, with a branch that reconciles a saved identity when a result is uncertain.](diagrams/async-flow.svg)

| Lost reply | Keep | Then |
| --- | --- | --- |
| Your own command | Its order or command ID | Send it again. The source cell finds its record and does not emit twice. |
| `next` | The fetch ID passed to `next_with_id` | Repeat it for the same batch. Another ID gets `LeaseBusy` until the lease expires. |
| `ack` | `batch.receipt().encode()?` | Repeat it. `Acknowledged`, `AlreadyAcknowledged` and `Obsolete` all mean settled. |
| `retry` | The same receipt | Repeat it. `StaleReceipt` means that the lease is gone, so fetch again. |
| An operator command | Its operation ID and every argument | Repeat it unchanged to get the original receipt. |

A consumer that crashes needs none of these. It fetches again after the lease
expires, and the inbox skips what it already applied.

## Handle errors

Failures carry a [`DeliveryError`](../crates/cellule/application/event_stream/error.rs).
Decide by its `code`, not by its message. `cellule outbox inspect` shows the same codes
for a blocked source:

| Code | What to do |
| --- | --- |
| `InvalidRequest`, `InvalidCursor`, `TransactionRequired`, `WrongDomain`, `EventFamilyMismatch`, `PayloadTooLarge` | Fix the call. |
| `OutboxFull`, `StreamFull`, `InboxFull`, `ProducerLimit`, `TooManyWaiters` | Slow down and find the full resource. Do not drop the event. |
| `Unavailable` | The call was refused or never arrived, so it changed nothing. Retry it. |
| `Ambiguous`, `OwnershipLost` | An earlier commit may exist. Use the table above before you repeat an effect. |
| `LeaseBusy`, `SubscriptionPaused` | Wait for the other worker or the operator. |
| `LeaseExpired`, `StaleReceipt`, `SubscriptionReset` | Drop the batch and fetch again. After a reset, create a new handle. |
| `CursorExpired` | History is gone. Rebuild the consumer, then reset the subscription. |
| `BatchTooSmall` | Raise `max_bytes` and keep the fetch ID. |
| `NotInitialized`, `Forbidden`, `ConfigConflict`, `DestinationDeleted`, `SequenceGap`, `ProducerSealed`, `UnsupportedProtocol` | An operator must repair the declaration, grant or stream. The source keeps its events. For a blocked source, `PayloadTooLarge` belongs here too. |

## Operate the path

Set `CELLULE_BUCKET` or pass `--bucket`. The commands find a live node through the
bucket and call it, so run them inside the fleet's network. `admin.json` holds one
binding with an `administer` grant and a `resource.id`:

```sh
cellule outbox census Order                                    # sources and pending events
cellule outbox inspect "$SCOPE"                                # lanes, ages, blocked reasons
cellule stream describe --binding admin.json                   # retained history
cellule subscription describe projection --binding admin.json  # checkpoint, lease and lag
```

`census` prints the `SCOPE` of each source. The results are live observations.
`unavailable` does not mean empty, and no page proves that every source has drained.

After you repair the cause of a blocked lane, retry its exact revision. If the reply
is lost, run the last command again with the same values:

```sh
OPERATION=$(openssl rand -hex 16)
cellule outbox inspect "$SCOPE" --json \
  | jq 'first(.lanes[] | select(.blocked_reason)) | .revision' > revision.json
cellule outbox retry "$SCOPE" --expected revision.json \
  --operation "$OPERATION" --reason "restored the publish grant"
```

Some commands [discard events or state](23-cli-reference.md#manage-event-delivery).
`cellule outbox destroy` deletes the whole source cell, not only its events.

### Retire a stream

1. Stop publishing to it everywhere, and let each outbox drain.
2. Call `tx.seal(&events, operation_id)` in each source cell. It ends that source's
   events for good, and is refused while some are pending. `cellule stream sources`
   lists the sources that the stream knows, and which are sealed.
3. Let every subscription acknowledge the last event.
4. Run `cellule stream retire` with `--procedure`, and describe how you made sure that
   no other producer exists. The stream cannot see a source that never reached it.

## Know the limits

- The host needs a bucket, replication and durable wakes, even for one node. A host
  without them refuses the deployment.
- Order holds for one source cell and one stream. Events from different sources
  interleave.
- Facets cannot publish events or keep inbox receipts.
- Quotas are in [`Limits`](../crates/cellule-logic/event_stream.rs). An embedding host
  sets them through `NodeConfig.cell_limits`.

Raft cells use the same API. See [multi-Raft primitives](design/multi-raft/primitives.md).
