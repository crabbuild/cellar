<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Alarms, queues, workflows and scheduled work

Run work outside a request: at a chosen time, on a calendar, through a consumer,
or in steps that survive a crash.

| You want to | Use | Delivery | Example |
| --- | --- | --- | --- |
| Wake one cell at a chosen time | [Alarm](#alarms) | At least once | [alarm](../examples/alarm/README.md) |
| Run on a calendar | [Cron schedule](#cron-schedules) | At least once per occurrence | [cron](../examples/cron/README.md) |
| Enqueue with a cell write | [Cell queue](#cell-queues) | Manual pop or leased delivery in that cell | [SDK](../crates/cellule/application/cell_queue.rs) |
| Hand jobs to a consumer, in any order | [Queue](#queues) | At least once per message | [queues](../examples/queues/README.md) |
| Run a process that waits, retries and compensates | [Workflow](#workflows) | At least once per step, until its result is saved | [workflow](../examples/workflow/README.md) |
| Publish ordered facts that consumers can replay | [Event stream](#event-streams) | At least once, in order for each source | [durable-streams](../examples/durable-streams/README.md) |
| Finish a small task after the response | `Context::wait_until` | Best effort. A crash loses it. | [async](../examples/async/README.md) |

## Expect every job twice

A crash can fall between your effect and its settlement, so each durable
mechanism can deliver the same work again. Commit a business key together with the
effect, and skip work whose key exists.

```mermaid
sequenceDiagram
    participant S as Alarm, cron, queue or workflow
    participant H as Your handler
    participant C as Cell that owns the effect
    S->>H: Deliver job 42
    H->>C: Commit the effect and key 42 together
    Note over H: Crash before settlement
    S->>H: Deliver job 42 again
    H->>C: Key 42 exists, so change nothing
    H-->>S: Settle
```

For an external service, send the key as its idempotency key. If the service has
none, ask it for the result before you repeat the call. Test both paths by stopping
the process at the crash point.

The code below comes from the examples in the table. There, `support` holds small
shared helpers.

## Alarms

A cell has one alarm. Set it in the transaction that records the work, then handle
it in the same cell:

```rust
storage.transaction_sync(|tx| {
    let job = tx.get_json("job")?.and_then(|v| v.as_u64()).unwrap_or(0);
    tx.put_json("job", &serde_json::json!(job + 1))?;
    tx.put_json("status", &serde_json::json!("pending"))?;
    tx.set_alarm(support::now_ms() + 500)
})?;

// Later, in the same cell's `invoke`:
Invocation::Alarm { .. } => {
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

| Concern | Behavior |
| --- | --- |
| Durability | On a bucket-backed host, the response waits until the bucket holds a wake that is due in time. A stored wake also serves later alarms. An acknowledged alarm survives eviction, restart and owner loss. |
| Time | Never before the deadline. Later when the owner is busy or recovering. |
| Settlement | `Ok` consumes the alarm. An alarm that the handler sets or deletes takes priority. |
| Retry | An error or a panic retries with [backoff](../crates/cellule-logic/alarm.rs). After six failed retries the alarm is deleted, so keep the job itself in cell state. |
| After a crash | The alarm fires again with the same `scheduled_ms`. A retry after a failure carries a new value, so key the effect on your own job ID, as above. |
| Several deadlines | A new alarm replaces the pending one. Store every deadline and arm the earliest. |

## Cron schedules

Declare five-field UTC [expressions](../crates/cellule-logic/cron.rs) in the project
file, for example `"crons": ["* * * * *"]`. Deduplicate each occurrence by its
expression and time:

```rust
Invocation::Scheduled(event) => {
    let args = cellule::engine_api::RpcData::Json(
        serde_json::json!({ "key": format!("{}:{}", event.cron, event.scheduled_ms) })
            .to_string(),
    );
    context.namespace("COUNTERS")?.get_by_name("cron-ticks")
        .rpc(&context, "increment_once", args).await?;
    Ok(Output::Done)
}
```

| Concern | Behavior |
| --- | --- |
| Placement | One reserved cell owns the application's calendar. An occurrence runs once for the fleet, not once per node. |
| Settlement | Each matching expression is a separate invocation, and `Ok` settles it. |
| Retry | Uses the alarm backoff, until its limit or the next occurrence. Call `event.no_retry()` to decline. |
| After a crash | The unfinished expression runs again with the same `scheduled_ms`. |
| After downtime | One overdue occurrence runs, then the calendar resumes. Other missed occurrences are not replayed. |
| New version or schedule | Drops a pending retry of the old one. |
| Weekdays | `1` is Sunday and `7` is Saturday. `0` is refused, so prefer names such as `MON-FRI`. |

## Cell queues

Use a cell queue when the same cell owns the job and its result. Register a named
queue after the root class with `registry.cell_queue("Order", "jobs", policy)?`.
For Quorum use `class.cell_queue("jobs", policy)?` before `Registry::raft_cell`.
Names and policies are part of the Raft class digest.

Automatic delivery requires a work schema that accepts the `cell-queue` wake
reason. Start with a fresh database if using an older development schema.

With `cellule::sdk::cell_queue::Policy::default()`, the cell gets an automatic
callback. Enqueue the job and change state in the same transaction.

```rust
context.storage()?.tx(|tx| {
    tx.put_json("status", &serde_json::json!("confirmed"))?;
    tx.queue("jobs")?.enqueue(b"issue-invoice")?;
    Ok(())
})?;
```

Handle `Invocation::CellQueue` in the owning cell. Commit the result and the
acknowledgement together.

```rust
Invocation::CellQueue(job) => {
    context.storage()?.tx(|tx| {
        tx.put_json("invoiced", &serde_json::json!(true))?;
        tx.queue(&job.queue)?.ack(&job.receipt)?;
        Ok(())
    })?;
    Ok(Output::Done)
}
```

- Fleet, Bucket and Quorum use the cell's usual proof. Each claim and its retry
  deadline are durable before the handler runs. If the lease expires while
  waiting for that proof, the attempt still counts. The runtime skips the
  handler and uses the recorded retry deadline. The application alarm stays free.
- **Acknowledge explicitly.** Returning `Done` leaves an unacknowledged job leased.
  After 30 seconds by default, an expired lease permits redelivery and the old
  receipt is refused. Use `retry(&job.receipt, delay_ms)` to reschedule sooner or
  later. Use the stable `job.message.id` to deduplicate external effects.
- After five attempts by default, an unsettled job becomes a dead letter.
  Inspect `stats()` and `oldest_dead_letter()`, then use `redrive(id)` or
  `discard_dead_letter(id)` in a transaction. Dead letters count toward capacity.
- For manual consumption set `automatic: false`. Call `tx.queue("jobs")?.pop()?`
  in the transaction that applies the job. Rollback restores the message.
- `enqueue_at(body, unix_ms)` delays visibility. Eligible jobs are selected by
  deadline then insertion order. Completion order can differ.
- Drain queues before clearing cell storage, removing a declaration or changing
  delivery mode. Use a shared queue for work that another cell should process.

## Queues

Bind a producer and declare a consumer policy in the `primary` object of the
[project file](../examples/queues/project.json). Time fields are in seconds:

```json
{
  "bindings": [{ "type": "queue", "name": "JOBS", "queue": "native-queues-example-jobs" }],
  "queue_consumers": [{
    "queue": "native-queues-example-jobs",
    "max_batch_size": 10, "max_batch_timeout": 1,
    "max_retries": 2, "retry_delay": 1,
    "dead_letter_queue": "native-queues-example-dead"
  }]
}
```

Send from any handler, then settle each message in the consumer:

```rust
producer.send(context, Body::Json(body), SendOptions::default()).await?;

// For `Invocation::Queue(incoming)`:
queue::dispatch(incoming, move |event| async move {
    for message in event.messages() {
        let Body::Json(body) = &message.body else {
            message.retry(Some(1))?;
            continue;
        };
        let key = body["id"].as_str().ok_or_else(|| support::reject(400, "job id missing"))?;
        let args = RpcData::Json(serde_json::json!({ "key": key }).to_string());
        context.namespace("COUNTERS")?.get_by_name("queue-effects")
            .rpc(&context, "increment_once", args).await?;
        message.ack()?;
    }
    Ok(())
}).await
```

```mermaid
stateDiagram-v2
    [*] --> Ready: send
    Ready --> Leased: deliver in a batch
    Leased --> [*]: acknowledged
    Leased --> Ready: retry, handler error or expired lease
    Leased --> DeadLetter: retries exhausted
    Leased --> Deleted: retries exhausted, no dead-letter queue
    DeadLetter --> Ready: redrive
```

| Concern | Behavior |
| --- | --- |
| Settlement | `Ok` acknowledges every message you did not retry. An error retries every message you did not acknowledge. The first decision for a message wins. |
| Retry delay | The `retry` argument, else `retry_delay`, else none. Use `message.attempts` to build your own backoff. |
| Retry limit | `max_retries`, then `dead_letter_queue`. Without a dead-letter queue the message is deleted. |
| After a crash | The lease lasts as long as a delivery may take, a little over 5 minutes by default, and holds a place of `max_concurrency`. Then it counts as a failed attempt. A smaller `CELLULE_HANDLER_BUDGET_S` shortens it. |
| Late settlement | Refused, because its lease has expired. |
| Lost `send` reply | The message may be stored, and sending again creates a second one. Put a business key in the body. |
| Retention | Old messages and dead letters are deleted by age. See `retention_ms` in [`Limits`](../crates/cellule-logic/queue.rs). |

With `CELLULE_BUCKET` set, inspect a queue or return dead letters to their source.
`cellule queue purge` deletes messages for good:

```sh
cellule queue info native-queues-example-jobs
cellule queue redrive native-queues-example-dead --limit 10
```

## Workflows

A [workflow](../crates/cellule/application/workflow/mod.rs) is a function whose named
steps are journaled. Register it with `Registry::workflow` and bind it as a
`workflow` in the project file:

```rust
async fn report(_: Context, event: Event, step: Step) -> anyhow::Result<StructuredValue> {
    let config = StepConfig::default()
        .retries(Retries::new(3, "5 seconds"))
        .timeout("1 minute");
    let prepared = step.run_with("prepare", config, move |_| async move {
        Ok(event.payload)
    }).await?;
    step.sleep("delay", "1 minute").await?;
    step.wait_for_event("approval", WaitOptions::new("approve").timeout("1 hour")).await?;
    step.run("publish", move |_| async move { Ok(prepared) }).await
}
```

The function reruns from the top whenever it resumes. Finished steps return their
saved results:

```mermaid
sequenceDiagram
    participant W as Workflow function
    participant J as Instance journal
    participant X as External service
    W->>J: Run prepare, save its result
    W->>X: Run publish with an idempotency key
    Note over W,X: Crash before the result is saved
    J-->>W: Replay returns the saved prepare result
    W->>X: Run publish again with the same key
    W->>J: Save its result and complete
```

| Concern | Behavior |
| --- | --- |
| Retry | A failing step retries by its `StepConfig`. `StepFailure::non_retryable` stops at once. |
| After a crash | A step without a saved result runs again. `step.idempotency_key(&attempt)` stays the same across retries and owners. |
| Failure | An unhandled step error runs the rollback handlers in reverse order, then ends the instance as `Errored`. |
| Lost `create` reply | Creating an existing ID is an error. Call `get` with the same ID. |
| Events | `send_event` is stored until a step consumes it. It does not deduplicate, and a finished instance refuses it. |
| Retention | `default_retention` in the binding sets it. An expired instance is deleted with its journal, and its ID is free again. |

Keep replay deterministic:

- Keep the name and kind of each step stable while instances run.
- Read clocks, random values and external state only inside a step.
- Wait only through a step, and never start a step inside another step's callback.

| To | Use |
| --- | --- |
| Compensate a completed step | `step.run_with_rollback` with `RollbackOptions::new` |
| Save a large binary result | `step.run_stream` |
| Create many instances | `Workflow::create_batch_with` |
| Follow an instance from a saved cursor | `Instance::subscribe` |
| Start instances on a calendar | `schedules` in the binding. A retried occurrence reuses its instance. |
| Hide a step's input and output from history | `sensitive` in `StepConfig`. Workflow parameters and results stay visible. |
| Show a diagram in the console | `definition` in the binding. Fleet metadata readers can see it. |

When one cell owns the whole process, keep its checkpoints there instead.
`tx.workflow()` stores them with your business data, and your alarm handler drives
each step. See [cell primitives](design/cell-primitives.md).

## Event streams

Commit state and an event together. Named subscriptions then consume the event at
their own pace:

```rust
db.tx(|tx| {
    tx.put_json("order", &encoded)?;
    tx.emit(&events, event.clone())?;
    Ok(())
})?;
```

Delivery to the stream retries until the stream accepts the event, and later events
from the same source wait behind it. A consumer commits its effect with an inbox
receipt, then acknowledges the exact batch that it leased. After a crash the batch
is leased again, and the receipt suppresses the repeated effect.

Event delivery is experimental. The [event delivery guide](26-event-delivery.md)
covers declaration, consumers and recovery.

## Shared-group cells

Raft cells use the same mechanisms with a different commit path. See
[multi-Raft primitives](design/multi-raft/primitives.md).
