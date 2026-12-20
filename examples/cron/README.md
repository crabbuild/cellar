<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cron

Run a handler on a calendar, and count each occurrence once even when it is
delivered twice.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/cron/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS http://127.0.0.1:9876/cron
# {"count":0}

# The schedule runs every minute, so wait for the next one to begin.
sleep 60
curl -sS http://127.0.0.1:9876/cron
# {"count":1}
```

## The key code

The [project file](project.json) declares the schedule:

```json
{ "primary": { "crons": ["* * * * *"] } }
```

Each occurrence arrives as an event, from [examples/main.rs](../main.rs):

```rust
Invocation::Scheduled(event) => {
    // Occurrences can retry: the sink deduplicates by cron + scheduled time.
    let args = cellar::engine_api::RpcData::Json(
        serde_json::json!({ "key": format!("{}:{}", event.cron, event.scheduled_ms) })
            .to_string(),
    );
    context
        .namespace("COUNTERS")?
        .get_by_name("cron-ticks")
        .rpc(&context, "increment_once", args)
        .await?;
    Ok(Output::Done)
}
```

## How it works

- One reserved cell owns the calendar, so an occurrence runs once for the whole
  fleet, not once on each node.
- Expressions use UTC and have a resolution of one minute.
- If the handler fails, the occurrence runs again with the same `scheduled_ms`. The
  [counter](../counter/main.rs) saves the key with the count, so it counts once.

## Adapt it

| Concern | Change |
| --- | --- |
| Weekdays | `1` is Sunday and `0` is refused. Write names, such as `MON-FRI`. |
| Missed runs | After downtime only one overdue occurrence runs. If every period matters, work out the missing ones from your own data. |
| Long jobs | Send a [queue](../queues/README.md) message or start a [workflow](../workflow/README.md) from the handler. |

Read [cron schedules](../../docs/08-asynchronous-work.md#cron-schedules) for retries
and what a new deployment changes.
