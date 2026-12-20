<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Queues

Send jobs to a consumer that retries failures and ignores duplicates.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/queues/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# The consumer asks for one retry, then counts the job.
curl -sS http://127.0.0.1:9876/queues -d '{"id":"job1","retry_once":true}'
# {"accepted":true}
sleep 5
curl -sS http://127.0.0.1:9876/counters/queue-effects
# {"count":1}

# This job fails every time, so it ends in the dead-letter queue.
curl -sS http://127.0.0.1:9876/queues -d '{"id":"bad1","fail":true}'
# {"accepted":true}
sleep 10
curl -sS http://127.0.0.1:9876/queues/dead
# {"backlog_bytes":25.0,"backlog_count":1.0,"oldest_message_timestamp_ms":1766188800500}
```

## The key code

The consumer settles each message. `body` is its JSON, from [main.rs](main.rs):

```rust
if body["fail"] == true || (body["retry_once"] == true && message.attempts <= 1) {
    message.retry(Some(1))?;
    continue;
}
let key = body["id"]
    .as_str()
    .ok_or_else(|| support::reject(400, "job id missing"))?;
// The sink commits effect + key atomically. A crash before ack is harmless.
context
    .namespace("COUNTERS")?
    .get_by_name("queue-effects")
    .rpc(
        &context,
        "increment_once",
        RpcData::Json(serde_json::json!({ "key": key }).to_string()),
    )
    .await?;
message.ack()?;
```

## How it works

```mermaid
sequenceDiagram
    participant D as DEAD queue
    participant J as JOBS queue
    participant C as Consumer
    participant E as Counter cell
    J->>C: job1, attempt 1
    C-->>J: Retry in one second
    J->>C: job1, attempt 2
    C->>E: increment_once with key job1
    C-->>J: Ack deletes the message
    Note over J,C: bad1 fails on every attempt
    J->>D: Move bad1 after its third delivery
```

## Adapt it

| Concern | Change |
| --- | --- |
| Idempotency | A message can arrive twice. Commit its key together with the effect. Send `job1` again, and the count stays at 1. |
| Retry policy | Set `max_retries`, `retry_delay` and `dead_letter_queue` in the [project file](project.json). Without a dead-letter queue, a failed message is deleted. |

Read [queues](../../docs/08-asynchronous-work.md#queues) for settlement and redrive.
