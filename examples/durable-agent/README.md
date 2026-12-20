<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Durable agent

Run a job in steps that survive a crash, with one checkpoint and one alarm for each
step. Each step here is plain Rust, so you need no model or API key.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/durable-agent/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS http://127.0.0.1:9876/agents/demo -d '{"text":"native durable tools"}'
# {"stage":"count","steps":0,"text":"native durable tools"}

sleep 1
curl -sS http://127.0.0.1:9876/agents/demo
# {"stage":"complete","steps":2,"summary":"Document contains 3 words","text":"native durable tools","words":3}

# One agent name runs one job. A second start returns status 409.
curl -sS http://127.0.0.1:9876/agents/demo -d '{"text":"another job"}'
# {"error":"use a new agent name for a new run"}
```

## The key code

Every alarm loads the job, runs one step and saves the result with the next alarm,
in one transaction, from [main.rs](main.rs):

```rust
Some("count") => {
    let words = job["text"]
        .as_str()
        .unwrap_or_default()
        .split_whitespace()
        .count();
    job["words"] = json!(words);
    job["stage"] = json!("report");
    job["steps"] = json!(1);
    tx.set_alarm(support::now_ms() + 100)?;
}
```

## How it works

```mermaid
stateDiagram-v2
    [*] --> count: POST saves the job and sets an alarm
    count --> report: Alarm counts the words and sets the next alarm
    report --> complete: Alarm writes the summary
    complete --> [*]
```

A crash leaves the last saved stage and its alarm, so the job continues from there.
An alarm for a finished job changes nothing.

## Adapt it

| Concern | Change |
| --- | --- |
| Model and tool calls | Call them outside the transaction, then save the result. Send an idempotency key, because a crash repeats the call. |
| Waiting for a person | Save a waiting stage and set no alarm. Set one when the answer arrives. |
| Many steps, retries or timeouts | Use a [workflow](../workflow/README.md). |

For agents with a model, see [PydanticAI](../python-agent/README.md),
[Pi](../pi-agent/README.md) and the [Vercel AI SDK](../vercel-agent/README.md).
[Asynchronous work](../../docs/08-asynchronous-work.md) explains alarms.
