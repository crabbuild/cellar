<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Workflow

Build a report in named steps. After a crash, finished steps keep their results.

## Run it

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/workflow/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
curl -sS http://127.0.0.1:9876/workflows/report1 -d '{"title":"Cellule report"}'
# {"id":"report1"}

sleep 2
curl -sS http://127.0.0.1:9876/workflows/report1
# {"output":{"key":"report-report1","report":{"format":"json","report":{"title":"Cellule report"}}},"state":"Complete"}

# The last step stored the report in Blob.
curl -sS http://127.0.0.1:9876/blobs/report-report1
# {"format":"json","report":{"title":"Cellule report"}}
```

## The key code

A workflow is a function whose steps have names, from [main.rs](main.rs):

```rust
let prepared = step
    .run("prepare-report", move |_| async move {
        StructuredValue::from_json(serde_json::json!({
            "report": payload,
            "format": "json",
        }))
    })
    .await?;
// "render-report" saves the report as a byte stream here.
step.sleep("delivery-delay", 100.0).await?;
// "publish-report" then stores that stream in Blob.
```

The handler starts it with `binding.create` and your ID, and reads the state with
`status`.

## How it works

```mermaid
sequenceDiagram
    participant C as Client
    participant W as Workflow function
    participant J as Instance journal
    participant B as BLOBS
    C->>W: POST /workflows/report1
    W->>J: prepare-report, save its result
    W->>J: render-report, save its stream
    W->>J: delivery-delay, save the wake time
    Note over W,J: Crash, then run again from the top
    J-->>W: Return the saved results
    W->>B: publish-report, put report-report1
    W->>J: Save the output, state Complete
```

## Adapt it

| Concern | Change |
| --- | --- |
| External calls | A step can run again after its effect. Write to a stable key, as `publish-report` does, or send `step.idempotency_key(&attempt)`. |
| Retries and timeouts | Pass a `StepConfig` to `step.run_with`. |
| Repeated starts | Creating an ID that exists is an error. Call `get` with the same ID. |
| Retention | Set `default_retention` in the [project file](project.json). An expired instance is deleted, and its ID is free again. |

Read [workflows](../../docs/08-asynchronous-work.md#workflows) for replay rules,
events and compensation.
