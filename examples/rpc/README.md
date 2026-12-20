<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cell RPC

Call a method on a cell with structured arguments, instead of building an HTTP
request.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/rpc/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# POST calls the method "increment". GET calls "get".
curl -sS -X POST http://127.0.0.1:9876/rpc/alpha
# {"count":1}

# The same cell also answers HTTP.
curl -sS http://127.0.0.1:9876/counters/alpha
# {"count":1}
```

## The key code

The caller names a method and passes an array of arguments, from
[counter/main.rs](../counter/main.rs):

```rust
let args =
    cellar::sdk::primitives::clone::StructuredValue::from_json(serde_json::json!([]))?;
let value = context
    .namespace("COUNTERS")?
    .get_by_name(name)
    .call(context, method, &args)
    .await?;
```

The cell receives `Invocation::CellRpc` and refuses methods it does not know:

```rust
Invocation::CellRpc { method, .. } => {
    if !matches!(method.as_str(), "increment" | "increment_once" | "get") {
        bail!("unknown counter method");
    }
    Ok(Output::Rpc(RpcData::Json(
        serde_json::json!({ "count": count }).to_string(),
    )))
}
```

## How it works

```mermaid
sequenceDiagram
    participant C as Client
    participant H as Stateless handler
    participant A as Cell alpha, on its owner
    C->>H: POST /rpc/alpha
    H->>A: call increment, with no arguments
    Note over A: Commit, then hold the result until the write is durable
    A-->>H: count 1
    H-->>C: 200, count 1
```

`call` keeps cycles, shared references and typed buffers intact. An error that the
method returns reaches the caller as an `Err`.

## Adapt it

| Concern | Change |
| --- | --- |
| Lost results | The method may have committed. Pass a command ID, and return the saved result when it repeats. |
| Contracts between teams | Generate typed clients with [typed RPC](../../docs/design/typed-rpc.md). |
| Large or untrusted results | Use `call_with_limits`. A refused result does not undo the method's changes. |

Next: [routing and RPC](../../docs/07-routing-rpc.md).
