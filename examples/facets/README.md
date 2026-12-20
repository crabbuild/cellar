<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Facets

Give a cell a private child with its own code and its own database.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/facets/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
# The supervisor cell "demo" forwards the request to its child.
curl -sS -X POST http://127.0.0.1:9876/facets/demo
# {"count":1}

curl -sS http://127.0.0.1:9876/facets/demo
# {"count":1}

# Another supervisor has its own child.
curl -sS http://127.0.0.1:9876/facets/another
# {"count":0}
```

## The key code

The supervisor names a facet and says how to start it, from [main.rs](main.rs):

```rust
let child = facets.get(&context, "counter", |startup| {
    Box::pin(async move {
        let application = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
            .cell("Leaf", |_, _| Ok(Arc::new(counter::Counter)))?;
        let mut code = WorkerCode::new(Arc::new(application));
        code.outbound = Outbound::Deny;
        let worker = startup.loader("WORKERS")?.load(&startup, code)?;
        Ok(Startup::new(worker.cell_class("Leaf")))
    })
})?;
Ok(Output::Http(child.fetch(&context, request).await?))
```

## How it works

```text
 SUPERVISORS "demo"           one owner, one activation
 ├── its own database
 └── facet "counter"          class Leaf, loaded through WORKERS
     └── its own database     count = 1
```

- The closure runs on the first use after the supervisor activates. Later calls reach
  the running child.
- The facet moves with its supervisor and keeps its database.
- No other cell can address the facet. Every call goes through the supervisor.

## Adapt it

| Concern | Change |
| --- | --- |
| Trust | Loaded code is compiled Rust in your process. A facet is not a sandbox for untrusted code. |
| Network access | `Outbound::Deny` refuses calls out of the child. `Outbound::Broker` sends them through a service that you choose. |
| Removal | `facets.delete` erases the child's database and its own facets for good. `facets.abort` stops the child and keeps its data. |
| Shared entities | Give something that others must reach [its own cell](../router/README.md) instead. |

Next: [cell primitives](../../docs/design/cell-primitives.md) and
[SDK and lifetimes](../../docs/05-sdk-and-lifetimes.md).
