<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Quickstart

Run a counter, restart it to see that its state survives, then package it as an
executable.

You need [rustup](https://rustup.rs), native C/C++ build tools and curl. The checkout
pins its own Rust toolchain. Run every command from the repository root.

## 1. Run the counter

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/native-counter/project.json
```

The first run compiles the CLI and the application. The counter is ready when the
terminal prints its address:

```text
cellar dev
  Project  /path/to/cellar/examples/native-counter/project.json
  State    /path/to/cellar/examples/native-counter/.cellar/...
  Logs     hidden (use --logs)
  ● building the application
  ready  http://127.0.0.1:9876
```

In a second terminal, change one counter and read another:

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":1}

curl -sS http://127.0.0.1:9876/counters/beta
# {"count":0}
```

Each name is a separate cell with its own database. Open
<http://127.0.0.1:9876/> to use the same counters from a web page.

## 2. Restart it

Press Ctrl-C in the first terminal, run the same `dev` command again, and read
`alpha`:

```sh
curl -sS http://127.0.0.1:9876/counters/alpha
# {"count":1}
```

The count is still there. `dev` keeps the node's data, and a local stand-in for the
object store, in `examples/native-counter/.cellar`. Add `--clean` only when you want
to delete that state and start again.

## 3. See how it works

```mermaid
sequenceDiagram
    participant C as curl
    participant R as Root handler
    participant A as Counter cell alpha
    C->>R: POST /counters/alpha
    R->>A: Fetch through the COUNTERS namespace
    Note over A: Add 1 in this cell's SQLite
    A-->>R: count 1, once the write is durable
    R-->>C: count 1
```

[main.rs](../examples/native-counter/main.rs) holds both handlers. The root handler
turns a path into a cell name and forwards the request:

```rust
let counter = context.namespace("COUNTERS")?.get_by_name(name);
let response = counter.fetch(&context, request).await?;
```

A `Registry` connects the root handler to the cell class, and `Host` runs them:

```rust
fn application(version: &'static str) -> Result<Arc<dyn Application>> {
    let registry = Registry::new(move |context, invocation| { /* the root handler */ })
        .cell("Counter", |_, _| Ok(Arc::new(Counter)))?;
    Ok(Arc::new(registry))
}

fn main() -> Result<()> {
    Host::local(graph())
        .register("native-counter", "v1", || application("v1"))?
        .run()
}
```

[project.json](../examples/native-counter/project.json) names the binary to build,
its cell classes and its bindings. `graph()` declares the same for a start without
the CLI:

```json
{
  "cargo_manifest": "../../Cargo.toml",
  "package": "cellar-main",
  "binary": "cellar-native-counter",
  "primary": {
    "script_name": "native-counter",
    "application_version": "v1",
    "cells": ["Counter"],
    "bindings": [
      { "type": "durable_object_namespace", "name": "COUNTERS", "class_name": "Counter" }
    ]
  }
}
```

Edit `main.rs` while `dev` runs, and it rebuilds and restarts the application. If the
build fails, the running version keeps serving.

> The counter is a teaching example. If a POST loses its reply and you send it again,
> the count can go up twice. [Command receipts](07-routing-rpc.md#retry-after-a-lost-reply)
> prevent that.

## 4. Package it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  build examples/native-counter/project.json --output counter-package
```

```text
counter-package/
├── package.json      what to run: target, digests, cells and bindings
├── 3f9a...           your executable, named by its SHA-256 digest
└── assets/           the static files, also named by digest
```

Your cells are compiled into that executable, so it starts a node by itself. This
project selects Cargo's `dev` profile to build quickly. Leave `profile` out to get
`release`. [Packaging and deployment](12-packaging-deployment.md) publishes the package
to an object store and starts it on a server.

## If something goes wrong

| Symptom | Do this |
| --- | --- |
| A count differs from this page | An earlier run left state behind. Stop, then start once with `--clean`. |
| The port is in use | Add `--port 9900`, and change the URLs to match |
| `another dev supervisor owns this project` | Stop the other `cellar dev` for the same project |
| The application starts, then fails | Add `--logs` to show the node's log |

Next: [model your cells](04-cell-modeling.md), or read how the pieces fit in
[architecture](03-architecture.md).
