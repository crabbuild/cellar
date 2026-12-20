<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# cellar

Build Rust applications from durable cells. A cell is one business object, such as an
account or a room, with its own code and its own SQLite database.

This crate contains the application SDK, the node that runs your cells, and the `cellar`
command.

[Overview](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/01-overview.md) · [Quickstart](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/02-quickstart.md) · [Examples](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/README.md) · [API map](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/22-api-reference.md)

## Write an application

The package is named `cellar-main`. Depend on it as `cellar`, next to `anyhow` and
`serde_json`:

```toml
[dependencies]
anyhow = "1"
cellar = { package = "cellar-main", version = "0.2.4" }
serde_json = "1"
```

This `main.rs` is a complete application. The root handler receives HTTP requests and
forwards them to a cell, which counts them:

```rust
use cellar::sdk::{
    http::Response, Cell, Context, HandlerFuture, Host, Invocation, Output, Registry,
};
use std::sync::Arc;

struct Counter;

impl Cell for Counter {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(_) = event else {
                return Ok(Output::Done);
            };
            let storage = context.storage()?;
            let count = storage.get_json("count")?.and_then(|v| v.as_u64()).unwrap_or(0) + 1;
            storage.put_json("count", &serde_json::json!(count))?;
            let body = serde_json::json!({ "count": count });
            Ok(Output::Http(Response::from_json(&body)?.into_http(&context)?))
        })
    }
}

fn main() -> anyhow::Result<()> {
    Host::fleet()
        .register("my-counter", "v1", || {
            let registry = Registry::new(|context, event| {
                Box::pin(async move {
                    let Invocation::Fetch(request) = event else {
                        return Ok(Output::Done);
                    };
                    let counter = context.namespace("COUNTERS")?.get_by_name("alice");
                    Ok(Output::Http(counter.fetch(&context, request).await?))
                })
            })
            .cell("Counter", |_, _| Ok(Arc::new(Counter)))?;
            Ok(Arc::new(registry))
        })?
        .run()
}
```

Declare the cell class and its binding in `project.json`, beside `Cargo.toml`:

```json
{
  "cargo_manifest": "Cargo.toml",
  "package": "my-counter",
  "binary": "my-counter",
  "primary": {
    "script_name": "my-counter",
    "application_version": "v1",
    "cells": ["Counter"],
    "bindings": [
      { "type": "durable_object_namespace", "name": "COUNTERS", "class_name": "Counter" }
    ]
  }
}
```

Then install the command, and run the application on a local node:

```sh
cargo install cellar-main --version 0.2.4 --locked --bin cellar
cargo generate-lockfile
cellar dev project.json
```

`curl http://127.0.0.1:9876/` prints `{"count":1}`, then `{"count":2}`, also after a
restart. `cellar` builds with `--locked`, so keep `Cargo.lock` in your repository.
[native-counter](https://github.com/crabbuild/cellar/blob/v0.2.4/examples/native-counter/README.md) adds cell names, methods and
static files.

## Library or command

| You want to | Use |
| --- | --- |
| Write cells, call them, store data | `cellar::sdk` |
| Run your cells as a server | `sdk::Host` in your `main`, as above |
| Run a node inside a larger program | `sdk::Node`. See [embedding](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/10-embedding.md). |
| Build, test and publish a package | [`cellar dev`, `build`, `deploy`](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/12-packaging-deployment.md) |
| Inspect a fleet or its data | [`cellar diagnose`, `sql`, `kv`, `queue`](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/23-cli-reference.md) |

Your cells are compiled into your own executable. The `cellar` command builds and starts
that executable, and cannot run cells by itself.

## Features

The default build has everything that this page shows.

| Feature | Default | Purpose |
| --- | --- | --- |
| `qualification-sql-reply-loss` | Off | Test probes for lost replies. Do not enable it in an application. |

Axum routes, Python and JavaScript live in separate crates:
[cellar-axum](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-axum/README.md), [cellar-python](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-python/README.md) and
[cellar-javascript](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-javascript/README.md).

## Work on this crate

![Axum and administration integrate with the Cellar host, which uses logic, native primitives and LTX replication.](https://raw.githubusercontent.com/crabbuild/cellar/v0.2.4/docs/diagrams/workspace-crates.svg)

| Directory | Contents |
| --- | --- |
| [application](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar/application/README.md) | Handlers, storage, bindings and everything else in the SDK |
| `actor`, `runtime`, `execution` | The decision loop, activations and task ownership |
| `node`, `transport`, `fleet` | Startup, HTTP, peers, leases and ownership |
| `storage`, `durability` | SQLite, object stores, logs, replication and Raft |
| `cli`, `deployment` | Commands and the package format |

[lib.rs](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar/lib.rs) maps these files to public module paths, so a module name can differ
from its directory. Keep those paths when you move code.

```sh
cargo check -p cellar-main --locked
cargo nextest run -p cellar-main --lib --locked
cargo test -p cellar-main --doc --locked
```

Read [architecture](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/03-architecture.md) first, then
[contributing](https://github.com/crabbuild/cellar/blob/v0.2.4/CONTRIBUTING.md). Changes to lifecycle, durability or recovery also
need the [fleet harnesses](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/19-testing-qualification.md). Do not enable
`cellar_internal_tests`, which needs an external harness.
