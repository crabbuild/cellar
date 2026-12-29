<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

<img src="packages/console/public/cellule-icon.png" alt="Cellule logo" width="72" height="72" />

# Cellule

Build applications around durable business cells.

Give each account, cart, room or workflow its own SQLite state and its own code.
You write the business logic. Cellule finds the cell's owner, proves its writes
durable, and recovers it on another node after a failure.

[Quickstart](#quickstart) · [Write a cell](#write-a-cell) ·
[How it works](#how-cellule-works) · [Examples](#explore-the-examples) ·
[Documentation](docs/README.md) · [cellule.dev](https://cellule.dev)

![A namespace routes business names to separate cells, each with its own SQLite state.](diagram/cells.svg)

## Why cells?

A cell keeps one business object's behavior and state together:

- A **cart** keeps its items and checkout state in one place.
- An **account** owns its balance, settings and transaction history.
- A **room** coordinates its participants and live connections.

Draw the boundary around data that changes together. A transaction stays inside
one cell, and cells reach each other through calls or durable events.

## Quickstart

You need [rustup](https://rustup.rs), native C/C++ build tools and curl. The
checkout pins its own Rust toolchain. Start the counter application:

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/native-counter/project.json
```

Once the server is ready, open another terminal:

```sh
# Increment alice's counter.
curl -sS -X POST http://127.0.0.1:9876/counters/alice
# {"count":1}

# A different name is a different cell.
curl -sS http://127.0.0.1:9876/counters/bob
# {"count":0}
```

Stop the server with Ctrl-C, start it again, and read `alice`: the count is still
there. The [quickstart guide](docs/02-quickstart.md) continues from here to a
deployable package.

## Write a cell

Inside a handler, the context gives access to this cell's storage. This helper
increments a counter in one transaction:

```rust
use cellule::sdk::Context;

fn increment(context: &Context) -> anyhow::Result<u64> {
    let storage = context.storage()?;
    storage.transaction_sync(|tx| {
        let count: u64 = match tx.get_json("count")? {
            Some(value) => serde_json::from_value(value)?,
            None => 0,
        };
        let next = count
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("counter overflow"))?;
        tx.put_json("count", &serde_json::json!(next))?;
        Ok(next)
    })
}
```

Another handler calls the cell by name. The same name always reaches the same
cell, even after its owner changes:

```rust
use cellule::sdk::{Context, Invocation, Output, Registry};

let application = Registry::new(|context: Context, invocation| {
    Box::pin(async move {
        let Invocation::Fetch(request) = invocation else {
            anyhow::bail!("expected an HTTP request");
        };
        let counter = context.namespace("COUNTERS")?.get_by_name("alice");
        Ok(Output::Http(counter.fetch(&context, request).await?))
    })
});
```

`COUNTERS` is a binding in the [project file](examples/native-counter/project.json).
The [complete counter](examples/native-counter/main.rs) also registers the cell.

### Choose a language and a host

| Use | Start here |
| --- | --- |
| Rust | [Counter walkthrough](examples/native-counter/README.md) |
| Python | [Embedded Python](crates/cellule-python/README.md), [FastAPI service](examples/python-fastapi/README.md) |
| TypeScript or JavaScript | [TypeScript SDK](packages/cellule-sdk/README.md), [embedded V8 and Node.js](crates/cellule-javascript/README.md) |
| Axum handlers, middleware and OpenAPI | [cellule-axum](crates/cellule-axum/README.md) |
| A node inside your own process | [Embedded node](examples/embedded-node/README.md) |

## How Cellule works

| Concept | Meaning |
| --- | --- |
| **Cell** | Business behavior with its own durable SQLite state. |
| **Namespace** | A binding that finds cells by name or ID. |
| **Node** | A process that runs compiled applications and hosts cells. |
| **Fleet** | Nodes that share an object store for ownership and durable data. |

### Route to the owner

![An application reaches a fleet of Cellule nodes. Nodes route calls to the owner, replicate peer logs, and share object storage.](diagram/architecture.svg)

Each cell has one owner at a time. A request can arrive at any node, and Cellule
routes it to the owner. A replacement owner recovers the cell's state and log
history before it serves the cell.

### Prove a write before replying

![Cell code commits SQLite changes, Cellule proves durability through peer logs or bucket upload, and the output gate releases success.](diagram/durability.svg)

Cellule captures SQLite writes as LTX segments, and an output gate holds the reply
until the write is proven durable:

| Durability | A reply waits for |
| --- | --- |
| Bucket | The upload to the object store |
| Fleet | Follower nodes that store the log on disk, or the upload |
| Quorum, [experimental](docs/design/multi-raft/README.md) | A majority of Raft voters |

A lost reply does not tell the caller whether the write happened. Use a
[command receipt](docs/07-routing-rpc.md) to retry safely.

### Keep decisions separate from effects

![Cellule's internal architecture: a native application uses the runtime; an actor owns the pure decision core, while adapters connect storage and fleet services to peer logs and object storage.](diagram/internal-architecture.svg)

Inside a node, a serial actor owns a pure decision core with no I/O. Adapters run
the effects it returns and report back. See
[architecture and ownership](docs/03-architecture.md).

## Explore the examples

| Build | Start here |
| --- | --- |
| Stored data and transactions | [SQL](examples/sql/README.md), [KV](examples/kv/README.md), [Blob](examples/blob/README.md), [files](examples/filesystem/README.md) |
| Calls between cells | [RPC](examples/rpc/README.md) |
| Background jobs | [Alarms](examples/alarm/README.md), [queues](examples/queues/README.md), [workflows](examples/workflow/README.md) |
| Event delivery | [Transactional outbox](examples/transactional-outbox/README.md), [durable streams](examples/durable-streams/README.md) |
| Web applications | [Static assets](examples/static-assets/README.md), [WebSockets](examples/native-websocket/README.md) |
| Containers and agents | [Containers](examples/container/README.md), [durable agent](examples/durable-agent/README.md) |
| Fleets | [Local fleet](examples/distributed-fleet/README.md), [FleetCare](examples/fleetcare/README.md) |

The [example catalog](examples/README.md) lists all of them.

## Package and deploy

```sh
cargo run -p cellule --bin cellule --locked -- \
  build examples/native-counter/project.json --output counter-package
```

`cellule deploy` publishes the package, and `cellule install` downloads the verified
executable to a node. Follow [packaging and deployment](docs/12-packaging-deployment.md)
for credentials, storage and rollout.

## Crates

| Crate | Purpose |
| --- | --- |
| [cellule](crates/cellule/README.md) | Application SDK, production host and CLI |
| [cellule-axum](crates/cellule-axum/README.md) | Axum handlers, external ingress and OpenAPI |
| [cellule-python](crates/cellule-python/README.md) | Embedded CPython handlers |
| [cellule-javascript](crates/cellule-javascript/README.md) | Embedded V8 and Node.js handlers |
| [cellule-guest](crates/cellule-guest/README.md) | Invocation layer shared by the language adapters |
| [cellule-container](crates/cellule-container/README.md) | Container and sandbox providers |
| [cellule-egress](crates/cellule-egress/README.md) | Policy for outbound container traffic |
| [cellule-admin](crates/cellule-admin/README.md) | Fleet management API and console |
| [cellule-logic](crates/cellule-logic/README.md) | Pure runtime decisions and state transitions |
| [cellule-native](crates/cellule-native/README.md) | Values, codecs and web primitives |
| [cellule-ltx](crates/cellule-ltx/README.md) | SQLite capture, LTX replication and restore |

## Documentation

The [documentation index](docs/README.md) lists every guide by task, and the
[designs](docs/design/README.md) explain why each feature works the way it does.
Run the [developer website](packages/docs/README.md) locally for searchable
guides, runnable examples and interactive simulations.
Open [docs/index.html](docs/index.html) from a checkout for interactive request,
write, recovery and shutdown flows.

### Moving from Cellar

This version of Cellule succeeds Cellar. Use `cellule` for the Cargo package,
Rust crate, Python module and CLI. JavaScript and TypeScript applications import
`@cellule/sdk` or `@cellule/cloudflare`. Update project files, regenerate RPC
bindings and rebuild all application packages together.

Use `CELLULE_*` environment variables and `/.well-known/cellule/health` for
health checks. Local development starts with fresh state in `.cellule/`.
Storage identifiers and peer protocols have changed. Keep existing data separate
and start a new fleet with an empty bucket. Mixed fleets and in-place upgrades
from Cellar or the original Cellule are unsupported.

Cellule is pre-1.0. A release may change configuration and stored formats without a
migration path, so read its [release notes](.github/releases) before you upgrade, and
[production readiness](docs/21-production-readiness.md) before you depend on it.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) takes you from a clone to a pull request, and
[AGENTS.md](AGENTS.md) holds the full conventions.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
