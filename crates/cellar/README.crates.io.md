<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# cellar

Build native Rust applications around durable cells. Each cell owns SQLite
state; Cellar routes calls to its owner, replicates committed writes and recovers
state before a replacement owner serves requests. This crate contains the
application SDK, production host and `cellar` command-line interface (CLI).

![Axum and administration integrate with the Cellar host, which uses logic, native primitives and LTX replication.](https://raw.githubusercontent.com/crabbuild/cellar/v0.1.1/docs/diagrams/workspace-crates.svg)

Use `cellar` for application contracts and hosting. The adapter crates add HTTP
and management interfaces; the lower-level crates own runtime decisions, values
and replication mechanics.

## Add the SDK

Depend on the published `cellar-main` package under the `cellar` alias:

```toml
[dependencies]
cellar = { package = "cellar-main", version = "0.1.1" }
```

Application imports remain `cellar::sdk`. Install the command-line tool with:

```sh
cargo install cellar-main --version 0.1.1 --locked --bin cellar
```

The installed command is `cellar`.

## Run an application

From the repository root, use Rust and Cargo with native C/C++ build tools.
Follow [build setup](https://github.com/crabbuild/cellar/blob/v0.1.1/AGENTS.md#build-and-validation) for a target directory
unique to your checkout, then start the counter:

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/native-counter/project.json
```

In another terminal, increment and read the same named cell:

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alice
curl -sS http://127.0.0.1:9876/counters/alice
```

Both requests return `{"count":1}` on fresh state. Restarting `dev` preserves the
count. See the [counter walkthrough](https://github.com/crabbuild/cellar/blob/v0.1.1/examples/native-counter/README.md)
for routing, assets and local-state cleanup.

## Define handlers and cells

Import application contracts through `cellar::sdk`. A `Registry` connects your
root handler to cell factories and workflow handlers. The deployment graph
declares the matching classes, versions and bindings.

| Contract | Use it to |
| --- | --- |
| `Application` / `Registry` | Register application handlers and factories |
| `Cell` | Handle invocations for one durable entity |
| `Context` | Access bindings, storage and the current invocation's authority |
| `Invocation` / `Output` | Receive typed events and return supported results |
| `Storage` | Read and update cell-local state, use transactions and schedule alarms |
| Namespace / cell stub | Resolve a cell by name or ID and call its owner |

A transaction protects a local state change. The output gate checks ownership
and the required durability proof before releasing success. A lost response can
still leave a committed mutation; use stable command IDs and retained receipts
for retryable business operations. Read [SDK lifetimes](https://github.com/crabbuild/cellar/blob/v0.1.1/docs/05-sdk-and-lifetimes.md),
[storage](https://github.com/crabbuild/cellar/blob/v0.1.1/docs/06-storage-transactions.md) and
[routing and retries](https://github.com/crabbuild/cellar/blob/v0.1.1/docs/07-routing-rpc.md) before designing that contract.

## Choose a host

| Host | Responsibility | Example |
| --- | --- | --- |
| `sdk::Host` | Run a compiled application with CLI configuration and process lifecycle | [Native counter](https://github.com/crabbuild/cellar/blob/v0.1.1/examples/native-counter/main.rs) |
| `sdk::Node` | Supply executors, listeners, services, policies and supervision | [Embedded node](https://github.com/crabbuild/cellar/blob/v0.1.1/examples/embedded-node/README.md) |
| `cellar-axum` | Use Axum handlers or an application-owned Axum listener | [Two-host counter](https://github.com/crabbuild/cellar/blob/v0.1.1/examples/axum-counter/README.md) |

Application factories compile into the executable that serves them. The generic
CLI builds and publishes packages; it cannot serve factories absent from its
binary. Follow [packaging and deployment](https://github.com/crabbuild/cellar/blob/v0.1.1/docs/12-packaging-deployment.md)
when promoting an application to a fleet.

Compiled applications can opt into one node-owned Raft cell host through
`cellar::raft::hosting::HostRaft::raft_cells`. Preparation supplies explicit Raft
resources and policies; the daemon resolves the active compiled application and
binds SDK handles before public ingress. Run with an absolute persistent
`--data-dir`, retain claimed disks, and restart the process for deployment
changes. See the
[production Raft startup contract](https://github.com/crabbuild/cellar/blob/v0.1.1/docs/design/multi-raft/operations-design.md#production-cli-startup)
for startup failure, cancellation, resume and qualification boundaries.

## Find the implementation

The crate separates application contracts, runtime execution, storage, fleet
coordination and transport. [lib.rs](https://github.com/crabbuild/cellar/blob/v0.1.1/crates/cellar/lib.rs) maps physical files to public Rust
modules, so a public module name may differ from its directory. Start with the
[architecture guide](https://github.com/crabbuild/cellar/blob/v0.1.1/docs/03-architecture.md) and
[SDK API map](https://github.com/crabbuild/cellar/blob/v0.1.1/docs/22-api-reference.md) when extending the host.

## Validate changes

Run the SDK integration tests and documentation tests from the repository root:

```sh
cargo test -p cellar-main --lib --tests --locked
cargo test -p cellar-main --doc --locked
```

Use the [SDK CI workflow](https://github.com/crabbuild/cellar/blob/v0.1.1/.github/workflows/native-sdk.yml) for workspace
checks and the [qualification guide](https://github.com/crabbuild/cellar/blob/v0.1.1/docs/19-testing-qualification.md)
for lifecycle, durability or recovery changes. Internal simulation tests require
an external harness; do not enable `cellar_internal_tests` in an ordinary build.
