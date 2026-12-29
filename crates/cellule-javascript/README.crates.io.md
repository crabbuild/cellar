<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-javascript

Run JavaScript and TypeScript handlers in a native Cellule host, with embedded V8
or a supervised Node.js process.

[TypeScript SDK](https://github.com/crabbuild/cellule/blob/v0.4.1/packages/cellule-sdk/README.md) · [V8 example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/javascript/README.md) · [Node example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/node/README.md) · [Design](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/language-runtimes.md)

This page covers the Rust side: choose a runtime, register handlers, set limits and
deploy. To write the handlers, start with the
[TypeScript SDK](https://github.com/crabbuild/cellule/blob/v0.4.1/packages/cellule-sdk/README.md).

```mermaid
flowchart LR
    app["app.ts"] --> bundle["app.bundle.js"] --> v8["V8 thread in the host"]
    app --> modules["dist/*.js and node_modules"] --> node["Node child process"]
    v8 --> rust["Original Rust invocation"]
    node --> rust
    rust --> cell["Cell storage and output gate"]
```

## Choose a runtime

| | Embedded V8 | Node.js |
| --- | --- | --- |
| Cargo feature | `embed` | `node` |
| Choose it when | Handlers need only ECMAScript and the Cellule SDK | A package needs Node APIs, timers, `fetch` or a native addon |
| Globals | ECMAScript, `TextEncoder`, `TextDecoder` | Everything in Node |
| You ship | One executable | Executable, Node, modules and dependencies |
| Requires | Node at build time only | Node 24 or later, on macOS or Linux |

Neither feature is on by default. A build that enables only `node` does not link an
engine. In both cases your code is trusted: it runs with the permissions of the
host user, and nothing isolates one cell or tenant from another.

## Embed a V8 application

Build the bundle first, because Cargo embeds it:

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/javascript --ignore-scripts
npm run --prefix examples/javascript build
```

The host registers the handlers and runs until the process stops or the engine
fails:

```rust
use cellule::sdk::Host;
use cellule_javascript::{EventKind, JavaScriptRuntime, Options, Source};

fn main() -> anyhow::Result<()> {
    JavaScriptRuntime::run(
        Options::default(),
        Source::new(include_str!("app.bundle.js"), "app.ts")
            .events([EventKind::Fetch])
            .cell_events("Counter", [EventKind::Fetch, EventKind::Alarm]),
        |application| {
            let stop = application.clone();
            Host::fleet()
                .register("javascript-example", "v1", move || Ok(application.clone()))?
                .run_until(async move { stop.stopped().await })
        },
    )
}
```

Use `run_until` with `stopped()`, not `Host::run`. An engine can fail while the node
is healthy, and the host must then drain and return so that the runtime can join its
threads.

## Start a Node application

Node loads a module from disk, so the host needs its absolute path:

```rust
let mut node = NodeOptions::new(std::path::PathBuf::from(entry));
node.executable = executable.into(); // defaults to `node` on PATH

NodeRuntime::run(
    Options::default(),
    node,
    Source::module().events([EventKind::Fetch]).cell("Counter"),
    |application| { /* register and run the host, as above */ },
)
```

The host starts Node, checks the module's exports, and ends the whole Node process
group on every exit. `NODE_OPTIONS` and `NODE_PATH` are removed. Pass other
variables with `NodeOptions::environment`, and do not detach child processes.

## Register what the module exports

An export receives nothing until the host registers it. Startup fails when a
registered handler is missing.

| Your module has | Register |
| --- | --- |
| `fetch`, `queue` or `scheduled` | `.events([EventKind::Fetch, EventKind::Queue])`. Pass all of them in one call. |
| A cell class with `fetch` | `.cell("Counter")` |
| A cell class with other handlers | `.cell_events("Counter", [EventKind::Fetch, EventKind::Alarm])` |
| A generated [RPC service](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/typed-rpc.md) | `.cell_rpc("Counter", "example.counter.v1.Counter", contract)?` |
| A cell class that uses `ctx.fs` | `.filesystem("Counter", Policy::default())?` |
| Containers on another [provider](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-container/README.md) | `.container_provider(provider)` |
| Dynamic sandboxes | `.sandbox_executor(class, executor)?` |

The deployment supplies the bindings. A name such as `COUNTERS` must map to a
registered class, or the host refuses the deployment.

## Serve a class from a cell group

A [Raft cell group](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/multi-raft/primitives.md) can own a class
instead of a single node. Register its events, then declare the schema:

```rust
.shared_cell("Counter", SharedCell {
    schema_version: 1,
    schema_digest: COUNTER_SCHEMA, // nonzero, changes with the schema
    initializer: "CREATE TABLE visits(id INTEGER PRIMARY KEY);".into(),
})?
```

- Every class in that `Source` must then be shared. Give a shared class a typed RPC
  service, because `EventKind::CellRpc` is refused.
- A class with WebSocket events needs `EventKind::WebSocketClose`, and its sockets
  must hibernate.
- A response body is part of the replicated result. The cell group's
  `max_result_bytes` bounds it, not `max_body_bytes`.

| To add | Use |
| --- | --- |
| A child cell inside the parent's database | `.shared_facet("Counter", "Ledger", schema_digest)?` |
| A child written in another language | `.export_facet(..)?` on the child's source, then pass its `facet_provider(..)?` to `with_facet(..)?` on the parent application |
| A child whose source arrives at run time, V8 only | `.dynamic_facet(..)?` with the SHA-256 of each source that you have reviewed. It runs in the host process. |
| Server-sent event sessions | `.shared_cell_sse("Room")?` |

## Set limits

[`Options`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/mod.rs) applies to both runtimes, and
[`NodeOptions`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/node/mod.rs) adds the Node process settings. Both files
list the defaults.

| Option | It limits | Past the limit |
| --- | --- | --- |
| `max_invocations` | Handlers that run at once, including open streams | HTTP 503 |
| `max_operations` | SDK calls in one invocation, including stream chunks | `OperationLimit` |
| `max_body_bytes` | One buffered body, stream chunk or socket frame | The call or response fails |
| `max_value_bytes` | One encoded value between JavaScript and Rust | `ValueLimit` |
| `max_bridge_bytes` | All values in flight | `BridgeLimit` |
| `heap_bytes` | The JavaScript heap, not process memory | V8 can end the host process |
| `turn_timeout` | V8 work without an `await` | The application stops |
| `NodeOptions::heartbeat_timeout` | A blocked Node event loop | The application stops |

Startup fails when `max_bridge_bytes` cannot hold one value of `max_value_bytes`
and its copies.

An idle V8 engine sleeps until an event wakes it, and waiting uses no budget.
When writes to one cell overlap, V8 [groups successful replies](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/engine/writes.rs)
for up to two milliseconds. Smaller recent groups shorten that window. Reads
and failed writes bypass grouping. Each successful write still waits for durability.

## Deploy

| Step | Embedded V8 | Node.js |
| --- | --- | --- |
| Project file | `"features": ["embed"]` and `"javascript": true` | `"features": ["node"]` and a `node_environment` |
| Before `cellule build` | Build the bundle | Create the runtime directory with [`node-package.mjs --runtime`](https://github.com/crabbuild/cellule/blob/v0.4.1/tools/javascript/README.md) |
| In the host | `Host::fleet()` | `NodeOptions::packaged()`, then `Host::fleet().runtime_inventory(..)` |
| On each node | Install the executable | Install the executable, and the runtime files with `--node-root` |

`NodeOptions::packaged` checks every runtime file against the build before Node
starts, and the host refuses a deployment that names a different runtime. Build Node
packages on the operating system and CPU that will run them. The
[Node example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/node/README.md) has the full commands, and
[packaging](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/12-packaging-deployment.md) covers deployment in general.

Run the host under a process supervisor, with an operating system memory limit. A
blocked handler, a Node crash or an exhausted V8 heap stops the application, and
interrupted handlers are not replayed. `application.bridge_usage()` reports active
invocations and bytes in flight for your metrics.

## Troubleshoot

| Message | What to do |
| --- | --- |
| `dependency graph contains JavaScript engine v8` | Add `"javascript": true` to the project file. |
| `Unsupported runtime import` | The bundle imports a Node module. Use the `node` feature or another package. |
| `TypeScript validation failed` | Fix the type errors. No bundle was written. |
| `JavaScript application initialization failed` | Check that the module loads, and that its exports match the registrations. |
| `undeclared JavaScript event` | Add the `EventKind` to `events` or `cell_events`. |
| `JavaScript deployment names an unregistered cell class` | Match the class name in the deployment and the `Source`. |
| `JavaScript handler failed` | Your handler threw. The text stays private, so log the error in the handler. |
| `JavaScript engine turn exceeded execution budget` | Split the work with `await`, or raise `turn_timeout`. |
| `Node event loop or initialization timed out` | Move blocking work to a worker thread, or raise `heartbeat_timeout`. |
| `Node entry must be an absolute path` | Resolve the path before you build `NodeOptions`. |

The [SDK page](https://github.com/crabbuild/cellule/blob/v0.4.1/packages/cellule-sdk/README.md) explains the errors that your
handlers receive.

## Run the tests

The crate's test build embeds the example bundles, so build them first:

```sh
npm ci --prefix tools/javascript --ignore-scripts
for name in javascript node streaming bindings; do
  npm ci --prefix "examples/$name" --ignore-scripts
  npm run --prefix "examples/$name" build
done
cargo test --locked -p cellule-javascript --features embed,node \
  --lib --test node --test streaming -- --test-threads=1
```

Other test files need container engines or the Cloudflare packages. The
[JavaScript workflow](https://github.com/crabbuild/cellule/blob/v0.4.1/.github/workflows/javascript-sdk.yml) shows their setup.

## Find the code

| Concern | Source |
| --- | --- |
| Registrations, native proxies and SDK execution | [application.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/application.rs) |
| Options, admission and byte budgets | [runtime/mod.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/mod.rs) |
| SDK facade shared by both runtimes | [runtime/runner.js](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/runner.js) |
| V8 isolate, promises and watchdog | [runtime/engine/mod.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/engine/mod.rs) |
| Node process, authentication and heartbeat | [runtime/node/mod.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/node/mod.rs) |
| Packaged runtime verification | [runtime/node/package.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-javascript/runtime/node/package.rs) |
| Operations shared with Python | [cellule-guest](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-guest/README.md) |
| Cloudflare Workers compatibility | [cellule-cloudflare](https://github.com/crabbuild/cellule/blob/v0.4.1/packages/cellule-cloudflare/README.md) |
| Bridge benchmark | [tools/perf/javascript](https://github.com/crabbuild/cellule/blob/v0.4.1/tools/perf/javascript/README.md) |
