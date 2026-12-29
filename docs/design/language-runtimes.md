<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Language runtimes

Purpose: Run Python, embedded V8 and Node.js handlers through one native invocation model.

Status: **Experimental** · [TypeScript usage](../../packages/cellule-sdk/README.md) · [Python usage](../../crates/cellule-python/README.md) · [Example](../../examples/bindings/README.md) · [Code](../../crates/cellule-guest/README.md)

Every runtime is an opt-in Cargo feature. Test it with your own load and failures
before you depend on it in production.

Your handler keeps its language and its packages. Rust keeps cell ownership,
SQLite transactions and durability. Guest code receives values and a private call
facade, never a Rust `Context` or a database handle.

![A Rust invocation calls a CPython, V8 or Node handler, whose SDK calls return to that invocation and pass the native state and output gates.](../diagrams/language-invocations.svg)

## How one invocation runs

```mermaid
sequenceDiagram
    participant H as Host
    participant I as Rust invocation
    participant L as Language handler
    participant S as Native SDK
    H->>I: Admit one event for one activation
    I->>L: Owned event and a private invocation ID
    L->>I: ctx.storage.apply
    Note over I: Check identity, liveness and limits
    I->>S: Execute with the original Context
    S-->>I: Result or typed failure
    I-->>L: Settle the promise or awaitable
    L-->>I: Handler result
    Note over I: Revoke the invocation ID
    I-->>H: Output
    Note over H: Output gate waits for durability proof
```

An SDK call never runs on the language's event loop. The Rust future that
admitted the event executes it, because only that future holds the right
ownership epoch, deadline and durability obligations.

## Choose a runtime

| | Python | Embedded V8 | Node.js |
| --- | --- | --- | --- |
| Enable | `cellule-python`, feature `embed` | `cellule-javascript`, feature `embed` | `cellule-javascript`, feature `node` |
| Process model | One interpreter and one asyncio loop on the host's main thread | One isolate on its own thread in the host process | A supervised child process, on macOS or Linux |
| Packages | CPython wheels, including native extensions | npm code that bundles into one file and needs no Node API | Any npm package, including native addons |
| You ship | Executable and a Python environment | One executable | Executable, Node, modules and dependencies |
| Blocked handler | Stalls every handler until an external supervisor acts | A watchdog stops the application | A missed heartbeat stops the application |
| Native crash | Ends the host process | Ends the host process | Ends the child, then the host drains |
| Choose it for | Python libraries and models | Self-contained business logic | npm SDKs that need Node APIs |

TypeScript compiles to JavaScript before either JavaScript runtime starts.

## Use it

The same counter increment in each language:

```rust
let count = context.storage()?.transaction_sync(|tx| {
    let next = tx.get_json("count")?.and_then(|value| value.as_u64()).unwrap_or(0) + 1;
    tx.put_json("count", &json!(next))?;
    Ok(next)
})?;
```

```ts
const snapshot = await ctx.storage.read("count");
const count = (snapshot.present ? Number(snapshot.value) : 0) + 1;
await ctx.storage.apply({ checks: { count: snapshot }, puts: { count } });
return jsonResponse({ count });
```

```python
snapshot = await ctx.storage.read_json("count")
count = (snapshot.value if snapshot.present else 0) + 1
await ctx.storage.apply(checks={"count": snapshot}, puts={"count": count})
return Response.json({"count": count})
```

Rust runs a closure inside the transaction. Guest code awaits between the read and
the write, so it sends a checked batch instead. Rust applies the batch only if the
snapshot still matches, and otherwise refuses it with `Conflict`.

A small Rust host registers the handlers that your module exports:

```rust
let source = Source::new(include_str!("app.bundle.js"), "app.ts")
    .events([EventKind::Fetch])
    .cell("Counter");
```

This one embeds a V8 bundle. Python embeds `app.py` the same way, and Node uses
`Source::module()`. The [bindings example](../../examples/bindings/README.md) runs
one application in all of these languages.

## Guarantees

| Concern | Behavior |
| --- | --- |
| Authority | A context works only in its own invocation. Rust checks the invocation and the activation before each operation, and refuses a saved context. |
| Durability | Responses, stream chunks and socket frames pass the same output gate as Rust output. |
| Atomicity | `storage.apply` checks snapshots, then changes keys, files and the alarm in one SQLite transaction. |
| Overlap | Reads may overlap. A second mutation in the same invocation is refused before it starts. |
| Cancellation | The host revokes the context and settles pending calls. Committed writes stay. |
| Failures | `not_committed` means Rust proved that the operation changed nothing. `unknown` proves nothing, and no adapter retries it. |
| Error text | Replies carry fixed codes. SQL, values, paths and exception text are left out. |
| Startup | A missing handler, an undeclared class or a changed packaged runtime refuses startup. |
| Shutdown | `run` returns after the engine has stopped. An interrupted handler is never replayed. |

## Run a class on a cell group

`Source::shared_cell` serves a class from a [Raft cell group](multi-raft/primitives.md).
The group leader runs the guest code, and followers apply the committed state.

| Change | Effect on the namespace |
| --- | --- |
| Handler code | None. Cells keep their data. |
| Schema version or digest, initializer SQL, registered events, or runtime | A new voting identity. Provision a new namespace. |

An operation without a replicated owner fails with `UnsupportedCapability` before
any effect. Examples are sandboxes, and WebSockets that do not hibernate.

## Limits

- **Guest code is trusted.** Cells and tenants share one interpreter, isolate or
  process, with the permissions of the host user. Run untrusted code in a
  [container](containers.md).
- Object fields and module globals are caches. Only `ctx.storage` survives an
  activation.
- Direct effects, such as a Node `fetch` or a Python database client, are outside
  Cellule's transactions, output gate and cancellation.
- Workflows, the transactional outbox and event streams have no guest API. Write
  those parts in Rust.
- `heap_bytes` limits a JavaScript heap, not the process, and Python has no
  equivalent. Set an operating system memory limit, and run the host under a
  process supervisor.
- Python starts once per process and needs the main thread.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Run SDK calls on the original Rust invocation | It carries the epoch, the deadline and the proof obligations | Moving SDK futures onto the language's event loop |
| Share one operation layer between adapters | Validation and failure codes cannot drift apart | A separate implementation in each adapter |
| Send checked batches | A transaction never stays open across an `await` | Async transaction callbacks |
| Embed V8 directly | Cellule controls the bundle format, the limits and the watchdog | `deno_core`, whose long-term maintenance was uncertain |
| Run Node as a child process | Packages get real Node, and a crash leaves the host able to drain | Embedding libnode, or a Rust addon inside a Node-owned process |
| Embed CPython | Native extension packages work unchanged | Pyodide, which cannot load them |
| Bind code and runtime files to the build | A node cannot serve files that the deployment did not verify | Installing packages when a node starts |

## Code map

| Concern | Source |
| --- | --- |
| Operations, batches and failure codes shared by all languages | [cellule-guest](../../crates/cellule-guest/README.md) |
| JavaScript registrations and native proxies | [application.rs](../../crates/cellule-javascript/application.rs) |
| V8 isolate, promises and watchdog | [engine/mod.rs](../../crates/cellule-javascript/runtime/engine/mod.rs) |
| Node supervision and authenticated IPC | [node/mod.rs](../../crates/cellule-javascript/runtime/node/mod.rs) |
| Python registrations and native proxies | [application.rs](../../crates/cellule-python/application.rs) |
| Python interpreter, event loop and shutdown | [runtime/mod.rs](../../crates/cellule-python/runtime/mod.rs) |
| Shared-group class identity and refusals | [shared.rs](../../crates/cellule-guest/shared.rs) |
