<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Run Cloudflare Workers on Cellule

`@cellule/cloudflare` runs your Worker and Durable Object modules on a Cellule
host. Your code keeps its Workers APIs, and Cellule supplies the SQLite storage,
alarms, routing and durability behind them.

[Run a Worker](#run-a-worker) · [API support](#api-support) ·
[Differences](#differences-that-change-behavior) · [R2 guide](r2.md) ·
[Sandbox previews](previews.md)

**Experimental.** The package implements part of the Workers runtime. Compare your
Worker with the [support tables](#api-support) before you move it.

```text
 worker.js             your Worker and Durable Object classes, unchanged
     │
 cellule-entry.js       workersApplication(worker, { your bindings })
     │
 Node.js process       runs the bundle and holds no durable state
     │
 Cellule host (Rust)    SQLite per object · alarms · routing · containers
```

## Run a Worker

You need Node.js 24 or later on macOS or Linux, and the Rust toolchain that
Cellule [pins](../../rust-toolchain.toml). Run these steps in your own project.

### Write the Worker

```js
// worker.js
import { DurableObject } from "cloudflare:workers";

export class Counter extends DurableObject {
  async fetch() {
    const count = ((await this.ctx.storage.get("count")) ?? 0) + 1;
    await this.ctx.storage.put("count", count);
    return Response.json({ greeting: this.env.GREETING, count });
  }
}

export default {
  fetch(request, env) {
    return env.COUNTERS.getByName("alice").fetch(request);
  },
};
```

### Declare its bindings

`workersApplication` replaces the bindings in your Wrangler file:

```js
// cellule-entry.js
import * as worker from "./worker.js";
import { workersApplication } from "@cellule/cloudflare";

const app = workersApplication(worker, {
  namespaces: { COUNTERS: "Counter" },
  variables: ["GREETING"],
});
export const { cells, fetch } = app;
```

### Bundle it

The alias points `cloudflare:workers` at this package:

```sh
npm install /path/to/cellule/packages/cellule-cloudflare esbuild
npx esbuild cellule-entry.js --bundle --format=esm --platform=node \
  --target=node24 --outfile=dist/app.mjs \
  --alias:cloudflare:workers=@cellule/cloudflare/workers
```

### Host it

A Cellule host is a small Rust program. Copy the
[Node.js host example](../../examples/node/main.rs), then change what it registers:

```rust
// In main(), the Source argument of NodeRuntime::run
Source::module()
    .workers_lifetimes()
    .events([EventKind::Fetch])
    .cell_events("Counter", [EventKind::Fetch, EventKind::Alarm, EventKind::CellRpc]),

// In graph(), three fields of WorkerConfigOptions
do_classes: vec!["Counter".into()],
bindings: vec![("COUNTERS".into(), "Counter".into())],
vars: vec![("GREETING".into(), "Hello".into())],
```

Start the host, then call it from another terminal:

```sh
CELLULE_NODE_ENTRY="$PWD/dist/app.mjs" cargo run --locked
```

```sh
curl http://127.0.0.1:8080/   # {"greeting":"Hello","count":1}
curl http://127.0.0.1:8080/   # {"greeting":"Hello","count":2}
```

This local host keeps one copy of its state. For production, start the host with
`--bucket` and follow [packaging and deployment](../../docs/12-packaging-deployment.md).

## Configuration

Declare each binding twice. `workersApplication` shapes the `env` object, and the
Rust host grants the access. Neither side works alone.

| Your Worker uses | `workersApplication` option | Host registration |
| --- | --- | --- |
| A Durable Object class | `namespaces: { BINDING: "Class" }` | `cell_events`, `do_classes`, `bindings` |
| A container | `containers: ["Class"]` | `containers` in the deployment |
| A variable or secret | `variables: ["NAME"]` | `vars` |
| A service binding | `services: ["NAME"]` | `services` |
| An R2 bucket | `r2: ["NAME"]` | `blob_bindings` |

- To serve RPC from a `WorkerEntrypoint`, export `worker_rpc` beside `cells` and
  `fetch`, and add `EventKind::WorkerRpc` to `events`.
- Set body, value, operation and heap limits in
  [`Options`](../../crates/cellule-javascript/runtime/mod.rs). Set the Node.js
  executable, entry and environment in
  [`NodeOptions`](../../crates/cellule-javascript/runtime/node/mod.rs).
- In TypeScript, load the Workers globals with
  `import type {} from "@cellule/cloudflare/globals"`.

## API support

### Worker module

| API | Support | Notes |
| --- | --- | --- |
| Default `fetch`, as an object or a `WorkerEntrypoint` class | Supported | |
| `ctx.waitUntil` | Supported | The host's handler deadline still applies |
| Named entrypoints, `ctx.exports`, `ctx.props` | Partial | `fetch`, and RPC with plain values |
| `scheduled`, `queue`, `email` and `tail` handlers | Not supported | Cellule never calls them |
| `ctx.passThroughOnException` | Not supported | |
| `caches`, `HTMLRewriter`, `request.cf` | Not supported | |
| `cloudflare:sockets` and other built-in modules | Not supported | Only `cloudflare:workers` is available |

### Durable Objects

| API | Support | Notes |
| --- | --- | --- |
| `idFromName`, `idFromString`, `newUniqueId`, `get`, `getByName` | Supported | Location and jurisdiction options are refused |
| `stub.fetch` | Supported | Request bodies are buffered |
| `blockConcurrencyWhile`, `waitUntil` | Supported | A failed block or constructor fails the activation |
| `alarm()` | Partial | Runs [at least once](../../docs/08-asynchronous-work.md). Receives no alarm information |
| `acceptWebSocket`, `getWebSockets` and hibernation | Not supported | Use `accept()` |
| `abort()` | Not supported | Throws |

### Storage

| API | Support | Notes |
| --- | --- | --- |
| `storage.kv` and the asynchronous key-value methods | Supported | Keys that start with `__sys_` are reserved |
| `storage.sql.exec` and its cursors | Supported | Parameters are null, numbers, strings or binary |
| `transaction`, `transactionSync`, `rollback` | Supported | Nested calls use savepoints |
| `getAlarm`, `setAlarm`, `deleteAlarm`, `sync` | Supported | |
| `allowUnconfirmed`, `allowConcurrency`, `noCache` | Partial | Accepted, but they never weaken durability |
| Point-in-time recovery bookmarks | Not supported | See [recovery](../../docs/18-recovery-backup.md) |

### RPC

| Value or call | Durable Object stub | Service binding, `ctx.exports` |
| --- | --- | --- |
| Structured-clone values | Supported | Supported |
| Byte streams, `Request`, `Response` | Supported | Not supported |
| A returned function | Supported, with value arguments | Not supported |
| A property read, such as `await service.settings` | Not supported | Supported |
| A callback argument or a returned `RpcTarget` | Not supported | Not supported |

An unsupported argument fails before the call. An unsupported result fails after
the method ran, so its outcome is `unknown`. Release returned functions and
streams with `result[Symbol.dispose]()`, or let the event end.

### HTTP, streams and WebSockets

| API | Support | Notes |
| --- | --- | --- |
| `Request`, `Response`, `Headers`, Web Streams | Supported | Node.js supplies them |
| Streaming responses | Supported | Each chunk must fit the host's body limit |
| Streaming uploads | Partial | Buffered, unless the host selects `Source::workers_http_streams()` |
| `WebSocketPair`, and upgrades through stubs and container ports | Supported | A socket belongs to the event that opened it |
| `IdentityTransformStream`, `FixedLengthStream` | Supported | |
| `crypto.subtle.timingSafeEqual` | Supported | |

### Containers and other bindings

| API | Support | Notes |
| --- | --- | --- |
| `ctx.container` lifecycle, `monitor`, `getTcpPort().fetch` | Supported | No raw `connect`. The [provider](../../crates/cellule-container/README.md) must support queued lifecycle calls |
| `ctx.container.exec` with pipes or a terminal | Supported | Signals need `/bin/sh` in the image |
| `interceptOutboundHttp`, `interceptAllOutboundHttp`, `interceptOutboundHttps` | Partial | Need the host's network helper |
| `@cloudflare/containers`, `@cloudflare/sandbox` | Partial | Checked at [pinned versions](../../tools/sandbox/compat/README.md) |
| R2 | Partial | Reads and deletes. Multipart uploads depend on the [object store](r2.md#what-works) |
| KV, D1, Queues, Workflows, AI and other bindings | Not supported | The [Cellule SDK](../cellule-sdk/README.md) has its own KV, SQL and queues |

## Differences that change behavior

```mermaid
sequenceDiagram
    participant C as Client
    participant W as Worker
    participant D as Durable Object
    participant S as Cellule storage
    C->>W: POST /orders
    W->>D: stub.fetch(request)
    D->>S: storage.put("order", value)
    Note over D,S: Cellule holds the reply until the write is durable
    S-->>D: Durable
    D-->>W: Response
    W-->>C: 201
    Note over C,W: If this reply is lost, the order may still exist
```

| Topic | On Cellule |
| --- | --- |
| Outbound `fetch` | Node.js sends it outside Cellule's durability checks. Call `await this.ctx.storage.sync()` first when the request depends on a write. |
| Lost replies | `error.outcome` is `unknown` when a write may have committed. Cellule never repeats it. Read the state before you retry. |
| Safe retries | Retry without a check only when `error.outcome` is `not_committed`. |
| Saved references | A Durable Object's `env`, storage and stubs last for its activation. A Worker's stubs and every SQL cursor last for one event. Later use fails. |
| Streamed replies | The status is sent before the body. A later failure cuts the body short and cannot change the status. |
| Reply length | Cellule sends external replies in chunks and removes your `Content-Length`. |
| Redirects | Stub and container requests return a redirect and do not follow it. |
| Container controls | Refused inside a storage transaction. `blockConcurrencyWhile` ends only after the controls inside it finish. |
| Node.js access | `fs`, timers and npm packages work. Their effects are outside Cellule's transactions and recovery. |

## Use one API without a Worker module

A native Cellule handler can call a single facade. These also run in embedded V8,
which lacks the web APIs that `workersApplication` needs.

| Export | You get |
| --- | --- |
| `durableStorage(() => context)` | `storage`, with `kv`, `sql` and transactions |
| `durableObjectNamespace(context, "BINDING")` | A namespace and its stubs, for one event |
| `durableObjectContainer(context)` | `container` controls |
| `activateDurableObject(Class, context)` | A Durable Object for one activation |

The [type definitions](index.d.ts) list every signature.

## Test a change to this package

From the repository root:

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm test --prefix tools/javascript
npm ci --prefix tools/sandbox/compat --ignore-scripts
cargo test --locked -p cellule-javascript --features node --test workers_module
```

| To check | Use |
| --- | --- |
| The same module on Cellule and on `workerd` | [workerd comparison](../../tools/qualification/workerd/README.md) |
| Published Containers and Sandbox packages | [Sandbox compatibility](../../tools/sandbox/compat/README.md) |
| Sandbox 1.x processes, files and backups | [Sandbox 1.x profile](../../tools/sandbox/cloudflare-v1/README.md) |
