<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# @cellule/sdk

Write Cellule applications and durable cells in TypeScript or JavaScript.

[First example](../../examples/javascript/README.md) · [Host setup](../../crates/cellule-javascript/README.md) · [Streaming](../../docs/27-streaming-and-websockets.md) · [Types](index.d.ts)

```mermaid
flowchart LR
    client["Client"] --> app["Your fetch handler"]
    app -->|"ctx.cell('COUNTERS', 'alice')"| cell["Counter cell: alice"]
    cell -->|"ctx.storage"| db["Its own SQLite database"]
    db -->|"Durability proof"| gate["Output gate"]
    gate --> client
```

A cell is a named object with its own database and one owner in the fleet. Cellule
sends a response only after the writes that it can reveal are durable.

## Write your first cell

This complete application counts requests in the cell named `alice`:

```ts
import { jsonResponse, request, type Context, type Request } from "@cellule/sdk";

class Counter {
  async fetch(_req: Request, ctx: Context) {
    const current = await ctx.storage.read("count");
    const count = (current.present ? Number(current.value) : 0) + 1;
    await ctx.storage.apply({ checks: { count: current }, puts: { count } });
    return jsonResponse({ count });
  }
}

export const cells = { Counter };

export async function fetch(_req: Request, ctx: Context) {
  return ctx.cell("COUNTERS", "alice").fetchStream(request("http://counter/"));
}
```

A small [Rust host](../../crates/cellule-javascript/README.md) registers `Counter` and
maps `COUNTERS` to it. To try a similar counter with a host that is ready to use, run
this from the repository root with Node 24 or later:

```sh
npm ci --prefix tools/javascript --ignore-scripts
npm ci --prefix examples/javascript --ignore-scripts
npm run --prefix examples/javascript build
cargo run --locked -p cellule --bin cellule -- dev examples/javascript/project.json --no-watch
```

When it prints `ready`, call it from a second terminal:

```sh
curl -X POST -d 3 http://127.0.0.1:9876/alice
# {"count":3}
```

## Add the package

The package is not on a registry. Inside this repository, refer to it by path:

```json
{ "dependencies": { "@cellule/sdk": "file:../../packages/cellule-sdk" } }
```

Elsewhere, make a tarball and give its path to `npm install`:

```sh
mkdir -p .cellule
npm pack ./packages/cellule-sdk --pack-destination .cellule --ignore-scripts
```

The package contains types and small helpers only. The server comes from the
[Rust host](../../crates/cellule-javascript/README.md), where you also choose between
embedded V8 and Node.js. Your code stays the same in both.

## Find the right API

| To | Use | Type |
| --- | --- | --- |
| Read or change this cell's state | `ctx.storage` | `Snapshot`, `Batch`, `SqlResult` |
| Reach another cell | `ctx.cell(binding, name)` | `Response`, `LiveResponse` |
| Call typed methods on a cell | A [generated client](../../docs/design/typed-rpc.md) | `@cellule/sdk/rpc` |
| Call an external service | `ctx.fetchStream(request(url))` | `LiveResponse` |
| Run later in this cell | `alarm_at_ms` in a batch | `Alarm` |
| Hand work to a consumer | `ctx.queue(binding).send` | `QueueBatch` |
| Share data between cells | `ctx.kv(binding)`, `ctx.sql(binding)` | `Json` |
| Read and write files | `ctx.fs` | `Filesystem`, `File` |
| Stream, or keep a connection open | `streamResponse`, `sseResponse`, `webSocketResponse` | `Chunks`, `WebSocket` |
| Run a container or sandbox | `ctx.container`, `ctx.sandboxes` | `Container`, `Sandboxes` |
| Read configuration or the clock | `ctx.variable(name)`, `ctx.now()` | |

[`index.d.ts`](index.d.ts) documents every method. Binding names come from the
deployment, so a name that is not configured fails.

## Handle events

Export what you handle, and register the same events in the host:

| Event | Application export | Cell method | First argument |
| --- | --- | --- | --- |
| HTTP request | `fetch` | `fetch` | `Request` |
| Alarm | | `alarm` | `Alarm` |
| Queue delivery | `queue` | | `QueueBatch` |
| Cron schedule | `scheduled` | | `Scheduled` |
| Cell WebSocket | | `websocket_open`, `websocket_message`, `websocket_close` | `WebSocketOpen`, `WebSocketMessage`, `WebSocketClose` |

Four rules apply to every handler:

- **Use `ctx` only in the call that received it.** A saved context is refused.
- **Await every call.** A handler that returns with a call still pending fails.
- **Change one thing at a time.** Reads may overlap. A second mutation in the same
  invocation is refused, so do not put mutations in `Promise.all`.
- **Keep state in storage.** Cell fields are caches. They vanish when the cell leaves
  memory, and constructors receive no arguments.

Values are JSON. Integers must be safe integers, so send larger ones as strings.

## Change state atomically

`storage.apply` is one transaction. It runs every check first, and changes nothing if
one fails. This function can be repeated safely, because it saves a receipt with the
change:

```ts
async function add(ctx: Context, operationId: string, amount: number) {
  const key = `receipt:${operationId}`;
  const [total, receipt] = await Promise.all([
    ctx.storage.read("total"),
    ctx.storage.read(key),
  ]);
  if (receipt.present) return receipt.value;

  const next = (total.present ? Number(total.value) : 0) + amount;
  await ctx.storage.apply({
    checks: { total, [key]: receipt },
    puts: { total: next, [key]: next },
  });
  return next;
}
```

If a caller could reuse an ID for a different change, save the arguments too and compare
them.

| In the batch | Effect |
| --- | --- |
| `checks` | Compare keys with snapshots that you read. `present` separates a missing key from a stored `null`. |
| `puts`, `deletes` | Change keys |
| `alarm_at_ms` or `delete_alarm` | Change the cell's only alarm |
| `filesystem_checks`, `filesystem_mutations` | Change files in the same transaction |

`storage.sql` runs one statement on the cell's database. Two calls are two
transactions, so use a batch when changes belong together.

Responses, cell calls and `ctx.fetchStream` already wait for the proof of your
earlier writes. Call `storage.sync()` only before an effect that Cellule cannot hold
back, such as a request that you send with Node's own `fetch`.

## Handle failures

A failed SDK call rejects with a `CelluleError`. Its `outcome` decides what you may do
next:

| `outcome` | Meaning | What to do |
| --- | --- | --- |
| `not_committed` | This call changed nothing. Earlier calls in the handler still count. | Fix the cause, or read again. |
| `unknown` | The change may exist. | Read the receipt, or repeat with the same operation ID. |
| `locally_committed` | A file helper wrote `completed_bytes`, then stopped. | Inspect the file before you continue. |

```ts
try {
  await ctx.storage.apply({ checks: { total }, puts: { total: next } });
} catch (error) {
  if ((error as CelluleError).code !== "Conflict") throw error;
  return jsonResponse({ error: "The total changed. Read it again." }, { status: 409 });
}
```

| `code` | Cause |
| --- | --- |
| `Conflict` | Another event changed a checked key |
| `ValidationError` | An argument is invalid |
| `ConcurrentMutation` | Two mutations overlapped |
| `ContextExpired` | The handler had returned, or was cancelled |
| `OperationLimit`, `ValueLimit`, `BridgeLimit` | A [host limit](../../crates/cellule-javascript/README.md#set-limits) |
| `UnsupportedCapability` | The cell runs on a cell group that has no support for this call |
| `Ambiguous`, `HostError`, `Overloaded`, `OwnershipLost` | The call failed after it was submitted, so the outcome is `unknown` |

`CelluleError` is a type, not a class. Check `code`, because `instanceof` does not work.

## Schedule an alarm

Save the work and its alarm in one batch. The alarm can arrive late or twice, so check
the saved state before you act:

```ts
class Note {
  async fetch(req: Request, ctx: Context) {
    const expiresAt = (await ctx.now()) + 60_000;
    await ctx.storage.apply({ puts: { note: req.text(), expiresAt }, alarm_at_ms: expiresAt });
    return jsonResponse({ expiresAt });
  }

  async alarm(_event: Alarm, ctx: Context) {
    const expiresAt = await ctx.storage.read("expiresAt");
    if (!expiresAt.present || Number(expiresAt.value) > (await ctx.now())) return;
    await ctx.storage.apply({ checks: { expiresAt }, deletes: ["note", "expiresAt"] });
  }
}
```

## Stream a response

Yield text or bytes. Each `yield` waits until the client has room:

```ts
async function* progress() {
  for (let step = 1; step <= 3; step++) {
    yield sseEvent(JSON.stringify({ step }), { event: "progress", id: String(step) });
  }
}
return sseResponse(progress());
```

Use `streamResponse` for other content. The
[streaming guide](../../docs/27-streaming-and-websockets.md) covers WebSockets,
hibernation and disconnects.

## Work with files

Enable `ctx.fs` for the class in the host, then use ordinary file calls. Offsets and
sizes are `bigint`:

```ts
const file = await ctx.fs.open("/notes.txt", { access: "read_write", create: true });
await file.pwrite(utf8("hello"), 0n);
await file.fsync();
await file.close();
```

For an agent, `createFilesystemTools` saves each tool's effect and its receipt
together. Repeating an ID returns the saved result:

```ts
import { createFilesystemTools } from "@cellule/sdk/filesystem-tools";

const tools = createFilesystemTools(ctx);
await tools.execute("turn-1:tool-1", { operation: "write", path: "/notes.txt", content: "hello" });
```

The [filesystem guide](../../crates/cellule/application/filesystem/README.md) lists the
operations and errors.

## Limits

- Your code is trusted. Nothing isolates one cell or tenant from another in the same
  process.
- Embedded V8 has no global `fetch`, timers or Node modules. On Node.js those work,
  but their effects are outside Cellule's transactions and cancellation.
- Workflows, the transactional outbox, event streams and binary SQL parameters have no
  TypeScript API. Write those parts in Rust.
- This is not the Cloudflare Workers API. To run Workers code, use
  [cellule-cloudflare](../cellule-cloudflare/README.md).

## Learn more

| Topic | Page |
| --- | --- |
| npm packages that need Node | [Node example](../../examples/node/README.md) |
| WebSockets and SSE, runnable | [Streaming example](../../examples/streaming/README.md) |
| Durable agents | [Pi agent](../../examples/pi-agent/README.md), [Vercel AI SDK agent](../../examples/vercel-agent/README.md) |
| Containers and sandboxes | [Container guide](../../crates/cellule-container/README.md) |
| How the runtimes work | [Design](../../docs/design/language-runtimes.md) |

To change this package, run its tests and type checks from the repository root:

```sh
npm ci --prefix tools/javascript --ignore-scripts
node --test packages/cellule-sdk/test/streaming.test.mjs
node tools/javascript/node_modules/typescript/bin/tsc --noEmit --strict \
  --target es2022 --module nodenext \
  packages/cellule-sdk/test/types.ts packages/cellule-sdk/test/filesystem-types.ts
```
