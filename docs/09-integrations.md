<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Integrations

Reach HTTP services, object storage, sockets, containers and private child cells from a
handler.

```mermaid
flowchart LR
    H["Your handler"] --> G["Earlier writes are durable"]
    G --> O["Outside: HTTP, Blob, WebSocket, TCP"]
    G --> C["The cell's own container"]
    H --> F["Private child cell: a facet"]
```

## Pick an integration

| You need | Use | Languages |
| --- | --- | --- |
| [An HTTP API](#call-an-http-service) | `context.fetch` | All |
| [Files, uploads and other large objects](#store-large-objects) | `context.blob` | Rust |
| [A live connection to another server](#open-a-websocket) | `context.connect_websocket` | All |
| [A protocol over raw TCP or TLS](#open-a-tcp-connection) | `context.connect` | Rust |
| [A program, tool or sandbox](#run-a-container) | `context.container` | All |
| [A private child with its own code and database](#give-a-cell-a-private-child) | `context.facets` | Rust. Python and TypeScript on cell groups |
| [Another compiled application, started on demand](#load-compiled-code) | `context.loader` | Rust |
| Another application in the same package | `context.service` | Rust. See [routing](07-routing-rpc.md#call-another-application) |

## Know the shared rules

No transaction covers both your cell and an outside system, so a reply can get lost after
the work was done:

```mermaid
sequenceDiagram
    participant H as Your handler
    participant C as Cell
    participant S as Outside service
    H->>C: Commit the intent and a key
    Note over C: Wait for the durability proof
    H->>S: Call, with the key
    S--xH: The reply is lost
    H->>S: Call again, with the same key
    S-->>H: The first result
    H->>C: Commit the outcome
```

- A call leaves the node only after the cell's earlier writes are durable.
- Cellule never repeats a call for you. [Commit a key first](06-storage-transactions.md#durability-and-external-side-effects),
  and send it with every attempt.
- Canceling stops your wait. It does not undo what the other side did.

Each handle belongs to something, and ends with it:

| Handle | Belongs to | Afterwards |
| --- | --- | --- |
| Response body, TCP socket, container process | The event, with its `wait_until` work | Closed. A later event cannot use it. |
| Outbound WebSocket, opened by an application handler | That event | Closed |
| Outbound WebSocket, opened by a cell | The cell's activation | Closed. Open it again after a move or a restart. |
| Container | The cell, on its owner node | Keeps running while the cell is idle. A move destroys it. |
| Facet | Its parent cell | Stops with the parent. Its database stays. |
| Loaded application | The handles that you keep | Stopped when the last one is dropped |

## Call an HTTP service

```rust
use cellule::sdk::{http::{OutboundRequest, Response}, Context};

async fn notify(context: &Context, url: String, effect_id: &str) -> anyhow::Result<()> {
    let request = OutboundRequest {
        url,
        method: "POST".into(),
        headers: vec![("idempotency-key".into(), effect_id.into())],
        body: None,
        redirect: Default::default(),
    };
    let timeout = context.abort_timeout(5_000.0)?;
    let reply = context.fetch_with_signal(request, timeout).await?;
    let mut response = Response::from_http(reply);
    anyhow::ensure!(response.status() == 200, "the service refused");
    response.bytes(context).await?;
    Ok(())
}
```

In Python and TypeScript, the response is live, and you read it in chunks:

```python
from cellule import Request

async def prices(ctx):
    response = await ctx.fetch_stream(Request("https://prices.example.com/today"))
    return b"".join([chunk async for chunk in response.chunks()])
```

```ts
import { request, type Context } from "@cellule/sdk";

async function prices(ctx: Context) {
  const response = await ctx.fetchStream(request("https://prices.example.com/today"));
  for await (const chunk of response.chunks()) {
    consume(chunk);
  }
}
```

| To control | Use |
| --- | --- |
| How long you wait for the response to start | `fetch_with_signal` and `abort_timeout` |
| How long any request can take, with its body | `NodeConfig::http`, or `CELLULE_FETCH_TIMEOUT_S` |
| Redirects | `redirect`: `Follow`, `Manual` or `Error` |
| TLS, DNS, proxies and connection pools | [`HttpClientFactory`](../crates/cellule/transport/http/policy.rs), in `NodeServices::http_client` |

> Cellule does not filter destinations. If a user supplies the URL, check it against an
> allowlist, and block internal addresses in your network. Remember redirects.

## Store large objects

```rust
let object = context.blob("UPLOADS")?
    .put(context, key, bytes, WriteOptions::default())
    .await?;
```

Write the object under a new, unique key, and then commit that key in the cell. A crash
between the two leaves an unused object, never a broken reference. Delete unused objects
later. The [Blob guide](../crates/cellule/application/blob/README.md) covers streams,
ranges, conditions and multipart uploads.

## Open a WebSocket

```rust
let socket = context
    .connect_websocket("wss://feed.example.com/live", vec!["chat.v1".into()])
    .await?;
socket.send_text(&context, "subscribe")?;
```

How you read depends on who opened it:

| Opened by | Read with | It lasts |
| --- | --- | --- |
| An application handler | `socket.next(&context)` in a loop | As long as the event and its background work |
| A cell | `Invocation::WebSocketMessage` events | As long as the cell stays active. The open socket keeps it in memory. |

Use `upgrade_websocket` to send your own headers, or to read the response of a server
that declines. Cellule never reconnects, so do that yourself and catch up by sequence
number. See the [client example](../examples/wsclient/README.md).

## Open a TCP connection

```rust
use cellule::application::{sockets::SocketOptions, Context};

async fn exchange(context: &Context, address: &str) -> anyhow::Result<Vec<u8>> {
    let socket = context.connect(address, SocketOptions::default())?;
    socket.opened().await?;
    let writer = socket.writable.get_writer()?;
    writer.write(context, b"hello".to_vec()).await?;
    writer.close(context).await?;
    writer.release_lock();

    let reader = socket.readable.get_reader()?;
    let mut response = Vec::new();
    loop {
        let chunk = reader.read(context).await?;
        if chunk.is_empty() {
            break;
        }
        response.extend(chunk);
    }
    socket.closed().await?;
    Ok(response)
}
```

Set `secure_transport` to `On` for TLS. For protocols that switch to TLS later, use
`StartTls` and then call `start_tls` once. Set your own limit on the bytes that you
collect.

## Run a container

```rust
let container = context.container()?;
let options = ExecOptions { cmd: vec!["/app/tool".into()], ..Default::default() };
let output = container.exec_output(&context, options, 4096).await?;
```

Each cell of a class that you list under `containers` in the project file can run one
container. The program inside can use any language. The
[container guide](../crates/cellule-container/README.md) has complete examples in Rust and
Python, and helps you choose between Docker, Podman and hosted sandboxes.

| Plan for | Because |
| --- | --- |
| A fresh container after a move or a restart | Its disk is temporary. Keep progress in the cell. |
| Two requests that both start it | The second start replaces the first. Use a lock, as the [example](../examples/native-container/README.md) does. |
| An unknown result | A lost reply can follow a finished command. Give the job an ID, and check before you repeat it. |

## Give a cell a private child

A facet has its own code and its own database, and only its parent can call it:

```rust
let child = context.facets()?.get(&context, "counter", |startup| {
    Box::pin(async move {
        let worker = startup.loader("WORKERS")?.load(&startup, code)?;
        Ok(Startup::new(worker.cell_class("Leaf")))
    })
})?;
let response = child.fetch(&context, request).await?;
```

- The closure runs once, on the first call after the parent activates.
- The facet moves with its parent and recovers with it.
- `abort` stops it and keeps its data. `delete` erases its database and its own facets.
- The parent records a deletion durably before any data goes, so a later facet of the
  same name always starts empty. Call `delete` outside a storage transaction.

Use an ordinary [named cell](07-routing-rpc.md) when others must reach it. The
[facets example](../examples/facets/README.md) is a complete application.

## Load compiled code

A loader starts another `Application` that is already compiled into your executable, with
limits of its own. Declare the binding first:

```json
{ "type": "worker_loader", "name": "WORKERS" }
```

```rust
let mut code = WorkerCode::new(application);
code.outbound = Outbound::Deny;
let worker = context.loader("WORKERS")?.load(&context, code)?;
let response = worker.entrypoint("default").fetch(&context, request).await?;
```

| `outbound` | Calls that the loaded code makes through the SDK |
| --- | --- |
| `Inherit` | Same access as the caller. This is the default. |
| `Deny` | Refused |
| `Broker(service)` | HTTP goes to a service that you choose. TCP and WebSockets are refused. |

To share one instance, call `get` with a name instead of `load`.

> Loaded code runs in your process. It is not a sandbox: plain Rust network code ignores
> `outbound`. Use a container for code that you do not trust.

## Limits

- Network calls that bypass the SDK also bypass the durability wait and the ownership
  check. Use them only for work that no cell state depends on.
- `context.caches()` accepts responses but never returns them, so every lookup misses.
  Keep cached data in [KV](06-storage-transactions.md#use-shared-kv-sql-and-blob) with an
  expiry.
- Classes on [cell groups](design/multi-raft/primitives.md) have more limits, for example
  on streamed bodies and socket lifetimes.

## Code map

| Concern | Source |
| --- | --- |
| Outbound HTTP and services | [service](../crates/cellule/application/service/mod.rs), [http](../crates/cellule/application/http/mod.rs) |
| Blob | [blob](../crates/cellule/application/blob/mod.rs) |
| WebSockets, TCP | [websocket.rs](../crates/cellule/application/websocket.rs), [sockets](../crates/cellule/application/sockets/mod.rs) |
| Containers | [containers](../crates/cellule/application/containers/mod.rs), [cellule-container](../crates/cellule-container/lib.rs) |
| Facets, loader | [facets.rs](../crates/cellule/application/facets.rs), [loader](../crates/cellule/application/loader/mod.rs) |
