<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-axum

Write Cellule handlers with Axum, and serve them from Cellule's HTTP server or your
own.

[Design](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/http-hosting.md) · [Runnable example](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/axum-counter/README.md) · [SDK guide](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/05-sdk-and-lifetimes.md)

![Cellule-owned HTTP and an application-owned Axum server dispatch into the same node and cells.](https://raw.githubusercontent.com/crabbuild/cellule/v0.4.1/docs/diagrams/hosting-modes.svg)

## Route requests to cells

```rust,no_run
use axum::{routing::get, Router};
use cellule_axum::{ApplicationBuilder, ApplicationDefinition, AxumCell, CurrentCell};
use std::sync::Arc;

async fn describe(CurrentCell(cell): CurrentCell) -> String {
    cell.class
}

fn definition() -> anyhow::Result<ApplicationDefinition> {
    let routes = Router::new().route("/counters/{name}", get(describe));
    ApplicationBuilder::default()
        .cell("Counter", move |_, _| Ok(Arc::new(AxumCell::new(routes.clone()))))?
        .cell_route("/counters/{name}", "COUNTERS", "Counter", "name")?
        .build()
}
```

`cell` creates the durable object. `cell_route` adds the public path: it reads
`name` from the URL, calls the `COUNTERS` namespace stub, and forwards the request
to the cell's owner.

Register `definition()?.instantiate()` in `CompiledApplications`. Startup fails
if the deployment does not declare the class and its namespace.

## Find the right type

| To | Use |
| --- | --- |
| Compose routes, cells, workflows and events | `ApplicationBuilder` |
| Serve a cell's HTTP with a `Router` | `AxumCell::new` |
| Add alarms, RPC or socket events to that cell | `AxumCell::with_cell` |
| Put Axum in front of an SDK `Application` | `AxumApplication::with_application` |
| Read storage, call other cells, start background work | `CellContext` |
| Read the cell's class and name | `CurrentCell` |
| Mount a node in your own server | `CelluleService` |
| Upgrade a connection that a cell owns | `CellWebSocketUpgrade` |

## Keep state in the right place

| State | Create it in | It lasts for |
| --- | --- | --- |
| Shared, read-only configuration | The `CompiledApplications` factory | One node |
| Mutable router `State` | The `cell` factory | One activation |
| `Context` | `CellContext`, on every request | One invocation |
| Business data | `context.storage()` | The life of the cell |

Never store a `Context` in router state. It carries the authority of one event.

## Host it in your own server

Start the node with `Node::start_external`, then mount its ingress:

```rust,ignore
let app = Router::new()
    .route("/outside", get(|| async { "ordinary Axum route" }))
    .fallback_service(CelluleService::new(ingress.clone()));
```

The [complete host](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/axum-counter/axum_host.rs) shows listeners,
policies and an ordered shutdown. [HTTP hosting](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/http-hosting.md)
explains admission, shutdown and middleware limits.

## Stream a response

Cellule polls the body inside the invocation. An event that follows a write waits
for that write's durability proof:

```rust,no_run
use axum::response::{sse::Event, Sse};
use cellule_axum::CellContext;
use futures_util::{stream, Stream};

async fn events(
    CellContext(context): CellContext,
) -> Sse<impl Stream<Item = anyhow::Result<Event>>> {
    Sse::new(stream::unfold((context, 1), |(context, count)| async move {
        if count > 3 {
            return None;
        }
        let event = context
            .storage()
            .and_then(|storage| storage.put_json("count", &serde_json::json!(count)))
            .map(|_| Event::default().data(count.to_string()));
        Some((event, (context, count + 1)))
    }))
}
```

Slow readers pause the producer, and a disconnect cancels it.

## Accept a WebSocket

```rust,no_run
use axum::response::Response;
use cellule::sdk::websocket::SocketEvent;
use cellule_axum::{CellContext, CellWebSocketUpgrade};

fn echo(context: CellContext, upgrade: CellWebSocketUpgrade) -> anyhow::Result<Response> {
    let (socket, response) = upgrade.accept()?;
    let background = context.0.clone();
    context.0.wait_until(async move {
        while let SocketEvent::Text(text) = socket.next(&background).await? {
            socket.send_text(&background, text)?;
        }
        Ok(())
    })?;
    Ok(response)
}
```

Use `accept_hibernating(tags)` to deliver messages to the cell's SDK delegate
instead, so the cell can leave memory between messages.

## Publish an OpenAPI document

The `openapi` feature adds `cell_api`, which registers the handlers, the gateway
paths and the schemas together:

```rust,ignore
ApplicationBuilder::default()
    .info(utoipa::openapi::Info::new("Counters", "v1"))
    .cell_api("Counter", "COUNTERS", "name",
        OpenApiRouter::new().routes(routes!(read, increment)))?
    .build()?
```

| Rule | Detail |
| --- | --- |
| Location | Both hosts serve `/openapi.json`. `export_openapi` writes it without a node. |
| Version | OpenAPI 3.1.0 |
| Operation IDs | Required and unique. Cell operations gain a class and namespace prefix. |
| Paths | A capture fills a whole segment, such as `/counters/{name}`. |
| Mount prefix | Declare an outer `nest_service` prefix with `server("/api")`. |
| Security | Declarations describe access. Your middleware must enforce it. |

## Serve Raft classes

`raft_class` registers a [`RaftClass`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule/application/README.md) beside the
other cells. Call it from an authenticated handler through a `RaftCellHandle`, as
the [Raft counter](https://github.com/crabbuild/cellule/blob/v0.4.1/examples/raft-counter/README.md) does. Cell routes cannot
reach these classes.

## Test a change

```sh
cargo test -p cellule-axum --no-default-features --locked
cargo test -p cellule-axum --all-features --locked
cargo test -p cellule-axum-counter --all-features --locked
```
