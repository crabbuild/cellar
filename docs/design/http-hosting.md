<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# HTTP hosting and Axum

Purpose: Serve one application definition from Cellule's own HTTP server or from your Axum server.

Status: **Implemented** · [Usage](../../crates/cellule-axum/README.md) · [Example](../../examples/axum-counter/README.md) · [Code](../../crates/cellule-axum/lib.rs)

Axum developers keep their routers, extractors and middleware. Cellule keeps cell
ownership, durability and shutdown. The `cellule-axum` adapter joins the two, so a
handler never bypasses the runtime.

![Cellule-owned HTTP and an application-owned Axum server dispatch into the same node and cells.](../diagrams/hosting-modes.svg)

## How a request reaches a cell

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Your Axum server
    participant I as Node ingress
    participant G as Gateway route
    participant O as Owning cell
    C->>A: POST /counters/alpha
    A->>I: CelluleService call
    Note over I: Admit, or refuse with 503
    I->>G: Fetch invocation
    G->>O: COUNTERS stub for "alpha"
    Note over O: Axum handler writes SQLite
    O-->>G: Response, after durability proof
    G-->>C: Streamed body
```

The gateway calls a namespace stub and never opens a cell database. The same
route therefore works when another node owns the cell. With Cellule's own HTTP
server, the request enters at the node ingress and follows the same path.

## Use it

Declare the cell class, its routes and its OpenAPI schema once:

```rust
ApplicationBuilder::new(router)
    .info(utoipa::openapi::Info::new("Cellule Axum Counter", "v1"))
    .server("/")
    .cell_api(
        "Counter",
        "COUNTERS",
        "name",
        OpenApiRouter::new().routes(routes!(read, increment)),
    )?
    .build()
```

Then choose who owns the public listener:

| Host | Your process owns | Entry point |
| --- | --- | --- |
| Cellule | The application | `sdk::Host`, or `cellule dev` with a project file |
| Axum | Listener, executors, signals | `Node::start_external` and `CelluleService` |

```rust
let app = Router::new()
    .route("/outside", get(|| async { "ordinary Axum route" }))
    .fallback_service(CelluleService::new(ingress.clone()));
```

Both excerpts come from the [two-host counter](../../examples/axum-counter/lib.rs).

## Guarantees

| Concern | Behavior |
| --- | --- |
| Authority | Each invocation injects a fresh `Context`. `CellContext` returns 500 outside one. |
| Admission | `ingress_capacity` bounds calls until their response body ends. Excess calls get 503 with `Retry-After`, and Cellule never retries a mutation. |
| Durability | A response head waits for its write proof. Each later body chunk passes the same output gate. |
| Cancellation | Dropping a call or a response body cancels its work. |
| Deployment | Startup fails when a cell route names an undeclared namespace or class. |
| OpenAPI | The document comes from the registered routes. `export_openapi` starts no node. |

## Stop without losing work

Close admission first, so the drain has a fixed amount of work:

```mermaid
flowchart LR
    A["ingress.close_admission()"] --> B["Signal the Axum server"]
    B --> C["node.shutdown(mode)"]
    C --> D{"NodeOutcome"}
    D -->|Stopped| E["Check every ShutdownReport phase"]
    D -->|"Any other outcome"| F["No graceful durability proof"]
```

Keep both executors alive until the join returns. A stalled response body can
exhaust the drain budget, and the report then shows an incomplete phase.

## Limits

- Middleware that spawns, buffers, hedges or retries a handler is unsupported
  inside an invocation. Use `Context::wait_until` for background work.
- Extensions set by outer middleware do not reach cells. Pass identity in an
  explicit form that the application validates.
- Response trailers and non-text headers are rejected, not dropped.
- Axum's own `WebSocketUpgrade` works only on outer routes. Cells use
  `CellWebSocketUpgrade`, which keeps ownership and the opening proof.
- The adapter accepts OpenAPI 3.1.0 documents.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Mount the node inside Axum | One runtime, recovery path and output gate for both hosts | A second, Axum-native cell runtime |
| Run handlers in the node's execution domain | Shutdown can account for every task | Polling cell work on the caller's runtime |
| Route cells through namespace stubs | Ownership can move between nodes | Giving routers a direct cell handle |
| Derive OpenAPI from the routes | The contract cannot drift from the handlers | A separate specification file |

## Code map

| Concern | Source |
| --- | --- |
| Application definition and cell routes | [builder.rs](../../crates/cellule-axum/builder.rs) |
| Request, response and body conversion | [http.rs](../../crates/cellule-axum/http.rs) |
| External ingress and admission | [ingress.rs](../../crates/cellule/node/ingress.rs) |
| Caller-owned node lifecycle | [embedded.rs](../../crates/cellule/node/embedded.rs) |
| Host parity, streaming and shutdown tests | [tests](../../crates/cellule-axum/tests) |
