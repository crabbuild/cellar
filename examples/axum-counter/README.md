<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Axum counter

Write cell handlers with Axum, then serve them from Cellule's HTTP server or from
your own, with one OpenAPI document for both.

## Run it

```sh
# Cellule owns the HTTP server.
cargo run -p cellule --bin cellule --locked -- \
  dev examples/axum-counter/project.json

# Or your Axum server owns it. Stop the first one before you start this.
cargo run -p cellule-axum-counter --bin axum-host --locked
```

Both listen on port 9876. [Run an example](../README.md#run-an-example) lists
prerequisites and options.

## Try it

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
# {"count":1}

curl -sS http://127.0.0.1:9876/counters/alpha
# {"count":1}

# A plain Axum route, on your own server only.
curl -sS http://127.0.0.1:9876/outside
# ordinary Axum route
```

Open `http://127.0.0.1:9876/docs/` to call the API from Swagger UI. The document
itself is at `/openapi.json`.

## The key code

A handler reads its cell through `CellContext`, from [lib.rs](lib.rs):

```rust
async fn read(CellContext(context): CellContext) -> Result<Json<Count>, Error> {
    let count = context
        .storage()
        .map_err(error)?
        .get_json("count")
        .map_err(error)?
        .and_then(|value| value.as_u64())
        .unwrap_or(0);
    Ok(Json(Count { count }))
}
```

Your own server mounts the node beside its other routes, from
[axum_host.rs](axum_host.rs):

```rust
let app = Router::new()
    .route("/outside", get(|| async { "ordinary Axum route" }))
    .fallback_service(CelluleService::new(ingress.clone()));
```

## How it works

![Cellule's HTTP server and your own Axum server both reach the same node and cells.](../../docs/diagrams/hosting-modes.svg)

`cell_api` in `lib.rs` registers the cell, its public routes and its OpenAPI schema
together, so the three cannot drift apart.

## Adapt it

| Concern | Change |
| --- | --- |
| Generated clients | Export the document without a node: `cargo run -p cellule-axum-counter --bin export-openapi --locked -- openapi.json`. |
| Peer secret | `axum_host.rs` has a fixed secret for local use. Load your own. |
| Shutdown | Keep its order: close admission, stop the HTTP server, then shut the node down. |
| Retries | `increment` has no command ID, so retrying a lost reply can count twice. |

Next: [`cellule-axum`](../../crates/cellule-axum/README.md) and
[HTTP hosting](../../docs/design/http-hosting.md).
