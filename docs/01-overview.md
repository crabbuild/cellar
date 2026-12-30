<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cellule overview

Cellule runs each business object, such as an account, a cart or a room, as a *cell*:
your Rust code together with its own SQLite database, owned by one node at a time.

![A namespace routes business names to separate cells, each with its own SQLite state.](../diagram/cells.svg)

## What a cell solves

In a typical service, many servers share one database. They need locks, caches and
retries to agree about a single cart. A cell keeps the cart's code and data in one
place:

| With a shared database | With a cell |
| --- | --- |
| Two servers race for the same row | One owner runs the cell. A node that lost ownership cannot acknowledge a write. |
| A cache drifts away from the database | State is local SQLite, next to the code that reads it |
| A server confirms a change, then dies | The reply waits until the change is proven durable |
| Timers and jobs live in another system | Alarms, queues and workflows are durable parts of the same fleet |

## What a cell looks like

```rust
use cellule::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use std::sync::Arc;

struct Counter;

impl Cell for Counter {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let storage = context.storage()?;
            let mut count = storage.get_json("count")?.and_then(|v| v.as_u64()).unwrap_or(0);
            if request.method == "POST" {
                count = count.checked_add(1).ok_or_else(|| anyhow::anyhow!("counter overflow"))?;
                storage.put_json("count", &serde_json::json!(count))?;
            }
            let body = serde_json::json!({ "count": count });
            Ok(Output::Http(Response::from_json(&body)?.into_http(&context)?))
        })
    }
}
```

Any handler, on any node, reaches a counter by its name:

```rust
let counter = context.namespace("COUNTERS")?.get_by_name("alice");
let response = counter.fetch(&context, request).await?;
```

The [quickstart](02-quickstart.md) runs this application.

## What Cellule provides

| For | You get | Guide |
| --- | --- | --- |
| State | Keys, SQL tables and files that change in one transaction | [Storage](06-storage-transactions.md) |
| Calls | HTTP, structured RPC and typed RPC, routed to the owner | [Routing and RPC](07-routing-rpc.md) |
| Background work | Alarms, cron schedules, queues and workflows | [Asynchronous work](08-asynchronous-work.md) |
| Events | A transactional outbox, streams and subscriptions | [Event delivery](26-event-delivery.md) |
| Live connections | Streamed responses, server-sent events and WebSockets | [Streaming and WebSockets](27-streaming-and-websockets.md) |
| Outside systems | HTTP, Blob objects, sockets and containers | [Integrations](09-integrations.md) |
| Other languages | Python, JavaScript and TypeScript handlers, through optional adapters | [Language runtimes](design/language-runtimes.md) |
| Hosting | Cellule's HTTP server, your Axum server, or a node inside your process | [Embedding](10-embedding.md) |
| Operations | Health checks, metrics, draining, recovery, a CLI and a console | [Operations](17-operations.md) |

## Choose how writes become durable

A reply never leaves before its write is proven durable. You choose the proof:

| Durability | A reply waits for | Choose it when |
| --- | --- | --- |
| Fleet, the default | Every follower node to store the write on disk, or the upload if it finishes first | You run two or more nodes, and upload latency matters |
| Bucket | The upload to the object store | The object store must hold every acknowledged write |
| Quorum, [experimental](design/multi-raft/README.md) | A majority of Raft voters | You want to try majority replication for one class |

A single node always waits for the upload. A node without an object store keeps the
only copy on its own disk, which suits local development and tests.

## Decide whether it fits

| Cellule fits when | Look elsewhere when |
| --- | --- |
| Most changes touch one object, such as an account, a device or an agent | One transaction must change many objects at once |
| Objects are independent, so they can spread over nodes | One object receives most of the traffic |
| State, timers and live connections belong together | You mostly run reports over all of the data |
| You build and operate your own service | You must run untrusted code inside the process |

## What stays your job

- **Access control.** Cellule finds a cell by name. It does not decide who may call
  it. See [security and tenancy](14-security-tenancy.md).
- **Safe retries.** A lost reply does not say whether the write happened. Give each
  command an [ID and a receipt](07-routing-rpc.md#retry-after-a-lost-reply).
- **Consistency across cells.** No transaction spans two cells. Use calls, events or
  workflows, as [cell modeling](04-cell-modeling.md#coordinate-across-cells) shows.
- **Trust.** Cells run inside the node's process with its permissions. Cellule's
  resource limits are not a sandbox, so run untrusted code in a separate
  [container or sandbox](design/containers.md).

Cellule is pre-1.0. A release may change configuration and stored formats without a
migration path. Check [production readiness](21-production-readiness.md) before you
depend on it.

Next: [run the quickstart](02-quickstart.md).
