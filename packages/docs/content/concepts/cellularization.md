# Cellularization

Draw a boundary around the data that changes together, then place the resulting cells across a fleet.

Each cell enforces a business rule locally. Independent cells can run on different machines, and callers keep using the same names when placement changes.

## Choose the unit of change

A checkout must freeze the basket, record the final price and save a retry receipt together. Give that cart one cell. A different cart can check out independently.

| Design choice | What happens under load? |
| --- | --- |
| One cell for the store | Independent carts compete for the same write boundary |
| One cell per cart | Each checkout can commit its own basket and receipt locally |
| One cell per item | Freezing a whole basket now needs coordination across cells |

Derive the name from an authorized tenant and an immutable cart ID. Keep the request ID separate so a lost reply can be retried against the same cart.

```text
namespace    carts
cell name    acme:cart-42
operation    checkout
request ID   checkout-718
```

See [cell identity](cells.md) for namespace bindings and [modeling](../../../../docs/04-cell-modeling.md) for cross-cell rules.

## Distribute the cells

Several cells can share a Raft log. Each keeps its own SQLite database and receipts.

| Layer | Responsibility |
| --- | --- |
| Cell | Commit one cart’s changes |
| Group | Order commands through a leader and voting majority |
| Node | Host replicas for multiple groups |
| Control plane | Coordinate placement and ownership |

A group without a majority stops committing commands. Other groups can continue if they have a majority and meet their own serving checks.

Shared hardware can still cause contention or correlated failures.

## Find the next bottleneck

- If many carts compete on one node, inspect [capacity and skew](../../../../docs/16-capacity-scaling.md) before changing placement.
- If one cart gets most of the traffic, more hosts alone cannot divide that cart’s write boundary.
- If checkout must trigger fulfillment, persist an [outbox obligation](https://cellule.dev/docs/primitives/outbox/) with the cart update. The shipment cell can deduplicate repeated delivery.

Compare [Multi-Raft placement](../architecture/multi-raft.md) with the [available durability models](../durability/index.md). Check [qualification and readiness](../../../../docs/21-production-readiness.md) before planning a deployment.
