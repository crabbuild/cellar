# Cellar documentation

Cellar is a Rust framework for building distributed applications from cells, each with its own name, logic and SQLite database.

## How an order survives a failure

Give each order a stable name. Cellar routes requests to the machine that owns that cell. Save the order, its receipt and the intent to publish an event in one transaction.

```mermaid
flowchart TD
    A[Confirm order] --> B[Order transaction]
    B --> C[Order and receipt]
    B --> D[Delivery obligation]
    C --> E[Reply after proof]
    D --> F[Stream]
    F --> G[Projection and inbox]
    G --> H[Acknowledge batch]
```

| Decision | Where to look |
| --- | --- |
| Which data changes together? | [Model an order](../../../docs/04-cell-modeling.md) |
| What should one transaction save? | [Order handler](../../../examples/durable-streams/README.md) |
| When can the caller receive success? | [Durability models](durability/index.md) |
| What if delivery repeats? | [Subscriber receipts](../../../docs/26-event-delivery.md) |
| What if the owner disappears? | [Recovery procedure](../../../docs/18-recovery-backup.md) |

Learn how to [divide an application into cells](concepts/cellularization.md) or review the [production readiness checklist](../../../docs/21-production-readiness.md).
