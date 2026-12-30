# Cellule documentation

Cellule runs your code in named cells, gives each cell its own SQLite database, and handles routing and recovery.

[Compare Rust, Python, TypeScript and JavaScript handlers](languages/index.md) for the same counter.

## How an order survives a failure

Give each order a stable name. Cellule routes requests to the machine that owns that cell. One transaction saves the order and queues its event in the outbox.

```diagram
order
```

| Decision | Where to look |
| --- | --- |
| Which data changes together? | [Model an order](../../../docs/04-cell-modeling.md) |
| What should one transaction save? | [Order handler](../../../examples/durable-streams/README.md) |
| When can the caller receive success? | [Durability models](durability/index.md) |
| What if delivery repeats? | [Subscriber receipts](../../../docs/26-event-delivery.md) |
| What if the owner disappears? | [Recovery procedure](../../../docs/18-recovery-backup.md) |

Learn how to [divide an application into cells](concepts/cellularization.md) or review the [production readiness checklist](../../../docs/21-production-readiness.md).
