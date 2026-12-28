# Architecture

Trace where a request runs, who owns its cell and what the host must prove before replying.

The **control plane** records who can serve the cell. The **data plane** forwards calls to the owner, runs the handler and holds output until it is safe to reply.

[Explore the SDK, host and decision core](../../../../docs/03-architecture.md).

## From business key to fleet

```diagram
raft-command
```

The experimental [Multi-Raft](multi-raft.md) path orders commands for many cells in one group. Each cell keeps its own SQLite state. Ordinary owner writes follow their [durability model](../durability/index.md).

## Trace a counter increment

| Stage | Inspect | Failure to reproduce |
| --- | --- | --- |
| [Routing](https://cellule.dev/docs/architecture/routing-flow/) | Binding, class and business name | A valid name mapped to the wrong class |
| Activation | Owner, epoch and recovered state | A delayed operation from a retired owner |
| [Mutation](https://cellule.dev/docs/architecture/write-flow/) | SQLite transaction, capture and required position | A client disconnect after commit |
| Output | Covering proof and applicable authority checks | A remote store that stalls after local progress |
| [Recovery](https://cellule.dev/docs/architecture/recovery-flow/) | Predecessor history and current authority | A replacement with an older local copy |

## Follow a completion into the decision core

```diagram
actor-loop
```

1. An event enters the [decision core](../../../../docs/03-architecture.md). The actor updates state and returns effects.
2. Host adapters perform I/O and return completion events.
3. The actor checks the operation, activation and epoch. A cell may have moved while the adapter was working.

## Recover a failed owner

An expired lease stops the old owner from serving. The replacement must recover the predecessor’s log before it can take over.

```diagram
recovery
```

[Trace recovery and startup](https://cellule.dev/docs/architecture/recovery-flow/) or [inspect Fleet proof paths](../durability/fleet.md).
