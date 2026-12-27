# Architecture

Trace where a request runs, who owns its cell and what the host must prove before replying.

The serving path routes work to the current owner, executes the operation and checks the required proof before replying.

## From business key to fleet

```mermaid
flowchart TD
    C[Fleet catalog] -->|Placement| R[Resolve cell name]
    C -->|Membership| G[Raft group]
    A[Cart request] --> R
    R -->|Multi-Raft command| L[Ready leader]
    L --> G
    G -->|Commit| I[Publish image and receipt]
    I --> P[Check output conditions]
```

A node can host replicas for many groups. A group can order commands for many cells. [Cellularization](../concepts/cellularization.md) explains these boundaries. The diagram follows the [Multi-Raft](multi-raft.md) command path. Ordinary owner writes use the selected [durability model](../durability/index.md).

## Trace a counter increment

| Stage | Inspect | Failure to reproduce |
| --- | --- | --- |
| [Routing](https://cellule.dev/docs/architecture/routing-flow/) | Binding, class and business name | A valid name mapped to the wrong class |
| Activation | Owner, epoch and recovered state | A delayed operation from a retired owner |
| [Mutation](https://cellule.dev/docs/architecture/write-flow/) | SQLite transaction, capture and required position | A client disconnect after commit |
| Output | Covering proof and applicable authority checks | A remote store that stalls after local progress |
| [Recovery](https://cellule.dev/docs/architecture/recovery-flow/) | Predecessor history and current authority | A replacement with an older local copy |

## Follow a completion into the decision core

```mermaid
flowchart LR
    A[Request] --> B[Decision core]
    B -->|Effects| C[Host adapters]
    C -->|Completion events| B
    B -->|Proof satisfied| D[Reply]
```

1. An event enters the [decision core](../../../../docs/03-architecture.md). The actor updates state and returns effects.
2. Host adapters perform I/O and return completion events.
3. The actor checks the operation, activation and epoch. A cell may have moved while the adapter was working.

For a Raft command, follow [the shared log](multi-raft.md). The leader proposes the result. Followers apply committed state.
