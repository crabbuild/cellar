# Primitives

Pick a building block by what needs to commit together and who should resume unfinished work.

## Match the operation to the boundary

| Requirement | Start here | Check before shipping |
| --- | --- | --- |
| Update balance and receipt atomically | [Transactions](https://cellule.dev/docs/primitives/transactions/) | Both records belong to one cell |
| Browse structured data | [SQL](https://cellule.dev/docs/primitives/sql/) or [cell-local stores](https://cellule.dev/docs/primitives/cell-storage/) | Identify which database owns the rows |
| Run work for one object later | [Alarms](https://cellule.dev/docs/primitives/alarms/) | Make repeated wakeups safe |
| Enqueue with a state change | [Cell queues](https://cellule.dev/docs/primitives/cell-queue/) | Commit the result and acknowledgement together |
| Dispatch a retryable job | [Queues](https://cellule.dev/docs/primitives/queue/) | Deduplicate at the effect owner |
| Preserve a notification with a mutation | [Outbox](https://cellule.dev/docs/primitives/outbox/) and [subscriptions](https://cellule.dev/docs/primitives/subscriptions/) | Pair the source obligation with an inbox receipt |
| Keep a live client connected | [Streams](https://cellule.dev/docs/primitives/streams/) or [WebSockets](https://cellule.dev/docs/primitives/websocket/) | Handle disconnects and bound queued bytes |
| Run an external process | [Containers](https://cellule.dev/docs/primitives/containers/) | Verify provider operations and recovery support |

## Review a primitive across runtimes

Compare the [counter examples](https://cellule.dev/docs/primitives/#example-code). The Rust handler reads and updates storage inside one synchronous transaction. The other two handlers pass a previously observed snapshot to the host as a condition of writing. Both approaches protect the increment from a stale read. Neither gives this example a durable operation ID.

Use each guide’s local exercise to check observable behavior. For shared Raft groups, also inspect the permission, ordering and recovery requirements where listed. The [Multi-Raft guide](../architecture/multi-raft.md) explains how a shared physical log relates to a logical cell’s own history.
