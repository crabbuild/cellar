<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Multi-Raft

Purpose: Acknowledge writes from a majority of three nodes, without waiting for the object store.

Status: **Experimental** · [Usage](#write-a-replicated-class) · [Example](../../../examples/raft-counter/README.md) · [Code](../../../crates/cellule/durability/raft/hosting.rs)

A replicated class keeps every cell on three nodes. A leader runs your code, and a
majority stores the result on disk before the client gets a reply. If a node stops, the
other two elect a leader and continue with every acknowledged write.

![Two Raft groups on three nodes. Group 1 has its leader on node A and followers on nodes B and C. Group 2 has its leader on node B and followers on nodes A and C. Every replica holds the SQLite databases of the cells in its group. A range directory maps a cell to its group, and a router sends a call to the group's leader.](diagrams/cell-group-architecture.svg)

Many cells share one Raft group, so a small cell does not pay for a group of its own.
Groups are independent: each has its own leader, log and voters.

## Decide between the modes

| | Fleet, the default | Bucket | Quorum |
| --- | --- | --- | --- |
| A reply waits for | All followers' disks, or the upload | The upload | Two of three voters' disks |
| Copies on node disks | Live cells, plus recent writes on followers | Live cells | Complete databases on three nodes |
| After a node fails | Another node waits for the lease to expire, then loads the cell | The same | The other voters elect a leader in seconds |
| The object store fails | Writes continue until the node's lease expires | Writes stop | Writes continue until the node's lease expires or the log is full |
| You choose it for | A whole node | A whole node | One class |

Choose quorum when a short failover and reads from several nodes are worth three full
copies. Keep the default when you have many large cells, or want the simplest operation.

> Interfaces and stored formats can change, and Cellule's authors have not qualified
> quorum durability for production.

## Write a replicated class

Register named commands and queries. A command is one synchronous SQLite transaction
that runs on the leader:

```rust
use cellule::sdk::RaftClass;

let counter = RaftClass::new("Counter", 1, [21; 32])?
    .initializer([24; 32], |_, sql| {
        sql.execute_batch(
            "CREATE TABLE counter(value INTEGER NOT NULL); INSERT INTO counter VALUES(0)",
        )?;
        Ok(())
    })?
    .command("Increment", [22; 32], |context, input| {
        let delta = i64::from_be_bytes(input.try_into()?);
        context.sql().execute("UPDATE counter SET value = value + ?1", [delta])?;
        let value: i64 =
            context.sql().query_row("SELECT value FROM counter", [], |row| row.get(0))?;
        Ok(value.to_be_bytes().to_vec())
    })?
    .query("Get", [23; 32], |context, _| {
        let value: i64 =
            context.query_row("SELECT value FROM counter", [], |row| row.get(0))?;
        Ok(value.to_be_bytes().to_vec())
    })?;
```

| Rule | Reason |
| --- | --- |
| Do not call the network in a command | The leader holds the cell's only write slot while it runs |
| Give each operation a digest, and change it when the meaning changes | Two versions of your code then never mistake each other's calls |
| Treat the schema digest as permanent | Stored cells belong to it. There is no automatic migration |

An ordinary [`Cell`](../../04-cell-modeling.md) can also run on a group. Register it
with `Registry::raft_cell`, then choose its entry points, alarms and storage on the
`RaftClass`. [Primitives on cell groups](primitives.md) shows what each one keeps when
the leader changes.

## Call it

Take a handle from the node's `RaftCells`. Any node accepts the call and forwards it to
the leader:

```rust
let cell = cells.cell(history)?;
let mut options = CommandOptions::new(CommandId::new(client, 1)?, retry_until_ms);
options.durability = Durability::S3; // Also wait for the archive. Quorum is the default.
let receipt = cell
    .command(&cell.contract("Increment")?, 7i64.to_be_bytes().to_vec(), options)
    .await?;
```

**Keep the command ID until you have a reply.** After a timeout, send the same ID and
input again. The cell returns the stored receipt and does not run the command twice.
Number the commands of one client 1, 2, 3 and so on, and send them one at a time.

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Any node
    participant L as Leader
    participant F as Followers
    C->>N: Increment, command 1
    N->>L: Forward
    L->>L: Run the command on a private copy
    L->>F: Changed pages and receipt
    F-->>L: Each voter confirms its own disk sync
    L->>L: Commit after any two syncs and apply the result
    L-->>N: Receipt and version token
    N-->>C: Receipt and version token
```

## Read consistency

Each query chooses how fresh its answer must be:

| `QueryConsistency` | You get | It costs |
| --- | --- | --- |
| `Linearizable`, the default | Every write that was acknowledged before the read began | One check with a majority |
| `AtLeast(token)` | This version or a later one, so you can read your own write | Nothing, if the replica has applied it. If not, a wait |
| `LinearizableAfter(token)` | A newer version than this one, for example to wait for a change | A majority check, and a wait |
| `Stale` | A committed version, which may be old | Nothing |

```rust
let read = cell
    .query(
        query_id, // Fresh random 16 bytes for each query.
        &cell.contract("Get")?,
        vec![],
        QueryOptions {
            consistency: QueryConsistency::AtLeast(receipt.version_token),
            ..Default::default()
        },
    )
    .await?;
```

A stale read still fails when its node has heard nothing from a leader for five seconds,
because the answer could be very old. Set `StaleReadPolicy::DisconnectedHistorical` to
accept such an answer.

## Host it

You configure groups in Rust. There are no environment variables for them.

1. Give each of three nodes a private address, a disk that survives restarts, and a
   TLS certificate for its Raft traffic.
2. Register the class in your [`Application`](../../../crates/cellule/application/README.md).
3. Fill in `RaftCellsConfig`: the namespace, its first groups, the peers and the limits.
4. Call `NodeRaft::new(&node).start_raft_cells(config, services)` on each node.

The [counter example](../../../examples/raft-counter/README.md) does this for three nodes
in one process, and its [configuration](../../../examples/raft-counter/configuration.rs)
is a starting point. To add and remove nodes in production, use a
[fleet catalog](fleet-operations.md).

## Guarantees

| Concern | Behavior |
| --- | --- |
| Acknowledged at `Quorum` | Two voters synced it to disk. It survives the loss of any one node. |
| Acknowledged at `S3` | The group's archive also holds it. It survives the loss of all three disks. |
| Two leaders | A leader of an old term cannot commit, and cannot answer a linearizable read. |
| Unknown outcome | Retry with the same command ID. The receipt says what happened. |
| No majority | The group refuses writes and fresh reads. It never falls back to one copy. |

![Four steps of a command and the proof that each one gives. The private execution proves nothing yet. A committed image is durable at quorum. A read needs its own proof of freshness. The archive adds durability in the object store.](../../diagrams/consensus-contract.svg)

## Limits

- Three full copies of each cell use three times the disk of one copy.
- A transaction covers one cell, also when two cells share a group.
- Cellule does not convert existing cells to Raft. A namespace has one durability mode.
- Not every feature works on a group. [What a group refuses](primitives.md#what-cellule-refuses) lists
  them.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| A quorum mode beside the default, not instead of it | Most cells do not need three copies | Raft for every cell |
| Run a command once and replicate its pages | Your code may use time and randomness freely | Replay each command on every replica |
| Make freshness a choice for each read | Most reads do not need a majority check | One mode for a whole class |
| Put the archive beside the quorum, as a second proof | A slow store then delays only the writes that ask for it | Count the object store as a voter |

## Continue with

| Topic | Page |
| --- | --- |
| How cells share a group, split and merge | [Cell groups](cell-groups.md) |
| Alarms, queues, sockets and containers | [Primitives on cell groups](primitives.md) |
| Lost voters, snapshots and archives | [Recovery](recovery.md) |
| The cost of cells that nobody uses | [Idle cells and groups](idle-state.md) |
| Nodes that join, move or leave | [Fleet operations](fleet-operations.md) |

## Code map

| Concern | Source |
| --- | --- |
| Classes, commands and queries | [class.rs](../../../crates/cellule/application/consensus/class.rs) |
| Handles, options and receipts | [group_client](../../../crates/cellule/application/consensus/group_client/mod.rs) |
| Types for hosts and operators | [hosting.rs](../../../crates/cellule/durability/raft/hosting.rs) |
| Consensus rules without I/O | [consensus.rs](../../../crates/cellule-logic/consensus.rs) |
| Log, network and storage | [durability/raft](../../../crates/cellule/durability/raft/README.md) |
