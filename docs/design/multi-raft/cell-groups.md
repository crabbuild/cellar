<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cell groups

Purpose: Let many small databases share one Raft log, one leader and one set of voters.

Status: **Experimental** · [Usage](README.md#write-a-replicated-class) · [Example](../../../examples/raft-counter/README.md) · [Code](../../../crates/cellule/durability/raft/cell_groups/README.md)

A Raft group costs elections, heartbeats and a log on three disks, however little it
stores. A **cell group** spreads that cost over many cells, and each node hosts many
groups.

![A command for one cell runs on the group's leader. The changed pages enter one log that three nodes store. Each node applies them to that cell's own SQLite database. Cells in a group share a leader, voters and log order. Groups on a node share workers, storage and connections.](diagrams/cell-group-rationale.svg)

| Scope | What belongs to it |
| --- | --- |
| Cell | One SQLite database, its version, its receipts, and one write at a time |
| Group | Leader, voters, log order, placement, snapshots and recovery |
| Node | Log engine, Raft and SQL workers, connections |

Sharing has a price. The cells of a group move and fail over together, and a slow entry
delays the entries behind it. A transaction never spans two cells, even in one group.

## Find a cell

Your code names a cell, never a group. The **range directory**, a record in object
storage, maps hash ranges to groups:

```text
 cell "user-42"  ── SHA-256 ──►  84be…
                                   │
 0000…          5f3a…              ▼          c210…         ffff…
 ├── group 1 ────┼───────── group 2 ───────────┼── group 3 ───┤
                                   │
                                   ▼
                            leader: node B
```

Nodes cache the routes that they use. A wrong route costs a retry, never a wrong write:
the group that receives a call checks the range, the cell's identity and its own
leadership before it runs anything.

A cell must be enrolled before its first call. The leader runs the class initializer
once and replicates the database that it creates.

## Write

![A write in eight steps: route and admit, execute on a private copy, capture pages and receipt, store the group log on three nodes, commit after a majority, prepare the cell, publish the new root, and reply with Quorum or S3 durability.](diagrams/cell-group-write-path.svg)

- **Your code runs once, on the leader.** Followers receive changed pages and never run it.
- **The pages, the result and the receipt are one log entry.** They commit together.
- **Cells do not wait for each other's code.** Each cell has one write in progress, and
  the group's writes share disk syncs.
- **Both followers can form the majority.** For ordinary writes in a stable group,
  the leader can apply, reply and accept another mutation while its disk is busy.
  Each needs a fresh majority. Entry and byte limits bound the backlog. Fresh
  read barriers and control operations still wait for local persistence.
- **The leader can reply before the new root in step 7 is on its disk.** A majority
  already holds the entry. A node stores the files of many writes at once, and after a
  restart it replays the entries behind them.

## Read

![A read in six steps: query, resolve the route, prove the requested freshness, pin the published image, run the query, and return the exact cell version. The freshness modes are linearizable, at least a version, and stale.](diagrams/cell-group-read-path.svg)

- **Followers answer linearizable reads too.** A follower asks the leader for the current
  position, then waits until it has applied that much.
- **Reads never see a write in progress.** Each one uses a fixed, committed image.
- **A lease is optional.** `RaftRuntimeOptions::lease_reads` lets a leader skip the
  majority check for a short time after the last one. It is off by default, and every
  voter must use the same setting.

[Read consistency](README.md#read-consistency) compares the modes.

## Look inside a group

An embedded host can inspect its groups. This is from the
[counter example](../../../examples/raft-counter/main.rs):

```rust
let observed = RaftCellsOperator::new(service)
    .group(configuration::group(cluster, namespace)?)?
    .observe(Duration::from_secs(5))
    .await?;
inventory.push(serde_json::json!({
    "observed_cells": observed.cells,
    "committed": observed.status.committed.get(),
    "applied": observed.status.applied.index.get(),
    "retained_entries": observed.retained_entries,
}));
```

`committed` runs ahead of `applied` when a node cannot keep up with its log.

## Split and merge

A split turns one group into two, at a cell boundary. A merge joins two groups that hold
neighboring ranges.

```mermaid
stateDiagram-v2
    [*] --> Prepared: reserve the new groups
    Prepared --> Cancelled: cancel
    Prepared --> Sealed: old groups stop serving
    Sealed --> Installed: new voters hold the data
    Installed --> Published: archive verified, routes changed
    Published --> Active: new groups serve
    Active --> Retired: old groups are removed
```

- The range serves no reads and no writes between `Sealed` and `Active`.
- After the seal there is no way back. A crashed operation continues from its record.
- Cells keep their data, receipts, versions and version tokens.

With a fleet catalog, `RaftHostOptions::automatic_partitions` lets Cellule split groups
that are too large, too busy, or dominated by one cell, and merge small ones. You can
also [run the steps yourself](fleet-operations.md#create-split-or-merge-groups).

## Voters

| Event | What the group does |
| --- | --- |
| One voter stops | It continues. The voter catches up from the log, or from a snapshot |
| The leader is shut down | It hands leadership to another voter first |
| The leader disappears | The others start an election after two to four seconds, by default |
| A voter loses its disk | Its identity is never used again. The node joins as a new member |
| A voter is replaced | The new member copies the state without a vote, then the votes change in one step |
| Two of three voters stop | It refuses writes and fresh reads until one returns |

A [fleet catalog](fleet-operations.md) places voters on separate hosts and moves them.
[Recovery](recovery.md) covers the cases that need you.

## Idle groups

An idle group still exchanges heartbeats. You can [park it](idle-state.md): its voters
stop talking, keep all data on disk, and wake on the next request.

## Guarantees

| Concern | Behavior |
| --- | --- |
| Acknowledged write | A majority of voters has synced it to disk, and the leader has applied it. |
| Order | All voters apply the group's entries in one order. Groups are independent of each other. |
| New leader | It serves after it has applied an entry of its own term, so it has every committed write. |
| Minority | It refuses writes and fresh reads. It still answers reads that you mark as stale. |
| Repeated command | It returns the stored receipt, also after a new leader, a split or a merge. |
| Lost response | The outcome is unknown. Retry with the same command ID. |
| Missing local state | The voter refuses to start. It never starts empty under its old identity. |

## Limits

- A cell runs one write at a time, even when it has a group of its own.
- Every voter keeps the complete database of every cell in its groups.
- A group has three voters. Five are possible only without a fleet catalog.
- More nodes spread the groups. They do not make one group faster or safer.
- `RaftHostOptions::max_groups` limits the groups on a node, up to 4,096.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Many cells in one group | Heartbeats, elections and log syncs are shared | One group for each cell |
| Replicate pages, not commands | Followers need no application code, and voters cannot compute different results | Running each command on every voter |
| Place cells by hash | Similar IDs spread over all groups | Ordering by ID |
| Never divide a cell | A cell is one transaction domain | Splitting a large cell |
| Stop when the majority is gone | Two sides could otherwise accept different writes | Falling back to the bucket |
| Object storage never votes | Its copy trails the log | Two voters and an archive |

## Code map

| Concern | Source |
| --- | --- |
| Pure rules for cells, ranges and consensus | [cell_group.rs](../../../crates/cellule-logic/cell_group.rs), [consensus.rs](../../../crates/cellule-logic/consensus.rs) |
| When to split or merge | [cell_group_placement.rs](../../../crates/cellule-logic/cell_group_placement.rs) |
| One group's state machine | [owner.rs](../../../crates/cellule/durability/raft/cell_groups/owner.rs) |
| All groups of a node | [runtime](../../../crates/cellule/durability/raft/cell_groups/runtime/mod.rs) |
| Routing, commands and queries | [dispatch](../../../crates/cellule/durability/raft/cell_groups/dispatch/mod.rs), [directory](../../../crates/cellule/durability/raft/cell_groups/directory/mod.rs) |
| Voter changes | [membership.rs](../../../crates/cellule/application/consensus/group_client/membership.rs) |
| Host options | [host.rs](../../../crates/cellule/durability/raft/host.rs), [options.rs](../../../crates/cellule/durability/raft/options.rs) |
