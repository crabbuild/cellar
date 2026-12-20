<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Raft component

Run many Raft groups on one node: elect leaders, replicate SQLite pages, keep them on
disk and in the object store, and answer reads. This page is for contributors.

[Use quorum durability](../../../../docs/design/multi-raft/README.md) · [Cell groups](cell_groups/README.md) · [Fleet catalog](fleet_catalog/README.md) · [Hosting API](hosting.rs)

The pure rules live in [`cellar-logic`](../../../cellar-logic/consensus.rs), and the
`raft` crate decides elections and log order. This component carries their decisions
out: it runs SQL, syncs files, sends messages, and reports each result back.

```text
  call
   │
   ▼
 dispatch ───► controller ───► execution, host_sql     run SQL on a private copy
 route, admit  owns the call         │
                                     ▼ changed pages, result, receipt
                                  runtime              one worker for all groups
                                 ┌───┴────┐
                                 ▼        ▼
                            storage    transport ───► other voters
                       one log, synced   control, data, query
                                 └───┬────┘
                                     ▼ committed by a majority
                                   apply ───► new root ───► archive ───► object store
```

## Follow a command

```mermaid
sequenceDiagram
    participant D as Controller
    participant S as SQL worker
    participant G as Group on the leader
    participant E as Log engine
    participant V as Other voters
    D->>S: Run the command on a private image
    S->>G: Changed pages, result and receipt
    par Local disk
        G->>E: Append and sync
        E-->>G: Synced
    and Network
        G->>V: Append
        V-->>G: Synced by one more voter
    end
    G->>G: Commit, apply, publish the new root
    G-->>D: Receipt, durable at Quorum
    Note over D: At S3, wait for a checked archive copy too
```

A read takes another path: it pins a published root, proves the freshness that the
caller asked for, and runs on that immutable image.

## Who decides what

Most bugs here come from trusting the wrong source. Each fact has one owner:

| Fact | Decided by | Never by |
| --- | --- | --- |
| Who leads, and the order of writes | The group's `RawNode`, after its log is synced | A route, a hint or a health sample |
| Who may vote | Configuration entries in the group's own log | The fleet catalog or the directory |
| Which data is current | The root marker in the log engine | Files that happen to be on disk |
| Where a cell lives | The range directory, then the group itself | A cached route |
| Whether a write is durable at `S3` | An archive copy that was read back and checked | A finished upload |
| Whether a node is gone | Your platform's proof | A timeout |

## Rules to keep

| Rule | Reason |
| --- | --- |
| Sync before you report success | An acknowledgment that a power loss can undo breaks the majority |
| Tie each completion to its worker and its entry | A late result from an old term must not count for a new one |
| Followers never run application code | Only then can all voters hold the same bytes |
| Let admitted work finish, also when its caller has gone | It may already be in the log. Dropping it would leak files and budgets |
| After an entry may have been sent, report an unknown outcome | A retry with a new ID could apply the write twice |
| Reserve bytes before you queue work | A slow disk or peer must not grow memory without bound |
| Keep control, page and query traffic apart | A large page transfer must not delay heartbeats |
| Use the node's files, clock, tasks and randomness | Tests replace them to inject faults |
| Keep stored format markers at 1 | A changed format needs new namespaces and directories, not a reader for the old one |

## On disk

```text
 <data directory>/
 ├── raft/
 │   ├── node.json           which node, disk and process owns this directory
 │   └── log/                one log for all groups of the node
 └── raft-cells/
     ├── groups/…/pages/     which image belongs to each cell, per group
     ├── images/             complete SQLite images        Materialized namespaces
     ├── extent-inventory/   pieces that images share      Extents namespaces
     ├── sql/                private working copies
     └── archive-*/          scratch space for archives
```

Never copy, edit or delete a part of this tree. A voter whose state does not match its
markers refuses to start, and only a [recovery](../../../../docs/design/multi-raft/recovery.md)
or a replacement can bring the copy back.

## Module map

| Area | Start here |
| --- | --- |
| Types for hosts and operators | [hosting.rs](hosting.rs) |
| Start and stop all groups of a node | [group_host](group_host/mod.rs), [host.rs](host.rs) |
| Group state, routing, splits, archives | [cell_groups](cell_groups/README.md) |
| Log engine | [storage.rs](storage.rs), [storage_batch.rs](storage_batch.rs), [cache.rs](cache.rs), [options.rs](options.rs) |
| Network | [transport.rs](transport.rs), [transport_frame.rs](transport_frame.rs), [group_snapshot_transport](group_snapshot_transport/mod.rs) |
| Run commands and queries | [execution](execution/mod.rs), [host_sql](host_sql/mod.rs) |
| Receipts and version tokens | [receipts.rs](receipts.rs), [version.rs](version.rs) |
| Alarms, outbox, inbox | [effects.rs](effects.rs), [effect_scan.rs](effect_scan.rs) |
| Records in the object store | [catalog.rs](catalog.rs), [catalog_inventory](catalog_inventory/README.md), [fleet_catalog](fleet_catalog/README.md) |
| Stop a node safely | [fleet_stop](fleet_stop/mod.rs), [operations.rs](operations.rs) |
| Metrics and inspection | [performance.rs](performance.rs), [inspection.rs](inspection.rs), [object_metrics.rs](object_metrics.rs) |
| One cell with a group of its own | [runtime.rs](runtime.rs), [replica.rs](replica.rs), [archive](archive/mod.rs), [rooted](rooted/mod.rs) |

Application code meets this component through
[`application/consensus`](../../application/consensus/mod.rs). The `raft` crate and its
log engine are patched copies in [`vendor/`](../../../../vendor).

## Test a change

```sh
cargo nextest run -p cellar-main --all-features --locked --lib raft::
cargo nextest run -p cellar-main --all-features --locked --test-threads=1 \
  --test native_raft_storage --test native_raft_transport
```

| Changed | Also run |
| --- | --- |
| Elections, commits or leases | `native_raft_runtime`, `native_cell_groups_scheduler` |
| Files, syncs or the log | `native_raft_storage_batch`, `native_cell_groups_faults` |
| Snapshots or archives | `native_raft_snapshot`, `native_cell_groups_archive` |
| Public behavior of a group | `native_cell_groups_public`, `native_cell_groups_primitives` |

A new test target needs a place in [`native_test_shards.py`](../../../../tools/native_test_shards.py).
The [Docker campaigns](../../../../tools/multi-raft/README.md) test three separate nodes
and a real object store.
