<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cell group component

Keep the databases of many cells under one Raft log, and publish every change to them as
one new version of the whole group. This page is for contributors.

[What a cell group is](../../../../../docs/design/multi-raft/cell-groups.md) · [Raft component](../README.md) · [Recovery](../../../../../docs/design/multi-raft/recovery.md)

## One root describes the group

Each voter holds one tree of small pages. A page names one cell, its current image and
the time of its next alarm. The root's digest goes into the log engine:

```text
 log engine:  entry 530, root 9c41…
                           │
                           ▼
                       ┌────────┐
                       │ cell M │                page: version, image, next due time
                       └─┬────┬─┘
                  ┌──────┘    └──────┐
              ┌───▼────┐        ┌────▼───┐
              │ cell F │        │ cell T │
              └───┬────┘        └────┬───┘
                  ▼                  ▼
             SQLite image       SQLite image    immutable
```

A write to cell T replaces T's image, T's page and the pages above it. Everything else
stays shared, so a reader that holds the old root sees no change. Equal roots on two
voters mean equal data in every cell.

## Apply an entry

```mermaid
flowchart LR
    entry["Entry"] --> publish["Publish in memory"]
    publish --> files["Write files"]
    files --> sync["Sync files"]
    sync --> marker["Store the root"]
    marker --> collect["Collect"]
```

- A reply needs a synced majority and a root published in memory. For ordinary
  mutations in a stable group, both followers can supply that majority while the
  leader's log sync runs.
- The [owner](owner.rs) keeps a bounded backlog readable by Raft.
  In a stable three-voter group, the next mutation can use each applied result.
  The leader batches successors while each local write runs. It counts its
  own copy and advances Raft's applied cursor after checking the synced run.
- Checkpointing can compact a covered durable root while newer writes apply.
- After a crash, a voter replays its retained log and catches up from the other voters.

With `Extents` images, ordinary writes are read from their log entries at first. One
later write stores the files of every entry since the last root, after five seconds or
sooner when much is waiting. `RaftRuntimeOptions::root_seal_interval_ms` changes the
time, and zero turns this off.

Other entries write their files before they are published: enrollments, control entries,
a cell's first image, and every entry of a `Materialized` namespace.

| Step | Code |
| --- | --- |
| Publish without files | [deferred.rs](apply/deferred.rs), [pending.rs](pending.rs) |
| Write images and pages | [apply](apply/mod.rs), [page_store](page_store/mod.rs) |
| Build the tree | [manifest.rs](manifest.rs), [root.rs](root.rs) |
| Order, commit and publish | [owner.rs](owner.rs), [runtime](runtime/mod.rs) |
| Keep files that are in use | [pins.rs](pins.rs), [retention.rs](retention.rs), [reclaim.rs](reclaim.rs) |

## Compare two voters

An operator handle shows what a voter has applied. Two voters at the same position must
report the same root, so a test can compare whole groups at once:

```rust
let a = RaftCellsOperator::new(&node_a).group(history)?.observe(timeout).await?;
let b = RaftCellsOperator::new(&node_b).group(history)?.observe(timeout).await?;
assert_eq!(a.manifest_position, b.manifest_position);
assert_eq!(a.manifest_root, b.manifest_root); // The same data in every cell.
```

Wait until both voters have applied the last write. `status.applied` can be ahead of
`manifest_position`, because some log entries change no cell.

## Rules to keep

| Rule | Reason |
| --- | --- |
| Store a root only after its files are synced | The engine must never name a missing file |
| A root is data, never permission | Having the bytes proves neither leadership nor a commit |
| Do not stage two commands for one cell | The second one would run on state that may never commit |
| Pin a root before you read, stream or archive it | Collection deletes every file without a pin |
| After an uncertain engine write, keep both versions | Only a restart can tell which one the engine stored |
| Skip quiet cells with the due-time hints, then check the image | A hint selects work. It does not allow it |
| Check range, cell identity and leadership in the group | A route in a cache or directory can be old |
| Never reuse a group, cell or member identity | Late messages would reach the wrong owner |

## Module map

| Area | Start here |
| --- | --- |
| One group's state machine | [owner.rs](owner.rs), [log_admission.rs](log_admission.rs), [log_retention.rs](log_retention.rs) |
| All groups of a node | [runtime](runtime/mod.rs), [controller](controller/mod.rs) |
| Handles for namespaces and cells | [host](host/mod.rs) |
| Route and run calls | [dispatch](dispatch/mod.rs) |
| Fresh reads | [read_authority.rs](read_authority.rs), [read_lease.rs](read_lease.rs) |
| Ranges, splits and merges | [directory](directory/mod.rs), [partition.rs](partition.rs) |
| First use of a cell | [enrollment.rs](enrollment.rs), [enrollment_apply.rs](enrollment_apply.rs) |
| Voter changes | [membership.rs](membership.rs), [member_reclaim.rs](member_reclaim.rs) |
| Copies for slow or new voters | [checkpoint](checkpoint/mod.rs) |
| Object-store copies | [archive](archive/mod.rs), [archive ownership](archive/ownership/mod.rs), [archive_compaction.rs](archive_compaction.rs) |
| Large values outside SQLite | [payload](payload/mod.rs) |
| Alarms and other due work | [effect_index.rs](effect_index.rs) |
| Parking | [hibernate.rs](hibernate.rs), [park_certificate.rs](park_certificate.rs) |
| Restore after a lost majority | [recovery](recovery/mod.rs), [directory/recovery](directory/recovery/mod.rs), [disaster.rs](disaster.rs) |

## Test a change

```sh
cargo nextest run -p cellar-main --all-features --locked --lib raft::cell_groups
cargo nextest run -p cellar-main --all-features --locked --test-threads=1 \
  --test native_cell_groups_contracts --test native_cell_groups_storage
```

Other targets start with `native_cell_groups_` and name their subject, such as `reads`,
`snapshot`, `split_merge`, `archive`, `hibernate` or `faults`. Their shared fixtures are
in [`tests/support`](../../../tests/support) and start three voters with real files and
connections.
