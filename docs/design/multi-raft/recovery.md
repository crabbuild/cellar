<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Recovery of cell groups

Purpose: Know which losses a cell group repairs by itself, and how to restore it when the majority is gone for good.

Status: **Experimental** · [Usage](#restore-a-group) · [Example](../../../tools/perf/recovery.md) · [Code](../../../crates/cellule/durability/raft/cell_groups/recovery/mod.rs)

A [cell group](cell-groups.md) keeps three voters. While two of them have their disks, no
acknowledged write is missing, and the group needs little help:

| You lost | The group | You |
| --- | --- | --- |
| One voter's process | Continues. The voter replays its log when it returns | Restart it |
| One voter for a long time | Continues, then sends the voter a snapshot of what it missed | Restart it |
| One voter's disk | Continues with two voters, so it cannot lose another | [Replace the node](fleet-operations.md). The new voter gets a new identity |
| Two processes, with both disks intact | Refuses writes and fresh reads | Restart one of them, on its own disk |
| Two or three disks | Is lost | Restore it from its archive, as described below |

**Never delete a voter's disk because the node looks dead.** While two disks exist,
restarting their nodes brings back every write.

When a new learner receives a checkpoint from the archive, it downloads a
bounded window of objects and applies them in order. A timed-out payload read
can retry once within the same deadline. The source still has to authorize
installation of the complete, verified checkpoint.

## What the archive holds

Each group copies its state to the object store in the background: a full checkpoint,
then the log entries after it. The archive does not vote, and it trails the voters:

```text
 log entry         1 ─────────────────── 480 ─────────── 530
                                          │               │
 voters' disks     ███████████████████████████████████████   acknowledged at Quorum
 archive           ████████████████████████                  acknowledged at S3
                                           └─ lost if all ─┘
                                              disks are lost
```

- **A write acknowledged at `S3` is always in the archive.** The reply waits for a
  complete copy that a node has read back and checked.
- **A write acknowledged at `Quorum` may be newer than the archive.** Only the voters'
  disks protect it until the archive catches up. A busy group is copied about every ten
  seconds, and sooner when its log fills. `CellGroupArchiveLimits::background_interval_ms`
  sets the pause: a shorter one loses less, and costs more requests.
- **A voter keeps its log until the archive covers it.** A slow object store therefore
  fills the log, and at its limit new writes fail with `Overloaded`.

Turn the archive on with `RaftCellsConfig::shared.archive`. Without one, a lost majority
means lost data. Size `shared.checkpoints` for every replica on the node with
`CellGroupCheckpointLimits::fit_waiting_cuts`. In a smaller pool, busy groups keep their
log for longer. Watch these gauges on every node:

| Metric | Act when |
| --- | --- |
| `cellule_raft_groups_archive_unconfirmed` | It stays above zero. This node has not seen a usable archive for some group |
| `cellule_raft_groups_max_archive_lag_entries` | It grows. It shows how many entries you could lose |
| `cellule_raft_groups_archive_pending` | It never returns to zero |

## Restore a group

A restore starts a **new** group from the archive. The old group must first be stopped
forever, because an old majority that wakes up later would accept writes as well.

```mermaid
flowchart TD
    hold["1. Hold one archive, and check every object in it"] --> request["2. Save the recovery request"]
    request --> fence["3. Fence: your platform proves that no old voter can ever run again"]
    fence --> seed["4. Copy the data to new voters on empty disks"]
    seed --> publish["5. Point the directory at the new group"]
    publish --> activate["6. A majority of new voters commits the start"]
    activate --> serve["7. Serve, and retire the old group"]
```

Cellule does every step but the third. Nothing serves before step 6, and nothing can be
undone after step 3. After a failure or a lost reply, repeat the same request: it
continues where it stopped, and it never picks another archive.

### Prove the fence

Only your platform knows every place where an old voter could start. It must stop all of
them, take away their permission to start again, and then sign a receipt:

```rust
use cellule::raft::hosting::CellGroupPermanentFenceAuthority;

// In your platform's controller, after every old voter is stopped for good:
let mut receipt = vec![1]; // Receipt format.
receipt.extend_from_slice(&request_digest); // This recovery and no other.
receipt.extend_from_slice(&inventory_digest); // SHA-256 of the list of what you stopped.
let mut message = CellGroupPermanentFenceAuthority::PURPOSE.to_vec();
message.extend_from_slice(&receipt);
receipt.extend_from_slice(&controller_key.sign(&message).to_bytes()); // Ed25519.

// In the program that runs the recovery, with a public key that you already trust:
let authority = CellGroupPermanentFenceAuthority::new(controller_public_key)?
    .with_certificate(receipt)?;
```

| Not a proof | Why |
| --- | --- |
| The node does not answer | A network fault looks the same |
| A long time has passed | A paused machine continues where it stopped |
| The container is not listed | Another scheduler may still own it |
| A flag that an operator sets | Nobody checked anything |

Include voters that were replaced or removed earlier, if they could still start. Keep
the signing key away from the voters and from the object store.

### Run the steps

Cellule has no command for this. You write a small operator program with the recovery
interfaces, and a tested one exists for each kind of namespace:

| | Static namespace | Namespace in a fleet catalog |
| --- | --- | --- |
| Choose the archive | `prepare_group_recovery` | `admit_stable_recovery`, then a hold for each group |
| Fence | `fence_group_recovery` | `fence_transition_recovery` |
| Fill the new voters | `seed_group_recovery` | `seed_managed_recovery_range` |
| Publish | `publish_group_recovery` | `publish_transition_recovery` |
| Start serving | Start the nodes with `RaftCellsServices::recovery` | `release_transition_recovery_serving` |
| Complete program | [recovery.rs](../../../tools/multi-raft/node/recovery.rs) | [managed_recovery.rs](../../../tools/multi-raft/node/managed_recovery.rs) |

Both can also restore a group that was lost in the middle of a split. Practice first:
the [disaster drills](../../../tools/perf/recovery.md) destroy every voter and restore
the data on your own machine.

## What changes for clients

| Item | After a restore |
| --- | --- |
| Data, files, alarms | As they were in the archive |
| Receipts | Kept. A repeated command returns its stored result |
| Version tokens | Refused. Read again without one |
| Undelivered outbox events | Kept, but their lane stops and reports `requires_reconciliation`. The receiver may already have processed them, so you decide |
| Other groups | Unchanged. Each group has its own archive and its own point in time |

## Guarantees

| Concern | Behavior |
| --- | --- |
| Acknowledged at `S3` | The restored group has it. |
| Damaged or incomplete archive | The recovery refuses before it asks for the fence. |
| Missing or wrong receipt | Nothing is published, and nothing serves. |
| An old voter that starts again | The catalog refuses it, also on a new, empty disk. |
| The same recovery, sent twice | One new group. |

## Limits

- The recovery interfaces are not stable. Those for static namespaces are in
  `cellule::raft::verification`.
- A static namespace that was restored can never join a fleet catalog.
- A restore covers whole groups. You cannot restore one cell, or choose a time.
- The archive is in your bucket. [Back up the bucket](../../18-recovery-backup.md) too.
- Automatic repair of one lost node is off by default, and needs your platform to prove
  that the old node is stopped. See [fleet operations](fleet-operations.md#limits).

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Ask for proof, not for a timeout | A voter can sleep longer than any timeout and then accept writes | Waiting for a lease to expire |
| Give the new group new identities | Late messages, tokens and disks of the old group no longer match | Restarting the old group from the archive |
| Choose the archive before the fence | A retry then restores the same state | Always taking the newest archive |
| Use only the archive, even if one voter survives | One voter cannot prove that it has the newest writes | Promoting the last voter |

## Code map

| Concern | Source |
| --- | --- |
| Archives, holds and their cleanup | [cell_groups/archive](../../../crates/cellule/durability/raft/cell_groups/archive/mod.rs) |
| Checkpoints and snapshots for voters | [cell_groups/checkpoint](../../../crates/cellule/durability/raft/cell_groups/checkpoint/mod.rs) |
| Request, fence and publication | [directory/recovery](../../../crates/cellule/durability/raft/cell_groups/directory/recovery/mod.rs) |
| Signed fence receipts | [disaster.rs](../../../crates/cellule/durability/raft/cell_groups/disaster.rs) |
| Recovery in a fleet | [stable_recovery.rs](../../../crates/cellule/fleet/management/raft/stable_recovery.rs), [transition_verify.rs](../../../crates/cellule/fleet/management/raft/transition_verify.rs) |
| Repair of one lost node | [service/recovery.rs](../../../crates/cellule/durability/raft/fleet_catalog/resources/execution/service/recovery.rs) |
| Cells that have a Raft group of their own | [disaster.rs](../../../crates/cellule/durability/raft/disaster.rs), [retention](../../../crates/cellule/durability/raft/archive/retention/README.md) |
