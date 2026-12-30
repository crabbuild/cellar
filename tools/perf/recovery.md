<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Raft disaster recovery drill

Destroy every voter of a small Raft deployment, rebuild it from the object store,
and check that nothing acknowledged at S3 durability is missing.

[All performance tools](README.md) · [Recovery design](../../docs/design/multi-raft/recovery.md) · [Recovery and backup guide](../../docs/18-recovery-backup.md) · [Code](raft_disaster.py)

```mermaid
sequenceDiagram
    participant D as Drill controller
    participant V as Three voters
    participant S as Object store
    participant N as Three new voters
    D->>V: Commands at S3 durability
    V->>S: Archive, then acknowledge
    D->>S: Choose a recovery point for each cell
    Note over D: Recovery without a valid fence is refused
    D->>V: Kill the voters and delete their disks
    D->>S: Publish the signed fence and the new history
    D->>N: Start on empty disks
    S-->>N: Restore every cell
    D->>N: Compare state and receipts, then write again
    D->>V: Start an old identity
    V-->>D: Exit as fenced
```

The fence is a signed statement that no old voter can ever run again. Here the
drill signs it, because the drill started every voter and deleted every disk. In
production, your platform has to give the same proof.

## Run it

**The drill deletes voter containers and volumes for good.** It touches only the
ones that it created, and checks each ID and label first. Use a disposable VM.

Prepare the [Raft VM and image](raft.md#prepare-the-vm-and-the-image). You also
need OpenSSL 3 first on your `PATH`, because macOS ships LibreSSL.

```sh
image=$(docker --context colima-cellule-multi-raft image inspect \
  cellule-raft-perf:my-checkout --format '{{.Id}}')
python3 tools/perf/raft_disaster.py --context colima-cellule-multi-raft \
  --image "$image" --output "$HOME/cellule-drills/disaster-1"
```

| Option | Meaning |
| --- | --- |
| `--cells` | Cells to write, archive and restore, up to 24 |
| `--output` | A new directory, on a path that the VM shares |
| `--port-base` | First of four local ports |

## Read the result

`report.json` says `"completed": true` only when every check held and every process
stopped cleanly:

| Check | Required outcome |
| --- | --- |
| Acknowledged state | All three new voters return it for every cell |
| A repeated command | Returns its original receipt and changes nothing |
| A version token from the old history | Refused |
| A missing or forged fence | Recovery is refused |
| The same recovery, sent twice | Accepted once, with no second history |
| An old node identity on a new disk | Cannot start |
| New writes, then a restart on the new disks | Succeed |

`restore_to_verified_seconds` is a timing from one machine. It is not a recovery
time objective.

## Limits

- The drill writes at S3 durability. When every voter disk is lost, you can also
  lose writes that only a quorum acknowledged.
- Each cell is restored on its own. The drill does not restore several cells to one
  common point in time.
- Voters and store share one VM, so independent hosts and Amazon S3 stay untested.

## Other drills

| To check | Use |
| --- | --- |
| One Raft group with several cells, also with facets | [`group_disaster.py`](../multi-raft/README.md) |
| A managed fleet that loses every voter during a split | [`managed_group_transition.py`](../multi-raft/README.md) |
| Groups that split, in every stage of publication | [`rustfs_disaster` campaign](cell_groups.md) |
| A store that stops answering | [`raft_run.py --scenario s3-recovery`](raft.md#hold-an-arrival-rate) |
| Nodes that lose their leases while the store is away | `baseline_run.py --mode bucket --scenario s3-fenced-recovery`, with [this fault profile](store_fenced_recovery_profile.json) |
| Bucket and Fleet nodes that lose processes and disks | [`faults.py`](README.md#inject-faults) |
| A complete application, restored from its bucket | [`fleetcare.py`](fleetcare.md) |
| Amazon S3 instead of a local store | [EC2 counter](../../examples/ec2-counter/README.md) |
| Recovery without Docker | [Recovery tests](../cellule-recovery-tests/README.md) |

## Clean up

On exit the drill stops its containers. It keeps the new volumes, the store and the
logs. Their names start with `cellule-dr-<run id>`, and they carry the label
`io.cellule.dr.run=<run id>`. Delete them with the
[clean-up commands](README.md#clean-up).

The run directory holds `controller-key.pem` and the generated credentials in
`config/`. Never publish them.
