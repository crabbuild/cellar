<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Recovery and backup

Know what each failure can lose, what Cellule repairs by itself, and what only a
backup can bring back.

| What failed | Writes you can lose | What to do |
| --- | --- | --- |
| One node, or its disk | None | Start a replacement. The other nodes recover its log and take its cells |
| Every node, but the disks survive | None | Start the same nodes with the same names and directories |
| Every node and every disk | None with `CELLULE_DURABILITY=bucket`. Otherwise, writes not uploaded yet | Start new nodes. See [a blocked recovery](#when-recovery-is-blocked) |
| An owner and all of its followers, within moments | Writes not uploaded yet | Keep every disk. See [a blocked recovery](#when-recovery-is-blocked) |
| The object store, for a while | None | Fix it. Nodes that outlive their lease stop, so restart them |
| The object store's data | Everything since your last backup | [Restore](#restore-a-backup) |
| A bug or a person deletes data | Everything that was deleted | [Restore](#restore-a-backup) beside production, and copy the data back |

"Lose" means losing a write that a client was told had succeeded. A client that got
no answer must reconcile by command ID in every case.

## How nodes recover each other

![A starting node validates and locks its directory, inspects the predecessor, recovers the prior log, installs its own authority, then serves cell restores and verifies readiness. If recovery is incomplete, the predecessor's records are preserved.](diagrams/recovery-flow.svg)

Nobody has to start this. When a node's lease expires, a peer or the restarted node:

1. Claims the dead node's log, so that only one node recovers it.
2. Asks each follower to seal its copy, which shuts the old owner out.
3. Uploads every acknowledged write that the bucket does not hold yet.
4. Marks the log as sealed. Only then can another node claim the cells.

Expect a pause for the affected cells: the lease must expire first, and then the log
must be read. [Fleet durability](design/fleet-durability.md) explains why this order
is safe.

**Never delete** leases, logs or ownership records because a node looks dead.
Recovery needs them, and so do later recoveries.

## When recovery is blocked

If every copy of some acknowledged writes is gone, Cellule stops instead of guessing.
The affected cells stay unavailable, and the bucket holds a record that says so:

```sh
aws s3 ls --recursive s3://cells/production/log/ | grep 'loss.json'
```

```json
{
  "leader": "node-a/...",
  "ensemble": ["node-b", "node-c"],
  "recovery_blocked": true,
  "note": "no complete true witness is available; acknowledged writes may be missing and recovery must not seal this log"
}
```

1. Stop any cleanup or replacement that could erase a disk.
2. Start a node from `ensemble` again, with **its original disk and name**. One
   complete copy is enough.
3. Wait. Recovery tries again by itself and continues when it finds the copy.

Cellule has no option to accept the loss and go on. If no copy exists any more,
restore your last backup into a new prefix.

## Back up a fleet

Cellule has no backup command and no point-in-time restore. Copy the whole bucket
prefix while the fleet is stopped:

```sh
# 1. Stop every node, and let each one keep its cells.
for node in 10.0.1.11 10.0.2.11 10.0.3.11; do
  curl -X POST "http://$node:8081/shutdown?handoff=preserve"
done

# 2. Test every shutdown report before you go on.

# 3. Copy everything under the prefix.
aws s3 sync s3://cells/production "s3://cells-backup/$BACKUP_ID"

# 4. Start the same nodes again.
```

Step 2 matters. Only a
[graceful report](17-operations.md#read-the-shutdown-report) with
`clean_reload_prepared` proves that the bucket holds every acknowledged write.

Copy the whole prefix, because its parts depend on each other:

| Under the prefix | Holds |
| --- | --- |
| `cells/` | The history of every cell, and who owns it |
| `log/`, `nodes/` | Writes on their way to a cell's history, and node leases |
| `blob/` | Objects that your application stored through Blob |
| `deploy/` | Application packages and the deployed version |
| `fleet/` | The key that nodes use to sign requests, and records of protected commands |

Keep these with the copy: your configuration, the executable, and the node names.

| Do not | Because |
| --- | --- |
| Copy a running fleet and call it a backup | Object-store copies are not atomic. A cell can arrive without its newest history, or with a gap that no restore accepts |
| Copy SQLite files from a live node | They are not consistent across files, and the owner can change |
| Let a lifecycle rule expire objects under the prefix | Cellule cannot tell that they are gone until it needs them. A rule may abort unfinished uploads |
| Leave the copy open to more people than production | It holds customer data and the signing key |

For a project that you run with `cellule dev`, stop it and copy its whole `.cellule`
directory. The database there has sidecar files that can hold recent writes.

## Restore a backup

Restore into a **new** bucket or prefix, never over the one in use:

```sh
aws s3 sync "s3://cells-backup/$BACKUP_ID" s3://cells-restore/drill
CELLULE_NODE=restore-a ./my-app \
  --bucket s3://cells-restore/drill \
  --data-dir /var/lib/cellule-restore \
  --listen 127.0.0.1:8080
```

- **Cut off the outside world first.** A restored fleet runs overdue alarms, queue
  jobs and event deliveries at once, with whatever credentials you give it.
- **Keep it away from production.** It holds the production signing key, so run it on
  a network that cannot reach production nodes.
- Use the same executable version, with new node names and empty directories.
- If an ownership record is missing but the cell has history, Cellule refuses to start
  that cell. Restore the record. Never delete the history to get past this.

To replace production, stop the old fleet for good, then point clients and nodes to
the restored prefix.

## What the bucket keeps

Every write adds to a cell's history in the bucket, and the owner merges that history
as it grows. However long a cell stays busy, a restore reads about 16 merged files at
most, and the writes since the last merge.

```text
 newest writes   ▪▪▪▪▪▪▪▪▪▪▪▪   ──merge──▶   ■
 merged files    ■■■■■■■■■■■■   ──merge──▶   ███   the same data, once
                 └── replaced: deleted one to three minutes later
```

| History | Kept |
| --- | --- |
| Files that a restore needs now | Always |
| Files that a merge replaced | One to three minutes, so that a reader can finish. `CELLULE_LTX_DELETE_REPLACED=0` keeps them |
| Files of earlier owners | Forever. `CELLULE_LTX_RETENTION_SECS` sets a limit. Try `cellule cell gc --dry-run` first |

- A node deletes a file only after it found a larger one with the same data in the
  bucket. Right before that, it checks that it still owns the cell.
- A crash can leave replaced files behind. The next owner does not read them, and they
  count as files of an earlier owner.
- Merging copies data in the background, up to about five extra bytes for each byte that
  a cell uploads. A database that only grows costs more after many millions of writes.

| Set up the bucket so that | Because |
| --- | --- |
| Nodes may delete objects under `cells/` | Without that right every file stays, and each busy cell logs a warning every five minutes |
| A lifecycle rule aborts unfinished multipart uploads after a few days | A crash can leave part of an upload. Stores bill it, but do not list it |
| A rule removes old versions, if bucket versioning is on | The store keeps each deleted file as an old version |

## Practice it

Start with a drill on your own machine. It kills a cell's owner and lets a second
node take over:

```sh
cargo build --locked -p cellule --bin cellule --bin cellule-native-examples
python3 examples/repository/recovery.py --cellule target/debug/cellule \
  --binary target/debug/cellule-native-examples
```

```text
PASS repository activity and command receipt survived owner kill and bucket recovery
```

Then rehearse a full restore, and write down two numbers: how long it took, and how
much was missing.

1. Note the IDs of the last commands that clients saw succeed.
2. Restore the latest backup into an empty prefix, on an isolated network.
3. Compare the number of cells with `cellule cell list --all --json`.
4. Read business data through the application, not from the files.
5. Look up the commands from step 1. The newest one present shows how much you lose.
6. Write new data, stop cleanly, start again and read it back.
7. Stop the clock only now. Process start is not recovery.

Repeat after every change of store, topology or version. Use the
[incident template](templates/incident-record.md) for the record.

| To practice | Use |
| --- | --- |
| A killed, isolated or partitioned node | [`faults.py`](../tools/perf/README.md#inject-faults) |
| The loss of every Raft voter | [Raft disaster drill](../tools/perf/recovery.md) |

## Limits

- A backup restores every cell to the moment of the copy. You cannot pick a time for
  one cell.
- Each node judges lease expiry with its own clock, so keep clocks synchronized.
- Files of earlier owners stay forever unless you set a
  [limit](#what-the-bucket-keeps).
- Raft cell groups have [their own recovery](design/multi-raft/recovery.md), which
  needs proof that the old voters can never return.

| Concern | Source |
| --- | --- |
| Log recovery and sealing | [durability/log](../crates/cellule/durability/log/mod.rs) |
| Ownership, leases and claims | [ownership.rs](../crates/cellule/fleet/ownership.rs) |
| Cell history format | [LTX format](../crates/cellule-ltx/reference/ltx-format.md) |
| Merging and deleting history | [rules](../crates/cellule-logic/history.rs), [work](../crates/cellule/durability/replication/history.rs) |
