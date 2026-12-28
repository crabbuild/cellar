# Fleet durability

See how a Fleet owner can prove a write from durable follower logs while the bucket upload is still pending.

The exact replica policy and disk placement determine what failures the deployment can tolerate.

## Follow a write

SQLite commits locally. Cellar captures the changes in LTX and tracks the required log position.

```mermaid
flowchart TD
  A[Owner log] --> B[Installed followers]
  A --> C[Bucket upload]
  B -->|All required disks synced| D[Peer proof]
  C -->|Position covered| E[Verify owner and epoch]
  E -->|Match| F[Bucket proof]
  E -->|Mismatch| G[Withhold success]
```

Either proof can satisfy durability. The owner still needs authority to reply. The bucket upload continues even after a follower-backed reply.

## Replace an owner

Recover the predecessor log before installing the replacement lease. A follower may hold the last copy of an acknowledged update.

If history is missing, refuse admission even after the old lease expires.

## Plan the drill

Use isolated data with the [distributed fleet example](../../../../examples/distributed-fleet/README.md).

1. Record every acknowledged value in a client ledger.
2. Stop the owner and compare recovered values with that ledger.
3. Submit a new write after handoff. Repeat with delayed storage.

A single machine tests process failures only. Fleet follows its log policy. [Raft Quorum](quorum.md) uses a majority.

[Topology](../../../../docs/13-fleet-topology.md) · [Operator runbooks](../../../../docs/17-operations.md) · [Backup policy](../../../../docs/18-recovery-backup.md)

## Trace an acknowledged suffix

Consider a cell with a bucket snapshot through position 40. Its owner commits 41 and 42. The configured follower ensemble durably records both positions while upload is still behind. Success for 42 can leave once the required proof and activation checks hold. A restore from the snapshot alone would silently lose two acknowledged writes.

1. Record the predecessor identity, log position and ownership epoch for the recovery attempt.
2. Locate proof covering the acknowledged suffix. An unreachable follower may still hold the required history.
3. Complete the protocol’s sealing and recovery work before admitting a successor. A partial witness keeps admission closed.
4. Compare the recovered business state with the client ledger. Reconcile uncertain operations by ID before submitting new ones.

The [fencing check](https://cellule.dev/docs/durability/fleet/#example-code-1) shows why the ordinary gate behaves differently for a follower proof. Sealing a member during takeover prevents the prior owner from satisfying the required follower acknowledgements. When the runtime instead uses a bucket proof, it must verify ownership before releasing the response.

## Compare both paths on one machine

The [public process acceptance test](../../../../crates/cellar/tests/native_cell_groups_public.rs) runs the same native counter contract once with Bucket and once with Fleet. Use cargo-nextest and the checked-in Rust toolchain.

```sh
cargo nextest run --locked -p cellar-main \
  --test native_cell_groups_public \
  -E 'test(=feature_off_fleet_contract_unchanged)' \
  --test-threads=1
```

For a larger test, follow the setup for [the distributed fleet](../../../../examples/distributed-fleet/README.md). That harness uses disposable disks and deliberately interrupts nodes. After it finishes, run this check from the project root against the generated results.

```python
import json
from pathlib import Path

root = Path(".cellar/fleet-example")
report = json.loads((root / "results.json").read_text())
assert report["completed"], "run did not complete"
assert not report["failures"], report["failures"]
assert report["recovery"], "missing recovery observations"
assert report["shutdown_outcomes"], "missing shutdown evidence"
print(len(report["recovery"]), "recovery checks recorded")
```

### Evaluate the failure domain

A follower in another process on the same disk protects against fewer failures than a follower on an independently powered host. Record where the acknowledgement was obtained and which durable copies remain after removing a node.

If the required history is missing, retain the disks, node logs and ownership evidence. Do not create a fresh owner for the existing business identity.
