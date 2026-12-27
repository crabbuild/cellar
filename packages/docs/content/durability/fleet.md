# Fleet durability

See how a Fleet owner can prove a write from durable follower logs while the bucket upload is still pending.

The exact replica policy and disk placement determine what failures the deployment can tolerate.

## Follow a write

The actor routes a command to the current owner. SQLite produces an update, which the runtime captures in LTX. The configured follower path persists the required log position. If peer proof is unavailable, the bucket path can supply proof. Releasing success still requires current authority.

## Replace an owner

Before installing a replacement lease, the node must recover the required predecessor log. A follower can hold the only remaining witness to an acknowledged update. Expiry alone cannot authorize discarding that history. Without sufficient evidence, recovery must refuse admission.

## Plan the drill

Run the [distributed fleet example](../../../../examples/distributed-fleet/README.md) with isolated data. Keep a client ledger, stop an owner, check the preserved acknowledged values and test new writes after handoff. Repeat with delayed storage. A three-node exercise on one machine tests process behavior only.

Fleet peer proof follows the log policy. Majority calculations belong to [Raft Quorum](quorum.md).

[Topology](../../../../docs/13-fleet-topology.md) · [Operator runbooks](../../../../docs/17-operations.md) · [Backup policy](../../../../docs/18-recovery-backup.md)

## Trace an acknowledged suffix

Consider a cell with a bucket snapshot through position 40. Its owner commits 41 and 42. The configured follower ensemble durably records both positions while upload is still behind. Success for 42 can leave once the required proof and activation checks hold. A restore from the snapshot alone would silently lose two acknowledged writes.

1. Record the predecessor identity, log position and ownership epoch for the recovery attempt.
2. Locate proof covering the acknowledged suffix. An unreachable follower may still hold the required history.
3. Complete the protocol’s sealing and recovery work before admitting a successor. A partial witness keeps admission closed.
4. Compare the recovered business state with the client ledger. Reconcile uncertain operations by ID before submitting new ones.

The Fencing tab shows why the ordinary gate behaves differently for a follower proof. Sealing a member during takeover prevents the prior owner from satisfying the required follower acknowledgements. When the runtime instead uses a bucket proof, it must verify ownership before releasing the response.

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
