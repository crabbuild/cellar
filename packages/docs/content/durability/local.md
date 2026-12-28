# Local development storage

Restart a local counter to see what stays on disk and what a second machine would need to recover it.

The local store lives on the development machine.

## Run a restart check

From a checkout with the [quickstart prerequisites](../../../../docs/02-quickstart.md), start the example.

```sh
cargo run -p cellar-main --bin cellar --locked -- dev examples/native-counter/project.json
```

In another terminal, increment alpha once. Read both names and keep the observed values.

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/alpha
curl -sS http://127.0.0.1:9876/counters/beta
```

On fresh state, `alpha` returns 1 and `beta` returns 0.

Restart with the same project. Read `alpha` again with GET to leave the count unchanged.

```sh
curl -sS http://127.0.0.1:9876/counters/alpha
```

## Preserve local state

Keep the project's entire `.cellar` directory. Committed objects may live in WAL sidecars. For an offline copy, first stop every client. The CLI's `--clean` option deliberately resets local state. It has no place in the restart check.

Local persistence cannot establish disk-loss tolerance. Compare [Bucket](bucket.md) and [Fleet](fleet.md) before selecting a deployment.

## Turn the restart check into an assertion

Use this client while the sample is running. Choose a unique name on every invocation and compare the value before and after a preserving restart. The script pauses so you can stop the host in its own terminal, run the same command again and wait for readiness.

```python
import json
from urllib.request import Request, urlopen
from uuid import uuid4

root = "http://127.0.0.1:9876/counters/"
name = "test-" + uuid4().hex

def count(cell, method="GET"):
    with urlopen(Request(root + cell, method=method), timeout=10) as response:
        return json.load(response)["count"]

print("Testing", name)
assert count(name) == 0
assert count(name, "POST") == 1
assert count(name + "-neighbor") == 0
input("Restart the host, wait for ready, then press Enter ")
assert count(name) == 1
assert count(name + "-neighbor") == 0
print("Restart preserved both cell boundaries")
```

The script performs one mutation. A timeout stops the test. Use the printed name for a GET to inspect its state before deciding what happened. The native counter lacks a receipt ledger, so the client deliberately does not retry the POST.

## Choose the next drill

| Requirement | What to test next |
| --- | --- |
| Recover after deleting a process | Reopen the same project directory and verify the previous counts |
| Recover after losing a data disk | Use [Bucket](bucket.md) and restore a verified history on separate storage |
| Continue after an owner disappears with uploads behind | Exercise [Fleet](fleet.md) predecessor recovery |
| Reconcile a command after a leader changes | Use a registered Raft command and [Quorum](quorum.md) receipts |

Local testing demonstrates isolation, code paths and retained state. For backup qualification, record the last acknowledged operation, restore into a different directory and compare the recovered history before permitting traffic.
