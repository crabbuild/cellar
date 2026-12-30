<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Compare primitives on three nodes

Measure SQL, KV, Queue and your own cell methods on three small nodes, under each
durability mode, with the same client and the same requests.

[All performance tools](README.md) · [Primitives in one process](primitives.md) · [Choose durability](../../docs/design/fleet-durability.md) · [Code](primitive_compare.py)

```text
                    ┌──► node 1 ◄─┐
 client ── HTTP ────┼──► node 2 ◄─┼── Raft, Fleet or bucket ──► RustFS
                    └──► node 3 ◄─┘
      each box is a container with its own CPUs, memory limit and no swap
```

Use it before and after a change, or to see what a stronger write guarantee costs.

## Run it

The default limits need a VM with five CPUs and 13 GiB. The
[Raft VM](raft.md#prepare-the-vm-and-the-image) is large enough.

Node leases expire on the wall clock. If the VM's journal shows Colima's agent
correcting a drift of several seconds again and again, the guest's own time
service is fighting it and Fleet nodes fence themselves. Run
`sudo timedatectl set-ntp false` in the VM before you measure.

```sh
docker --context colima-cellule-multi-raft build -f tools/perf/primitive_compare.Dockerfile \
  --build-arg TARGET_CACHE_ID=cellule-my-checkout-compare \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
  -t cellule-compare:my-checkout .
image=$(docker --context colima-cellule-multi-raft image inspect \
  cellule-compare:my-checkout --format '{{.Id}}')
mkdir -p "$HOME/cellule-compare"
python3 tools/perf/primitive_compare.py --context colima-cellule-multi-raft \
  --image "$image" --output "$HOME/cellule-compare/run-1"
```

Always pass `--context`. For a first try, add
`--families kv --modes raft-quorum --seconds 5 --repetitions 1 --concurrency 4`.

You may measure uncommitted changes: the run saves them as `source.patch`. The image
must still match your checkout, and the sources must not change during the run.

## Choose what to compare

| `--modes` | A write succeeds when |
| --- | --- |
| `raft-quorum` | Two of three voters hold it |
| `raft-s3` | A quorum and the object store hold it |
| `fleet` | Every installed follower, or the bucket, holds it |
| `bucket` | The bucket holds it |

The guarantees differ, so a ratio between two modes is a price, not a score.

| `--families` | Windows |
| --- | --- |
| `sql`, `kv` | Write, read, and a mixed history that must be linearizable |
| `queue` | Enqueue batches of eight, then drain and check every message |
| `cell` | Write, read, and one alarm for each cell |
| `fs`, `blob`, `fetch`, `workflow` | Raft modes only. Not in the default set. |

| Option | Meaning |
| --- | --- |
| `--concurrency` | Clients in each window, at most 64. Every client waits for its reply. |
| `--node-cpus`, `--node-memory-gib` | Limits of one node |
| `--store-memory-gib` | Memory of the store, 4 GiB by default. Below that, RustFS can run out within a Fleet case. |
| `--store-requests` | Count the S3 requests that reach the store in each window. Needs one more CPU. |
| `--cells`, `--cells-per-group` | Raft population and group width. `queue` needs an even number of cells. |
| `--data-mounts` | Four empty directories on separate disks, for the three nodes and the store. One case only. |
| `--raft-write-metrics`, `--lease-trace`, `--trace` | Extra evidence from Raft nodes |

`--help` lists the engine settings that you can override for an experiment, such as
`--sql-workers` or `--root-seal-interval-ms`. Change one at a time, and keep an unchanged run beside it.

## Read the result

This prints one line for each window:

```sh
python3 - "$HOME/cellule-compare/run-1/run.json" <<'PY'
import json, sys

for case in json.load(open(sys.argv[1]))["cases"]:
    for row in case.get("windows", []):
        print(case["family"], case["mode"], case["status"], row["phase"], row["concurrency"],
              f"{row['requests_per_second']:.0f}/s")
PY
```

| Field in `run.json` | Meaning |
| --- | --- |
| `status` | `PASSED` only when every case passed |
| `purpose` | `measurement` needs at least 30 seconds and two repetitions. Do not quote a `smoke` or `diagnostic` run. |
| `windows` | Rates and latencies. Raw samples are in each case's `windows.json`. |
| `store_requests.windows` | With `--store-requests`: each window's requests, per 1,000 operations and by method and store area. Each case's `store-requests.tsv` keeps the samples. |

How the client treats a failed write decides whether a run counts:

| Reply | Client |
| --- | --- |
| Refused before it entered the cell | Sends the same write again, and reports the refusals separately |
| Anything else, including no reply | Stops that worker and fails the window. The write may have committed, so it never sends a new one in its place. |

Every acknowledged write is read back. In Raft modes, all three voters must also
reach the same position and the same data after each window. Running out of memory,
a restart or an unclean exit fails the case.

## Limits

- One VM and one local store: no independent hosts and no Amazon S3.
- A closed loop: clients slow down with the server, so latency under a fixed
  arrival rate stays unknown. Use [`raft_run.py`](raft.md#hold-an-arrival-rate).
- No crash, partition or long soak.

## Clean up

After each case, the runner stops its containers and removes the network. It keeps
the containers and volumes. Their names start with `cellule-pc-<run id>`, and they
carry the label `io.cellule.primitive-comparison.run=<run id>`. Delete them with the
[clean-up commands](README.md#clean-up).

The output's `config/` folder holds generated credentials. Never publish it.
