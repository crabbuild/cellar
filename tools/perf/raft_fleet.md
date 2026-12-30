<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Managed Raft fleet lab

Check that a managed Raft fleet admits a node, moves replicas and retires nodes
without losing an acknowledged write.

[All performance tools](README.md) · [Fleet operations](../../docs/design/multi-raft/fleet-operations.md) · [Fixed-placement runs](raft.md) · [Lab node](raft_fleet/mod.rs)

```mermaid
flowchart LR
    P["provision"] --> A["admit"] --> S["seed"]
    S -->|"check the move"| O["scale-out"] --> I["scale-in"]
    S -->|"measure the move"| L["raft_fleet_load.py"]
    S -->|"retire nodes under traffic"| X["online-scale-in"]
    O --> X
```

Every node is a container in one VM, so the lab shows what a container failure
does. It says nothing about losing a host.

## Model discovery traffic offline

Generate a [synthetic inventory](raft_fleet_baseline.py) without provisioning
hosts or changing the managed catalog limits. Add `--output PATH` to save
the inventory for replay. The command refuses to overwrite a file.

```sh
python3 tools/perf/raft_fleet_baseline.py --nodes 1000 --groups 8192 --seed 1
```

Compare ordered pairs of hosts across all possible routes and across RF3
voter dependencies. The latter excludes learners, routers and pending moves.
Terminal verification still needs every replica observation. Its batch count
assumes at most 32 rows per host request before byte limits and retries.
These counts do not measure network traffic or establish fleet capacity.

## Prepare the VM and the image

```sh
colima start cellule-raft-perf --cpu 8 --memory 24 --disk 100 --activate=false
docker --context colima-cellule-raft-perf build -f tools/perf/raft.Dockerfile \
  --build-arg TARGET_CACHE_ID=cellule-my-checkout-raft \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
  -t cellule-raft-perf:my-checkout .
```

- A fleet of N nodes needs N + 2 CPUs and 3N + 4 GiB visible in the VM.
- The profile must be `cellule-raft-perf`, or `cellule-si` followed by four to eight
  hexadecimal digits. For the second form, pass `--context` and `--backing-disk`.
- The image must match your checkout, documentation included.

## Describe the fleet

The [policy](raft_fleet/config.rs) fixes the population and the disk, memory and
placement budgets. The [workload](raft_profiles.json) is needed only to measure a
move. This writes one of each, for six nodes and 20 small cells:

```sh
mkdir -p "$HOME/cellule-fleet"
PYTHONPATH=examples/ec2-counter python3 - "$HOME/cellule-fleet" <<'PY'
import json, sys
from pathlib import Path
from configure import policy

root = Path(sys.argv[1])
(root / "policy.json").write_text(json.dumps({**policy("my-lab"), "nodes": 6}))

load = json.loads(Path("tools/perf/raft_profiles.json").read_text())["profiles"]["local-five"]
load["topology"]["nodes"] = 6
load["cells"] = {"total": 20, "active": 20, "per_group": 2}
load["skew"] = {"hot_fraction": 0, "hot_probability": 0}
load["arrival"]["rate_per_second"] = 40
load["read_consistency"] = "linearizable"
(root / "workload.json").write_text(json.dumps(load))
PY
```

The runner refuses budgets that cannot hold every cell, snapshot and log. It writes
every disk to its full size before use, about 34 GiB for this policy.

## Scale out, then in

```sh
image=$(docker --context colima-cellule-raft-perf image inspect \
  cellule-raft-perf:my-checkout --format '{{.Id}}')
run=$HOME/cellule-fleet/run-1
python3 tools/perf/raft_fleet.py provision --image "$image" --cells 20 \
  --policy "$HOME/cellule-fleet/policy.json" --output "$run"
python3 tools/perf/raft_fleet_operations.py admit --run "$run"
python3 tools/perf/raft_fleet_operations.py seed --run "$run"
python3 tools/perf/raft_fleet_operations.py scale-out --run "$run"
python3 tools/perf/raft_fleet_operations.py scale-in --run "$run" --keep 1 2 3 4
```

| Step | What it does |
| --- | --- |
| `provision` | Creates RustFS and the nodes. They end in `Registered` and serve nothing. |
| `admit` | Measures each node's limits and free space, then activates nodes 1 to 5 |
| `seed` | Creates the Raft groups on the active nodes and opens traffic |
| `scale-out` | Activates node 6 and moves groups to it. `--interrupt-controller` stops and resumes the controller during a move. |
| `scale-in` | Moves every group to the four or five nodes you keep. Node 1 must stay. The other nodes keep running. |

A move is complete only when three inventories in a row show three balanced voters
for every group, with a linearizable read from each kept node.

If a command fails or its reply is lost, run the same command again. Each request
is saved before it is sent, so the second run reconciles it. Different arguments
would create a second request.

## Retire nodes under traffic

`online-scale-in` replaces `scale-in`. One client writes and reads through the
remaining nodes while the fleet moves every group and **stops the other nodes for
good**.

```sh
python3 tools/perf/raft_fleet_operations.py online-scale-in --run "$run" --keep 1 2 3 4
```

- Start from a six-node run after `scale-out`, or from a fresh run whose policy sets
  `nodes` to 5. Provision without `--workload-profile`.
- Run it once. A second run can finish the operation, but the check for unbroken
  traffic then fails. A client retry fails it too.
- On a fresh five-node run, `--require-departing-leader` also demands proof that a
  departing leader handed its group to a surviving voter.
- A stopped node is single-use. Never restart its container.

## Measure a scale-out

Provision a new run with the workload, then replace `scale-out` with the load
driver:

```sh
run=$HOME/cellule-fleet/run-2
python3 tools/perf/raft_fleet.py provision --image "$image" --cells 20 \
  --policy "$HOME/cellule-fleet/policy.json" \
  --workload-profile "$HOME/cellule-fleet/workload.json" --output "$run"
python3 tools/perf/raft_fleet_operations.py admit --run "$run"
python3 tools/perf/raft_fleet_operations.py seed --run "$run"
python3 tools/perf/raft_fleet_load.py --run "$run" --stage-metrics
```

Requests arrive on schedule before, during and after the move. The result is in
`scale-out-load.json`:

| Field | Meaning |
| --- | --- |
| `completed` | Every replica matches the acknowledged history, and each steady window holds at least 1,000 reads and 1,000 writes |
| `phases.<name>.meets_slo` | That window met the profile's latency, error and throughput targets |
| `scale-out`, `scale-in` | How long the move took, and what traffic saw meanwhile |

The run fails when a write ends with an unknown outcome, or when the move outlasts
`--transition-seconds`. Add `--scale-in-keep 1 2 3 4` to continue with a scale-in.

## Send one request

`raft_fleet.py apply` sends a single operator request from a JSON file, such as
`{"action": "StopTopology"}`:

```sh
python3 tools/perf/raft_fleet.py apply --run "$run" --node 1 --command /absolute/request.json
```

[`raft_fleet/mod.rs`](raft_fleet/mod.rs) lists the actions. `StartRecovery` lets
the fleet isolate a failed node permanently, so that node cannot return.

## Clean up

Nothing is deleted. Containers, volumes and networks start with
`cellule-fleet-<run id>` and carry the label `io.cellule.fleet.lab=<run id>`.

- Stop a run with the [clean-up commands](README.md#clean-up) before you provision
  the next one with `--allow-stopped-runs`.
- The disks are loop devices that last for one VM boot. After a VM restart, a saved
  device name can point at another disk, so do not start old containers.
- To free the space, delete the VM: `colima delete --data cellule-raft-perf`. This
  destroys every run and image in it.

The run directory's `config/` folder holds generated credentials. Never publish it.
