<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cell group release campaigns

Run a release profile for cell groups as many fresh deployments, then let an
independent verifier decide from the raw files whether every gate holds.

[All performance tools](README.md) · [Cell groups](../../docs/design/multi-raft/cell-groups.md) · [Release gates](../multi-raft/release/README.md) · [Code](cell_groups.py)

```mermaid
flowchart LR
    P["preflight"] -->|"machine, image and plan fit"| R["run"]
    R --> A["First cohort"] --> N["Next cohort, fresh state"]
    N -->|"raw files only"| V["verify"]
    V -->|"every gate met"| Q["qualified"]
    V -->|"a gate failed or has no evidence"| U["not qualified"]
```

A campaign can take days. To measure one deployment, use [`raft_run.py`](raft.md)
instead.

## Pick a profile

| Profile | Question | Cohorts |
| --- | --- | --- |
| `idle_density` | What do idle cells cost when more of them share a group? | 30 |
| `mixed_quorum` | Does sharing slow down reads and quorum writes? | 30 |
| `mixed_s3` | The same, when each write also waits for the store | 30 |
| `rustfs_disaster` | Does every acknowledged write survive the loss of all voters? | 6, with six scenarios each |

[`profiles.json`](../multi-raft/release/profiles.json) defines the cells, the load
and the gates. It also lists `hot_cold`, `split_merge`, `hibernate_wake`,
`independent_domain_loss` and `soak_24h`. These have no driver, and the runner
refuses them before it creates anything.

## Prepare

Commit every change first: the image and the checkout must match one revision. Then
follow [Prepare the VM and the image](raft.md#prepare-the-vm-and-the-image), with
enough disk for all cohorts, which the campaign keeps:

```text
cohorts × (nodes × node_bytes + object_store_bytes) + 4 GiB
```

The sizes below need 214 GiB. Write the configuration outside the checkout:

```sh
root=$HOME/cellule-campaign
mkdir -p "$root"
PYTHONPATH=tools/perf python3 - "$root" "$image" > "$root/run-id" <<'PY'
import json, subprocess, sys, uuid
from pathlib import Path
from cell_group_campaign import digest, revision
from raft_run import RUSTFS

root, image = Path(sys.argv[1]).resolve(), sys.argv[2]
profile = "cellule-multi-raft"
context = f"colima-{profile}"
engine = subprocess.check_output(
    ["docker", "--context", context, "info", "--format", "{{.ID}}"], text=True).strip()
colima = Path.home() / ".colima"
catalog = Path("tools/multi-raft/release/profiles.json").resolve()
workloads = json.loads(Path("tools/perf/raft_profiles.json").read_text())["profiles"]
run = str(uuid.uuid4())
(root / "config.json").write_text(json.dumps({
    "format": 1, "run_id": run, "source_revision": revision(),
    "context": context, "engine_id": engine,
    "image": image, "rustfs_image": RUSTFS,
    "data_root": str(root), "port_base": 21000, "network_cidr": "10.90.0.0/18",
    "profiles_file": str(catalog), "profiles_sha256": digest(catalog),
    "workload": workloads["local-five"],
    "storage": {
        "colima_home": str(colima), "profile": profile,
        "backing_disk": str(colima / "_lima/_disks" / context / "datadisk"),
        "node_bytes": 1 << 30, "object_store_bytes": 2 << 30},
}, indent=2))
print(run)
PY
```

- `network_cidr` is a private range that Docker does not use yet. It holds one `/24`
  for each deployment.
- `workload` supplies timeouts, payload sizes and container limits. The profile sets
  the cells, the rate, the duration and the durability.
- `fault_schedule`, such as `{"scenario": "healthy", "config": null}`, adds one of
  the [store or follower faults](raft.md#hold-an-arrival-rate) to every cohort.

## Run it

```sh
run=$root/$(cat "$root/run-id")
python3 tools/perf/cell_groups.py preflight --config "$root/config.json" --profile mixed_quorum
python3 tools/perf/cell_groups.py run --config "$root/config.json" --profile mixed_quorum --output "$run"
python3 tools/perf/cell_groups.py verify --run "$run"
```

`preflight` creates nothing. It refuses uncommitted sources, a stale image, a
different compiler, a busy VM, an overlapping network and too little disk.

A run ID is for one attempt. Write a new configuration before you try again.

## Read the result

| Field | Meaning |
| --- | --- |
| `verified` | Every operation, replica, archive, disk and process record agrees |
| `qualified` | Every gate in the release catalog was measured and met |
| `unmeasured` | A gate without evidence. It counts as not met, never as zero. |

- The command exits with an error unless the run is `qualified`, and keeps all files.
- A changed source, catalog or artifact makes `verify` refuse the run.
- The three occupancy profiles can be verified, but not qualified. They have no
  independent witness for two active writers, and no historical control for the
  `extents` image mode.
- All nodes run in one VM. The result says nothing about independent hosts.

## Run the disaster campaign

**This campaign erases every voter disk of each deployment that it creates**, and
restores the cells from the object store under new identities. It needs two idle
VMs, so that no new voter starts where an old one ran:

| VM | Role | CPUs | Memory |
| --- | --- | --- | --- |
| `cellule-multi-raft` | Old voters and the object store | 8 | 20 GiB |
| `cellule-multi-raft-replacement` | New voters | 7 | 17 GiB |

Build [`tools/multi-raft/Dockerfile`](../multi-raft/Dockerfile) with
`--build-arg CARGO_PROFILE=lab`, and load the same image into both VMs. Then add the
second engine to the configuration:

```json
{
  "disaster_replacement": {
    "context": "colima-cellule-multi-raft-replacement",
    "engine_id": "<ID from docker info>",
    "rustfs_host": "192.168.5.2"
  }
}
```

- `rustfs_host` is the private IPv4 address of your host as the second VM sees it.
  `colima ssh --profile cellule-multi-raft-replacement -- getent ahostsv4 host.lima.internal`
  prints it.
- Keep eleven consecutive ports free, starting at `port_base`.
- Put OpenSSL 3 first on your `PATH`. The campaign signs each fence with it.

Each cohort covers managed and unmanaged groups in three states: after log
reclamation, during an unpublished split, and after a published split. To try one
scenario without Docker, use the native driver. Its output is never evidence:

```sh
cargo build --locked -p cellule --bin cellule-perf-cell-group
python3 tools/perf/cell_group_disaster_native.py --output .cellule/disaster-dev \
  --scenario unmanaged-reclaimed --cells 32 --occupancy 8 --seconds 10 --rate 10
```

For a qualified disaster run, `export` writes the report that
[`plan.py`](../multi-raft/release/README.md) reads:

```sh
python3 tools/perf/cell_groups.py export --run "$run" --evidence .cellule/cell-groups/disaster
```

## Clean up

```sh
python3 tools/perf/cell_groups.py stop --run "$run"
```

`stop` checks the engine, name, label and ID of each container, then stops it. It
never deletes anything. `campaign.json` lists an owner for each cohort. Use it with
the [clean-up commands](README.md#clean-up):

| Profile | Resource names | Label |
| --- | --- | --- |
| Occupancy profiles | `cellule-mr14-<owner>-…` | `io.cellule.mr14.run=<owner>` |
| `rustfs_disaster` | `cellule-cg13-<owner>-…` | `io.cellule.dr.run=<owner>` |

The disks of the occupancy profiles are loop devices that last for one VM boot, so
do not restart old containers after a VM restart. Never publish a `config/` folder
of a run: it holds generated credentials and signing keys.
