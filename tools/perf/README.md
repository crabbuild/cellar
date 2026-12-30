<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Performance and fault tools

Measure Cellule, or check what survives a failure, using local virtual
machines. Most tools use one Colima VM. The Cello comparison uses four Lima VMs.

[Testing and qualification](../../docs/19-testing-qualification.md) · [Capacity and scaling](../../docs/16-capacity-scaling.md) · [Raft campaign tools](../multi-raft/README.md)

```text
 ┌──────────────────── one Docker VM (Colima) ─────────────────────┐
 │  load client  ──►  Cellule nodes             ──►  RustFS         │
 │  own CPUs          capped CPU, memory, disk      local S3 store │
 └─────────────────────────────────────────────────────────────────┘
```

Use the results to compare builds and to find faults. One machine with one local
store says nothing about independent hosts, zones or cloud S3 latency.

## Pick a tool

| Question | Tool | Guide |
| --- | --- | --- |
| How do two Cellule builds compare with Cello in fleet mode? | `cello/run.py` | [Repeat the paired trials](cello/README.md) |
| How fast are durable writes on one node and on three? | `run.py` | [Measure a fleet](#measure-a-fleet) |
| Do acknowledged writes survive a killed or isolated node? | `faults.py` | [Inject faults](#inject-faults) |
| Does protected Fleet durability hold at each failure point? | `fleet_matrix.py` | [Protected Fleet labs](#test-protected-fleet-durability) |
| How many S3 requests does a write cost? | `s3bench.mjs` | [Physical S3 requests](#physical-s3-requests) |
| How fast are Raft cells, with or without a fault? | `raft.py`, `raft_run.py` | [raft.md](raft.md) |
| Can a managed Raft fleet grow and shrink under load? | `raft_fleet.py` | [raft_fleet.md](raft_fleet.md) |
| How many cells can share one Raft group? | `cell_groups.py` | [cell_groups.md](cell_groups.md) |
| How fast are SQL, KV and Queue on Raft? | `primitives.py` | [primitives.md](primitives.md) |
| How does each durability mode change each primitive? | `primitive_compare.py` | [primitive_compare.md](primitive_compare.md) |
| How does a complete application behave under load? | `fleetcare.py` | [fleetcare.md](fleetcare.md) |
| Can a lost cluster be rebuilt from the object store? | `raft_disaster.py` | [recovery.md](recovery.md) |

Other suites cover the [per-cell filesystem](filesystem.md), the
[JavaScript bridge](javascript/README.md), [embedded Python](../python/README.md),
[typed RPC](../rpc/README.md) and the [Cloudflare peer relay](cloudflare/README.md).

## Prepare the machine

You need Docker, Colima and Python 3.11 or later. Run every command from the
repository root.

```sh
colima start --cpu 8 --memory 16 --disk 80
```

- `run.py`, `faults.py` and `fleetcare.py` use the active Docker context. To use
  another VM, set both `DOCKER_CONTEXT=colima-<profile>` and
  `COLIMA_PROFILE=<profile>`.
- The Raft tools need a dedicated VM. Their guides give its name and size.
- Build images from your own checkout. Give `TARGET_CACHE_ID` a name of your own,
  so that two checkouts never share compiled output.

## Measure a fleet

[`run.py`](run.py) increments durable counters from a closed-loop client: each
worker waits for its reply. A failed write is never retried. The script pulls its object
store if this host does not have the image.

```sh
docker build -f tools/perf/Dockerfile \
  --build-arg TARGET_CACHE_ID=cellule-my-checkout-perf \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
  -t cellule-embedded-perf:my-checkout .
python3 tools/perf/run.py --image cellule-embedded-perf:my-checkout \
  --cells 1000 --max-resident 512 --seconds 20 --repeats 2 \
  --concurrency 32 128 --output .cellule/perf/baseline
python3 tools/perf/analyze.py .cellule/perf/baseline .cellule/perf/baseline-summary
```

| `--scenario` | Nodes and durability | Recovery check after the load |
| --- | --- | --- |
| `one_node_bucket` | One node, bucket | Kill it, erase its disk, restore from the bucket |
| `three_node_bucket` | Three nodes, bucket | Kill all three, erase their disks, restore, then restart one at a time |
| `three_node_fleet` | Three nodes, Fleet | Kill one, read through the survivors, then restart one at a time |

The client checks every cell's write count and content digest after each step.
Trust the numbers only when `results.json` says `"completed": true`.

## Inject faults

[`faults.py`](faults.py) breaks the fleet while a write is in flight. It checks the
receipts it already holds, and only then replays the same operation IDs. It accepts
only an image built from a clean, committed checkout.

```sh
python3 tools/perf/faults.py --image cellule-embedded-perf:my-checkout \
  --scenario bucket fleet isolation peer-partition
```

| `--scenario` | Fault |
| --- | --- |
| `bucket` | Kill all three nodes and erase their disks |
| `fleet` | Kill the owner, then read through the survivors |
| `isolation` | Disconnect the owner from the network |
| `peer-partition` | Block only the traffic between the owner and its peers |

## Test protected Fleet durability

The `fleet_*.py` labs cut a [protected Fleet](../../docs/design/fleet-durability.md)
at one point each, such as a withheld copy or an expired lease. They run native
processes on loopback and need `rustfs` on your `PATH`.

```sh
cargo build --locked -p cellule --all-features \
  --bin cellule-perf-fault-cells --bin cellule-native-counter
cargo build --locked -p cellule-admin --bin cellule-dashboard
python3 tools/perf/fleet_matrix.py "$HOME/cellule-fleet-lab" --groups regression faults
python3 tools/perf/fleet_matrix.py "$HOME/cellule-fleet-lab" --audit
```

| Group | Checks |
| --- | --- |
| `regression` | Command receipts across forwarding, connection resets and a cold takeover |
| `controls` | Protected, Fleet and bucket modes on one workload, plus daemon admission |
| `faults` | Lost, damaged and withheld copies, stalled peers, limits, placement, retirement |
| `renewal`, `expiry`, `tail` | Slow and expired node leases |
| `canary`, `scale` | An interrupted rollout, and 10,000 cells |

The run directory must not exist yet. It keeps logs and private state, so leave it
outside the repository and never publish it. Run one lab alone, for example
[`fleet_faults.py`](fleet_faults.py), when you need only its case.

[`fleet_release.py`](fleet_release.py) plans and audits a campaign on ten disposable
hosts in three zones. It needs a provider adapter that you supply. It never tears
the lab down, so you must destroy the hosts yourself.

## Physical S3 requests

[`s3bench.mjs`](s3bench.mjs) puts a counting proxy between one node and a private
store, then deletes the store. It needs Node.js 24, RustFS, the AWS CLI and nextest.

```sh
node tools/perf/s3bench.mjs --writes 100 --delay-ms 20 --out .cellule/s3-requests.json
```

[`raft_object_cost.py`](raft_object_cost.py) does the same for a verified Raft run, and
[`object_cost.py`](object_cost.py) prices monthly usage at fixed list prices. Neither
predicts a bill.

## Small tools

| To measure | Run |
| --- | --- |
| SQLite operations without routing or replication | `cargo run --locked -p cellule --bin cellule-perf-storage --profile lab -- 2000 5` |
| Two ways to flush a follower log, on a scratch volume | `python3 tools/perf/follower_wal.py <DIRECTORY>` |
| A disk's flush latency beside another test, on Linux | `python3 tools/perf/flush_probe.py <DIRECTORY>` |
| The harnesses themselves | `python3 -m unittest discover -s tools/perf -p 'test_*.py'` |

## Keep results comparable

- Build both sides with the same Dockerfile and flags. Compare the image and
  executable digests in the run's metadata, because a tag can move.
- Use the same VM size, and run nothing else on the machine. Containers share its
  disk even when their CPUs are pinned.
- Use a new output directory, repeat each setting, and keep failed runs.
- Never compare closed-loop with open-loop latency. A closed-loop client sends
  less when the server slows down.
- State the durability mode beside every number. Each mode acknowledges a write at
  a different point.

## Clean up

| Tool | After a run |
| --- | --- |
| `run.py`, `faults.py`, `fleetcare.py` | Removes its containers, networks and disks |
| `fleet_*.py` labs | Stops its processes and keeps the run directory |
| Raft and primitive tools | Keeps containers, volumes and networks for inspection |

Each guide names the label that marks a retained run. Stop that run only:

```sh
context=colima-cellule-multi-raft
label='io.cellule.mr14.run=<run id>'
docker --context "$context" stop $(docker --context "$context" ps -q --filter "label=$label")
```

When you no longer need its data, delete it. This cannot be undone:

```sh
docker --context "$context" rm $(docker --context "$context" ps -aq --filter "label=$label")
docker --context "$context" volume rm $(docker --context "$context" volume ls -q --filter "label=$label")
docker --context "$context" network rm $(docker --context "$context" network ls -q --filter "label=$label")
```

Avoid `docker system prune`: it also deletes the stopped containers of other runs.
