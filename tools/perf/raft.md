<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Measure Raft cells

Measure how fast replicated cells read and write, and check that every
acknowledged write is still there afterwards.

[All performance tools](README.md) · [Cell groups](../../docs/design/multi-raft/cell-groups.md) · [Fleet lab](raft_fleet.md) · [Node source](raft_node.rs)

```text
 load client ──HTTP──►  node 1  ◄──Raft──►  node 2  ◄──Raft──►  node 3
                           └───────────────────┼───────────────────┘
                                               ▼ archive
                                        RustFS, local S3
```

## Pick a run

| Question | Runner | Load |
| --- | --- | --- |
| How many writes per second does the cluster sustain? | [`raft.py`](raft.py) | Closed loop: each client waits for its reply |
| Which latency does a fixed arrival rate see, with or without a fault? | [`raft_run.py`](raft_run.py) | Open loop: requests arrive on schedule |
| How does that load behave on Fleet or bucket durability? | [`baseline_run.py`](baseline_run.py) | Open loop |
| May these two runs be compared? | [`compare_runs.py`](compare_runs.py) | None |

A closed loop finds a limit, because clients slow down with the server. An open
loop measures latency from the scheduled arrival, so it includes queueing.

## Prepare the VM and the image

Use a dedicated Colima profile. Eight CPUs and 24 GiB cover every built-in
profile, and three-node runs also fit in 16 GiB.

```sh
colima start cellule-multi-raft --cpu 8 --memory 24 --disk 100 --activate=false
docker --context colima-cellule-multi-raft build -f tools/perf/raft.Dockerfile \
  --build-arg TARGET_CACHE_ID=cellule-my-checkout-raft \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
  -t cellule-raft-perf:my-checkout .
image=$(docker --context colima-cellule-multi-raft image inspect \
  cellule-raft-perf:my-checkout --format '{{.Id}}')
```

`raft_run.py` and `baseline_run.py` accept only a context whose name starts with
`colima-cellule-multi-raft`. They compare the sources in the image with your
checkout, documentation included, and refuse any difference. Rebuild after every
edit.

## Find the write limit

```sh
python3 tools/perf/raft.py --context colima-cellule-multi-raft \
  --image cellule-raft-perf:my-checkout --cells-per-primary 500 \
  --seconds 60 --repeats 2 --concurrency 1 4 16 --output .cellule/raft-perf/limit
python3 tools/perf/analyze_raft.py .cellule/raft-perf/limit --p99-limit-ms 200
```

For a quick check, use `--cells-per-primary 4 --seconds 2 --repeats 1
--concurrency 1 8`.

| Option | Meaning |
| --- | --- |
| `--cells-per-primary` | A third of the population. With `--primary-only`, the whole population, led by node 1. |
| `--cells-per-group` | Cells that share one Raft group |
| `--concurrency` | Clients in each window. A cell never has two requests in flight. |
| `--rates` | Total requests per second. `0` removes pacing. |
| `--tick-ms` | Raft tick. A longer tick lowers idle traffic and slows failover. |
| `--continue-setup`, `--continue-seed` | Resume a run that stopped before its first measured write, with the same settings |

The runner mounts `--output` and `tools/perf` into containers, so both must be on
a path that the VM shares. It uses a fixed subnet: run one at a time in a VM.

## Hold an arrival rate

```sh
python3 tools/perf/raft_run.py --image "$image" \
  --profile tools/perf/raft_profiles.json --profile-name local-q0 \
  --output .cellule/raft-perf/q0
python3 tools/perf/raft_analyze.py .cellule/raft-perf/q0
```

A profile in [`raft_profiles.json`](raft_profiles.json) fixes the topology, the
workload, the durability and the targets:

| Profile | Nodes | Cells | Durability |
| --- | --- | --- | --- |
| `local-q0`, `local-q0-s3` | 3 | 12 | Quorum, S3 |
| `local-five`, `local-five-s3` | 5 | 150 | Quorum, S3 |
| `local-density-500`, `local-density-1500` | 5 | 500, 1,500 | Quorum |
| `q1-capacity-plan` | 6 | 10,000 | A plan only: pass `--capacity-only` |

[`raft_distributed.py`](raft_distributed.py) prints profiles for 1,000 active
cells. Save its output and pass the file as `--profile`. `raft_run.py --help` lists
opt-in engine settings, such as `--lease-reads`, to test against an unchanged run.

Add a fault with `--scenario` and its profile:

| `--scenario` | `--fault-profile` | Effect |
| --- | --- | --- |
| `slow-follower` | `tools/perf/raft_slow_follower.json` | Freezes one node for part of every second |
| `s3-outage` | `tools/perf/store_fault_profile.json` | Freezes the store for less than the request timeout |
| `s3-recovery` | `tools/perf/store_recovery_profile.json` | Freezes the store for longer than the timeout. Needs an `-s3` profile. |

Pass a fault profile with `--scenario healthy` to get a control run that has the
same probes and no fault. The parser also lists `leader-loss`,
`minority-partition`, `disk-stall` and `snapshot-crash`. They have no driver, and
the runner refuses them before it creates anything.

To isolate a slow leader disk, run the [native benchmark](../../crates/cellule/tests/support/cell_group_slow_leader.rs).
It uses three voters on one machine. Each trial holds the leader's next Raft
log sync for 250 ms while the followers keep running.

```sh
cargo nextest run --locked -p cellule --all-features --test native_cell_groups_public \
  --run-ignored only --no-capture -E 'test(slow_leader::quorum_latency)'
```

Compare `quorum_us` (command to receipt) with `release_us` (command to disk
release). The read and same-ID retry follow the timed write. Five samples per
image mode show the median cost of this stall. They cannot estimate tail
latency or sustained throughput.

Other filters for the same command follow below. Omit `--run-ignored only`
for the deterministic check.

| Test in `slow_leader` | What to check |
| --- | --- |
| `pipeline_latency` | Four increments during a 1 s stall. Compare `entered_ms`, `receipt_ms` and `release_ms` from the first command. |
| `pipeline_across_leader_syncs` | Four receipts and both follower matches release the first sync. A fifth receipt releases the next sync. A timeout fails the test. |
| `sustained_latency` | 64 increments with small log segments and frequent durable-root requests. Compare p50, p95 and maximum latency with settlement counts and checkpoint progress. |

## Compare durability modes

```sh
python3 tools/perf/baseline_run.py --mode fleet --image "$image" \
  --profile tools/perf/raft_profiles.json --output .cellule/raft-perf/fleet
python3 tools/perf/compare_runs.py .cellule/raft-perf/q0 .cellule/raft-perf/fleet
```

`compare_runs.py` prints a ratio only when the durability contract, hardware,
workload and build are all equal. Raft, Fleet and bucket runs never share a
contract, so it lists what differs:

| Mode | A successful write means |
| --- | --- |
| Raft, `quorum` | Two of the three voters hold it on disk |
| Raft, `s3` | A quorum and the object store hold it |
| `--mode fleet` | Every installed follower, or the bucket, holds it |
| `--mode bucket` | The bucket holds it |

## Read the result

| Field in `report.json` | Meaning |
| --- | --- |
| `completed` | Every replica and the archive cover every acknowledged write. Ignore the run when it is false. |
| `all_windows_error_free` | `raft.py`: no write was refused |
| `traffic_objectives_met`, `memory_objectives_met` | `raft_run.py`: the profile's targets held |
| `failure` | Why the run stopped |

- No measured write is ever retried. `raft.py` tolerates only an explicit
  `Overloaded` refusal, which was never proposed. Any other failure ends the run.
- After an unknown outcome, `raft_run.py` sends that cell nothing more and fails the
  run. Only `s3-recovery` replays the original command IDs afterwards.
- A late or skipped arrival counts as an error, so a slow client cannot hide.
- `analyze_raft.py` and `raft_analyze.py` recompute everything from the raw files.

## Clean up

Both runners leave the nodes running. Stop a run before you start the next one,
then use the [clean-up commands](README.md#clean-up).

| Runner | Resource names | Label |
| --- | --- | --- |
| `raft.py` | `cellule-raft-<timestamp>-…` | None. Select with `--filter name=cellule-raft-<timestamp>`. |
| `raft_run.py`, `baseline_run.py` | `cellule-mr14-<run id>-…` | `io.cellule.mr14.run=<run id>` |

The run directory's `config/` folder holds generated credentials. Never publish it.
