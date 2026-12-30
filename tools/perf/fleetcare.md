<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# FleetCare reference workload

Drive a complete application at a fixed arrival rate, break a node and the store,
restore from the bucket, and compare two builds.

[All performance tools](README.md) · [The FleetCare application](../../examples/fleetcare/README.md) · [Code](fleetcare.py)

FleetCare is a field-service application: devices, work orders, inventory,
attachments and workflows. One application exercises the whole framework, so use it
to check a release. To isolate one primitive, use
[`primitive_compare.py`](primitive_compare.md).

```mermaid
flowchart LR
    S["Seed and probe"] --> L["Measure each mix and rate"]
    L --> A["Audit, then replay every command"]
    A --> F["Kill a node, pause the store"]
    F --> R["Reload each node"]
    R --> B["Delete the local disks, restore from the bucket"]
    B --> X["Audit and clean up"]
```

## Run it

```sh
colima start --cpu 8 --memory 16 --disk 80
python3 tools/perf/fleetcare.py --profile smoke --suite smoke
```

The smoke suite finds a broken setup in minutes. It skips the faults and the
bucket restore. The default suite runs all of them with 10,000 cells, and takes
several hours:

```sh
python3 tools/perf/fleetcare.py --output .cellule/perf/baseline
```

The tool builds its own images from your checkout. To use another VM, set both
`DOCKER_CONTEXT=colima-<profile>` and `COLIMA_PROFILE=<profile>`.

**Nodes mount the Docker socket of the VM** to run cell containers. Use a VM that
holds nothing else.

## Choose the case

| Option | Values |
| --- | --- |
| `--profile` | `smoke`, 100 cells. `capacity`, 3,000. `full`, 10,000. |
| `--suite` | `standard`, or `smoke` without faults |
| `--hosts` | `embedded`, where the application owns the node, and `daemon` |
| `--durability` | `bucket`, `fleet` |
| `--mixes` | See below |
| `--rates` | Requests per second, in the order given |
| `--skews` | `uniform`, `80-20`, `hot` |
| `--seconds`, `--warmup-seconds`, `--repeats` | Length of each measurement |

Every combination is measured, so narrow the options before you lengthen a run.
Queues, workflows, alarms and WebSockets run once for each host and durability mode,
before the measurements. A soak is one combination for a long time:

```sh
python3 tools/perf/fleetcare.py --hosts daemon --durability bucket --mixes core \
  --rates 100 --seconds 21600 --repeats 1 --output .cellule/perf/soak
```

| `--mixes` | Traffic |
| --- | --- |
| `read` | 60% device, 20% order book and 20% inventory reads |
| `write` | 70% telemetry, 20% new orders, 10% stock deliveries |
| `core` | 60% reads, with SQL reports among them, and 40% commands |
| `attachments` | File uploads and downloads, streamed |
| `capabilities` | Services, static assets, loaders, TCP, TLS and outbound requests |
| `all-read` | Reads of every cell in turn. Not in the default set. |

Each default node has one CPU and 2 GiB. `--node-resources capacity` doubles both,
and needs a VM with 10 CPUs and 20 GiB. Other limits are in `--help`.

## Read the result

Start with `report.md`. It gives one row for each combination, and the largest rate
that qualified:

| A rate qualifies when, on every repeat | Set by |
| --- | --- |
| Enough requests succeed | `--minimum-success` |
| The 99th percentile of each operation stays low, with client queueing and failures included | `--slo-p99-ms` |
| The load generator kept to its schedule and saw no protocol error | Fixed |

A row marked `provisional` has too few samples for a stable 99th percentile.

In `results.json`, `"completed": true` also means that these checks held:

- Every acknowledged command returns its original receipt, before and after a
  replay of all commands.
- Each cell has exactly one owner, and the three nodes share the cells evenly.
- Every node reported a complete shutdown.
- With the standard suite, the same holds after the faults and after a restore from
  the bucket alone.

## Compare with a baseline

```sh
python3 tools/perf/fleetcare.py --baseline .cellule/perf/baseline --output .cellule/perf/candidate
```

The command exits with an error on a regression beyond `--latency-regression` or
`--throughput-regression`, and writes `comparison.json`. It refuses a baseline that
did not complete, or that used other resources, images or workload settings.

## Keep a lab running

Two scripts leave a FleetCare fleet and its console running for exploration:

| Script | Fleet |
| --- | --- |
| [`fleetcare_console.py`](fleetcare_console.py) | Three daemon nodes with bucket or Fleet durability, in their own Colima profile |
| [`fleetcare_quorum.py`](fleetcare_quorum.py) | Three Raft voters with quorum durability, in Docker Desktop unless you pass `--backend colima` |

```sh
python3 tools/perf/fleetcare_console.py up
python3 tools/perf/fleetcare_console.py status
python3 tools/perf/fleetcare_console.py audit
python3 tools/perf/fleetcare_console.py stop
```

`up` prints the console address. `stop` keeps every disk and object, and
`up --no-build` resumes them. `fleetcare_quorum.py` adds two actions:

- `populate` fills the lab with realistic data. The same `--run` label replays the
  same commands, and a new label adds more data.
- `reclaim-test` checks space reclamation on a fresh lab. It **kills the leader** of
  the inventory group.

## Limits

- One VM: no independent hosts, zones or network latency between them.
- No peer partition, rolling upgrade or exhausted shutdown budget.
- Private TLS is tested only for refusing an untrusted certificate.

## Clean up

`fleetcare.py` removes its containers, networks and disks, and fails the suite when
it cannot. Results stay in the output directory.

The labs have no delete command. `status` prints the Docker context. To discard the
Colima lab with all of its data, delete its VM: `colima delete --data <profile>`.
