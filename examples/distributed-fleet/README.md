<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Recover a three-node fleet

Kill a node while it takes writes, and check that no acknowledged write is lost. A
script runs a small counter application on three nodes with a real object store, then
breaks them in three ways.

[All examples](../README.md) · [Fleet durability](../../docs/design/fleet-durability.md) · [Performance tools](../../tools/perf/README.md) · [Application](../../tools/perf/cells.rs) · [Node setup](../../tools/perf/embedded.rs)

```mermaid
sequenceDiagram
    participant C as Load client
    participant O as Node that owns a cell
    participant P as Other nodes
    participant S as Object store
    C->>O: Write
    O->>P: Copy the log entry
    P-->>O: Stored
    O-->>C: Acknowledged
    O->>S: Upload in the background
    Note over O: Killed
    C->>P: Read the cell
    P->>P: Take ownership, replay the copy
    P-->>C: Every acknowledged write
```

## Run it

You need Docker, Colima, jq, Python 3.11 or later, and a VM with eight CPUs. From the
repository root:

```sh
colima start --cpu 8 --memory 16 --disk 80
docker build -f tools/perf/Dockerfile \
  --build-arg TARGET_CACHE_ID=cellule-example-fleet \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
  -t cellule-example-fleet:local .
docker pull "$(sed -n 's/.*--rustfs-image", default="\([^"]*\)".*/\1/p' tools/perf/run.py)"
python3 tools/perf/run.py --image cellule-example-fleet:local \
  --scenario three_node_fleet --cells 200 --concurrency 32 --repeats 1 \
  --output .cellule/fleet-example
```

The second image is the object store that the script names. The first build compiles
Cellule, so it takes a while. Each node gets one CPU, 2 GiB of memory and its own disk.
The output directory must not exist yet.

## Read the result

```sh
jq -c '{completed, failures, checks: (.recovery | length)}' .cellule/fleet-example/results.json
# {"completed":true,"failures":[],"checks":9}
```

`checks` counts how often the client compared every cell with the writes that were
acknowledged to it. One mismatch fails the whole run:

| When | What must still be there |
| --- | --- |
| Before any fault | Every acknowledged write |
| After a `SIGKILL` of the first node | The same, read through the two survivors |
| After each node restarts in turn | The same, and once more after new writes |
| After only one node starts again from its own disk | The same, without help from a peer |

Add `three_node_bucket` after `--scenario` for the harder case. There the script kills
all three nodes, deletes their disks, and reads everything back from the object store.

## The key code

Each node is an ordinary program that embeds Cellule. One field chooses when a write is
acknowledged:

```rust
let fleet = NodeFleet {
    bucket,
    lease_bucket,
    replica_storage,
    replication: ReplicationOptions::default(),
    log_transport,
    log: LogOptions::default(),
    fleet_durability: true, // Acknowledge once a peer holds the entry.
};
```

With `false`, a write waits for the object store. Either way the store clients must not
retry by themselves, because a retried conditional write can hide who owns a cell:

```rust
RetryConfig { max_retries: 0, ..Default::default() }
```

## How it works

| Step | Code |
| --- | --- |
| Count writes and keep a payload in one transaction | [cells.rs](../../tools/perf/cells.rs) |
| Start a node, and report how it stopped | [embedded.rs](../../tools/perf/embedded.rs) |
| Start, kill and restart the containers | [run.py](../../tools/perf/run.py) |
| Remember every acknowledgment and check each cell | [load.rs](../../tools/perf/load.rs) |

A planned restart uses a handoff: the node gives its cells to the others, drains its
requests and proves it in a shutdown report. `results.json` keeps these reports in
`shutdown_outcomes`. An exit code of zero alone proves nothing.

## Adapt it

- Replace `cells.rs` with your own cells, and keep the client's rule: count a write only
  after its complete successful reply.
- Copy the node setup from the [embedded node](../embedded-node/README.md) example. It
  is shorter, and explains each part.
- To cut the network, or to kill a node in the middle of a write, use
  [`faults.py`](../../tools/perf/README.md#inject-faults).

## Limits

All nodes share one machine and one store, so this says nothing about zones or cloud
latency. The numbers in `results.json` fit only comparisons on the same VM.

The script removes its containers, network and disks, also after a failure. Delete
`.cellule/fleet-example` and the image yourself when you no longer need them.
