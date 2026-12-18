<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Embedded fleet validation

For comparable public SQL, KV and Queue measurements over shared Raft groups
and an owned RustFS backend, use the [local primitive benchmark](primitives.md).

For MR-14 reference transitions, durable operation ledgers, explicit open-loop
arrival accounting and executable freshness checks, use the
[performance runner](raft-performance.md). It retains incomplete qualification
gates and does not equate Quorum latency with S3-durable latency.

For the independent consensus-backed workload, use the
[native multi-Raft Colima/RustFS fixture](raft-README.md). It configures three
1-vCPU/3-GiB nodes with 500 leaders per node and requires exact replica values
and committed archive coverage for successful qualification. It supports paced
request-rate sweeps and independently selects throughput below a p99 latency
limit. The Fleet harnesses below use a different durability protocol.
See the [native multi-Raft investigation and measurements](raft-results.md).

## Physical S3 requests

`s3bench.mjs` starts a private loopback RustFS server with temporary credentials
and a path-style HTTP proxy. It runs the native one-node fleet fixture through
its public ingress, checks each returned counter, drains the node and reads
back the hot counter on a fresh node with an empty local directory. The run
requires Node 24, RustFS with the `server` subcommand, AWS CLI v2, Cargo and
nextest. Run from the repository root. Choose a writable scratch directory
on the workspace volume for `TMPDIR`.

```sh
node --test tools/perf/s3_proxy.test.mjs
node tools/perf/s3bench.mjs --writes 8 --delay-ms 0 --out baseline.json
node tools/perf/s3bench.mjs --writes 8 --delay-ms 10 --out delayed.json
```

The output path must be new. Each run uses a fresh store. The fixed delay
applies once before forwarding each request. A phase includes fleet startup,
background work and handoff. The workload is serial and uses the fleet default
10-second node lease.

| Phase | Workload |
| --- | --- |
| `hot-cell` | Update a single counter repeatedly, including the first activation |
| `recovery` | Read that counter after handoff and verify every increment survived |
| `many-cell` | Write once to each of the requested number of distinct counters |
| `idle-return` | Wait 350 ms between writes with a 100 ms idle eviction policy |

Each HTTP attempt contributes once to its method, operation and object family.
This includes retries, list pages and failed responses. Body bytes exclude
headers and framing. The request p99 includes the proxy delay. The write p99
uses successful end-to-end POSTs. Both use nearest rank. Per-acknowledgment
ratios and write p99 are null for recovery. Recovery read time starts after
node readiness. Separate direct paginated inventory calls count current object
sizes across the bucket before and after each phase, excluding object versions
and filesystem overhead. The report omits keys, request headers and values.

Use this for local comparisons under the same conditions. Small samples make
p99 the slowest observation. The results do not establish provider billing,
multi-node throughput or crash recovery. Keep the logical Raft accounting in
`raft_object_cost.py` separate.

## SQLite operation costs

Use the local storage benchmark to compare SQLite changes before running fleet
traffic. It checks results while timing bulk JSON writes, nested batches,
clone writes/deletes, SQL reads with accounting, and alarm lookups.

```sh
cargo run -p cellar-main --bin cellar-perf-storage --profile lab --locked -- 2000 5
```

Output is JSON Lines with elapsed time and average time per operation cycle.
Each case warms up first; successive repetitions reverse case order. These
measurements exclude routing, replication and output-proof waits, so they do
not establish HTTP throughput or production latency. Keep the profile, machine,
data volume and workload identical when comparing builds. See the
[storage operation report](results/2026-10-18-storage-operations.md).

## Fleet validation

The [dense filesystem harness](filesystem.md) writes 10 MiB, 100 MiB and 1 GiB
payloads through the context primitive, checks bounded edits and receipts, then
verifies empty-local-state bucket recovery and a proven new-owner append. It
reports sampled memory/storage and request latency with explicit scope limits.

The [Python fleet fixture](../python/fleet.md) runs the same counter, host,
load generator and recovery scenarios with embedded CPython. It includes a
small functional S3 test and a resource-controlled native/Python comparison.

For revision comparisons, record native executable hashes as well as source and
image digests. Archived source retains old timestamps; a shared Cargo target
cache can otherwise reuse a newer executable. The performance Dockerfiles
refresh source timestamps inside the build step. Their opt-in regression checks
current-to-historical builds against the same target cache:

```sh
CELLAR_PERF_DOCKER_TEST=1 python3 -m unittest discover \
  -s tools/perf -p test_build_freshness.py
```

Use the intended Docker host.
The test builds tiny fixtures, creates unique target caches and removes its
tagged images. A revision comparison must stop if the deployed executable does
not match the verified build; revision labels alone do not establish identity.

The [FleetCare application and standard suite](../../examples/fleetcare/README.md)
run 10,000 cells on three nodes, in embedded and daemon modes, using Colima and
RustFS. Run `python3 tools/perf/fleetcare.py` from the repository root. The suite
builds its release images, measures read/write traffic, verifies all receipts
and projections, checks SDK capabilities, injects crash/store failures and
verifies local and bucket recovery. It writes repeatable reports and can fail
on regressions with `--baseline`. Use `--profile smoke --suite smoke` for a
quick functional check. The [original design](field-service-design.md) includes
additional qualification experiments; its [blueprint](field-service-workload.json)
is documentation, not runner configuration.
The [FleetCare qualification report](results/2026-10-13-fleetcare-bringup.md)
records the application checks, full-scale recovery evidence and provisional
traffic measurements, including the admission and local-reload fixes exposed
by the workload.

The [2026-10-12 report](results/2026-10-12-embedded-1000.md) records the completed
1,000-cell run and the earlier admission and shutdown failures it exposed.
The [10,000-cell reference run](results/2026-10-12-embedded-10000-reference.md)
completed both three-node recovery scenarios and all 14 returned shutdown
proofs. Its earlier image predates the routing-cache and typed-outcome changes.
The [current-image zero-cache run](results/2026-10-12-embedded-cache-zero-1000.md)
retained exactly 64 tracked records while visiting 1,000 cells, and recovered
all 9,284 acknowledged writes with both preserving-stop proofs passing.

`cellar-perf-cells` embeds `cellar::sdk::Node`. The application supplies two
Tokio runtimes, listeners, authenticated peer clients, signing identities and
ordinary/conditional/paginated S3 clients. It captures its own configuration
and signals. The node receives explicit policy and services. The application
checks both runtimes after the node has stopped and joined its owned work.

The local harness uses a private Docker network, a fresh RustFS bucket, random
temporary credentials and peer authentication, and three private 5 GiB ext4
loop images in Colima. Cleanup removes only these resources. It requires an
existing Linux Docker/Colima VM with at least eight CPUs. Each node has one CPU
and 2 GiB memory; RustFS and the load generator each have two CPUs. Do not use
the harness against a production store.

Build from the repository root. Choose a private image tag and target-cache ID
for this checkout; the revision label records the source used to build it.

```sh
docker build -f tools/perf/Dockerfile \
  --build-arg TARGET_CACHE_ID=cellar-my-checkout-perf-target \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
  -t cellar-embedded-perf:my-checkout .
python3 -m unittest discover -s tools/perf -p 'test_*.py'
python3 tools/perf/run.py --image cellar-embedded-perf:my-checkout \
  --cells 1000 --max-resident 512 --max-cached-routes 32 --warmup-seconds 30 \
  --max-requests 512 \
  --seconds 20 --repeats 2 --concurrency 32 128 \
  --shutdown-ms 60000 --scenario three_node_bucket three_node_fleet
```

Use an unused `--port` base if another local fleet is running. `--output` must
name a new directory. Raw results, image IDs, source hashes, resource samples,
state snapshots and logs stay there; credentials are not saved in the report.
The application selects a finite script-pool request limit with
`--max-requests`. The SDK's default is 64; this benchmark defaults to 512 to
allow root requests to retain their slots while nested cell calls settle under
the offered load. This limit is recorded with each run. It does not disable
admission control. Failed measurements remain in the report, and `completed`
is true only after all selected recovery and shutdown checks pass.
The application captures `--max-cached-routes` through
`ActorPolicy::max_cached_routes`; the default is 2,048, and zero disables idle,
unowned routing history. Each startup reports the limits it actually captured;
an image using different limits is rejected before load starts. Required state
snapshots check the cache bound after warmup, measurements, recovery, each
rolling handoff's subsequent writes, and the final preserving reload. Missing
or invalid observations leave the run incomplete. Analysis independently checks
every required saved snapshot. Owned cells, alarms and unfinished work retain
their records independently of this cache limit; it is not a whole-process
memory limit. Use more cells than the resident and cache limits to exercise
reclamation, and rebuild the measuring image when changing its source.
Summarize them with:

```sh
python3 tools/perf/analyze.py RUN_DIRECTORY OUTPUT_PREFIX
```

The load generator increments a durable per-cell counter and replaces its JSON
payload. It tracks every successful complete response, without retrying writes.
Every verification reads every cell and requires its counter to equal exactly
the acknowledged count and its stored payload digest to match the last acknowledged
request. The server computes SHA-256 from actual stored bytes on verification
GETs; the client derives its expected digest independently. Missing digests and
same-length corruption fail verification. The client also checks each write's
returned ordinal and never records failed or ambiguous attempts as acknowledged.
Existing counter-only ledgers are rejected. Client-side digest accounting adds
CPU work outside request latency samples but inside closed-loop throughput;
comparisons require fresh runs on the same workload revision.
Bucket mode kills all nodes, discards their local data
and verifies restoration. Fleet mode kills one node and verifies recovery on
survivors. Three-node scenarios then hand off and restart each node, verifying
both after takeover and after subsequent writes. After the fleet has stopped,
the final node restarts alone from its preserving-stop state and verifies all
acknowledged counters again.

Shutdown succeeds only when the returned SDK report proves drained ingress,
complete application events, cells and dispatches, a quiesced log, closed local
durability, and surviving caller runtimes. The final node uses Preserve and
must also prepare a clean reload. A zero process exit alone is insufficient.

Capacity runs behind HAProxy start controlled placement near the beginning of
an actual UTC minute, recorded in `*-setup-clock.json`. Cron remains enabled;
its scheduled queue metrics calls can otherwise claim all primary queues before
HTTP prewarm. The original guard still rejects any preclaimed critical root.
This setup policy is part of comparison compatibility.


## Core persistence baseline

The [counter request-path comparison](results/2026-10-18-counter-hot-path.md)
records SQLite cache and read-lock fixes with three nodes and 3,000 resident
counters. It includes the high-concurrency write-tail regression and local
measurement limits.

The [Cloudflare counter rerun](results/2026-10-18-counter-cloudflare-comparison.md)
compares the original and optimized builds on three 1-vCPU/3-GiB nodes with R2.
It records mixed performance, a rejected baseline write window and a refused
all-disk-loss restore. The run does not establish a consistent end-to-end gain
or full qualification.

The [PR #87 investigation](results/2026-10-18-pr87-investigation.md) isolates
its revisions locally, records write regressions and checkpoint/append waits,
and proposes bounded maintenance and transport qualification. It also fixes
stale Cargo artifacts in historical benchmark builds. No runtime improvement
is qualified by that investigation.

The [paced checkpoint comparison](results/2026-10-18-counter-maintenance.md)
tests age maintenance outside proof capture on the same resource limits and
3,000-counter workload. It separates mixed ingress from routing to each owner,
retains rejected pilot windows, and records per-cell receipts and missed
single-node recovery targets alongside the performance limits.

The [Cloudflare peer relay](cloudflare/README.md) carries native peer traffic
through the benchmark's WebSocket bridge. Its tests cover byte ordering and
flow control; its diagnostic isolates small-response TCP delays.

The [relay and recovery follow-up](results/2026-10-18-counter-relay-recovery.md)
compares socket settings on one live fleet, measures recovery upload phases,
and verifies acknowledged state and new writes after a node loss.

Use the existing counter workload alongside FleetCare to separate core durable
HTTP writes from the application's Queue, outbox and SQL projection work. Each
POST makes one storage transaction in one cell; the SDK output gate proves it
before the complete HTTP response is counted. The client changes the payload on
every request and does not retry writes. Keep all cells resident for this first
comparison so activation/eviction does not dominate the persistence measurement:

```sh
python3 tools/perf/run.py --image cellar-embedded-perf:my-checkout \
  --cells 128 --max-resident 128 --max-cached-routes 32 --max-requests 512 \
  --warmup-seconds 30 --seconds 20 --repeats 2 --concurrency 1 8 32 128 \
  --shutdown-ms 60000 --scenario three_node_bucket three_node_fleet
```

Run a separate case with `--log-level info` to save the existing
`log_ship_round` and `log_ship_loop` diagnostics in the node logs. Round records
include credited cells, LTX entry counts/bytes, capture duration and observed
submission-to-application delay. Loop records separate capture wall time from
idle, grouping and pipeline waiting. Credited cells and LTX entries are not
business-command counts; do not interpret them as transactions per commit or
submission-to-application delay as pure follower RTT. These logs span setup,
traffic and recovery; select the relevant traffic intervals before aggregation.
The load report's `started_unix_ms`/`finished_unix_ms` bracket requests including
the response drain; client and node wall clocks must agree for log correlation.
INFO logging can perturb timings, so use the default WARN runs for comparisons.

Change batching and executor isolation independently, compare both throughput
and tail latency on equivalent fresh runs, and retain every recovery and shutdown
gate. A failed handoff or missing durability proof leaves a candidate unqualified
even when its write samples improve. Shared-host measurements remain local
diagnostics, and capture's share of the loop is not a predicted API speedup.

## Writes in flight and ambiguous responses

The [128-cell fault report](results/2026-10-13-embedded-inflight-128.md) records
both completed scenarios, including the receipt checks before any replay.
The [128-cell isolation report](results/2026-10-13-embedded-isolation-128.md)
records the owner's typed lease-expiry fence, survivor verification before
replay, and exact reconciliation and preserving reload.
The [peer-partition report](results/2026-10-13-embedded-peer-partition-128.md)
records retained ownership and renewed bucket authority while peer paths fail,
including receipt verification before replay and after the final reload.

`cellar-perf-fault-cells` is a separate compiled SDK application for correctness
checks during process failures. It records each operation ID, payload SHA-256
and counter ordinal in the same storage transaction. Replaying the same ID and
payload returns the original receipt. Reusing an ID with another payload fails.
This is application idempotency policy; Cellar does not promise exactly-once
request delivery. The normal counter performance workload is unchanged.

Run the fault driver with an image built above:

```sh
python3 tools/perf/faults.py --image cellar-embedded-perf:my-checkout \
  --cells 128 --concurrency 16 --max-resident 16 --max-cached-routes 8 \
  --max-requests 128 --shutdown-ms 60000 --scenario bucket fleet
```

The host-side client journals planned operations, every attempt and every
outcome, flushing and syncing records before it issues writes. The driver
first acknowledges one write to every cell. It then forwards one write through
a local proxy that consumes the complete SDK response and drops the client's
connection. That receipt must survive even though the client never received
an acknowledgement.

Next, concurrent writes commit their local receipt and hold the handler for
ten seconds before returning. A diagnostic marker proves that a handler is
running after its local transaction; it is not an output-gate acknowledgement.
The driver requires that operation to remain pending at the client and kills
its actual owner inside the hold window. Bucket mode kills all three processes,
discards local state and restores from RustFS. Fleet mode kills the owner and
reads through the two survivors.

Before any retry, every acknowledged operation and the response lost at the
proxy must have the original durable receipt. Unacknowledged operations may
be absent or present exactly once. Each cell's counter must equal its distinct
receipts, with unique contiguous ordinals and matching payload hashes. Only
after that check does the driver replay the issued IDs. The final counters
must then equal the number of logical operations, including ambiguous ones,
and remain exact after the final node's preserving reload.

Required cache snapshots, captured startup policies, process kill observations,
returned shutdown reports and stage-specific client ledgers are saved beside
the raw receipts. The final audit rechecks those stage ledgers independently;
replay cannot conceal a missing acknowledged operation. Failures preserve
partial state captures and leave `completed` false. This checks process crashes
and deliberate client response loss.

Use `--scenario isolation` for a network-failure check on the same native SDK
path. The driver holds accepted handlers for thirty seconds and disconnects
the actual owner from its sole private network while its client operation is
pending. That cuts peer, bucket and public network access. The SDK must close
and join its owned work, report either its expired-lease fence or a distinct
replication failure, and leave both caller executors usable. The application
chooses a failing process exit after receiving that outcome; a process exit
alone proves neither fencing nor graceful drain.

The two survivors verify all acknowledged receipts before replay. The failed
node then restarts on the original network and recovers its predecessor before
acquiring a replacement lease. Reconciliation and the final preserving reload
retain the original operation receipts. This tests full node isolation.
Sustained load and production-scale acceptance remain separate work.

Use `--scenario peer-partition` to block traffic between the actual owner and
its two peers while retaining bucket and public access. The driver installs a
private filter chain inside only that owner's container network namespace,
using Colima's `nsenter` and `iptables`; it removes the chain before healing.
TCP probes must confirm both directions are blocked, all three bucket paths
remain reachable, and the other two peers can still reach each other. The
owner accepts new writes for at least two lease lifetimes. Bucket lease reads
and cell reads must retain the process generation and cell epoch while the
lease renews. The test checks receipts during the partition, then heals and
checks every acknowledged receipt before replay. Reconciliation and final
preserving reload remain exact. This checks one owner separated from two
peers; it does not cover arbitrary network topologies or a sustained load SLO.

The counter performance runs are bounded local recovery and saturation checks.
All nodes share one VM, disk and single RustFS server. That workload overwrites small values, uses
closed-loop traffic and injects failures between write phases. It does not
measure production network partitions, sustained independent arrivals,
unbounded data growth, hot-cell skew or long soaks. Fleet acknowledgement may
fall back to a bucket proof. Results do not certify a production fleet size.

### Native follower recovery cuts

Use [the witness driver](fleet_witness.py) for a disposable, single-host
receipt audit. It needs Python 3.11+, RustFS on PATH and the native fault
application. Each case starts isolated processes on loopback, uses new
credentials and kills only its own processes. Use a fresh output directory.
Keep its data, raw logs and operation journal outside the repository.

```sh
df -h ~/.cargo/targets/
cargo build --locked -p cellar-main --all-features --bin cellar-perf-fault-cells
root=$(mktemp -d "$HOME/Workspace/CrabBuild/witness-XXXXXX")
python3 tools/perf/fleet_witness.py "$root/default" --decisions
python3 tools/perf/fleet_witness.py "$root/default" --audit
python3 tools/perf/fleet_witness.py "$root/ordered" --decisions --transport stream --burst 2 --scenario fleet marker withheld survivor
python3 tools/perf/fleet_witness.py "$root/ordered" --audit --scenario fleet marker withheld survivor
```

The default cases are Bucket and Fleet controls, a retained follower,
the only follower withheld and returned, one survivor out of two, and a
corrupt retained bundle. The separate `marker` case denies the owner lease
write that would set the first peer acknowledgement marker. It releases
data uploads when that write is refused. Keep this case short so the
owner can still demonstrate verified bucket fallback before lease expiry.

The client fsyncs original attempts and outcomes, including one successful
upstream reply that never reached the client. The offline audit checks
checksums, acknowledgement order, proof counts, refusal evidence and the
pre-replay state. With `--decisions` it also checks the final gate counts
and a new generation with fresh counters. A serial fixture permits exact
count reconciliation. Production workloads can share barriers. These cuts
exercise the [local Fleet acceptance cases](../../docs/design/fleet-durability/qualification.md)
and do not qualify independent disks or zones.

## Protected Fleet limits

Use the same binary and private parent directory as the witness driver.
Each run creates a new disposable deployment with three logical placement
labels on the local machine. It verifies bucket fallback below minimum
width, then blocks data PUTs while allowing lease renewals. The next
write must wait for storage after a trip. After healing, the original
ticket needs a bucket decision and a new write must get a peer decision
without restart. Samples, original receipts and store requests stay local.

```sh
for transport in http stream; do
  python3 tools/perf/fleet_limits.py "$root/rows-$transport" --transport "$transport" --trigger Rows
  python3 tools/perf/fleet_limits.py "$root/age-$transport" --transport "$transport" --trigger Age
  python3 tools/perf/fleet_limits.py "$root/bytes-$transport" --transport "$transport" --trigger Bytes --fence
done
```

The byte case uses a 900-byte limit for the fixed receipt workload.
`--fence` waits for drainage, denies all storage requests including
renewals, checks the expired-lease outcome of every node, and restarts
the same three disks to verify the receipts before replay.

For a live same-width replacement, run the
[placement driver](fleet_placement.py). It loses one follower after
coverage, offers a replacement sharing the owner host and another
sharing its zone, then starts an independent replacement. The owner
must use bucket proof while short and activate a later log epoch
before resuming peer proof. The host and zone labels are synthetic.

```sh
python3 tools/perf/fleet_placement.py "$root/placement" --transport http
```

The [daemon check](fleet_daemon.py) uses the compiled native counter
and a disposable RustFS bucket. It checks refusal before provisioning,
policy conflicts and a Fleet write witnessed by two bucket-only nodes.

```sh
cargo build --locked -p cellar-main --all-features --bin cellar-native-counter
python3 tools/perf/fleet_daemon.py "$root/daemon"
```

### Protected Fleet fault cuts

Use a new directory for each case. The relay delays one follower response,
then drops peer connections while storage remains available. The stale
case returns an expired load sample on lease reads while preserving the
stored lease. The marker case refuses the activating lease write. The
stall case blocks a real bundle request, checks the charged buffers and
renewal, kills the owner and discards the interrupted request. It verifies
the original receipts after a restart on the same disk. The uncovered
limit case isolates the whole store before the last peer proof has drained.

```sh
for transport in http stream; do
  for fault in peer stale marker stall; do
    python3 tools/perf/fleet_faults.py "$root/$fault-$transport" --transport "$transport" --case "$fault"
  done
  python3 tools/perf/fleet_limits.py "$root/uncovered-$transport" --trigger Rows --transport "$transport" --uncovered
done
```

Inspect `samples.json`, `pre-replay.json`, `store-requests.json` and
`result.json` together. A timed-out operation remains ambiguous until
the receipt inspection. Retain failed runs separately from successful
repetitions. Keep node roots and raw logs private.

## Requested-size HTTP capacity lab

FleetCare's `--profile capacity --node-resources capacity` selects 3,000 roots
on three 2-vCPU/4-GiB containers with private 10-GiB disks. See the
[FleetCare capacity instructions](../../examples/fleetcare/README.md#three-node-3000-cell-capacity-test).
`COLIMA_PROFILE` and a matching `DOCKER_CONTEXT` select an isolated VM without
changing the user's default Docker context. `--store-cpus` and
`--store-memory-gib` vary backend headroom independently of the application
limits. Dead dependency checks stop new load phases and save OOM/exit evidence.
A dedicated, idle physical host is needed for credible capacity comparisons;
container pinning within a shared VM does not isolate competing macOS work.

The independent FleetCare client wakes up to 20 ms before an arrival and spins
until its original deadline. This can use one CPU from the existing two-CPU
client budget; report that cost alongside generator timing. Actual send and
finish timestamps retain schedule debt and failures in latency. Real HTTP windows must still meet generator timing
and complete correctness/shutdown gates.

For private VM startup/shutdown, pass the Colima profile explicitly without
private Docker context environment settings. Capture and preserve the currently
configured global context rather than assuming its name. Docker operations
retain the private context, and fleet creation must verify the actual RustFS
image against the frozen reference identity.

`--ingress haproxy` sends all FleetCare client actions through one private HTTP
round-robin load balancer, with no retries or redispatch. It requires capacity
nodes, a 12-CPU VM and a two-CPU RustFS budget so proxy/client/node CPU sets stay
separate. `--mixes all-read` visits every manifest root cyclically; `core` and
`write` retain their business-operation weights. Save backend counter deltas
and per-window cell coverage alongside latency and resource evidence; equal
ingress counts alone do not establish balanced cell-owner work. Capacity runs
serially initialize critical Queue/DLQ/SQL and Inventory-0 roots through HTTP before workflow
seeding, then enforce the captured owner mapping at every load boundary. Each
node must own one primary queue, one DLQ, six SQL roots and two Inventory-0 cells. These observations
remain outside timed windows, and the setup policy is part of compatibility. See the
[load-balancer instructions](../../examples/fleetcare/README.md#http-load-balancer).

Capacity HAProxy setup aligns its initial cursor with at most two extra manifest
GETs, then requires the thirty critical requests to select node2/node3/node1
in order. This fixes cross-run identity rotation; selected backends and actual
owners are still verified independently outside measured traffic.

## JavaScript and TypeScript adapters

The [JS/TS bridge benchmark](javascript/README.md) compares embedded V8 and Node.js
with identical typed workloads, buffered HTTP throughput, durable counter TPS,
latency distributions, resource samples and cold-storage reconciliation.
