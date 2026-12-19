<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Multi-Raft Quorum performance qualification

Purpose: Define how to qualify Quorum throughput and latency using TiKV scheduling, persistence and replication techniques while preserving Cellar's SQLite and recovery guarantees.

**Proposed profile v2 · MR-14 · Unqualified.** The first decision is whether
three independent **4-vCPU hosts** can sustain **500 mutations and 500 reads per second**
across 1,000 active cells for 30 minutes. The production goal is **5,000 combined
operations/s for six hours**. These are engineering targets. Only measured,
reconciled runs can establish capacity.

[Multi-Raft index](README.md) · [Release gates](qualification.md) ·
[TiKV investigation](tikv-performance.md) · [Local runner](../../../tools/perf/raft-performance.md)

## Why start with SQL and storage

The [distributed pilots](idle-state/object-store.md#admission-batching-and-committed-tails-on-25c42a520)
used 50 three-voter groups on one Colima VM. All measured histories failed
reconciliation. These counts cover 15 seconds of successful replies before
drain. Unresolved counts include the final outcomes of submitted commands.

| Quorum pilot | Reads/s | Mutations/s | Total/s | Unresolved |
| --- | ---: | ---: | ---: | ---: |
| Three nodes, 16 MiB envelope | 83.8 | 56.4 | 140.2 | 320 |
| Three nodes, 1 MiB envelope | 355.0 | 47.1 | 402.1 | 31 |
| Five nodes, 16 MiB envelope | 66.9 | 19.2 | 86.1 | 597 |

At the default limit, three-node command preparation averaged 3,156 ms.
Shrinking the envelope moved pressure to worker queues and reduced successful
writes. Mean engine sync grew from 13.24 to 39.31 ms on five nodes sharing the
disk. Establish an independent-host baseline before changing replication.
Use `beb38a259` as the first control. It includes the controller slot handoff
fix that postdates these measurements. Rebuild the control and record its
full revision and executable digest.

### What to borrow from TiKV

TiKV's [Multi-Raft description](https://tikv.org/docs/deep-dive/scalability/multi-raft/)
explains how a node schedules independent groups, batches log writes and
shares connections. Cellar already has these mechanisms in part. The
[source comparison](tikv-performance.md#mechanisms-in-the-inspected-tikv-source)
records the inspected revisions and the differences in apply and recovery.

The [TiKV 5.1 RawKV overview](https://tikv.org/docs/5.1/deploy/performance/overview/)
reports 212,000 point reads/s in workload C and 43,200 updates/s in workload A
on three nodes with 40 vCPUs, 64 GiB and NVMe. A [separate example](https://tikv.org/docs/5.1/deploy/performance/instructions/)
shows about 18,865 reads/s and 18,877 updates/s with p99s of 11 and 53 ms.
These runs exercise different operations, hardware and concurrency. Cellar
also executes application SQL, captures changes, publishes per-cell images
and retains receipts. Use TiKV to choose experiments. Derive Cellar capacity
from end-to-end measurements on the declared hardware.

## Recommended execution architecture

The diagram follows a new mutation from ingress to acknowledgement in a
stable RF3 group. Each host runs the same machinery for the groups it leads
and follows. The dashed branch shows independent archive work. The read
branch uses the benchmark's consistency contract.

```mermaid
flowchart TD
    A["Distributed requests across 1,000 cells"] --> B["Resolve cell, group, leader and epoch"]
    B -->|Mutation| C["Bounded command and SQL admission"]
    B -->|AtLeast read| R["Admit on a voter and check the read token"]
    R --> S["Read a sufficiently recent published image"]
    S --> T["Read response"]
    C --> D["Stage private SQLite changes in parallel across cells"]
    D --> E1["Raft group 1"]
    D --> E2["Raft group 2"]
    D --> EN["Raft group N"]
    E1 --> F["Shared Raft persistence batch on this host"]
    E2 --> F
    EN --> F
    F --> G["Sync local log and settle each group's ticket"]
    F -->|Eligible appends after admission| H["Pipeline replication to followers"]
    H --> V["Followers persist before acknowledging"]
    G --> I["Raft commit per group with a durable majority"]
    V --> I
    I --> J["Apply in order and publish the SQLite image"]
    J --> K["Verify the receipt and issue a read token"]
    K --> L["Quorum response"]
    J -.-> M["Archive committed tails or a full checkpoint"]
    M --> N["Publish to object storage and verify coverage"]
    N --> O["Reclaim eligible history after retention checks"]
```

### What the runtime guarantees today

1. **Route and stage.** Resolve the current owner and validate the cell
   incarnation, authority and epoch. Bound pending commands and SQL bytes
   per node and group. The [SQL pool](../../../crates/cellar/durability/raft/host_sql/cell_groups/mod.rs)
   can prepare different cells concurrently. Serialize writers for a cell,
   execute against private state and propose the captured change and
   command outcome. Followers apply the replicated change without running
   the application handler again. A staged image is invisible to readers.
2. **Persist and replicate.** The [node worker](../../../crates/cellar/durability/raft/cell_groups/runtime/worker.rs)
   batches ready writes from independent groups. Each group keeps its own
   term, log indexes and completion ticket. The [group owner](../../../crates/cellar/durability/raft/cell_groups/owner.rs)
   can send eligible append messages once persistence admits that ticket,
   overlapping network I/O with local sync. Messages that require persistence
   wait for completion. A shared flush creates no cross-group transaction.
3. **Commit and reply.** For a current-term proposal under stable RF3,
   the leader and one durable follower suffice. Raft determines commitment
   under the active membership. Apply committed entries in group order and
   publish the resulting state. The [response path](../../../crates/cellar/durability/raft/cell_groups/dispatch/command/output.rs)
   binds the receipt to the command ID, operation, contract digest, request
   digest and cell history. A timeout can leave a committed result. Reconcile
   with the original identity before issuing another mutation for that cell.
4. **Read.** Send the last acknowledged token with the next `AtLeast`
   request. A designated follower must satisfy the token before serving.
   Record lag, waiting and rerouting separately. Run linearizable reads
   with their own [read barrier](../../../crates/cellar/durability/raft/cell_groups/runtime/reads.rs)
   and score them separately.
5. **Archive.** The [archive worker](../../../crates/cellar/durability/raft/cell_groups/controller/archive/job.rs)
   can cover multiple committed changes in one background job. A Quorum
   response can precede remote coverage. If either the request or the
   stored receipt requires S3, wait for the remote proof before responding.
   Keep uncovered history protected and apply backpressure when retention
   fills. Verified coverage alone cannot release a snapshot or repair pin.

The existing worker drains ready work without waiting for a batch to fill.
P2 tests a bounded wait under load. P3 tests deeper pipelining only after
measuring the overlap already available. Neither experiment changes when
a command can be acknowledged.

## Workload and acceptance thresholds

Freeze the following profiles before collecting evidence. All rates are
fleet-wide. Require both operation classes to meet their own floors in
**every complete measurement minute**. The first target requires at least
30,000 reads and 30,000 mutations in each of 30 consecutive minutes.
Compute nearest-rank latency percentiles separately for each class over the
entire window. Treat the table values as upper bounds and report the worst
minute as well.

| Proposed profile | First qualification | Production | Stretch |
| --- | ---: | ---: | ---: |
| Hosts × vCPUs × GiB per host | 3 × 4 × 16 | 3 × 16 × 64 | 5 × 32 × 64 |
| Active cells / groups / cells per group | 1,000 / 50 / 20 | 10,000 / 100 / 100 | 100,000 / 500 / 200 |
| Offered/s, half of each class | 1,020 | 5,100 | 15,300 |
| **Minimum combined successes/s** | **1,000** | **5,000** | **15,000** |
| Minimum successful reads/s | 500 | 2,500 | 7,500 |
| Minimum successful mutations/s | 500 | 2,500 | 7,500 |
| Read p50 / p99, ms | 10 / 50 | 5 / 20 | 3 / 15 |
| Mutation p50 / p99, ms | 30 / 150 | 15 / 75 | 10 / 50 |
| Continuous healthy measurement | 30 min | 6 h | 24 h |

Repeat the 1,000-cell, 50-group profile unchanged on every hardware tier.
For scaling, run three and five identical 16-vCPU hosts at the same load,
then raise only the arrival rate. Measure the largest passing rate per host
and per fleet. Separately vary occupancy at 10,000 cells using 50, 100 and
200 groups. Verify capacity before selecting an occupancy. A larger
population, more groups and more CPU in the same trial cannot isolate scaling.

- Use RF3, balanced leaders, warm cells, 4 KiB seed padding, 64-byte and
  1 KiB request payloads, the 16 MiB encoded delta ceiling and the reference
  conditional mutations. Record actual changed pages, encoded delta sizes
  and changed versus conditional no-op results. Report cold activation,
  large state, hot keys, write-only and linearizable reads separately.
- Schedule open-loop arrivals across all cells and groups. Route commands
  to assigned leaders and `AtLeast` reads to designated followers with the
  previous acknowledged token. Validate actual ingress, forwarding, serving
  voter, leadership and completed cells. Every active cell must complete
  both operations during the window. Keep one outstanding request per cell
  for this serialized oracle. Never replace a busy cell with an easier one.
- Preserve the five-second request deadline, 300-second retry window and
  30-second warmup. Measure from scheduled arrival through response including
  generator delay, invocation ledger sync, routing and server work. Report
  p50/p95/p99/p99.9 and terminal latency by operation. Credit a measurement
  request only in the minute its validated success arrives. Exclude warmup,
  drain and recovery completions. Track late, busy, rejected, timed-out,
  failed and ambiguous outcomes against all offers.
- For healthy acceptance require zero ambiguous outcomes, zero server
  refusals, zero incorrect results and at most 1% unsuccessful offers per
  class including generator skips. Any missing interval, dropped evidence
  or unverified replica fails the run. Keep at least 10% memory headroom
  per host, no swap or OOM, bounded queues, and no sustained growth in
  retained log or checkpoint debt. Measure oldest uncovered commit age per
  group throughout traffic. Require at most 60 seconds and complete verified
  coverage within 60 seconds after the last commit.

### Starting with four vCPUs per host

Start with three independent hosts, each with four sustained vCPUs, an
assumed 16 GiB of RAM and local NVMe. Run the generator elsewhere. The
memory assumption covers the small reference workload and must pass the
capacity checks below before launch. Record CPU model, SMT, storage and
throttling. Avoid relying on temporary CPU burst credits.

| Per-host planning quantity | Derivation at the 1,000/s floor |
| --- | --- |
| Voters and leaders | All 50 groups have a voter on every host. Place 17, 17 and 16 leaders across the hosts. Each host holds 1,000 cell replicas. |
| Foreground requests | With uniform traffic, each host leads 160–170 mutations/s and serves about 167 reads/s. |
| Replicated work | Each host must keep up with all 500 mutations/s across its leader and follower groups. Measure actual log bytes, changed pages and apply work including no-ops. |
| CPU budget | At a proposed 70% average CPU target, each host has 2.8 CPU-seconds/s. Across the fleet this allows 8.4 CPU-ms per successful operation at 1,000/s, including replication, reads, retries and archive work. |

Use 70% as a sizing signal. Report the busiest host and CPU time per
successful operation alongside wall-clock latency. A fleet average can
hide a saturated worker. At 1,020 offers/s the 1% loss ceiling also requires
at least 908,820 successes per class over 30 minutes with an exact 50/50
split. Both that bound and the per-minute floors apply.

1. Run the [rate sweep](#run-order-and-acceptance) with the reference
   worker settings. Compare two and four SQL workers per host using
   [`RAFT_SQL_WORKERS`](../../../tools/perf/raft_node.rs) at the same rate.
   Keep queue limits, apply credit, log sync and archive policy fixed.
   Measure runnable time, SQL queue wait, heartbeat delays and apply lag.
   Worker counts control concurrency and do not reserve dedicated cores.
2. If CPU is saturated, profile the busiest threads. If CPUs have spare
   time, check SQL credit waits, log sync, peer RTT and follower apply
   before changing host size. If only four-vCPU machines are available,
   repeat on five identical hosts with 10 leaders and 30 voter replicas
   per host, RF3 unchanged. Each host then handles about 300 replicated
   mutations/s at the same fleet rate. Verify placement before timing.
3. If the target fails, repeat the highest safe diagnostic step for 30
   minutes and report the measured rate and limiting resource. Keep the
   1,000/s gate open. When available, compare three 8-vCPU hosts at the
   same memory, storage, topology and load to isolate the CPU effect.

### Capacity checks that drive the design

At 500 mutations/s on 50 groups each group must sustain 10 mutations/s.
The 5,000 ops/s goal on that same layout needs 50 mutations/s/group, or
one every 20 ms on average. This interval measures group throughput.
Concurrent requests can have different end-to-end latencies. Compare
committed entries per group per second with time
spent waiting for a previous persistence or apply completion.

The [reference limits](../../../tools/perf/raft_limits.rs) allow 512 MiB
of SQL credit per node. Four maximum payloads plus overhead permit at most
seven simultaneous full-size stages. With balanced leadership on three
hosts and no other users, 21 slots at 500 or 2,500 mutations/s allow about 42 or
8.4 ms of mean **full-credit occupancy** respectively. Measure acquisition
to shrink or release separately from time waiting for a slot. Recompute
from actual per-host shares and byte-time when reservations shrink.

## Implementation order and decision rules

Change one mechanism per comparison. Retain the last validated control
whenever a candidate fails a safety check. A phase target is a decision
point for further investigation, never evidence of a gain.

| Step and owner | Work and measurements | Decision |
| --- | --- | --- |
| P0 · Harness and storage | Port the reference driver to independent hosts. Compare a shared device with separate Raft and SQLite devices on the same machines. Record device mapping, sync distributions, queue depth, CPU throttling, peer RTT and I/O pressure. | Reproduce the baseline, identify the first saturated resource and select a repeatable hardware profile. |
| P1 · [SQL admission](../../../crates/cellar/durability/raft/host_sql/cell_groups/admission.rs) and [workers](../../../crates/cellar/durability/raft/host_sql/cell_groups/mod.rs) | Time each bank, writer gate, worker queue, private open, SQL execution, capture and publish. Compare fair deadline-aware admission with enforceable smaller initial reservations. Charge growth before allocation, bound waiters, preserve apply capacity and release credit on cancellation. | Reach 1,000/s with 500 writes/s. If workers saturate after bank pressure falls, reduce stage work before admitting more requests. |
| P2 · [Runtime](../../../crates/cellar/durability/raft/cell_groups/runtime/worker.rs) and [log](../../../crates/cellar/durability/raft/storage.rs) | Compare existing ready-work draining with byte-, count- and time-bounded cross-group log batches. Sweep no wait, 0.25 ms and 1 ms under backlog. Flush sparse traffic immediately. Measure requests, entries and groups per sync, bytes, queue delay and sync time. | Test 2,500/s on production hardware. Investigate 8–32 records/sync under load. Reject extra delay without a repeatable end-to-end gain. The earlier drain change yielded 1.92 vs 1.93 groups/sync. |
| P3 · Replication and apply | First overlap independent groups and reuse bounded peer connections. Separate control traffic from data backpressure. Profile follower apply and per-image barriers. Consider multiple outstanding Ready batches per group only if head-of-line blocking persists. | Test 5,000/s. Require ordered completion tickets, bounded bytes, failure of dependent work after persistence errors, and crash/replay tests before enabling deeper pipelines. |
| P4 · [Archive](../../../crates/cellar/durability/raft/cell_groups/controller/archive/job.rs) and [checkpointing](../../../crates/cellar/durability/raft/cell_groups/controller/checkpoints.rs) | Isolate archive I/O and memory. Track verified cut age, reclaimable positions, checkpoint bytes, GET/PUT starts by family and cost per million successful mutations. Compare bounded committed tails against full cuts with independent replay. | Sustain 5,000/s for six hours with bounded lag, log reclamation and no foreground starvation. Measure S3-durable responses separately. |
| P5 · Fleet | Balance leader and follower work across five hosts, measure per-node skew, move replicas under traffic, then remove two hosts after verified settlement. Repeat the original survivor load. | Qualify scale-out and scale-in before pursuing 15,000/s. Report movement time, learner catch-up, survivor p99 and spare capacity. |

Keep quorum persistence, committed image publication and receipt checks on
the acknowledgement path. A successful local disk flush alone cannot
release a response. Preserve per-group ordering, activation and epoch checks,
and the exact read contract. Never disable sync, turn off background archives
or lower the accepted delta ceiling to pass a comparison.

## Execution protocol

### What works today

Use a clean checkout with a fresh private lab directory on the workspace
volume. The following commands generate and inspect the local profile without
starting a fleet. Follow the [distributed runner instructions](../../../tools/perf/raft-performance.md#distributed-traffic-across-1000-active-cells)
for a short run, image verification, evidence retention and cleanup.

```sh
lab=$(mktemp -d "$HOME/Workspace/CrabBuild/quorum-plan.XXXXXX")
python3 -B tools/perf/raft_distributed.py --nodes 3 --seconds 15 --warmup 0 > "$lab/pilot.json"
python3 -B tools/perf/raft_distributed.py --nodes 3 --sustained --seconds 1800 --warmup 30 > "$lab/long.json"
python3 -B tools/perf/raft_run.py --profile "$lab/long.json" --profile-name local-3-1k --capacity-only
```

### Local two-vCPU sweep

The default Colima profile pins one vCPU and 3 GiB per Cellar container.
Use `--dual-cpu` for three 2-vCPU, 4-GiB voters with swap disabled. Assign
CPUs 0–1, 2–3 and 4–5 respectively, then CPUs 6–7 and 4 GiB to RustFS.
The guest must expose at least nine CPUs and 17 GiB. Keep the generator
on the host and record host swap and competing work. This experiment
measures contention on a shared machine. It cannot establish the capacity
of independent four-vCPU hosts.

Generate a separate catalog for each diagnostic rate. The example also
generates the full-rate qualification catalog. The commands only prepare
profiles. Run each with an immutable matching image and a fresh directory
using the [MR-14 runner](../../../tools/perf/raft-performance.md). Stop
and verify the containers for one run before starting the next.

```sh
for rate in 100 250 500 750 1020
do
  python3 -B tools/perf/raft_distributed.py --nodes 3 --dual-cpu --sql-workers 2 \
    --rate "$rate" --warmup 30 --seconds 120 > "$lab/rate-$rate.json"
done
python3 -B tools/perf/raft_distributed.py --nodes 3 --dual-cpu --sql-workers 2 \
  --rate 1020 --warmup 30 --seconds 1800 --sustained > "$lab/dual-long.json"
```

Keep the 1,000/s gate fixed even for the lower rates. For each step report
the two operation rates, per-class latency, refusals, busy cells, ambiguous
results, resource peaks and verification status. Compare `--sql-workers 4`
at the same load. The worker count is recorded in the node samples.
Stop escalation if a mutation becomes ambiguous or retention is unsafe.
Retain the invocation ledger and report incomplete windows explicitly.

The local sustained checker now reconstructs successes in each minute by
operation and planned node, excludes drain, checks both operations for
every cell and enforces separate success, latency and loss thresholds.
The independent analyzer recomputes these values from the ledger. A traffic
pass still needs the resource, archive, topology and history checks. The
`--isolated-storage` option verifies guest filesystems. Trace the mounts to
their backing devices before claiming physical isolation.

For P1, equal-size public SQL retries share a FIFO turn to claim returned
node credit. Only the current claimant waits on the bank. Different sizes
can make progress independently. The turn ends before revalidating routing,
authority, writer ownership and group capacity. The registry of weak turns
is bounded by the pending-cell limit. Overflow competes directly for the
same credits. RPC and binding paths still wait without preclaiming bytes.
The first sweep used full reservations. The follow-up below keeps the
same byte ceilings and changes when ordinary commands acquire credit.

### Local sweep results on 2026-12-15

**Qualification failed at the warmup gate.** Two SQL workers reached a
complete 120-second measurement at 100 offers/s, with 11,983 successes
inside the window. The other 17 replies arrived during drain. Replay
verified all 12,000 operations, all 3,000 replicas and final archive coverage
for all 1,000 cells. Both latency targets failed. Every other trial stopped
on ambiguous mutations during warmup. None of the warmups below counts
as a sustained measurement.

| Offers/s | SQL workers per node | Phase scored | Reads/s | Mutations/s | Read p99 ms | Mutation p99 ms | Ambiguous mutations | Server refusals |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 2 | 120 s measurement | 49.96 | 49.90 | 53.15 | 1,254.35 | 0 | 0 |
| 250 | 2 | 30 s warmup | 54.63 | 44.83 | 71.87 | 4,975.15 | 514 | 16 |
| 250 | 4 | 30 s warmup | 61.03 | 50.47 | 37.82 | 4,996.73 | 405 | 12 |
| 100 | 4 | 30 s warmup | 49.93 | 48.93 | 108.56 | 4,399.19 | 4 | 1 |

Rows are in run order. Every run used fresh data, the 16 MiB envelope,
a 50/50 schedule and a 256-request cap. Rates and percentiles count only
successful responses within the displayed window. Errors include drain.
At 250 offers/s, the generator skipped 3,773 and 3,513 of 7,500 arrivals
respectively. The servers returned HTTP 503 deadline errors for the
ambiguous writes and explicit overload for the refusals. Their ledgers
cannot establish whether the ambiguous commands committed. Never replay
them as new mutations. The 500, 750 and 1,020 steps and 30-minute trial
were withheld under the stop rule.

At 250 offers/s, mean command preparation took 3,478 and 3,459 ms for
two and four workers. Mean SQL worker queue waits were 0.21 and 0.18 ms.
The node SQL bank recorded 2,073 and 2,151 internal refusals including
retries. SQL staging averaged 361 and 335 ms and Raft file sync averaged
13.83 and 12.57 ms. These intervals can overlap. No container showed
CPU throttling or an OOM kill. The host was swapping and all four
containers wrote to the same guest device. The comparison cannot
isolate a worker-count effect or establish an independent-host ceiling.

The next experiment was to separate time waiting for node credit, fresh authority, writer
ownership and private workspace opening. Track the original deadline and
proposal state through every wait. Repeat 100 and 250 on isolated devices
and reconcile every ambiguous command before increasing load. Keep the
default worker policy unchanged pending matched successful trials.

The Linux lab build matches the source inputs at `6243f8bfc` after
rebasing onto the merge of PR #410. The executable SHA-256 is
`41eaa7a126b4a3104c77a825d1904e709d377dad436ec9e85750dfaff99db447`.
The build and ledgers remain local. Use the matching checkout to rerun
the image because the manifest includes test files and runner docs.

### P1 follow-up with separate guest disks

For public single-stage commands, reserve the input, maximum result and
4 KiB of overhead while waiting for private workspace preparation. Keep
the physical workspace reservation separate. Before opening the executor,
grow **both** node and group credit by four maximum payloads. If the group
refuses, return the extra node credit. Either refusal prevents callback
entry. RPC continuations and maintenance keep their full reservations.
This reduces speculative occupancy only. Capture still needs its full
bound, and growth can refuse a command after workspace I/O.

Measure `sql_credit_wait` and `sql_writer_wait` per retry wait,
`cell_command_authority` per authority lookup and `sql_private_open`
across the private opening lane, including its queue and
`sql_capture_growth`. These are nested or repeated intervals with
different denominators. Never subtract their means to infer residual time.

Leave time for the group's recent settlement bound when admitting speculative
SQL. Keep the caller deadline unchanged. A joined pre-entry failure can
clear only the uncertainty added by this attempt. A lost reply still
quarantines the cell.

Use `--isolated-storage --observe-log-reclamation --reconcile-ambiguous`
with a short, healthy, balanced Quorum run. After ambiguity the runner
stops traffic, journals two submissions per quarantined identity using the
original input, ID and retry deadline, checks stable receipts, replays
the history and verifies follower reads against the recovered versions.
Use `python3 -B tools/perf/raft_analyze.py --recovery-only "$run"` for an
independent audit. A retry may commit an originally uncommitted command.
This proves its final outcome only. The traffic run still fails and
recovery contributes zero scored successes. Never renew an expired ID.

#### Split-disk sweep on 2026-12-15

Keep three two-vCPU, 4 GiB voters, two SQL workers per voter, RF3,
50 groups of 20 cells, a separate RustFS container and the original 50/50
traffic schedule. Each run starts with fresh data. The guest uses three
12 GiB ext4 disks. Cgroup write counters show SQLite on 253:32, Raft on
253:48 and RustFS on 253:64. These disks share one physical external
drive. The Mac used swap. There was no voter CPU throttling in the first
two warmups. The first candidate startup with temporary SSH forwarding
exceeded the initial 60-second archive deadline. After restarting the VM
with automatic forwarding restored, it drained in 59.62 seconds.

The following table reports 30-second warmups at 100 offers/s. Count only
successful replies inside the window for rates and latency. Include drain
for refusals and ambiguity. A refusal is a failed request.

| Build | Reads/s | Writes/s | Write p99 ms | Server refusals | Ambiguous writes | Generator skips | Mean preparation ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Full reservation control `6243f8bfc` | 27.53 | 12.63 | 5,010 | 14 | 757 | 982 | 4,214 |
| Two-stage credit `544ad438f` | 32.50 | 7.90 | 5,057 | 302 | 650 | 785 | 3,698 |

The two-stage build recorded no SQL credit or writer waits. Across
1,239 commands, authority lookup averaged 0.895 ms. The SQL worker queue
averaged 1.51 ms across 4,192 operations. Of 1,006 private openings,
505 failed. Mean opening time including the lane wait was 4,522 ms.
All 501 capture growth attempts succeeded. Raft file sync averaged 24.72 ms.
Voters averaged 0.11 CPU cores each. Removing credit waits exposed a
queue ahead of the physical workspace. The lower mean command preparation
time includes refusals and did not improve successful write throughput.

All 650 uncertain identities passed a separate audit of 1,300 successful
original-ID submissions and 650 follower reads. None can be credited
to the timed window. Earlier control runs have no corresponding receipt
evidence and their retry windows have expired.

The original control recorded **60.32 seconds** for initial archive
coverage. The runner previously accepted an over-budget scan if the last
cell was covered. The runner and offline analyzer now check elapsed time
even on successful scans. Treat the control as diagnostic.

#### Bounded workspace experiment

Build `394238834` limits speculative rooted openings to one active and
one waiting per SQL worker. A full queue returns overload before entry.
The bound changes admission for ordinary public commands, including in
the production host. It is experimental and needs a matched availability
comparison before rollout. The first attempt lost Colima port forwarding
during store startup. Fresh runs with ordinary polling and with HTTP
connection reuse for startup checks both exceeded the initial archive
limit.

For a separate diagnostic, delay each seed POST by 125 ms, then restore
the original HTTP client before warmup. This change to initialization
makes the run unsuitable for a direct speedup comparison. Initial archive
coverage took 55.52 seconds. Warmup had 1,075 refused writes out of 1,500
and no ambiguity. During the next 120 seconds all 12,000 planned requests
were submitted across 1,000 cells.

| Operation | Offered | In-window successes | Successes/s | p99 ms | Refusals | Ambiguous |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Read | 6,000 | 6,000 | 50.00 | 434 | 0 | 0 |
| Mutation | 6,000 | 1,408 | 11.73 | 3,323 | 4,575 | 0 |

Another 17 writes succeeded during drain. Ledger replay verified the
recorded history of all 1,000 cells. All 3,000 replica reads matched the
recorded state, scope, member and minimum index. The final archive missed
its 60-second deadline after that verification. Only 1,158 of 1,408
in-window commands changed application state (9.65/s).
The three planned ingress shares were 2,408, 2,493 and 2,507 successful
operations in the measurement window. No voter showed CPU throttling.
All 4,575 refusals were counted at private opening. Mean private opening
was 900 ms across 1,425 admitted commands. Authority lookup averaged
0.97 ms, worker queue time 1.86 ms and Raft file sync 27.95 ms.
There were no credit waits, growth failures or writer waits.

**Qualification failed.** At 61.73 successful operations/s with 76.25%
write refusals, stop before 250, 500, 750 and 1,020 offers/s and withhold
the 30-minute trial. First separate lane wait from workspace allocation,
executor open and cleanup. Measure the archive backlog by group through
initialization and steady load. Compare matched runs with independent
physical I/O before tuning the lane count or starting Raft batching.
The startup pacing was a local diagnostic only. The subsequent archive
deadline fix changes the image source manifest, so rebuild for new runs.

### P1.1–P1.5 workspace experiment

Use the same balanced RF3 schedule with a 300 ms delay before each seed
write. No delay is added to warmup, measured arrivals or receipt recovery.
Keep the foreground durability contract, SQLite capture ceilings and
60-second archive deadline fixed. A full slot reserves 64 MiB of image,
512 MiB of WAL, 48 MiB of capture and 16 MiB of housekeeping. The original
inventory budget of 1,408 MiB could fit at most two such workspaces before
other bytes consumed the remainder. The local experiment budgets eight
slots plus 768 MiB of image allowance, or 5,888 MiB per voter. The runner
checks the available SQL disk before enrollment and verifies each node's
configuration again at sample boundaries.

Use the rate catalogs above with `--isolated-storage`,
`--observe-log-reclamation`, `--reconcile-ambiguous` and
`--seed-delay-ms 300`. Leave the original budget at `--workspace-slots 1`.
Compare `--workspace-slots 8` with and without `--reuse-cell-writers` on
the same image. The diagnostic recovery flag is only for short runs.

| Step | Change | Interpretation |
| --- | --- | --- |
| P1.1 | Measure workspace lane wait, capacity backoff, allocation, executor opening, warm checkout and settlement cleanup separately. Count queue saturation and expiry separately. | Allocation counts physical attempts. A single command can retry. The lane timer includes uncontended acquisition. |
| P1.2 | Keep one fully charged settled writer per SQL worker when explicitly enabled. | A cold start, leader change or different committed image cannot use a stale handle. Compare actual reuse counts before attributing gains. |
| P1.3 | Reserve disposable directory identity and bytes under the extent inventory mutex, then allocate outside the shared image I/O queue. | Durable creation and image publication retain their barriers. Failed creation still quarantines the inventory. |
| P1.4 | Keep the warm SQLite connection, capture handle and working lock on the owning SQL worker. Release the retired preview and log reservation on the joined cleanup task. | A candidate becomes reusable only after exact settlement and successful cleanup. Shutdown closes retained connections. |
| P1.5 | Check a live, already unretained preview under the metadata mutex. Serialize real retention changes as before. | This avoids a redundant wait behind other image work. Archive and publication I/O can still share the physical disk. |

Writer reuse defaults to off. For eligible public commands, the cache
retains a weak activation fence, never execution authority. Admission
checks the exact group, owner, term, route, cell version, schema, local
inventory and frozen image. It checks WAL size, quiescence and fresh
authority before continuing capture. A reconciled receipt must match the
exact prepared final version under the original, still-current leader
fence. RPCs and binding maintenance keep their existing paths. The cache
holds one candidate or idle writer per worker with a 30-second idle limit.
Uniform traffic across 1,000 cells offers little locality for such a small
cache. The restart test exercises repeated writes to hot cells separately.

#### Matched local measurements on 2026-12-15

Source `ac800c164ae3c5a315ef3a28ad486f19c473aef8` used image
`sha256:063d2527e8e90758ba4d50e6795594d8bf7b1bb4f9647acd5d44e67d80f23cc9`.
Three 2-vCPU, 4-GiB voters used two SQL workers each and separate
guest disks for Raft, SQLite and RustFS on one physical drive. Each
trial started from fresh data. The first control at 125 ms seed spacing
missed initial archive coverage after all 1,000 seeds and has no traffic
result. At 300 ms spacing the eight-slot trials cleared initial coverage
in 37.67 s and 38.32 s. The original budget cleared it in 34.46 s.
All three used the same 30 s warmup and 120 s window
at 100 offers/s, with 6,000 reads and 6,000 commands. Other work shared
the Mac. Sampled host swap-out counts stayed flat near the end of these
runs. These are single diagnostics on a shared machine.

| Budget and reuse | Goodput/s | Reads/s | Commands/s | Changes/s | Read p99 ms | Command p50 / p95 / p99 ms | Command refusals | Ambiguous | Generator skips |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| 1,408 MiB, off | 64.43 | 49.99 | 14.43 | 11.63 | 375 | 1,048 / 2,139 / 2,624 | 4,251 | 0 | 0 |
| 5,888 MiB, off | 73.88 | 49.80 | 24.08 | 18.06 | 471 | 1,231 / 2,790 / 3,555 | 3,052 | 8 | 43 |
| 5,888 MiB, on | 72.06 | 49.98 | 22.08 | 16.52 | 412 | 1,230 / 2,500 / 3,350 | 3,321 | 2 | 3 |

All three read all 1,000 cells. In table order, in-window commands
succeeded on 795, 977 and 947 distinct cells. Of the 1,732, 2,889 and
2,649 successful commands, 1,395, 2,167 and 1,982 changed state. Late
completions and diagnostic retries contribute zero to goodput. Latency
percentiles describe in-window successes only. Rejections and timeouts
must be read alongside them.

| Measurement | Original budget | Larger budget, off | Larger budget, on |
| --- | ---: | ---: | ---: |
| Warm checkouts in the window | 0 | 0 | 8 |
| Private opening mean, ms | 706.9 | 303.4 | 371.5 |
| Lane acquisition mean, ms | 309.0 | 127.4 | 157.8 |
| Capacity backoffs | 103,028 | 71,868 | 79,563 |
| Total backoff time divided by private openings, ms | 387.5 | 162.2 | 198.4 |
| Executor open mean, ms | 2.5 | 3.0 | 3.8 |
| Cleanup mean, ms | 130.2 | 244.1 | 245.8 |
| Settlement mean, ms | 304.6 | 819.1 | 675.1 |
| Full opening queue events | 4,251 | 3,005 | 3,318 |
| Voter samples at maximum observed workspace count | 113/114 (two) | 93/114 (nine) | 101/114 (nine) |

Timers overlap and have different denominators. The eight-slot setting
adds bytes to a shared inventory. Its 768 MiB allowance can also fund
a ninth 640 MiB workspace when image usage is small. Idle writers retain
their full reservation. Only eight warm checkouts occurred alongside
2,671 private opens. With reuse, command throughput fell 8.3% and
successful command p99 fell 5.8%. The lower p99 coincided with more
refusals. These samples cannot establish a general tail improvement.
Keep reuse off by default. Mean voter CPU usage stayed near 0.14 cores.

At the original budget, private opening averaged 707 ms against 900 ms
previously. Successful command throughput rose 23% and p99 fell 21%.
The seed spacing and host conditions changed, so this comparison cannot
isolate the code changes. On the same new image with reuse disabled, the
larger budget increased command throughput by 67% and raised p99 by 36%.

**Qualification failed.** The original budget passed history replay and
all 3,000 replica checks, then missed the 60 s final archive deadline.
Both larger-budget trials stopped after measurement. All ten
ambiguous identities passed the subsequent exact-ID receipt and follower
read audit. The audit cannot determine whether the initial attempt
committed before its deadline. Neither larger-budget trial reached final full replica
verification or the final archive gate. The 250, 500, 750 and 1,020
offers/s steps and 30-minute test remain blocked.

Next, wake capacity waiters when bytes are released, evict idle writers
under pressure and separate the time that cleanup spends queued from
the time spent retiring previews. Preserve the single-writer fence and
the charge through physical release. Require a passing low-rate run
including final replica and archive checks before increasing load.

### P1 release notifications and WAL growth

The next experiment keeps the same SQL worker count, 16 MiB payload
ceiling, Raft persistence and receipt checks. It changes workspace
admission and archive scheduling without changing Raft batching.

- Subscribe to inventory releases before starting disposable allocation.
  A refund or quarantine wakes waiting openings. A wake reserves no
  capacity. Each attempt still checks admission and the original deadline.
  Cancellation joins entered allocation and cleanup. A release between a
  failed allocation and its join remains observable.
- For public single-stage commands with deferred capture credit, reserve
  64 MiB for the image, 48 MiB for capture, 16 MiB for housekeeping and
  the first 1 MiB of WAL. Before a WAL write or extension, charge the new
  high-water mark in 1 MiB steps under the same inventory lock. Deny
  growth beyond available credit or the 512 MiB WAL ceiling before file
  I/O. Shrinking the file does not refund credit. The last physical pin
  releases the accumulated charge after deletion and the parent sync.
  Failed deletion or sync quarantines the store. Other command paths,
  enrollment and maintenance retain full admission.
- Keep writer reuse opt-in. Avoid parking, or retire an idle writer, when
  the inventory lacks another workspace ID or a full writer's byte budget.
  Close SQLite on its owner and join the directory cleanup separately.
  Count queue time and physical cleanup time independently. The latter
  includes retirement, deletion and sync.
- Share the host's archive blocking-job limit across group bindings.
  Acquire the slot before scheduling checkpoint, tail or dependency work
  on the execution domain. The job retains its slot until physical exit,
  even if the waiter disappears. This bounds archive concurrency on the
  shared executor. It provides no physical bandwidth guarantee.

#### Three-voter contention diagnostics on 2026-12-15

The corrected source `bc7de69b54e1b7d37a077fe206d39613ee3f00d1` used image
`sha256:996502dfacf1c835b5a366118d22c7692a3cc43e0b75c90f150ccc4b63714366`.
Use the three-voter, two-worker profile above at 100 offers/s. Each
2-vCPU, 4-GiB voter has a 1,408 MiB shared inventory. RustFS uses separate
guest CPUs. Keep `--isolated-storage --observe-log-reclamation`,
`--reconcile-ambiguous --workspace-slots 1` and leave reuse off. Compare
the default workspace count against `--workspace-limit 4`, a short-run
diagnostic that checks each serving inventory at the phase boundaries.
The limit caps the number of physical directories independently of the
byte budget. It does not change the number of SQL workers.

The first image at `3a8cefabc` stopped during warmup with two ambiguous
commands, both subsequently confirmed. The corrected image gives the
deadline priority on a simultaneous wake. At 300 ms seed spacing with
the four-directory limit, seed 300 returned an ambiguous deadline. All
three voters reported committed index 33 and applied index 32. The ledger
was retained without replay, and the outcome remains unresolved. A fresh
retry completed seeding but missed initial archive coverage. At 500 ms
spacing another four-directory attempt missed initial coverage. These
failures precede warmup and supply no traffic latency or throughput.

The two runs below used 500 ms between initialization writes, with fresh
catalogs, 1,000 active cells, 50 RF3 groups and a 50/50 split. No delay
applied to traffic. Only 30 s warmup windows can be compared on this
image. The default run stopped when six mutations returned ambiguous
outcomes. Exact-ID retries and follower reads later confirmed all six.
They add no goodput and cannot establish the original commit time.

| Workspace limit | Initial archive s | Warmup commands/s | Command p99 ms | Refused / 1,500 | Ambiguous | Mean Raft file sync ms | Mean settlement ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, 256 subject to inventory bytes | 49.15 | 20.70 | 3,520 | 832 | 6 | 43.1 | 1,013 |
| Four per voter | 21.83 | 22.33 | 2,012 | 810 | 0 | 26.3 | 382 |

Only the four-workspace run completed 120 s at 100 offers/s. Compare
against the earlier 1,408 MiB result with reuse off, also over 120 s.
Both runs used two SQL workers per voter. Seed spacing, concurrency,
implementation and shared-host load differed. The observations cannot
establish each change's causal effect. The two warmups also saw different
file sync latencies. Do not select a production limit from these runs.

| Measurement | Earlier full reservation | Incremental WAL, four workspaces |
| --- | ---: | ---: |
| Successful operations/s | 64.43 | 70.72 |
| Reads/s | 49.99 | 49.99 |
| Commands/s | 14.43 | 20.73 |
| State changes/s | 11.63 | 15.96 |
| Read p99 ms | 375 | 377 |
| Successful command p50 / p95 / p99 ms | 1,048 / 2,139 / 2,624 | 932 / 2,009 / 2,539 |
| Refused commands / 6,000 | 4,251 | 3,490 |
| Ambiguous commands | 0 | 0 |
| Timed capacity waits | 103,028 | 2,249 |
| Mean private opening ms | 707 | 430 |
| Mean writer cleanup ms | 130 | 181 |
| Mean command settlement ms | 305 | 414 |

The generator skipped no offers. In-window successes include 5,999 reads
across 1,000 cells and 2,487 commands across 932 cells, with 1,915 state
changes. Another 23 commands and one read completed during drain. The
full opening queue accounted for all 3,490 refusals. The successful
command rate increased 43.6%, while p99 decreased 3.2%. Fewer timed waits
reflect release notifications replacing repeated polls. Aggregate capacity
wait per private opening fell from 388 to 237 ms. Lane acquisition averaged
183 ms and SQLite executor open averaged 4.2 ms. Timers overlap.

In 105 of 114 voter samples the inventory held four workspaces with a
combined 516 MiB charge. Cleanup spent 0.13 ms queued and 180.43 ms
on physical work on average. Voters averaged 0.116–0.121 CPU cores.
Separate guest disks still shared one external drive. Competing builds
affected several startup attempts. The host sampler saw no Rust compiler
activity in the final measurement window.

**Qualification failed.** Offline ledger replay and all 3,000 replica
reads passed in the four-workspace run. The final archive missed the
60-second deadline. No higher rates or 30-minute run followed. Keep Raft
batching on hold. Next isolate preview retirement, log reservation release,
directory removal and parent sync within cleanup. Capture per-group
archive progress through the final drain and repeat on isolated storage.

### Workspace cleanup and archive drain on 2026-12-15

**Archive coverage recovered in five measured drains. Throughput and
availability qualification failed.** The same three-voter Colima profile
used two vCPUs, 4 GiB without swap, two SQL workers and four physical
workspaces per voter. The 1,408 MiB inventory, single workspace slot,
disabled writer reuse, separate guest disks and RustFS container were
unchanged.
All disks still shared one external drive. Fresh runs used 1,000 active
cells in 50 RF3 groups, 20 cells each. Seed spacing was 500 ms. A balanced
50/50 workload ran for 30 s of warmup and 120 s of measurement.

- [Workspace release](../../../crates/cellar-ltx/src/extent/store/workspace.rs)
  assigns a ticket after removal. A parent sync covers the tickets observed
  before it starts. A failed sync preserves the affected charges and
  quarantines the store. No inventory lock spans the sync.
- [Command previews](../../../crates/cellar/durability/raft/execution/images.rs)
  use transient roots. Private preparation and pending settlement retain
  pins. Committed apply still rechecks the image and binds its barrier.
- [Archive receive](../../../crates/cellar/durability/raft/cell_groups/checkpoint/receive.rs)
  transfers verified files into the bounded sync set. It settles before
  returning a complete checkpoint. [Replay](../../../crates/cellar/durability/raft/cell_groups/archive/replay.rs)
  settles the prefix before rechecking the final closure. Live snapshot
  installation keeps immediate staging.
- The [runner](../../../tools/perf/raft_run.py) polls the highest required
  index in each group and records progress in `archive-progress.jsonl`.
  All 1,000 individual observations still have to match scope and cover
  the acknowledged history within 60 s, including scan time. Balanced
  healthy runs now start this clock before the 3,000 pinned replica reads.
  Fault runs preserve their original verification order.

Two preliminary 100/s runs finished measurement but stopped during the
replica audit before final archive verification. At `f3e18e07f` physical
cleanup averaged 164.20 ms, including 38.97 ms retiring previews. The
audit reported only a combined failure. At `a24ca9c4b` transient previews
reduced observed retirement to 0.001 ms and cleanup to 120.00 ms. Voter
2 returned HTTP 503 for cell 652. Neither run established a state mismatch.

The sweep below used `5a3b83845`. Each row is a fresh run. Rates and p99
include successful in-window completions only. Refusals count server
command rejections. Skips count busy-cell arrivals of either class.
A verified row passed offline history replay, all 3,000 replica checks
and final archive coverage. No row met the traffic objectives.

| Offered/s | Goodput/s | Reads/s | Commands/s | Changes/s | Command p99 ms | Read p99 ms | Refusals | Skips | Cleanup mean ms | Archive s | Audit |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100 | 75.73 | 50.00 | 25.73 | 19.18 | 2,531 | 429 | 2,892 | 0 | 120.57 | 29.42 | Replica deadline |
| 100 | 73.27 | 49.98 | 23.29 | 17.67 | 2,568 | 595 | 3,184 | 0 | 131.64 | 26.98 | Verified |
| 250 | 147.57 | 124.78 | 22.78 | 16.98 | 2,340 | 375 | 12,242 | 0 | 120.65 | 26.68 | Verified |
| 500 | 267.32 | 243.82 | 23.50 | 17.81 | 2,376 | 368 | 26,535 | 1,362 | 119.08 | 27.26 | Replica deadline |
| 500 | 264.51 | 241.63 | 22.88 | 17.30 | 2,592 | 485 | 26,340 | 1,889 | 124.86 | 28.81 | Verified |
| 750 | 360.73 | 339.15 | 21.58 | 16.58 | 3,024 | 622 | 38,638 | 8,019 | 129.90 | — | Ambiguous command |

Each measured drain began with 48 groups behind on archive coverage.
The probed voters had already applied the required indexes. All five
drains reached zero lag, including both runs that later hit a pinned
read deadline. Those reads returned HTTP 503 after 252 ms on voter 2
at 100/s and 254 ms on voter 3 at 500/s. Fresh repeats passed unchanged
250 ms attempts. The cause of the intermittent delay remains open.

Against the previous 100/s observation, the verified repeat reduced
mean physical cleanup from 180.43 to 131.64 ms and private opening from
430 to 349 ms. Command goodput increased from 20.73 to 23.29/s. Command
p99 rose from 2,539 to 2,568 ms and read p99 from 377 to 595 ms. Shared
host variation, the changed audit order and the missing reverse comparison
limit attribution. In that repeat 2,816 removals required 1,929 parent
syncs. Each removal averaged 4.30 ms of deletion and 73.34 ms waiting.
Actual syncs averaged 78.79 ms each. Preview retirement and log release
each averaged about 0.001 ms. Timings overlap.

At 750/s one command returned an ambiguous deadline after 5,045 ms.
The independent recovery audit confirmed one receipt and one follower
read using the original identity. A retry can itself commit the change.
No recovery result counts toward goodput. The run stopped before the final
archive and replica audits. The 1,020/s step and sustained test did
not run.

Keep Raft batching on hold. Trace pinned reads and mutation deadlines
against inventory and device waits, and reduce waiting for parent sync
without early refunds. At 750/s a full opening queue accounted for
38,416 command refusals. Voters averaged only 0.24 CPU cores each.

### Isolating disposable workspaces and limiting admission stalls

The optional `--workspace-tmpfs` experiment gives each voter a separate
parent directory for disposable SQLite workspaces. The mount has a
1,408 MiB ceiling charged inside the existing 4 GiB voter limit. The
shared inventory still enforces byte and item limits. The voter locks
both directories, checks leftover workspace names on restart and waits
for successful deletion and parent sync before refunding credit. Durable
images, durable workspaces, Raft logs and archives stay on disk. The
runner checks the mount through the live inventory lock file.

At `94f4425c1`, eligible minimum-version reads register with the bounded
read owner without queuing behind unrelated Raft persistence. They
retain version, authority, ordering and park checks. Command admission
checks group capacity for capture before opening a workspace and
revalidates credit before SQL. Sampled groups use a node-wide settlement
estimate during overlapping writes. The forecast gates entry. Once a
callback runs, preparation and sealing use the original deadline.

The three-voter profile above ran on fresh data at 100 offers/s with
the same image, resource limits and deadlines. The 250 ms replica and
five-second command limits remained in force. Rates count only successful
in-window completions. Refusals and ambiguous outcomes count commands
during measurement.

| Workspace | Reads/s | Commands/s | Changes/s | Command p99 ms | Refusals | Ambiguous | Cleanup mean ms | Sync wait mean ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Disk | 49.58 | 12.17 | 10.52 | 3,681 | 4,476 | 20 | 204.424 | 112.747 |
| Isolated | 49.77 | 10.23 | 8.63 | 3,936 | 4,724 | 29 | 0.356 | <0.001 |

Both measured runs failed. Recovery confirmed 49 receipts and 49 follower
reads across the two runs. A fresh isolated trial stopped on a seed
deadline at cell 190. The read-only diagnostics showed group commit
index 28 on every voter and applied indexes 27, 28 and 28. The seed
outcome remains unresolved. Another fresh trial stopped during warmup
with 22 ambiguous commands. Recovery confirmed 22 receipts and follower
reads. Recovery can commit a retry, so these checks do not establish
the original completion time. None of these attempts reached the final
archive and 3,000 pinned replica checks. The stop rule withheld higher
rates and the sustained test.

Host builds and swapping overlapped the trials. The isolated run reduced
physical cleanup time, but it did not demonstrate higher throughput.
It still spent 375 ms per workspace capacity wait and 807 ms per
settlement on average. The counters recorded 1,513 private opens,
1,059 capacity waits, 3,242 refusals at the opening queue and
1,396 deadline forecast refusals. These are internal events and can
overlap request outcomes.

The subsequent implementation has separate validation status. It
subscribes to workspace releases before checking a full item pool,
avoiding a blocking allocation attempt when all slots are occupied.
After a release the store must still grant the reservation. Public
incremental commands can wait for inventory refunds for at most half
the remaining invocation time at opening, subject to the earlier
settlement cutoff. A contended command can return overload before
entry. The shared forecast also tracks the age of the oldest live
settlement to account for recent stalls. The next comparison includes
these changes.

### Image settlement and forwarding on 2026-12-16

Live collection settles an observed image generation before taking the
publication lock and skips names with newer outstanding syncs. A partial
collection can wait up to 500 ms to combine retirements while inventory
has headroom. Full batches and inventory pressure still drain promptly.

Up to four admitted blocking callers share file syncs on the original
descriptors. One caller syncs the directory after all files succeed.
Each caller checks its own generation before returning. The runtime can
overlap image and manifest page syncs with one additional blocking task
per worker. Both must finish successfully before the root becomes
selectable. The new timing counters measure each barrier separately.
Their intervals can overlap each other and other groups' commands.

While waiting for apply before SQL, admission now wakes to recheck the
live settlement estimate even without a progress signal. The original
command deadline, cancellation proof and receipt checks still apply.

The three-voter reruns used the isolated workspace configuration above,
1,000 cells across 50 RF3 groups, two SQL workers per node, a 30-second
warmup and 120 seconds at 100 offers/s, split evenly between reads and
commands. Rates exclude recovery and late replies. Stage times are means
across the respective operations.

| Revision | Reads/s | Commands/s | Changes/s | Command p99 ms | Image prep ms | Command settle ms | Refusals | Ambiguous |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Prior isolated `94f4425c1` | 49.77 | 10.23 | 8.63 | 3,936 | 250.75 | 807.05 | 4,724 | 29 |
| Shared sync `f9c52d968` | 49.03 | 12.70 | 10.33 | 4,009 | 125.52 | 667.81 | 4,325 | 46 |
| Local forwarding `b0bac3b89` | 49.36 | 12.72 | 10.23 | 4,305 | 125.55 | 680.37 | 4,396 | 16 |

The shared sync run had 26 runtime deadlines and 20 command origin
refusals in one group. Recovery stopped after 20 matching result pairs
when another attempt hit the origin check. The local reference driver
pins ingress to a voter that can lose leadership. The fixture now
declares exact remote command origins for its single namespace. Managed
and disaster setups keep their existing policies. A public node test
replays the original command through a second voter and checks result,
version and witness.

The final run had no forwarding refusals. Of 12,000 offers, 96 were
skipped by the generator, 4,319 received overload refusals, 77 received
storage deadline rejections and 16 returned ambiguous runtime deadlines.
Of 7,492 successful replies, 7,449 arrived within the window. Reads
covered all 1,000 cells and successful in-window commands covered 797.
Command p50 and p95 were 610 and 2,777 ms. Read p99 was 1,009 ms.
Each ambiguous request spent at least five seconds on the wire.
Recovery verified 16 matching receipt pairs and 16 follower reads.
Retries can commit, so the original commit times remain unknown.

Image sync averaged 1,395 ms and page sync 259 ms. The workspace
capacity wait averaged 349 ms across 1,192 waits. Internal counters
recorded 3,297 full opening queues and 1,009 deadline forecast refusals.
Concurrent host builds and swapping affected the comparison. Lower
mean preparation and settlement times coincided with worse command
p99. All three windows failed qualification.

Earlier fresh attempts also failed. One stopped during warmup with one
reconciled deadline. A discarded prototype saw a seed leadership failure
and then quarantined replicas during a separate startup. A regression
test reproduced a helper returning after an older generation completed.
The fix requires every helper to recheck its own generation. The corrected
build had one unresolved seed deadline at cell 410 in one attempt and
five reconciled warmup deadlines in another. Replica indexes alone
cannot resolve the seed command.

Keep Raft batching on hold. Ambiguity stopped escalation before the
final archive and 3,000 pinned replica checks, higher rates and sustained
qualification. Correlate individual command deadlines with outstanding
image barriers, apply progress and admission waits on an idle host.
Aggregate counters cannot distinguish these causes for a given command.

### Live collection and SQL admission on 2026-12-16

Live collection unlinks files under exclusive publication ownership, then
releases that ownership during the directory sync. Unlinked names still
consume item, byte and extent credit. A replacement at the same name
takes a separate charge. Other collectors must wait until deletion is
durable. The object scan runs after root sync and sees newly published
roots. Sync failure retains the charges and quarantines the inventory.

Previously a SQL opening could use the predicted latest entry time as
its hard deadline. In the prior measured window the 77 storage deadline
rejections spent 28 to 2,500 ms on the wire, below the five-second command
budget. The SQL worker now refreshes the estimate when dispatching and
during workspace admission. A drained estimate permits progress. If live
pressure still predicts a miss, the opening can refuse overload before
SQL. The actual invocation deadline and receipt protocol are unchanged.
Compare total refusals as well as the individual error classes.

The first candidate at `62db8e2c1` retained four sync owners. With
1,000 cells on the same 50 RF3 groups, 30 seconds of warmup at 100
offers/s yielded 618 in-window commands and 1,494 reads. The server
refused 864 commands for overload. Four ambiguous deadlines occurred
within a two-second interval. All four had matching recovery receipts
and follower reads. The runner stopped before measurement. During the
stall one set of three node samples showed 109 outstanding image
barriers and 12 active file syncs. Those samples span separate request
intervals. They cannot establish individual command causality.

Across that warmup, 1,819 image barrier calls averaged 1,223 ms.
The new per-caller measurements counted 3,716 physical file syncs
averaging 63 ms and 119 directory syncs averaging 177 ms. Only work
done by the instrumented root callers appears in these subcounts.
Shared generations overlap, and the enclosing timer includes waiting
for other owners. Host swap traffic resumed during seeding.

The follow-up at `5b9ed8795` lets up to 16 already admitted blocking
callers sync original file descriptors in parallel. It creates no new
threads or descriptors. One directory sync follows successful completion
of all file syncs in a generation. Each caller must still wait for its
own generation.

A fresh launch stopped before seeding because the disposable object
store missed its startup deadline. A second launch seeded all cells
but stopped in warmup. It had 365 in-window commands, 1,495 reads,
1,116 overload rejections and three ambiguous commands. All three
reconciled with follower reads. No host swap-outs were observed during
this trial, although other compiler jobs were active. File sync rose
to 226 ms on average and command p99 rose from 3,213 to 4,130 ms across
the two warmups. We reverted the increased concurrency.

The repeats at `895ce61c2` used the same source tree and verified
binary as `62db8e2c1`. The lab switched to its other dedicated SQL
disk for free space. Limits remained two vCPUs and 4 GiB per voter,
two SQL workers, four single-slot workspaces, isolated scratch,
a five-second command deadline and 250 ms pinned reads. Host builds
and swap activity varied. These are diagnostic comparisons.

The first repeat completed the 120-second window. All 12,000 offers
were submitted. There were 3,782 commands and 5,992 reads inside
the window, plus 19 late completions. The only rejections were 2,207
overloads. No command was ambiguous and no storage deadline rejection
occurred. Commands completed in-window across 996 cells and reads
across all 1,000. State changed 2,791 times. The serialized model
and archive coverage checks passed for all cells in the retained
ledger. Final archive verification took 45.18 seconds. The pinned
replica audit verified 1,055 reads before cell 351 on voter 3
returned HTTP 503 after 253 ms.

| Metric | Prior isolated run at `b0bac3b89` | First repeat |
| --- | ---: | ---: |
| Successful reads/s | 49.36 | 49.93 |
| Successful commands/s | 12.72 | 31.52 |
| Command p99 ms | 4,305 | 1,638 |
| Mean image preparation ms | 125.55 | 56.08 |
| Mean command settlement ms | 680.37 | 270.28 |
| Mean image barrier ms | 1,394.73 | 591.88 |
| Mean workspace capacity wait ms | 349.16 | 131.36 |
| Overload rejections | 4,319 | 2,207 |
| Storage deadline rejections | 77 | 0 |
| Ambiguous commands | 16 | 0 |

The first repeat recorded 2,199 full opening queues. Capacity waits
occurred 1,845 times. Physical file and directory syncs averaged
39.49 and 115.74 ms respectively. These counts and timings describe
internal stages that can overlap.

The second repeat also submitted 12,000 offers over 120 seconds. It
completed 3,410 commands and 5,988 reads in-window, with 29 late
completions. The respective rates were 28.42 and 49.90/s. Commands
covered 991 cells in-window and changed state 2,543 times. Read coverage
was 1,000 cells. Command p99 was 2,071 ms. Image preparation averaged
67.05 ms, command settlement 316.94 ms and the image barrier 589.32 ms.
The server rejected 2,573 commands for overload. There were 2,553
full opening queues, zero storage deadline rejections and zero
ambiguous commands. Model and archive checks passed across all 1,000
cells. Final archive verification took 47.11 seconds. The audit
verified 719 pinned reads before voter 1 returned a deadline error
on cell 239 after 253 ms.

Both repeats failed the replica gate. The last available sample on
each affected voter showed an occupied serving inventory and ongoing
object reads. Neither sample showed an active image barrier. Samples
several seconds apart cannot identify the wait for a specific read.
Next, correlate pinned query admission, version checks, SQL queue
and physical read times for each failed audit request. For mutations,
target the full opening queues and workspace lifetime through settlement.
Keep the higher rates, 30-minute run and Raft batching on hold. Two
clean command windows do not rule out deadline failures under pressure.

### Pinned reads, scratch lifetime and live collection

The follow-up uses the same three Colima voters with two CPUs, 4 GiB and
two SQL workers each, four workspaces per node, RF3 and 1,000 active
cells across 50 groups. Each diagnostic starts fresh with a 30-second
warmup and a 120-second 50/50 measurement. The five-second command
budget and single 250 ms pinned attempt are unchanged. In-window rates
exclude late responses. Pinned checks run separately after the archive
audit. They are faster than concurrent workload reads.

**Pinning and verification.** A new timing journal records each requested
voter, HTTP status, elapsed time and verified prefix without tokens or
response bodies. Read authority, SQL queueing and immutable opening have
separate timings. Up to 256 KiB per extent, 4 KiB verification blocks
avoid hashing unrelated SQLite pages. Larger extents keep 64 KiB blocks.
All blocks returned are rechecked, within the existing 64-hash maximum.
The Linux direct filesystem requests `O_NOATIME` only on immutable
inventory files. Permission or unsupported-flag fallback uses a normal
read-only open. No mount change is required.

**Writer lifetime.** Eligible disposable single-stage public commands
transfer scratch and its lock to joined cleanup after capturing owned
LTX. At most three in-flight preparations or pending commands per worker
can use this early release. Admission, the base pin, log reservation and
proposal remain live. Exact settlement still checks the committed entry,
version and authority, then looks up the receipt in the immutable image.
Reusable writers, RPC, binding settlement and enrollment keep their
existing lifetimes.

**Failed experiments and controls.** At 100 offers/s the initial release
of scratch before settlement exposed an inventory bottleneck. The old
16-file turns fell behind. A voter reached 4,096 roots at about 103 s.
All 216 ambiguous commands and the first recovery attempt returned
overload. Their original ledger remains unresolved. Live collection now
admits up to 128 files per turn, adding 14 KiB of reserved working memory
per collector. Pin checks, deletion ordering, syncs and ceilings are
unchanged. A fresh run peaked at 1,135 sampled roots and verified all
3,000 pinned reads, with a 215.45 ms maximum.

At 250 offers/s with two early releases per worker, voter 3 failed the
651st pinned attempt at 253 ms. Its sampled window contained 217 reads,
905 ms of SQL opening, 11 ms of queueing and 3.5 ms of authority selection.
A diagnostic using a guest SQL bind mount with access-time updates
disabled reduced mean workload opening from 6.382 to 0.095 ms. Its
3,000 pinned reads finished within 11.13 ms each. This changed the
mount and included kernel wait sampling, so it is diagnostic evidence.

**Restored default mounts.** The following runs use `9ae6914b6` with
normal ext4 `relatime` mounts and a fresh connection per request.
The deployed source matches the image built before rebasing the
identical tree onto the merged PR. An earlier 250/s setup timed out
starting RustFS before issuing traffic.

| Offered/s | Reads/s | Commands/s | Read p99 ms | Command p99 ms | Full opening | All server refusals | Generator refusals | Pinned p99 / max ms | Final archive s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 50.00 | 34.22 | 567.93 | 2,009.22 | 1,689 | 1,876 | 0 | 7.24 / 59.11 | 26.61 |
| 250 | 124.87 | 34.39 | 467.98 | 2,694.35 | 10,259 | 10,836 | 24 | 3.20 / 10.48 | 23.02 |

Both runs passed model reconciliation, coverage of all 1,000 archived
cells and all 3,000 exact voter checks. There were no ambiguous writes
or storage deadline responses. Settlement forecasts refused 9 and 436
commands before preparation as overload. Workload SQL opening averaged
0.134 and 0.078 ms respectively. The highest voter memory peaks were
480.0 and 487.5 MiB. Sampled roots peaked at 1,140 and 1,156.

At 100/s mean workspace occupancy across 111 node samples fell from
3.38 and 3.33 in the previous repeats to 2.00. All four slots were
occupied in 37 samples, down from 69 and 71. Mean private open time
fell from 67.66 and 89.55 ms to 46.76 ms. At 250/s, 101 of 111 samples
were full, a capacity wait averaged 184 ms, and command settlement
averaged 495 ms. Command p99 regressed relative to the 2,155 ms
two-release diagnostic. Host builds overlapped some runs, including
the 100/s measurement. These are diagnostic comparisons without a
matched reverse order.

**500/s stop.** Responses stopped about 37 seconds into the window.
The ledger recorded 60,000 offers, 39,599 generator refusals, 7,850
server refusals, 9,060 successful reads, 1,244 successful commands,
1,319 failed reads and 928 ambiguous commands. The final metrics request
timed out before receipt recovery. The original retry window has expired.
Keep that ledger unresolved. The guest forwarding process still held
81,542 descriptors after shutdown of the test containers, below its
524,287 soft limit. The observation does not establish exhaustion.

**Separate 500/s diagnostic.** `a4ab5ce50` enables `--reuse-load-http`
for this fresh trial. Connection reuse is opt-in for short healthy runs.
The runner closes the pool between phases and never retries a send.
A metrics timeout on a phase with ambiguity now preserves the configured
identity recovery attempt while still failing the run. The normal audit
continues to use fresh connections and the same deadline.

The measurement opened 169 connections and reused a connection 55,200
times. Of 60,000 offers, 4,631 were refused by the generator and 24,276
by the server, including 22,496 full opening queues. Seven completions
were late. In-window reads reached 229.87/s with 666 ms p99 and commands
29.18/s with 3,071 ms p99. No command was ambiguous. The model matched,
archive coverage took 26.32 s for 1,000 cells and all 3,000 pinned checks
passed with 3.54 ms p99 and 11.64 ms maximum. Peak voter memory was
451 MiB. The guest forwarding process still held over 120,000 descriptors
after container shutdown. Investigate the complete forwarding lifecycle
before attributing the earlier outage to a specific resource.

This diagnostic cannot repair the failed original history or qualify
a speedup. Hold escalation, the 30-minute trial and Raft batching.
The next target is shorter settlement under contention. At 500/s,
97 of 111 workspace samples were full, mean capacity wait was 200 ms
and mean settlement was 623 ms. Isolate the cost of image barriers
and measure per-worker time retaining scratch before expanding admission.

### SQL workspace and image settlement sweep on 2026-12-16

**Candidate `193c99642`.** Each SQL worker now charges its three
early-release slots only to producers that actually release scratch.
The permit follows preparation through pending settlement. Commands that
keep scratch still consume physical workspace capacity. Timers
`sql_captured_detached` and `sql_captured_retention` measure capture
through resolution for each path, with physical cleanup timed separately.
Both timers are required together in new measurement windows.

During an image directory sync, up to three other existing helpers
can start syncing files from later registrations. The earlier directory
sync covers only its original generation. The next turn inherits the
claimed prefix and outstanding sync count and still owes its own directory
sync. Four owners remain the limit. An independent manifest page sync
can run first if the current image generation would block the caller.
The hint confers no authority. Engine selection still requires both proofs.

**Experimental history.** At 100 offers/s, `0f5025e64` overlapped
generations and changed SQL accounting. The server rejected 1,695
commands, mean settlement was 422 ms and two commands missed the
five-second deadline. Deferring contended idle root flushes for up
to a second at `630af8d65` reduced root settlements per command from
2.89 to 2.00 and 1.92 across two fresh trials. Mean settlement rose
to 525 and 488 ms, with four and two ambiguous commands. All eight
ambiguous commands across these three trials had matching receipts and
follower reads. The trials failed. We reverted the idle delay before
testing page ordering.

**Final candidate.** Three colocated Colima voters, two CPUs and 4 GiB
per voter, RF3, 50 groups of 20 cells, two SQL workers and four single-slot
workspaces per voter. The balanced open-loop mix offered equal numbers
of reads and commands for 30 seconds of warmup and 120 seconds of
measurement. Raft, SQL and object storage used separate guest disks.
Only disposable workspace scratch used tmpfs. All load windows used
`--reuse-load-http`. The earlier 100 and 250/s windows used fresh
connections. The previous 500/s diagnostic used the same pooling mode.
Concurrent host builds and swapping affected the higher rates. These
single-order observations cannot establish a repeatable speedup.

| Offered/s | In-window reads/s | In-window commands/s | Command p99 ms | Mean settle ms | Overloads | Opening full | Generator skips |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 49.78 | 37.38 | 2,304 | 378 | 1,492 | 1,311 | 0 |
| 250 | 124.66 | 35.65 | 2,561 | 576 | 10,656 | 10,232 | 79 |
| 500 diagnostic, failed | 232.62 | 33.08 | 2,610 | 656 | 24,176 | 23,520 | 3,898 |

Rates exclude late completions. At 100/s overloads fell 20.5% from
1,876, while command p99 rose 14.7% from 2,009 ms, outside the 10%
regression limit. At 250/s the mean settlement increased from 495 ms.
All four workspaces were occupied in 40/111, 93/111 and 89/99 voter
samples respectively. At 250/s the retained path averaged 702 ms and
the detached path 650 ms. The detached cleanup itself averaged 0.52 ms.
At 500/s command throughput improved from 29.18/s and command p99 fell
from 3,071 ms. Mean settlement increased from 623 ms and full opening
queues accounted for 97% of server rejections.

**Verification and stop.** The 100 and 250/s steps had no ambiguous
commands. Both matched the reference model and covered all 1,000 cells
in the archive in 20.83 and 34.27 seconds. All 3,000 pinned reads per
step passed with maxima of 12.55 and 14.68 ms. Neither step met the
traffic objectives.

The first 500/s setup stopped on a runtime deadline seeding cell 876.
All three voters reported applied and archived index 38. These indices
cannot prove the original receipt. Retain that unresolved ledger and
do not replay the seed. An independent fresh diagnostic completed the
load with zero ambiguous commands. Separate checks matched the model,
archive coverage in 34.22 seconds and 3,000 pinned reads with 35.56 ms
maximum. The official run failed the assigned-follower check. During
warmup, cells 756 and 963 served reads on voter 2 instead of voter 1.
All 27,923 successful measurement reads used their assigned follower.
The runner sends workload reads to the assigned endpoint with default
SDK routing. Only pinned checks explicitly set the member plan.

Keep the routing assertion. Trace fallback attempts and repeat on a
quiet host. Investigate the remaining image and page sync stalls before
changing producer limits. The 750 and 1,020/s steps, 30-minute run
and Raft batching remain on hold.

### Follower routing and settlement sweep on 2026-12-17

The previous run sent reads to the assigned HTTP endpoint, but automatic
routing could execute them elsewhere. The local reference driver now
selects that voter explicitly for non-linearizable reads, with one attempt
within the existing five-second request budget. The separate pinned
replica audit retains its 250 ms attempt. Linearizable reads keep their
normal routing.

An accepted proposal now subscribes to its group's term, leader and applied
index. Unrelated controller events no longer enqueue repeated status
requests. The subscription only schedules reconciliation. Acknowledgement
still requires the original authority and receipt checks. During capacity
contention a worker allows one additional cold opener behind a blocked
opener. Warm hits can bypass that restriction within the existing limit
of 16 speculative openings. Explicit workspace-limit experiments disable
the separate 512-entry cache and check the live budget.

**Setup recovery.** Only short, balanced, healthy Quorum diagnostics using
`--reconcile-ambiguous` can resolve an ambiguous initialization deadline
before load. The [seed journal](../../../tools/perf/raft_seed.py) retains
the failure and both attempts under the original command ID, input and
expiry. Require matching receipts and an assigned-voter read with the
first token before advancing. The offline analyzer cross-checks each
declared resolution against the main ledger. A retry may execute an absent
command. Warmup and measurement ambiguity still fail the run.

**Results.** Three Colima voters each had two vCPUs, 4 GiB, two SQL
workers and four single-slot workspaces. RF3 covered 1,000 cells across
50 groups. The 50/50 open-loop schedule used pooled HTTP connections,
500 ms seed pacing, 30 s warmup and 120 s measurement. The separate
guest disks shared one physical device. Only scratch used tmpfs.
Concurrent host compilation and swapping varied between runs. These
single-order measurements include upstream changes and a routing change.
They do not establish a repeatable speedup.

| Offered/s | In-window reads/s | In-window commands/s | Read p99 ms | Command p99 ms | Mean settle ms | Overloads | Opening full | Generator skips | Final placement |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100 | 50.00 | 41.18 | 363 | 1,886 | 366 | 1,041 | 997 | 0 | Passed |
| 250 | 124.95 | 42.97 | 439 | 2,340 | 500 | 9,802 | 9,424 | 2 | Passed |
| 500 | 227.98 | 39.90 | 652 | 2,744 | 545 | 23,122 | 23,545 | 4,686 | Failed |
| 500 after seed guard | 222.43 | 39.69 | 612 | 2,901 | 545 | 22,430 | 21,718 | 6,025 | Failed |

Rates and percentiles exclude late completions. Opening counters count
internal attempts and can exceed client refusals. At 100 and 250/s
overloads fell 30.2% and 8.0% from the preceding sweep. The extra waiting
has a cost. Mean private opening rose from 34 to 63 ms and 109 to 184 ms
respectively. All four workspaces were occupied in 35/114, 88/114,
106/111 and 97/108 voter samples. Peak voter memory was 557 MiB or less
in each run. Mean SQL queue time stayed below 1 ms. At the final 500/s
step, image and page sync averaged 445 and 383 ms. These stages overlap.

**Failures and verification.** A separate first 100/s warmup stopped with
21 ambiguous commands during host compilation. Recovery confirmed one
receipt and hit `NotLeader` on the next identity. Keep this failed ledger
separate. The fresh 250/s run recovered a seed deadline on cell 36 with
matching term 3, index 24, sequence 2 receipts and confirmation by voter 1.
Between the two 500/s windows, a fresh setup failed on cell 737. All three
voters reported no leader in term 4 and the recovery request returned
`NotLeader`. That ledger remains unresolved. The last build now checks
startup placement before each recovery request with a 30 s polling budget
and the original expiry. The last run needed no seed retries, so only
focused tests exercised the new election wait.

All four measured windows had zero ambiguous commands and zero wrong-voter
reads, including their warmups. Independent checks matched the reference
model, all 3,000 pinned reads per run and archive coverage for every cell
in 22.08, 18.74, 23.53 and 21.01 seconds. In both 500/s runs, all three
voters agreed on a leader change from node 1 to node 3 for one group of
20 cells. Group 24 changed from term 3 to 4 during warmup. Group 27
changed from term 2 to 3 during measurement on the last build. The final
placement assertion correctly failed both runs.

No step met the traffic objectives. Capture heartbeat delays and Raft
persistence stalls around elections, then reduce workspace retention
before repeating 500/s. Keep 750/s, 1,020/s, the sustained run and Raft
batching on hold.

### Storage pressure and election diagnostics on 2026-12-17

**Candidate `e3b708503`.** A tick can yield once to a heartbeat, append
or corresponding response already at the head of the group queue. Only
Raft processing can refresh leader contact. The pending tick remains
due even if more messages arrive. Election and heartbeat intervals are
unchanged.

SQL workers share the existing three early releases per worker across
the pool. A captured producer keeps its permit through resolution.
An image sync owner can claim later files while the last current files
are syncing. Each generation still requires its own directory proof.
The four-owner bound remains. The single page helper becomes available
when its blocking I/O ends, even if its paired image barrier is pending.

**Colima rerun.** The preceding RF3 topology, worker budgets, arrival
schedule and verification gates stayed fixed. All runs used fresh data.
Concurrent host builds continued through portions of the trials. The
guest's three ext4 volumes share one physical drive. These results are
diagnostic. They do not isolate the cost of any one change.

| Trial | Window | Reads/s | Commands/s | Command p99 ms | Rejected | Ambiguous | Election timeouts |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100/s | 120 s measurement | 50.00 | 34.36 | 2,449 | 1,838 | 0 | 0 |
| 250/s | 30 s warmup | 118.43 | 29.40 | 3,185 | 2,679 | 22 | 0 |
| 250/s repeat | 30 s warmup | 116.10 | 28.73 | 3,640 | 2,621 | 1 | 0 |
| 100/s repeat | 30 s warmup | 49.47 | 15.83 | 4,603 | 984 | 34 | 4 |

Rates and p99 include only successes inside each window. Rejections
exclude generator skips. The three failed warmups skipped 361, 503
and 10 arrivals respectively. All successful reads used the assigned
voter. The completed 100/s window had no skips, 740 ms read p99,
1,757 full-opening events, 498 ms mean mutation settlement and 510 MiB
or less peak voter memory. The model, final placement, all 3,000 pinned
replica reads and archive coverage in 22.48 seconds passed.

Compared with the previous 100/s window, mean retained workspace time
rose from 527 to 705 ms, and full occupancy rose from 35/114 to 82/108
voter samples. Mean image sync was 427 ms versus 424 ms. Mean page sync
rose from 300 to 390 ms and engine sync from 38 to 61 ms. Neither
retention nor latency improved in this comparison.

The 250/s setups recovered two seed deadlines and the final 100/s setup
recovered one. All three seed journals passed offline verification.
During the first 250/s warmup all three voters made little storage
progress for several seconds. Three recovery receipt pairs matched
before overload stopped recovery. The repeat verified the single
ambiguous identity with both receipts and its follower read. That
warmup still failed. The final 100/s warmup recorded responses from
group 12 in term 4 after starting in term 3, with mean engine sync
of 169 ms and mean root settlement of 2,168 ms. Two receipt pairs
matched before another overload. Neither partial recovery reached
follower verification. Preserve both ledgers without replaying expired
identities.

Stop before 500/s. The traffic and leadership goals remain open.
Next, correlate per-group missed heartbeats with the time spent waiting
for a log write, a root barrier or transport delivery. Rerun on isolated
storage with no competing builds before assessing Raft batching.

### Workspace retention and Raft persistence on 2026-12-17

**Candidate `c33b88fc6`.** An eligible disposable public command can take
a returned cleanup slot between joined inventory attempts or after its
image is verified. When an opening is waiting, a resolving command can
also free a slot for a frozen submitted writer on its SQL worker. The
original proposal, preview, cell lease, bytes and receipt checks remain.
Retirement joins any outstanding scratch cleanup before replying. A
producer can now contribute a retained interval followed by a detached
interval. Do not add the two timer counts to count commands.

The worker checks the clock on each bounded turn and coalesces overdue
ticks. No change to the election timeout, heartbeat interval, persistence
proofs or Raft batching. The existing log worker remains separate. Up to
four image and sixteen page sync tasks per runtime can enter blocking
work. Other groups wait asynchronously. Each group's page store orders
its own generations. Both required barriers must finish before the root
can be selected. Image and page timers include lane waits and overlap.

**Diagnostic sweep.** Three Colima voters with two CPUs and 4 GiB each,
RF3, 1,000 cells in 50 groups, equal reads and mutations, two SQL workers,
four single-slot workspaces and six shared early releases per voter.
Each run used fresh data and a restarted guest. The three guest storage
volumes share an external drive. Other host builds and variable swapping
prevent attributing differences to the code alone.

| Offered/s | Window | Reads/s | Commands/s | Command p99 ms | Rejected | Generator skips | Ambiguous | Election timeouts |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 120 s measurement | 49.96 | 35.28 | 2,459 | 1,725 | 0 | 0 | 0 |
| 250 | 30 s warmup | 124.33 | 24.07 | 3,122 | 2,980 | 22 | 4 | 0 |
| 250 repeat | 30 s warmup | 120.63 | 20.23 | 4,377 | 3,054 | 145 | 3 | 4 |

Only in-window successes contribute to rates and p99. At 100/s the
runner confirmed the model, placement, all 3,000 pinned replica reads
(11.73 ms p99, 81.32 ms maximum) and archive coverage in 26.12 s. All
6,000 reads used their assigned voter. Of 6,000 commands, 4,275 succeeded
including 41 late completions. There were 1,593 full-opening events and
107 command deadline refusals. No sampled store was quarantined.

| 100/s observation | Preceding storage pressure run | Current |
| --- | ---: | ---: |
| Mean retained interval | 705 ms | 454 ms |
| Mean workspace capacity wait | 166 ms | 139 ms |
| Mean occupied workspaces per voter | 3.45 | 2.72 |
| Samples with all four occupied | 82/108 | 50/105 |
| Mean command settlement | 498 ms | 538 ms |
| Command p99 | 2,449 ms | 2,459 ms |
| Server rejections | 1,838 | 1,725 |

Both 250/s attempts failed before measurement. All seven ambiguous
identities subsequently passed receipt and follower verification. The
repeat returned higher terms in groups 13, 30 and 32. The first attempt
had ambiguous writes in four groups despite no observed term change.
Mean engine sync was 86 and 94 ms. Mean image sync including queueing
was 1,324 and 1,532 ms, nearly the entire root settlement interval in
each trial. This identifies a storage delay but does not prove which
heartbeat was delayed. Separate image queue and device time and correlate
per-group Ready persistence with peer delivery before retrying. Hold
500/s and above, sustained qualification and Raft batching.

**Intermediate results.** One page slot per voter in `1f56e832c`
serialized unrelated stores. The 100/s warmup saw 1,654 ms mean root
settlement, two ambiguous mutations and one election timeout. Four page
slots in `0e5835006` yielded 38 ambiguous mutations and one election
timeout in the 100/s measurement. All 40 identities across these two
runs reconciled. A fresh repeat of the four-slot candidate verified
3,000 replicas without ambiguity but rejected 2,153 commands. Mean page
sync including queueing reached 1,278 ms versus 353 ms in the final run.

### SQL workspace permit recycling on 2026-12-17

**Candidate `da4dc0709`.** `sql_captured_retention` starts at capture when a
disposable public Extents capture cannot obtain one of the node-wide
detached-workspace permits (three per SQL worker, shared across workers).
The permit was held from detach through settlement resolution, and a
returned permit was only handed to a retained submitted producer when
another command settled **and** this worker already had an opening frame
waiting. Otherwise the permit could sit idle until the next capture, and a
producer that missed at capture kept its physical workspace and its
`sql_captured_retention` timer until its own settlement. That is the
454 ms mean and the 139 ms mean capacity wait in the preceding 100 ops/s
run.

Every worker turn now drains returned permits into frozen submitted
producers that still retain scratch. The same submitted/proposal, RPC,
maintenance and reusable-writer guards apply; no lease, byte, receipt or
authority check changes. A retained workspace is therefore released as
soon as a permit is available, and the physical workspace reaches a
waiting opener sooner. The permit budget itself is unchanged: the change
does not add permits, only stops returning ones from waiting for an
opening. A larger budget remains a separate experiment to qualify.

### Internal-disk diagnostic setup

The preceding Colima runs placed the VM data disk and lab directories on
the mounted volume. A new `cellar-multi-raft` Colima profile and its lab
directory now live on the internal APFS volume: 9 vCPUs, 19 GiB, a sparse
80 GiB data disk, and three 12 GiB ext4 loop filesystems inside that data
disk for `--isolated-storage` and `--workspace-limit 4`. The three
filesystems share one physical device, so these remain single-VM
diagnostics and cannot establish independent physical I/O or
independent-host capacity. Host builds and swap must be recorded beside
the results.

**Internal-disk control.** A fresh `a5f1eb03a` image ran the 100 ops/s
Quorum diagnostic (30 s warmup, 120 s measurement, 1,000 cells in 50
groups, RF3, 2 vCPU / 4 GiB voters, two SQL workers, workspace limit 4
with one slot, workspace tmpfs, 500 ms seed pacing, pooled HTTP) with the
VM and lab on the internal APFS volume. The independent analyzer
verified it: 3,000 pinned replicas, archive coverage and reconciliation.

| Metric | External-volume 100/s (`c33b88fc6`) | Internal-volume 100/s (`a5f1eb03a`) |
| --- | ---: | ---: |
| In-window reads/s | 49.96 | 50.00 |
| In-window commands/s | 35.28 | 48.58 |
| Combined in-window ops/s | 85.24 | 98.58 |
| Command p50 / p99 ms | 743 / 2,459 | 128 / 1,220 |
| Read p99 ms | 766 | 74 |
| Mean command settlement ms | 538 | 117 |
| Mean captured-workspace retention ms | 454 | 345 |
| Mean workspace capacity wait ms | 139 | 117 |
| Server rejections | 1,725 | 132 |
| `sql_opening_full` | 1,593 | 132 |
| Election timeouts | 0 | 0 |
| Ambiguous | 0 | 0 |

The code also differs: `a5f1eb03a` includes #415, whose three mechanisms
default off. Other host compilation and swapping continued during both
runs, which are single-order observations on one shared VM. The internal
volume is nevertheless the main difference that could move several
metrics this far; it cannot qualify capacity.

**Permit-recycling candidate.** The `da4dc0709` candidate at the same
profile produced 24 ambiguous commands, all completing between 115.4 and
117.0 seconds of the 120-second measurement and all resolved by receipt
reconciliation (24 replayed commands, 24 recovery reads). Host
`rustc`/clippy jobs and heavy swapping overlapped the run. A rerun
failed its 15-second `docker exec` check before traffic. The candidate
was slower outside the ambiguous cluster too (`sql_prepare` 98.5 versus
69.1 ms, `engine_file_sync` 23.5 versus 20.4 ms), so host load confounds
the comparison. In the partial measurement the candidate did not lower
retention: `sql_captured_retention` 358 ms (798 samples) versus 345 ms
(525), and `sql_workspace_capacity` 143 versus 117 ms. The
permit-recycling change is unconfirmed and remains experimental. The
next lever is the permit budget (three per worker): 525 of about 5,900
captures missed at capture in the control, so raising the budget is the
change most likely to remove the remaining retention. It is implemented
in `57c2b14d5` (six per worker; see below).

### Internal-disk diagnostic sweep on 2026-12-18

**Qualification remains open.** In this sweep, a pass means the diagnostic
completed and its results were verified. Every row below missed the
[healthy workload thresholds](#workload-and-acceptance-thresholds).
The 600/s trial at `c15b17f42` delivered 282.8 commands/s and 293.9 reads/s
over two minutes. It had 1,390 rejections and four election timeouts.
Verifying all 3,000 replicas establishes agreement at the sampled cuts.
It does not establish continuous recovery coverage or sustained capacity.

The sweep predates the early seal for manifest quota pressure. Repeat the
control and candidate with the same storage, worker count and traffic on
quiet hosts. At 250/s, require zero rejections, deadline failures and
unexpected elections before increasing load. Report `sql_opening_full`,
workspace retention, root settlement, per-group archive lag and authority
queue time alongside the client results. Keep the 30-minute, 500/s per
class gate fixed throughout.

**Candidate `57c2b14d5`.** Raise the SQL detached-workspace permit budget
to six per worker (12 permits per voter) and enable the implemented
levers: `--root-seal-interval-ms 1000`, `--group-commit-linger-us 500
--group-commit-min-writers 3`. The first 100 ops/s run also enabled
`--lease-reads` and `--warm-readers 64`. Neither produced a lease hit or
a warm-reader hit in this at-least-read workload; at 250 ops/s they
coincided with election timeouts (12 at workspace-limit 4, 6 at 8) and
ambiguous commands (12 and 2). Dropping them made 250 ops/s pass with
zero elections and zero ambiguous commands, and cut the read p99 from
478 ms to 127 ms.

| Offered/s | Workspace limit | In-window ops/s | Commands/s | Reads/s | Command p50/p99 ms | Read p99 ms | Retention ms | Capacity ms | Settle ms | Ambiguous | Rejected |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 4 | 99.98 | 49.98 | 50.00 | 46.6 / 335.0 | 203.6 | 51.5 | 5.1 | 25.9 | 0 | 1 |
| 250 | 8 | 248.0 | 123.0 | 125.0 | 67.6 / 547.1 | 127.1 | 226.8 | 111.5 | 65.3 | 0 | 224 |

The 100/s row includes `--lease-reads` and `--warm-readers 64`, neither
of which made a hit; the 250/s row omits them and passed with zero
election timeouts, zero ambiguous commands, 3,000 verified replicas and
reconciliation. At 500 ops/s the same options saturated: 5,654
rejections, 2 ambiguous (reconciliation resolved both), 13 election
timeouts, 119 deadline refusals, 5,658 `sql_opening_full`, 12,917
capacity waits (25.9 ms) and 12,107 retentions (134.5 ms); voters peaked
at 153% CPU of 200%. Mutation p50 67.6 ms and read p99 127 ms at 250/s
exceed the initial 30 ms and 50 ms limits. Next, measure workspace
capacity and the cost of preparation and apply.

A 500 ops/s retry with workspace limit 16 failed during warmup: 8,920
completed of 15,000, 5,490 rejected and 2 ambiguous. More concurrent
workspaces made contention worse, so workspace capacity is not the
500/s limiter; the saturated two-vCPU node and per-command prepare and
apply work are.

**Root-seal interval 10 s at 500 ops/s.** Raising the idle
`root_seal_interval_ms` from 1 s to 10 s (still bounded by the 32-entry
lazy cap) let 500 ops/s pass: 491.6 in-window ops/s (242.2 commands/s and
249.4 reads/s), command p50/p99 51.6/599.9 ms, read p50/p99 10.1/647.0 ms,
`sql_captured_retention` 139.3 ms (773 samples), capacity 20.1 ms (563),
settlement 48.7 ms, `cell_root_settle` 3,898 calls at 73.0 ms (down from
12,244 at 126 ms), `sql_prepare` 10.2 ms, zero ambiguous, zero election
timeouts, 852 rejected, 3 deadline refusals and 660 `sql_opening_full`;
3,000 replicas and reconciliation verified. The larger interval removed
most root settlement work, but it also leaves more replay debt per crash
(still bounded by 32 entries) and needs recovery qualification.
`--sql-workers 4` at 500/s failed: 13,341 completed of 60,000, 40,480
rejected, 125 ambiguous (identity recovery unresolved).

At 750 ops/s the same configuration failed during warmup: 17,014
completed of 22,500, 5,295 rejected and 5 ambiguous (all reconciled).
The next ceiling is between 500 and 750 ops/s. A 600 ops/s run failed in
warmup too: 15,943 completed of 18,000, 1,932 rejected and 1 ambiguous
(reconciled).

Loosening the cold-opening bound from two to four per worker
(`677e4952f`, reverted by `e84531e05`) did not help: at 500 ops/s,
58,114 completed, 968 rejected and 2 ambiguous (both reconciled), versus
852 rejected and none ambiguous with the two-opening bound. The
rejection gate is not simply an opening-queue limit.

With `tick_ms` 200 instead of 100 at 500 ops/s, warmup passed (15,000 of
15,000) but the measurement failed: 57,625 completed, 1,824 rejected and
3 ambiguous (all reconciled), against 852 rejected and no ambiguous with
100 ms ticks. Halving the tick rate made the measurement worse; keep
100 ms. A new direct-owner test,
`root_seal_interval_deferred_roots_replay_to_the_applied_state_after_restart`,
keeps the 60 s interval authoritative while a restarted follower replays
from its durable root to the same applied root.

Disabling the 500 µs group-commit linger at 500 ops/s failed: 58,095
completed, 959 rejected and 3 ambiguous (all reconciled) versus 59,016
completed, 852 rejected and none ambiguous with the linger. The linger
contributes; keep it.

**Lazy-root entry cap 64.** At 500 ops/s the 32-entry cap, not the 10 s
interval, forced the remaining `cell_root_settle` (3,898 at 73 ms).
Raising `MAX_LAZY_ENTRIES` to 64 (`dbb449a30`) changed 600 ops/s from a
warmup failure to a full measurement: warmup 17,910 of 18,000 (90
rejected); measurement 64,540 completed, 3,886 rejected, 41 ambiguous
(all reconciled), 45 election timeouts, 1,586 deadline refusals and
3,082 `sql_opening_full`. `cell_root_settle` fell to 2,389 (282.7 ms
mean), `sql_prepare` 18.4 ms and `cell_command_settle` 90.6 ms. The 600
ops/s measurement still fails: the election timeouts and deadline
refusals show saturation. Replay is bounded by 64 cached entries; the direct-owner bound test stays
at 34 mutations because the fixture's 64-generation admission limit is
reached before the new cap.

**Lazy-root entry cap 128 and 256.** With 64 the 600 ops/s measurement
failed (64,540 completed, 3,886 rejected, 41 ambiguous, 45 elections).
128 (`e13804cb3`) cut that to 68,740 completed, 1,946 rejected, 3
ambiguous and 15 elections but still failed. 256 (`c15b17f42`) passed
600 ops/s: 576.7 in-window ops/s (282.8 commands/s and 293.9 reads/s),
command p50/p99 61.0/891.2 ms, read p50/p99 10.3/488.2 ms, retention
78.5 ms (4,459 samples), capacity 26.2 ms (2,159), settlement 66.3 ms,
`cell_root_settle` 2,559 at 179.4 ms, `sql_prepare` 14.1 ms; 4 election
timeouts, 82 deadline refusals, 1,390 rejected and 1,081
`sql_opening_full`; 3,000 replicas verified. Replay is now bounded by
256 cached entries; the deferred-suffix restart test remains the
recovery gate.

A 256-entry lead needs page quota. Each unsealed entry keeps one manifest
path from collection, so with 1,024 `manifest_pages` per group a 24-cell group
exhausted its quota and failed on every voter once checkpoints stopped
sealing roots (an object store stall). The owner now also seals when the
unsealed packs hold as much of the page or byte quota as they leave free, so
a small quota shortens the lead instead. The runs above configured 32,768
pages, where the 256-entry cap still decides.

**750 ops/s with lazy 256.** Warmup nearly passed (22,482 of 22,500, 18
rejected, 0 ambiguous) but the measurement failed: 73,793 completed,
5,199 rejected, 309 ambiguous (all reconciled), zero election timeouts,
516 deadline refusals, 4,220 `sql_opening_full`, 9,831 capacity waits
(19.1 ms) and 15,915 retentions (67.1 ms). With workspace limit 16:
75,765 completed, 2,857 rejected and 377 ambiguous. More capacity cut
rejections but ambiguity rose; 600 ops/s stays the passing point. At
750 the limit is workspace contention rather than elections.

**Detached permit budget 12 per worker.** At 600 ops/s 4,459 of 33,340
commands still missed a detached permit at capture (78.5 ms mean); at
750 ops/s (workspace limit 8, lazy 256) the 6-permit budget gave 73,793
completed, 5,199 rejected and 309 ambiguous. Raising it to 12
(`bf561f35d`) gave 76,784 completed, 2,332 rejected and 269 ambiguous at
750 — an improvement, but the 750 measurement still fails. 600 remains
the passing point.

**Combining workspace limit 16 with 12 permits at 750 ops/s.** Warmup
passed exactly (22,500 of 22,500); the measurement reached 78,631
completed, 2,533 rejected and 161 ambiguous (all reconciled), with 35
election timeouts, 467 deadline refusals, 1,747 `sql_opening_full`,
3,135 capacity waits (16.5 ms) and 9,085 retentions (91.6 ms); settle
118.1 ms, `sql_prepare` 20.5 ms. This is the closest 750 result so far
but still fails.

Two more 750 ops/s variations failed: workspace limit 24 with 12 permits
gave 76,738 completed, 2,613 rejected and 318 ambiguous (so 16 is the
best limit), and raising the root-seal interval to 30 s at limit 16 with
12 permits gave 71,022 completed, 2,113 rejected and 421 ambiguous (with
16,444 generator rejections). Keep workspace limit 16 and the 10 s
interval.

Halving heartbeat frequency (`heartbeat_tick` 2 → 4, 400 ms) at 750 ops/s
with limit 16 and 12 permits gave 78,654 completed, 2,465 rejected and
492 ambiguous; election timeouts fell to 1 (from 35) but deadline
refusals rose to 722 and ambiguous commands rose from 161. Reverted by
`1633ad19d`; the heartbeat cadence stays at 200 ms.

**Default warm writers (no workspace limit) at 750 ops/s.** Dropping the
explicit 16-workspace limit, so the warm-writer default (512 entries)
applies, gave 72,175 completed, 1,309 rejected and 276 ambiguous with
16,240 generator rejections — worse than limit 16 (78,631 / 2,533 /
161). Keep the bounded workspace limit.

At 750 ops/s a 2 ms group-commit linger gave 76,729 completed, 2,253
rejected and 322 ambiguous — worse than 500 µs (78,631 / 2,533 / 161).
`--reuse-cell-writers --workspace-slots 4` (no tmpfs or workspace limit)
failed in warmup: 18,410 of 22,500 completed, 937 rejected and 22
ambiguous. Both variations are rejected; keep the 500 µs linger and the
single-slot bounded workspace configuration.

Three SQL workers at 750 ops/s (limit 16, 12 permits, lazy 256, 10 s
interval) failed in warmup: 13,092 of 22,500 completed, 4,883 rejected
and 31 ambiguous. Two SQL workers remain the best setting.

A 600 ops/s re-run with 12 permits was inconclusive: it failed warmup
with 13,551 of 18,000 completed, 3,966 rejected and 35 ambiguous while
the host had other cargo builds running (31 GiB used, 10 GB swap, setup
took ~10 minutes). The earlier 600 pass used 6 permits; re-verify 600
with 12 permits on a quiet host before keeping this as the passing
point. A second 600 ops/s 12-permit attempt after rebuilding the image
(the test-literal change made the old image stale) also failed warmup:
10,155 of 18,000 completed, 6,082 rejected and 51 ambiguous, again with
the host at 16 GB compressor / a few hundred MB free. The next step is
a same-load comparison with 6 permits (revert `bf561f35d`); if 6 passes
where 12 fails, the permit doubling caused the 600 regression and should
be dropped.

The same-load comparison was run: 6 permits at 600 ops/s also failed
warmup (13,119 of 18,000 completed, 4,200 rejected, 48 ambiguous), so
the failures were host contention, not the permit change. Because the
only verified 600 ops/s pass used 6 permits, `bf561f35d` is reverted
(`35f737992`) to return HEAD to that configuration; the 12-permit gain
at 750 (76,784 versus 73,793 completed) stays documented for a future
quiet-host re-test.

Re-applying 12 permits (`74a258fda`) and rebuilding (`usability11`) let a
600 ops/s run pass warmup (17,999 of 18,000, 1 rejected), but its
measurement failed: 67,662 completed, 1,456 rejected and 160 ambiguous
with 27 elections and 275 deadline refusals, against the 6-permit pass
(69,258 completed, 1,390 rejected, no ambiguous). Load average rose to
14 during the run, so this is not a clean comparison; 12 permits are
reverted again (`0cd8d2bbb`) to the verified 6-permit pass. A later
pre-change baseline run re-passed 600 ops/s on the quiet host: 578.3
in-window ops/s, 69,483 completed, 1,580 rejected, 0 ambiguous, 0
elections, command p50/p99 57.5/921.9 ms, read p50/p99 9.3/543.1 ms.

**Dispatch-turn independent authority fast path (rejected).**
`386c089a8` answered an `IndependentCell` authority on the dispatch turn
when the group was already admissible (no queued request, owner idle, no
pending effect/completion/tick/park, byte budget available), mirroring
the at-least read dispatch fast path. At 600 ops/s it failed: 67,542
completed, 1,660 rejected, 42 ambiguous, 29 elections,
`cell_command_authority` 26.4 ms mean. A paired pre-change baseline run
immediately after passed on the same host (above), with
`cell_command_authority` 19.1 ms. Reverted by `ef7ef9574`.

750 ops/s with workspace limit 16 and 6 permits failed: 70,186
completed, 7,391 rejected and 365 ambiguous — worse than limit 16 with
12 permits (78,631 / 2,533 / 161). The permit-12 gain at 750 is
confirmed; its 600 ops/s effect remains unresolved.

### TiKV-derived work after round 20

The TiKV multi-raft path (`/Volumes/Workspace/Github/tikv`) offers five
structural analogues to the remaining gaps:

1. **Consensus worker lanes** (TiKV `store_batch_system.pool_size`). One
   `cell-group-consensus` task owns every group today: at 600 ops/s
   `cell_command_authority` is 19.1 ms mean and `cell_read_authority`
   14.0 ms — mailbox queue waits. Add `RaftRuntimeOptions::consensus_lanes`
   (default 1), `lane = hash(GroupHistory) % lanes`, one `worker::Worker`
   and mailbox per lane in `CellGroupRuntime::new`, broadcast `Tick`,
   per-lane `LeadershipBatch` scan, and join all lanes on close.
2. **LocalReader-style at-least read authority** (TiKV `worker/read.rs`):
   cache the applied state (term, manifest position, membership) behind a
   validated epoch so `read_authority` need not take a worker turn.
3. **Apply batch (M2)** (TiKV `fsm/apply.rs`): several committed entries per
   `CellGroupApply` turn share one prepare and one sync; `sql_prepare` is
   16.0 ms x 101,910 calls at 600 ops/s.
4. **Workspace admission.** The [bounded wait](#bounded-sql-admission-at-250-operationss)
   addresses the early refusal path. At 600 ops/s the earlier run recorded
   1,429 `sql_opening_full` events, 1,580 rejections and 91 ms mean retention.
5. **M6a per-peer control batching** (TiKV batch-raft-message): 324,563
   control exchanges at 600 ops/s.

### Bounded SQL admission at 250 operations/s

When an extent writer waits for a workspace refund, its SQL worker can
start one cold successor. Additional incremental cold commands wait in
arrival order in the same opening queue, subject to the existing 16-frame
cap. They hold their cell and byte reservations but take no workspace lane
or refund subscription. Warm hits can still resume immediately below the
cap. The worker checks cancellation, authority, the original deadline,
the live settlement forecast and the remaining refund budget before
promotion. Settlement and durability proofs are unchanged.

`sql_opening_full` now counts refusals at the absolute opening cap.
`sql_workspace_capacity` includes deferred time. An opening can contribute
both a queue wait and a subsequent physical refund wait. Compare client
outcomes and total wait time alongside sample counts.

The first local trial on 2026-12-19 used three two-vCPU voters, 50 RF3
groups, 1,000 active cells, two SQL workers and eight workspaces per voter.
At the 1 s seal interval, all 7,500 warmup operations completed. The
120 s measurement **failed** under concurrent host builds. The Mac
averaged 7.6% idle and swapped out about 29 GiB across the measurement
samples. Of 30,000 offers, 19,624 completed, 9,766 were rejected, 570
were dropped by the generator and 40 were ambiguous. The independent
recovery audit confirmed all 40 receipts and follower reads. There were
3,938 `sql_opening_full` events, 3,130 command deadline refusals and one
election timeout. Mean workspace retention reached 559 ms and root
settlement reached 934 ms. Exclude this run from capacity comparisons.

### P0 deliverables before independent-host qualification

1. **Benchmark driver.** Reuse the [reference application](../../../tools/perf/raft_workload.rs)
   and [schedule and ledger](../../../tools/perf/raft_workload.py) in an
   independent-host adapter. Port placement, lifecycle and audit controls
   from the [EC2 counter](../../../examples/ec2-counter/README.md). Its paired
   increment and linearizable read workload has a different contract.
   Validate three separate hosts with local NVMe in one low-latency zone first. Record
   network latency, actual voter placement and separate device identities.
   Repeat across three zones with one voter per zone before claiming zone
   tolerance. Keep generators on separate machines and archive to a private
   same-region test bucket with fresh prefixes. Use run-scoped ownership
   tags, a budget and an expiry. Retain redacted evidence, then verify
   teardown of owned compute, disks, network resources and test objects.
2. **Scoring.** Port the local [traffic accounting](../../../tools/perf/raft_topology.py)
   and the [independent analyzer](../../../tools/perf/raft_analyze.py) to
   independent hosts. Add actual serving-node counters, resource gates and
   continuous archive age to the existing per-class checks. Require
   exact interval coverage and return failure on any unmet objective.
   Add negative cases for read-only success, late drain, a bad minute,
   dropped identities, wrong replicas, missing telemetry and unresolved writes.
3. **Capacity.** Keep the local 256 in-flight cap for the control. At 5,100
   arrivals/s that cap allows only about 50 ms mean residence before saturation.
   Calibrate generators with the real synced ledger at 1.5 times the offered
   rate. For larger runs shard by stable cell ownership, verify nonoverlapping
   ordinal ranges and merge using a coordinated start with recorded clock
   uncertainty. Preserve per-cell order and measure scheduling misses.
4. **Long histories.** Including 30 seconds of warmup, the three schedules
   need 1,866,600, 110,313,000 and 1,322,379,000 arrivals respectively.
   [Disk-backed indexes](../../../tools/perf/raft_history.py) cover the first.
   For larger tiers, implement bounded per-shard replay, global duplicate
   checks and external quantile sorting. Test rollover, truncation and
   restart on synthetic full-size evidence before expanding any cap. Size
   disk and inodes from a pilot including logs, indexes, retained receipts,
   snapshots, compaction and repair. Abort before capacity exhaustion.
5. **Observability.** Record arrival, enqueue, credit grant, SQL entry,
   proposal, durable log, quorum commit, apply, receipt and reply times.
   Join spans by operation and group. Report concurrent stages separately.
   Collect per-device and per-node counters, queue depth and age, per-group
   commit/apply/archive positions, leadership changes and retained bytes
   at phase boundaries and throughout each minute.

### Run order and acceptance

- Verify placement, RF3 membership, seeded state and healthy archive
  progress before timing. Keep setup failures in the report. Start each
  comparison from fresh identical data. Pin the generator, build mode,
  workload, placement, host type, archive policy and device layout.
- Diagnose saturation with 120-second steps at 100, 250, 500, 750 and
  1,020 offers/s. Stop escalation on ambiguity, unsafe backlog or a safety
  failure. For higher tiers repeat at 25%, 50%, 75% and 100% of offered
  rate. Always restore the full workload for acceptance.
- Run matched control/candidate trials in both orders. Repeat each order
  on fresh data. Compare the highest rate satisfying every gate, then p99
  at identical passing loads. Require the claimed improvement in both orders
  and no more than 10% p99 regression for either class. Report unsuccessful
  windows and uncertainty. A failing control supplies diagnostic evidence
  only. Qualify absolute targets in two independent continuous runs per tier.
- Verify every acknowledgement against the serialized reference model and
  all three pinned replicas per cell. Check receipt identity, result, version,
  incarnation, read token and final verified archive coverage. Record every
  arrival and its terminal outcome. On ambiguous response quarantine the
  cell, retain the exact identity and input, and reconcile within the
  original retry contract. Never count later recovery toward goodput.

## Fault qualification and release decision

Run a matched healthy control for each fault. Inject only on disposable
test resources. Record fault start, detection, election, first verified
business operation, catch-up and restored redundancy separately. Require
business recovery within 30 seconds of a single voter loss or restoration
of a majority. Set repair-time limits from the measured state size and
reserved bandwidth before the drill. Missing limits block a repair claim.

| Fault | Required evidence |
| --- | --- |
| Slow follower, isolated leader, lost voter disk | Majority progresses, stale owner cannot accept writes, acknowledged state and receipts survive, replacement catches up before promotion. |
| Loss of majority and delayed replies | No successful writes or fresh linearizable reads without quorum. Original IDs reconcile after healing with no duplicate effects. |
| Crash before or after shared sync, commit, image publication or response | Recover each group's exact durable prefix. Reject stale completion tickets and partial images. Verify shutdown joins, membership and epoch fencing. |
| Object-store outage and checkpoint overlap | Measure lag growth and protected log retention. Quorum may throttle safely when bounded capacity runs out. S3 acknowledgement requires verified remote coverage. Confirm recovery and reclamation after restoration. |
| Rebalance, scale-in and old-node return | Verify membership and leadership after each move, audit every surviving replica, fence removed owners and replay the pre-move workload after physical departure. |

All-voter disk loss can lose an unarchived Quorum suffix. Measure and
disclose that suffix. Qualify S3 disaster restore independently under the
[recovery oracle](qualification.md#correctness-oracle).

Publish a decision per profile with the source and image hashes, exact
commands, anonymized topology, workload digest, raw ledger and telemetry
locations, replay result, per-minute rates, tail latencies and every failed
gate. Keep credentials and live fleet data outside the repository. Roll back
a regression to the last compatible qualified binary with the original
durable directories and authority intact. If none qualifies, keep the
candidate experimental.

This plan supplements [MR-14 and MR-15](qualification.md#measurements-and-gates).
The [Q0 and Q1 release gates](scaling.md) still require the crash cases,
six-process skewed 10,000-cell test, repair and 24-hour fault soak.
The five-node healthy stretch run cannot satisfy those gates or establish
Q2 physical scale.

## Completed optimization stack (OPT-1 through OPT-4) and roadmap to surpass Fleet mode

The implementation included alongside this section reconciles the
P1.1–P1.5 workspace experiment (PR #411) with four
additional SQL, admission and extent-store optimizations (OPT-1 through OPT-4),
then defines six follow-on mechanisms required for Quorum mode to surpass Fleet
mode on throughput and latency.

### Summary of implemented optimizations (OPT-1 through OPT-4)

| Stage | Implemented changes | Primary modules |
| --- | --- | --- |
| OPT-1: Admission & dynamic byte growth | Replace thundering-herd byte-wait wakeups with a FIFO waiter queue (`Budget::acquire_fifo`); admit SQL stages with `initial_stage_bytes` and grow dynamically to the actual captured LTX size (`Bytes::grow_at_least` / `Bytes::adjust`), preserving PR #411's settle-bound deadline budgeting and pre-entry shedding. | `crates/cellar/durability/raft/budget.rs`, `crates/cellar/durability/raft/host_sql/cell_groups/admission.rs`, `crates/cellar/durability/raft/host_sql/cell_groups/stage.rs` |
| OPT-2: Multi-cell LRU warm SQLite writer pool | Replace the single-slot per-worker warm writer with a bounded multi-cell LRU `WarmWriterCache` / `WarmWriterTracker` (activated by `warm_writers` or `reuse_cell_writers`) that holds no group authority, cell lease or byte permit while parked, and expand `workspace_lane` / `MAX_SPECULATIVE_OPENINGS` to 16 concurrent openings per SQL worker. | `crates/cellar/durability/raft/host_sql/cell_groups/warm_writers.rs`, `crates/cellar/durability/raft/execution/cell.rs`, `crates/cellar/durability/raft/host_sql/cell_groups/{opening,cleanup,worker}.rs` |
| OPT-3: Concurrent extent publications & parallel owed fsyncs | Replace single-flight serialization on deferred extent publications with a concurrent publication gate featuring per-key in-flight deduplication while draining cleanly for exclusive operations (reclaim, durable seals, reconciliation); parallelize `sync_owed_files` up to 16 workers and raise `FILES_PER_TURN` to 256. | `crates/cellar-ltx/src/extent/store/{mod,publication,owed,inventory}.rs`, `tools/perf/raft_limits.rs` |
| OPT-4: Extent I/O, fast preview retirement & parallel barrier settlement | Pool 4 MiB `ExtentBuffer` allocations across reads, verification and staging; use Unix `pread64`/`pwrite64` in `DirectFile`; skip redundant image-geometry and source `ExtentId` recomputation; clear unretained/serialized preview pins under the metadata lock without queuing behind GC; parallelize `PackBarriers::settle_through` and run `RootBarriers::settle` concurrently; fold schema inspection into one `sqlite_schema` query. | `crates/cellar-ltx/src/extent/{file,store/{mod,image,publication,reclaim}}.rs`, `crates/cellar-ltx/src/host.rs`, `crates/cellar/durability/raft/cell_groups/{page_store/barrier.rs,root.rs,apply/summary.rs}` |

### Measured baseline vs. Fleet mode on the 4-node verification profile

Measurements below compare the same 4-container local profile (4 nodes × 2
pinned vCPUs / 4 GiB RAM, 2,000 cells across 100 RF3 cell-groups, 20
cells/group, 25 leader groups per node, local RustFS):

| Workload | Fleet mode | Quorum baseline (`9f6ec255d`, fsync 1.66 ms) | Quorum OPT-1..4 (`opt-1-2-3-4b`, fsync 5.28 ms) | Quorum OPT-1..4 + PR #411 (fsync 6.78 ms) | Remaining gap to surpass Fleet |
| --- | ---: | ---: | ---: | ---: | --- |
| Writes c=64 | 2,014 ops/s (p50 28.2 ms, p99 86.1 ms) | 330.9 ops/s | 588.9 ops/s (p50 93.5 ms, p99 452 ms) | 490.9 ops/s (p50 92.2 ms, 86.5% warm reuse) | ~3.4× throughput, ~3.3× p50 |
| Writes c=128 | 2,922 ops/s (p50 36.0 ms, p99 150.7 ms) | 313.9 ops/s | 571.3 ops/s (p50 179 ms, p99 689 ms) | 541.4 ops/s (p50 168 ms) | ~4.4–5.1× throughput, ~5.0× p50 |
| Linearizable reads c=64 | 25,156 ops/s (p50 2.2 ms, p99 9.2 ms) | — | 8,230 ops/s (p50 5.1 ms, p99 39.9 ms) | 7,751 ops/s (p50 4.4 ms) | ~3.1× throughput, ~2.2× p50 |
| Follower reads c=64 | — | — | 9,949 ops/s (p50 4.5 ms, p99 28.9 ms) | 8,671 ops/s (p50 5.0 ms) | ~2.5× throughput, ~2.1× p50 |

In matched back-to-back A/B runs (`fsync ≈ 5.3 ms`), OPT-4 cut `sql_publish` by
87% (`9.13 -> 1.19 ms`), `cell_root_settle` by 27% (`21.62 -> 15.76 ms`), and
`sql_image_prepare` by 22% (`15.82 -> 12.40 ms`). Across nodes 2–4 in the merged
OPT-1..4 + PR #411 run, `WarmWriterCache` achieved an **86.5% hit rate**
(`7,579 / 8,759` stages on `node2` at `2.8–2.9 ms`), `sql_workspace_lane` wait
dropped to `0.00 ms`, `sql_opening_full` was `0`, and `sql_writer_cleanup`
averaged `0.83–0.98 ms`.

### Per-stage write latency budget (`node2`, `cell_command_local ≈ 111–113 ms`)

| Stage | Mean (ms) | Share | Measured bottleneck |
| --- | ---: | ---: | --- |
| `cell_command_settle` | 74.8–81.1 | 68–72% | Synchronous `sql_prepare` (`14.4–17.4 ms`, `29,345` calls across leader + 2 followers) + `cell_root_settle` (`15.7–19.2 ms`, `18,010` calls) on every committed entry. |
| `cell_command_prepare` | 26.8–29.7 | 24–27% | `sql_stage` (`5.7–5.9 ms`) + `cell_command_authority` (`3.7 ms`) + ~17 ms queueing behind in-flight per-cell/group work. |
| `cell_command_submit` | 5.5–6.1 | 5% | Raft proposal submission and worker handoff. |
| Raft log persistence | 7.5–8.9 | overlapping | `engine_file_sync` (`5.3–6.8 ms`) averages only **2.91 entries/persist** across 75 groups (`engine_queue = 0.21 ms`). |
| Control transport | 1.1/RPC | overlapping | `264,432` per-group `transport_control_exchange` RPCs (`296 s` cumulative) vs. `9,124` data exchanges; `ReadIndex` cohort joins only `5.6%` (`1,621 / 28,719`). |

### Six mechanisms to surpass Fleet mode (upstream implementation proposal)

Once a write is committed and fsynced in the Raft log on a quorum (2/3 voters),
it is already crash-durable. Rebuilding a sealed extent root and fsyncing extent
files, root manifests and parent directories synchronously on every commit
causes Quorum mode to pay 3–4× the physical persistence work of Fleet mode.
Implementing the six mechanisms below reverses that ratio because Multi-Raft
amortizes one sequential `raft-engine` WAL fsync across dozens of cell-groups
and can serve reads from all three replicas.

#### Mechanism 1: Decouple Quorum acknowledgement from synchronous extent-image materialization and `cell_root_settle`

- **Target bottleneck:** `cell_command_settle` (`75–81 ms`, 70% of write latency)
  and `793` task-seconds of synchronous `sql_prepare` + `cell_root_settle` I/O
  per 2-vCPU node.
- **Design:**
  1. **WAL/overlay-backed applied state:** On Raft commit, apply the committed
     LTX delta into an un-fsynced per-cell SQLite WAL / in-memory page overlay
     and advance the group's in-memory `CellVersion`, applied index and receipt
     index immediately — acknowledging Quorum writes without running
     `cell_root_settle` fsyncs on the foreground critical path.
  2. **Zero-copy leader apply:** When the leader's own proposal commits at the
     expected base version, promote the already-executed `WarmCellWriter`
     working state directly instead of re-parsing LTX and running
     `sql_image_prepare` (`12 ms`) + `sql_manifest_prepare` (`2.5 ms`) +
     `sql_image_inspect` (`1.4 ms`).
  3. **Asynchronous batched extent-root sealing:** Materialize and durably seal
     extent roots (`cell_root_settle`) on a background checkpoint cadence (every
     *N* commits, *T* ms, Raft log-compaction watermark, S3 archive cut, or
     graceful close).
- **Safety and recovery invariants:**
  - Pin the Raft log purge / compaction floor (`durable_applied_index`) strictly
    to the last durably sealed extent root. Never truncate or reclaim Raft log
    entries beyond the sealed root.
  - On restart or failover, open the last durably sealed extent root and replay
    the bounded committed Raft log suffix before admitting reads or writes.
  - S3 durability (`Durability::S3`) and snapshot installation still require
    sealed, verified extent roots and remote archive proofs.
- **Primary touchpoints:**
  - `crates/cellar/durability/raft/cell_groups/runtime/worker.rs`
  - `crates/cellar/durability/raft/cell_groups/apply/{mod,images,prefetch}.rs`
  - `crates/cellar/durability/raft/cell_groups/page_store/barrier.rs`
  - `crates/cellar/durability/raft/host_sql/cell_groups/apply.rs`
  - `crates/cellar/durability/raft/execution/cell.rs`
- **Expected impact:** **3×–4× write throughput**, **-50 to -60 ms write p50**.

#### Mechanism 2: Multi-entry group apply batching and pipelined cross-cell proposals

- **Target bottleneck:** Per-group serialization (`1` entry per apply turn;
  only `13.7%` apply prefetch hit rate) stalls all 20 cells in a group behind
  one cell's apply.
- **Design:**
  1. Drain **all** newly committed entries for a group in one apply batch.
  2. Partition the batch by `CellId`: coalesce consecutive LTX deltas for the
     same cell into a single LTX chain, and execute disjoint cells within the
     same group concurrently across SQL workers.
  3. Allow pipelined Raft proposals for distinct cells in the same group to be
     in flight simultaneously without blocking submission on prior cells' apply
     settlement.
- **Safety and recovery invariants:**
  - Preserve strict per-cell `MutationSequence` ordering, receipt deduplication
    and atomic group applied-index advancement (advance the group marker only
    after every cell in the prefix batch has applied).
  - Keep single-writer mutual exclusion per logical cell (`WriterGate`).
- **Primary touchpoints:**
  - `crates/cellar/durability/raft/cell_groups/apply/{mod,prefetch}.rs`
  - `crates/cellar/durability/raft/cell_groups/runtime/worker.rs`
  - `crates/cellar/durability/raft/host_sql/cell_groups/apply.rs`
- **Expected impact:** **1.5×–2× write throughput** under high per-group fan-in.

#### Mechanism 3: Adaptive `raft-engine` group-commit coalescing window

- **Target bottleneck:** `engine_persist` flushes immediately
  (`engine_queue = 0.21 ms`) with only **2.91 entries/fsync** across 75 groups,
  spending `55–61 s` per node in small fsyncs.
- **Design:**
  - Introduce a bounded, adaptive group-commit linger window (e.g., `0.5–2 ms`,
    auto-disabled when active writers <= 2 so low-concurrency p50 is unaffected,
    and capped well below observed `engine_file_sync`) before invoking
    `raft-engine` `write(..., sync = true)`.
  - Flush ready outbound `MsgAppend` frames immediately in parallel with or
    right after the batched fsync (parallel leader-disk and follower-network
    pipelining where Raft safety allows).
- **Safety and recovery invariants:**
  - Never acknowledge commit or advance `HardState` before the fsync containing
    those entries completes; preserve exact `raft-engine` recovery semantics.
- **Primary touchpoints:**
  - `crates/cellar/durability/raft/cell_groups/runtime/worker.rs`
  - `crates/cellar/durability/raft/storage/`
- **Expected impact:** **5×–10× higher entries/fsync** (`15–30 entries/fsync`),
  cutting amortized WAL fsync cost from `~1.8 ms/op` to `~0.2–0.3 ms/op`.

#### Mechanism 4: Time-bounded Leader Lease Reads and warm read-only SQLite connection cache

- **Target bottleneck:** Linearizable reads (`8,230 ops/s`, p50 `5.1 ms`) trail
  Fleet mode (`25,156 ops/s`, p50 `2.2 ms`) by `3×` due to per-read `ReadIndex`
  network RTTs (`28,719` barriers, `5.6%` cohort join rate) and per-query SQLite
  view opening.
- **Design:**
  1. **Leader Lease Reads (`CheckQuorum`):** Track the monotonic timestamp of
     the latest quorum-acknowledged heartbeat / append round per group. While
     `now < lease_expiry` (where `lease_expiry = last_quorum_ack + election_timeout - max_clock_drift`),
     serve linearizable reads directly at the leader's current committed/applied
     index with **zero network RTT**. Fall back seamlessly to `ReadIndex` when a
     lease is absent, expired, or during membership/leadership transitions.
  2. **Warm read-only SQLite connection LRU:** Maintain a bounded per-worker LRU
     of opened read-only SQLite connections pinned to `(CellHistory, CellVersion)`
     for both leader and follower reads; re-pin/invalidate only when a cell's
     applied version advances or under memory/descriptor pressure.
- **Safety and recovery invariants:**
  - Require monotonic clocks (`domain.mono_ms()`), strict `CheckQuorum`, and
    conservative clock-drift margin; revoke leases immediately on term change,
    step-down, park/drain, or configuration change.
  - Warm readers never retain stale pins past group reclamation or shutdown
    (enforce the same `WarmGroupPin` / reclamation barrier used by
    `WarmWriterCache`).
- **Primary touchpoints:**
  - `crates/cellar/durability/raft/cell_groups/runtime/reads.rs`
  - `crates/cellar/durability/raft/cell_groups/dispatch/query.rs`
  - `crates/cellar/durability/raft/host_sql/cell_groups/query.rs`
- **Expected impact:** **3×–4× read throughput (`30,000–40,000+ reads/s`, p50 `< 2 ms`)**,
  surpassing Fleet mode on both linearizable and follower reads.

#### Mechanism 5: Speculative delta-only LTX staging without preview extent-root materialization

- **Target bottleneck:** `sql_stage` (`5.7–5.9 ms`) constructs and pins a
  speculative preview extent root before Raft commits the proposal, even though
  the actual LTX delta for a typical mutation is only a few KiB.
- **Design:**
  - During `sql_stage` on a warm SQLite writer, execute the callback, capture
    the compact LTX delta bytes in memory, and propose those bytes directly to
    Raft without touching the extent store on the speculative path.
  - On commit, Mechanism 1 promotes the warm SQLite state; on rejection or term
    loss, discard/reset the uncommitted WAL frames (or evict the writer).
- **Safety and recovery invariants:**
  - Preserve full SQLite page/checksum/LTX validation and proposal byte limits
    before proposing; never expose uncommitted WAL state to readers.
- **Primary touchpoints:**
  - `crates/cellar/durability/raft/execution/cell.rs`
  - `crates/cellar/durability/raft/execution/cell_preparation.rs`
  - `crates/cellar/durability/raft/host_sql/cell_groups/{stage,cleanup}.rs`
- **Expected impact:** **-3 to -4 ms write p50** and elimination of speculative
  extent-file writes and preview retirements.

#### Mechanism 6: Per-peer Raft control/heartbeat multiplexing and isolated tick vs. I/O lanes

- **Target bottleneck:** `264,432` individual `transport_control_exchange` RPCs
  (`296 s` cumulative) and CPU contention between Raft ticks/transport and
  blocking SQL/extent work (observed as `3×` slower `sql_image_prepare` and `5×`
  slower `cell_command_submit` on `node1`).
- **Design:**
  1. Multiplex outbound `MsgHeartbeat`, `MsgHeartbeatResponse`, `MsgAppend` and
     `MsgAppendResponse` across all groups targeting the same peer into one
     framed batch per worker tick.
  2. Run Raft state-machine ticks and peer transport on a dedicated, isolated
     runtime/priority lane separate from blocking SQLite/LTX and archive I/O.
- **Safety and recovery invariants:**
  - Preserve per-group flow control, backpressure limits and framed message
    integrity; keep control messages ahead of bulk snapshot/data transfers.
- **Primary touchpoints:**
  - `crates/cellar/durability/raft/transport/`
  - `crates/cellar/durability/raft/cell_groups/runtime/worker.rs`
- **Expected impact:** Eliminates heartbeat/election jitter under saturation and
  cuts tail write/read latency variance (`p99` / `p999`) by **2×–3×**.

### Recommended upstream rollout order and projected targets

Implement and qualify incrementally behind explicit host options (keeping hard
safety/crash-recovery tests passing at every step):

1. **Phase A (Reads — lowest risk, immediate 3×–4× read win):** Mechanism 4
   (Leader Lease Reads + warm read-only SQLite LRU) + Mechanism 6a (per-peer
   heartbeat/control batching).
2. **Phase B (Write critical path — decisive 3×–4× write win):** Mechanism 1
   (WAL/overlay applied state + zero-copy leader apply + async batched extent
   root sealing) + Mechanism 5 (delta-only speculative staging).
3. **Phase C (High-concurrency scaling):** Mechanism 3 (adaptive `raft-engine`
   group-commit coalescing) + Mechanism 2 (multi-entry group apply batching &
   pipelined cross-cell proposals) + Mechanism 6b (isolated tick/I/O lanes).

| Metric (4-node, 2 vCPU / 4 GiB, 2,000 cells) | Current Quorum (OPT-1..4) | Fleet Mode | Projected Quorum (M1–M6) |
| --- | ---: | ---: | ---: |
| Writes c=64 | 589 ops/s (p50 93 ms) | 2,014 ops/s (p50 28 ms) | **2,500–3,500 ops/s (p50 15–22 ms)** |
| Writes c=128 | 571–664 ops/s (p50 179 ms) | 2,922 ops/s (p50 36 ms) | **3,500–5,000+ ops/s (p50 20–30 ms)** |
| Reads c=64 (linearizable & follower) | 8,230–9,949 ops/s (p50 4.5–5.1 ms) | 25,156 ops/s (p50 2.2 ms) | **30,000–40,000+ ops/s (p50 < 2.0 ms)** |

Every phase must pass full 3-replica verification, SIGKILL failover + rejoin
catch-up, Raft log replay from the last sealed extent root after abrupt crash,
and S3 archive coverage gates before enabling by default.

### Roadmap implementation status

Lease reads, group commit linger, warm readers and delayed idle seals
default to off. Permit recycling, the six detached permits per SQL worker,
the 256-entry cap and early sealing under page pressure apply by default.
The acknowledgement rules and format markers are unchanged. Measurements
on the four-node profile are still pending.

| Mechanism | Status | Option | Contract |
| --- | --- | --- | --- |
| M4a leader lease reads | Implemented | `RaftRuntimeOptions::lease_reads` | A quorum `ReadIndex` grants a lease from its submission time for `(election_tick - 3) * tick * 0.9`. That is below the time a follower that acknowledged the heartbeat needs before it may vote for anyone else. A lease ends on a term, role or membership change, a pending configuration change, a park or a leadership transfer. A member that opens with a durable term above genesis refuses non-transfer votes and explicit campaigns for one election timeout less two ticks, so a lease it acknowledged before a restart stays exclusive. It needs automatic ticks, so manual ticks are refused. Every member must use the same setting and tick interval. Background probes renew a lease only while reads keep using it. |
| M3 adaptive group commit | Implemented | `ReplicaLogOptions::group_commit_linger_us`, `group_commit_min_writers` | After draining queued disjoint writes, the storage worker waits up to the linger for groups that persisted recently. It waits only while at least `group_commit_min_writers` groups are active, for at most half the observed persistence time, and stops as soon as every active group has joined. A same-group write ends the wait and keeps its order. Replies still follow the sync that contains their writes. |
| M4b warm read-only connections | Implemented | `RaftHostOptions::warm_readers` | After an application query over an extent root succeeds, its SQL worker parks the read-only connection, keyed by cell. A later query reuses it only for the same cell, group and root, with the same clock and randomness services and extent cache. A newer root drops the stale reader, so a reader never serves an older version than its authority. Parking restores the read-only authorizer, clears the progress handler and result limit, and releases SQLite's page cache and the image's cached extents. A parked reader keeps only its parsed schema and holds no scratch that apply, writers and active reads share. It keeps its own root pin and a group pin, so group retirement waits for it as it waits for parked writers. Parked readers close on retirement, handoff, shutdown, LRU displacement and ten idle seconds. A callback that fails or unwinds closes the connection it used. Framework reads still open a fresh connection. |
| M6a per-peer control batching | Not started | — | Each control frame carries one authenticated route and receives one response. Batching needs a multi-route frame with a disposition per group, per-group admission and flow control, and a hard cutover in sender and receiver. |
| M6b isolated tick and I/O lanes | Not started | — | The consensus worker could run on a caller-owned executor (`ExecutionDomain::spawn_on`). Its tick timer still binds to the domain's host runtime, and the simulated runtime has no lane-bound timer. Isolation on 2-vCPU nodes also needs OS thread priority for the blocking SQL and extent pools, which must be measured. |
| M1 deferred extent-root materialization | Partially implemented | `RaftRuntimeOptions::root_seal_interval_ms` | Lazy apply already acknowledges after quorum commit and leader apply, and keeps the durable root at most 256 entries behind. An idle tick used to seal a leading root at once; at 100 ops/s over 50 groups that produced 18,010 `cell_root_settle` calls for about 18,000 applies, roughly one settle per mutation. With the option set, an idle tick seals only after the oldest unsealed applied entry has been applied for that many milliseconds. The 256-entry cap, a non-lazy entry, a refused durable-root consumer and an explicit `persist_root` still seal regardless. `select_seed` and `list_cells` now request that flush and retry with `NotReady`, and retirement requests its leading root after it leaves the tick set. Extent and page materialization is still synchronous with apply; background sealing, zero-copy leader apply and bounded checkpoint debt remain open. |
| M5 delta-only staging | Not started | — | This depends on M1 promoting the warm writer's working state at commit. |
| M2 multi-entry apply | Not started | — | Cells in a group already pipeline proposals up to `CellSqlLimits::group_pending_cells`. Applying several committed entries in one turn changes the one-entry `CellGroupApply` handoff between the runtime, the applier and the SQL host. |

`root_seal_interval_ms` is an idle-tick delay, not a new durability rule. The
quorum-synced Raft log remains the write-ahead log; the log cannot compact past
the durable root, a restart replays committed entries above that root, and
checkpoints, archive coverage, S3 receipts, snapshots, park, seal, transfer
and membership controls already require or request the durable root. The
deadline is measured from the first entry of the current unsealed run on the
monotonic clock and evaluated on ticks, so the delay is tick-granular; an
unknown age flushes instead of deferring. The option defaults to `None`
(immediate idle-tick seal), and the lab node reads
`RAFT_ROOT_SEAL_INTERVAL_MS` (`--root-seal-interval-ms`). The
[three-voter sweep](#internal-disk-diagnostic-sweep-on-2026-12-18) used 1 s
and 10 s intervals. Neither setting has passed independent-host qualification.
