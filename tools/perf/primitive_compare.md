<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Constrained three-node primitive comparison

`primitive_compare.py` measures the public SQL, KV and Queue bindings against
shared local RustFS. Each case launches three independent node containers, each
limited by default to **1 vCPU, 2 GiB RAM and no additional swap**. RustFS and the load client
have separate containers, each also limited to 1 vCPU and 2 GiB. By default, CPU sets isolate
the three nodes (0–2), store (3) and client (4). The Colima VM needs at least five
CPUs and 11 GiB available memory; the measured VM capacity is recorded.

The application, requests and actor policy are shared across these modes:

| Mode | Write acknowledgement |
| --- | --- |
| `raft-quorum` | Three-voter Raft group quorum |
| `raft-s3` | Raft quorum plus shared-store publication |
| `fleet` | Existing native Fleet peer replication **or bucket proof** |
| `bucket` | Existing native bucket output gate |

These acknowledgement guarantees differ. Public reads retain their respective
production binding implementation; this benchmark does not establish equivalent
read algorithms or failure guarantees.

SQL reads use `Database::prepare_read_only`: Raft reads an already enrolled
database through a fresh linearizable quorum barrier without a target mutation;
Fleet and bucket retain owner routing. Historical results using `prepare` for
SQL reads keep their recorded source and algorithm. A measured gain requires
matched runs with these source and read-path differences recorded.

By default, SQL and KV each use 24 service identities in three Raft groups of eight cells.
Queue uses 24 queues and their 24 declared dead-letter cells in three groups of
16. Each group has the same three voters. Readiness checks the complete enrolled
population and physical group inventory on every node, requires coherent terms
and one ready serving leader per group, and balances those leaders across the
three processes before load. Healthy followers report `ready=false`; the flag
grants serving leadership, not general replica health.
The fixed static cohort includes the inspection profile required by the local
physical inventory API; it does not qualify managed fleet capacity admission.
Each Raft node explicitly grants namespace query and command permission to the
other two declared frontend processes, pinned to their node, disk, process and
endpoint identities. Raft membership does not create command permission. Public
requests rotate across all three frontends in every durability mode.
Bucket/Fleet receive the same binding population and requests. Each case gets a
fresh RustFS process, data volume and bucket. The runner waits for
[storage/IAM readiness](https://docs.rustfs.com/en/operations/status-check) at
`/health/ready` before issuing S3 mutations. Failed resources remain retained.

For a matched same-group append experiment, use one `kv` case in
`raft-quorum`, place all test cells in one group, and pass
`--concurrency 1 4 16 --raft-write-metrics`. Build each arm with the same
runner and instrumentation. The runner samples all three voters immediately
before and after each write window. It retains engine file syncs per
acknowledged write, settlement and append-wait histograms, acknowledgement
p99, and retained entries per group at both boundaries.

Pass `--data-mounts VOTER1 VOTER2 VOTER3 RUSTFS` with four fresh, empty directories
on the Docker host. The runner verifies that each is on a distinct block device
and records the device and filesystem. Use fresh directories for each arm.
Guest loop devices backed by the same physical disk support a local diagnostic.
For a physical-disk comparison, provision separate physical devices for the
voters and RustFS and keep other jobs off those devices.

The explicit comparison policy uses one host executor thread and one core
executor thread per node, a five-second actor operation deadline and a
five-second frontend lease. Raft SQLite work uses one worker. Raft image storage
uses extents, a 128-MiB image bank, a 16-MiB per-cell image ceiling (eight
coexisting ownership copies), and the existing production performance harness's
32,768 physical manifest-page budget per group page store. The older single-process fixture
has a separate 1,024-page budget and an independently reproduced exhaustion
failure; this new profile does not repair or qualify that fixture.

The private-workspace disk bank admits eight concurrent workspaces. With this
profile's execution bounds, each reserves 592 MiB for main/WAL/capture files;
the inventory ceiling is 4,928 MiB, including the existing image/receive
headroom. This is bounded disk admission, not an allocation of that much RAM or
a kernel filesystem quota. The first three-node experiment used the older
784-MiB inventory ceiling, which admitted only one such workspace and refused
overlap. Its failed observations remain separate. The corrected profile records
both byte and workspace-count ceilings and preserves CPU, RAM, deadlines, image
and manifest limits. It does not fix production admission fairness or GC.

## Wide populations and group width

`--cells N` sets the logical Raft cells per case (1–1,024 service identities per
family) and `--cells-per-group G` sets the RF3 group width (1–256). The group count
is `ceil(N / G)`; the last group may be partial. A namespace's first directory
mutation [pages its group routes](../../docs/design/multi-raft/cell-groups/initial-range-pages.md),
64 per bounded catalog record, up to the directory's `max_groups`, which each node
sizes from the layout. `MAX_INITIAL_GROUPS` mirrors the directory's own ceiling of
1,000,000 groups, so every layout up to one group per cell can initialize. The whole
first publication must still finish within the directory's five-second operation
deadline. Node 1's `initialization.log` reports it as `raft_perf_initial_map`, with
the reservation and publication times. Queue uses `N / 2` queues, each
with its declared dead-letter cell, so `N` must be even. `--entities` instead sets
the service identities directly. Without either option the historical 24-identity,
three-group profile is unchanged. For example, `--cells 1024 --cells-per-group 64`
runs 16 groups, `128` runs 8 and `256` runs 4; every group keeps all three nodes as
voters, and leaders are balanced round-robin (`group % 3 + 1`) before load.

Each node sizes its group capacity, close report, Raft log and consensus group
limits, directory and route cache from the derived layout; shared image, SQL,
workspace and payload banks stay node-wide and unchanged. Physical apply admits
every group in parallel unless `--max-parallel-apply` limits it. Readiness requires
the exact declared partition on all three nodes, and setup enrolls each group
concurrently (cells within a group stay in canonical order), allowing 240 seconds
plus one second per cell. Load rotates writes and reads across every identity, so
wide populations also exercise cold cells. Seeding and Queue settlement probes use
eight bounded connections; a failed probe keeps every other probe's evidence.

The `cell` family exercises an application-owned Raft class through the ordinary
`exported_namespace(...).get_by_name(...).rpc(...)` path: `Put`/`Get` keyed Storage
values with the same write/read windows and exact readback as KV, then an `alarm`
batch per concurrency level. The batch arms exactly one durable alarm per cell,
500 ms ahead, with a unique label, then reads every cell's committed firing ledger.
It qualifies only if each label fired exactly once and no alarm remains pending;
an unknown arm outcome stops its worker and is never replaced with a fresh label.
A definitely refused arm is resent with its label, as described below.
Firing probes only read committed Storage. A probe refused while groups drain
their firings is reissued in a later polling pass, and the final confirmation
round reissues refused probes for up to 60 seconds; a cell that still cannot be
confirmed fails the window. Each row keeps the exact retry count and the first
256 retry errors.

Firing probes also report late-alarm evidence without changing that oracle.
Each reply carries the cell's wall clock, its next due time and the installed
alarm's unstable counters from `Storage::alarm_diagnostics`: due time, claims,
failed and counted retries, and whether a claim is held (the SQLite runtime
counts neither claims nor claim state). Beside each label's firing count, the
handler records its scheduled deadline, firing time and the counters of the
claim that ran it. For a pending cell the row keeps its first sample, each
counter change and a heartbeat at most 5 s apart, up to 32 samples with an exact
count, each placed by the client's monotonic offset from the first arm. A still
pending alarm is listed with its due time and counters. A past due time with no
new claim is a missed wake; a future one is a backoff or a held claim's lease.
The controller recomputes every firing's delay, and the firings that needed
more than one claim or followed a failure, from the cells' own records. Both
times can come from different leaders' clocks.
Arm throughput and latency are closed-loop; `fire_complete_seconds` bounds the time
from the first arm to the last observed firing, including probe intervals.

The `fs`, `blob` and `fetch` families keep the same keyed contract, windows and
exact readback through their own application-owned classes, without the alarm batch.
`PrimitiveFiles` enables the transactional cell filesystem and writes one file per
key directly under its root; a missing file reads as absent. `PrimitiveBlobs`
writes one object per key through the `DATA` Blob binding, into the provider
each node installs at startup: the run's RustFS bucket, beside the cell groups'
Raft state. A binding is one bucket shared by every cell, so each object key is
prefixed with its cell's name; without it, cells writing the same harness key
would replace each other's object and fail the per-cell readback. The ordinary Raft cell state stays in the cell group. `PrimitiveFetch`
declares `cell_fetch` and keeps Storage values behind buffered HTTP: the handler
sends `PUT /k/{key}` with the value as its body (204) and `GET /k/{key}` (200 with
the value, or 404 when absent) through `exported_namespace(...).get_by_name(...).fetch(...)`.
Each request is a cell command, so its response is retained in the command receipt.
The `workflow` family drives the Raft Workflow API through the `WF` binding. Its
frozen population is one seed instance per identity, `seed-N`, each a cell of the
script's Workflow class. Setup creates every seed (creation skips an existing one)
and waits until its one durable step has echoed its value, so the `read` window
reads seed status. Each concurrency level then runs one `workflow` batch instead
of write windows: it creates one fresh instance per identity, closed-loop. A
definitely refused create is reissued with the same instance id until the batch's
creation deadline; any other failure stops its worker and is never replaced. The
batch then reads every acknowledged instance's committed status until it is
terminal. It qualifies only if every identity created its instance and each
completed with exactly its own value; a step that ran more than once is kept as
evidence. Every fresh instance is a new cell that its group admits on first use,
so the runner passes the planned creations to each node, which sizes every group
for its frozen cells plus four times the mean share of them and 64 more. Each
node also holds every group, so it sizes its extent inventory for two image roots
per frozen or planned cell, never fewer than the default 4,096. A full inventory
refuses new images as overloaded.

None of these families runs in the Fleet or bucket modes, so `--families` defaults
to the other four and refuses `fs`, `blob`, `fetch` or `workflow` beside a non-Raft
mode before any container starts.

## Run

Build using Rust 1.98.1 and locked dependencies, in a checkout-owned Docker cache:

```sh
docker --context colima-cellar-multi-raft-6aff build \
  -f tools/perf/primitive_compare.Dockerfile \
  --build-arg TARGET_CACHE_ID=cellar-<checkout>-primitive-compare-target \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
  -t cellar-primitive-compare:<revision> .
```

Pass the resulting immutable image ID. The runner checks its complete compiler
input manifest against the checkout before launch and after measurement. Do not
edit compiler inputs while a run is active.

```sh
python3 tools/perf/primitive_compare.py \
  --image sha256:<image-id> \
  --output /absolute/checkout-owned/qualification/primitive-comparison
```

The default matrix covers all three APIs and all four acknowledgement modes:
concurrency 1, 4 and 16; two repetitions with reversed concurrency order; five
seconds warmup and 30 seconds per measured operation. SQL/KV each have separate
write and read windows. Payload values contain exactly 256 ASCII bytes. SQL uses
a prepared upsert and an explicitly read-only prepared query, KV uses public
text put/get, and Queue sends eight text messages per batch through a real
consumer. Application message identities and
payload hashes verify callback observations; Queue metrics additionally require
zero source backlog and zero dead-letter messages after settlement. Duplicate
callbacks are counted separately. The callback observer is bounded to one
million identities and is in memory; no process-crash durability claim is made
for that observer.

Latency is client-observed closed-loop HTTP completion latency. Raw successful
and attempted request samples are saved separately. Queue latency measures batch
enqueue acknowledgement, with message throughput reported both during enqueue
and including verified drain. Drain time includes verification overhead; it is
not a per-message delivery latency measurement. Failed or ambiguous mutations
stop the worker and retain their original identities; they are never replaced
with fresh-ID retries. Empty, failed, short or incomplete windows cannot qualify.

A definite refusal is the one exception. The application answers
`{"outcome":"refused"}` only when the failure carries a public binding
`CellBindingCallError` and every such call in it reports `ambiguous == false`:
no SQL worker received the call, or the runtime sealed its preparation, so it
cannot commit. The client then resends the
same request, with the same identity and ingress node, after a bounded
2–64 ms backoff, until it is acknowledged or the window ends. Every other
failure, including an untyped one, stays unknown. Latency runs from the first
try, so refusals and backoff remain in the request they delayed; each refused
try's own latency is kept in `refusal_latency_us`. A write still refused when
the window ends is listed in `refused_writes`; it is neither an attempt nor an
unconfirmed write. Readback must still show the key's latest acknowledgement, or
no value when the key has none, and a refused Queue batch must not be
delivered. A refused read remains a failed read.

An alarm arm follows the same rule. A refused arm installed nothing, so its
label is resent until the arming deadline. That deadline is 60 seconds plus
50 ms per cell, the same bound the firing probes get. An arm still refused then
is listed in `refused_arms` and fails the batch. Refused tries appear in the
alarm row's `refusals` and `refusal_latency_us`, but they don't count as
attempts.

SQL/KV write rows retain per-worker acknowledgement counts, the latest acknowledged
identity and value hash for each key, and unconfirmed attempted identities before
verification starts. Readback records retain expected/observed hashes, value
types and the pending key when a probe fails. A value matching an uncertain
attempt is a body comparison, not an exact receipt or commit proof; that window
remains failed. A complete probe round still requires every value to match.
The controller independently derives each worker's latest keys and deterministic
value hashes, then reconciles producer counts and every readback observation.
Missing, duplicated or inconsistent evidence refuses qualification. Historical
artifacts retain their original matching client and verifier scope.

### Replica convergence, ambiguity resolution and history

In Raft modes the load client also polls each node's authenticated
`GET /convergence` on its admin port. For every group the node reports
`CellGroupObservation`: term, leader, applied, committed and persisted
positions, membership revision, and the selected manifest's position, cell
count and authenticated root. The root binds every cell's image commitment,
version, witness and receipt table, and each follower verified its replayed
images against it when it applied them. A group is quiescent when all three
voters report one term and leader, the same applied position, and applied and
persisted equal to committed. No proposal can then still commit, so the voters'
selected manifests must be identical. Any difference fails the window at once
as divergence. A group that does not quiesce within 60 seconds fails the window
too. Every warmup, write and history window, and the Queue enqueue window
after settlement, must converge; the controller rechecks the retained
observations. The root is a sampled per-voter value, not a quorum
certificate or a re-read of image bytes.

An HTTP 503 reply carries the first ambiguous `CellBindingCallError`'s command
identity (client and sequence) and target, so each unconfirmed write keeps it.
After quiescence the client reads every key the window wrote. A worker's
unconfirmed write is its last to that key and carries a value no other write
uses, so the read resolves it as `committed` when it returns that value,
`not_committed` when it returns the key's previous acknowledged value, and
`unresolved` otherwise. Resolution never retries or replays the request. The
row records `ambiguity_resolution`, `resolved_history_mismatches` and
`resolved_history_verified`; the window itself still fails, because its request
failures remain. Cellar has no public receipt lookup for binding commands, so
this resolution is by value, not by receipt.

SQL and KV add a `history` window after the read window. Worker `w` alone writes
register `w` on cell `w mod cells`, with a unique value per write, and
alternately reads the next worker's register. Every operation keeps its client
invocation and completion times on one monotonic clock. With one writer per
register and unique values, the history is linearizable exactly when no read
returns a value that was never written or was resolved as not committed, no
read completes before its value's write starts, no read starts after the next
write completed, and no read observes an older write than a read that completed
before it began. Refused writes follow the refusal rule above; a write still
refused when the window ends cannot have committed. An unconfirmed write is
resolved as above before the check, and an unresolved one is itself a
violation. The row keeps the operations, the first 64 violations and their
count; the controller reruns the checker on the retained operations. SQL reads
use the read-only path's quorum barrier; a KV get runs as a cell command.

Queue rows retain acknowledged message hashes and every attempted batch before
verification starts. Delivery and per-queue metrics observations carry probe
rounds and completion flags, preserving partial replies if a later probe fails.
An unavailable verifier still produces a failed window with its producer ledger.
Complete delivery or settlement observations cannot qualify an enqueue with an
unknown outcome.
Failed Queue window summaries match each unconfirmed batch to its original
message IDs. They include matching and conflicting delivery bodies, duplicate
counts, and metrics from the latest probe rounds. Earlier probe samples remain
in the raw ledger.
The controller independently rehashes the attempted message bodies and reconciles
their identities with all three delivery observers and all 24 queue metrics at
their completed probe rounds. Missing ledgers, stale rounds and inconsistent
body, delivery or duplicate counts refuse qualification.
Queue metrics expose floating-point counts. The controller accepts integer or
finite, nonnegative whole-number floating-point counts, excludes booleans and
still requires zero backlog and dead letters for every completed observer.

A shorter smoke matrix can be selected with `--seconds`, `--warmup`,
`--repetitions`, `--concurrency`, `--families` and `--modes`. Such a run is labelled
separately and cannot establish the full default comparison. All cases record
actual Docker and cgroup limits, independent node process identities, resource
samples, raw latency samples, source/compiler/binary hashes, exit codes, OOM
state, node logs and verification failures. This local topology provides one
failure domain and does not qualify cloud S3, crash recovery, partitions or soak.

For a focused Raft lease-progress diagnostic, add `--lease-trace` and select only
Raft modes. The runner records the switch and enables existing lease attempt
and completed store-request traces with
`RUST_LOG=warn,cellar::actor::effects=info,store=debug`. The Raft executable accepts
`RUST_LOG` and defaults to `warn`; invalid filters fail before node startup.
Trace-enabled observations include logging overhead and remain separate from
untraced measurements. A started CAS without a completed store trace does not
distinguish transport loss from cancellation; retain its ambiguity and actual
readback outcome. This switch changes no lease, deadline, admission or resource
limit.

`--node-cpus N` (1 or 2) and `--node-memory-gib N` (2–4) size the three node
containers; the store and load client keep one CPU each. The runner requires
the Docker VM to hold three nodes plus two CPUs and five GiB, and records the
limits in the run profile. Unset keeps one CPU and 2 GiB.

For matched callback-concurrency experiments, `--max-callbacks N` (1–7) sets
the Raft nodes' native-callback slots, which carry Queue deliveries, on the same
executable. Unset keeps the controller's default of two. The run profile records
the value as `raft_max_callbacks`; Fleet and bucket nodes ignore it. The node
refuses a value that would leave no private SQL workspace for foreground writes.

`--max-parallel-apply N` (1–3) sets how many of a Raft node's three groups may
prepare committed entries at once, on the same executable. Physical apply runs
as bounded blocking work admitted by the SQL pool's apply bank rather than on a
SQL worker, so it does not need more SQL workers. Unset, all three groups may
apply at once; runs before 2026-11-28 applied one group at a time, matching
`--max-parallel-apply 1`. The run profile records the value as
`raft_max_parallel_apply`.

`--operation-deadline-ms N` (250–5000) shortens the Raft nodes' five-second
actor operation deadline on the same executable. It bounds each binding call's
budget and also Queue settlement. A shorter deadline brings a group's settle
estimate within reach, so deadline-aware write refusals can be measured under
sustained overload. The run profile records the value as
`raft_operation_deadline_ms`; Fleet and bucket nodes keep five seconds.

`--continue-after-failure` keeps the load client running every later window
after one fails, so a diagnostic run still reaches, for example, a `cell` alarm
batch behind a failed write window. Each window keeps its own verification and
the load, case and run still fail. The run is labelled `diagnostic` and records
`continue_after_failure` in its profile; it cannot qualify a comparison.

`--sql-workers N` (1–4) sets each Raft node's SQL worker threads on the same
executable; unset keeps one. Leader command execution runs on these threads, so
additional workers let blocking file synchronization overlap within the unchanged
one-CPU cgroup. The run profile records the value as `raft_sql_workers`.

`--archive-reuse-bytes N` (0 to 1 GiB) sizes each Raft node's bank of archive
objects that its own completed verifications read and may use again instead
of downloading them, on the same executable. `0` makes every archive
verification download its whole closure. Unset keeps the node default. The run
profile records the value as `raft_archive_reuse_bytes`, and each node's
initialization profile records the bank and its reuse limit as
`archiveReuseBytes` and `archiveObjectReuses`. See
[archive verification reuse](../../docs/design/multi-raft/cell-groups/archive-verification-reuse.md).

`--archive-background-interval-ms N` (10–60000) controls how soon the same Raft
group can start another quiet background archive turn. The primitive harness
defaults to 2000 ms. A new foreground S3 cohort can bypass one coalescing
delay. Other groups can keep the background lane occupied. The runner
requires every voter to report an explicit override and records it as
`raft_archive_background_interval_ms` in the run profile.

To test lease renewal under background archive load, run the same immutable
image twice on the same otherwise idle VM with fresh per-run volumes. Use the
following arguments with `INTERVAL=2000` and `INTERVAL=60000`, using a fresh
output directory for each. Repeat in the reverse arm order when comparing
performance.

```sh
python3 tools/perf/primitive_compare.py \
  --context "$CONTEXT" --image "$IMAGE" --output "$OUTPUT" \
  --families workflow --modes raft-quorum --entities 1024 --cells-per-group 64 \
  --concurrency 1 4 16 --repetitions 1 --seconds 30 --warmup 5 \
  --archive-background-interval-ms "$INTERVAL" \
  --archive-reuse-bytes 134217728 --lease-trace --trace cellar::raft::group_archive \
  --continue-after-failure
```

Compare matching windows by setup and completed population. Use each load
window's wall-clock timestamps and the resource samples' observation times to
align guest logs and host samples, allowing for clock skew. Compare renewal
latency, deadline overrun, headroom, ambiguous or rejected renewals and fences
on every voter. Compare RustFS I/O pressure, CPU pressure and block I/O. Archive
launches with zero waiters and archive GET bytes per committed entry show
whether the interval reduced work. Check the final observed archive debt,
including lag entries and retained bytes, beside the exact Workflow outcome
ledger. Treat changed phase coverage, missing pressure counters and a later
failing window as limits on the comparison.

The Workflow workload uses quorum acknowledgements. Run
`native_cell_groups_archive_controller::s3_commands_require_exact_archived_results`
and `s3_foreground_progresses_during_background_publication` for the foreground
S3 contract. The separate native-node
`filesystem_s3_socket_stalls_fence_unproven_writes_and_refuse_failed_recovery`
control requires a private loopback S3 bucket and credentials. It checks that
a real transport stall still fences the owner with an unproven write and a
failed recovery refuses admission.

For signed cell version refusals, use `--version-clock-trace` with Raft modes.
The node log records the signed validity bounds and the verifier's wall-clock
sample when time validation fails. It identifies whether the failure occurred
during authentication or at the caller's final time check. The load ledger
records the ingress node and wall and monotonic completion times for failed
requests. Use the monotonic offset to place failures within a window when the
guest wall clock steps. No signed tokens or key material appear in this trace.

If the successful load process exits between resource inspection and sampling,
the runner retains its verified terminal state without inventing a final cgroup
sample. Failed loads, changed ownership or limits, and stopped nodes or stores
still fail the case.
Terminal collection also indexes every complete window emitted in the retained
load log when a sampler failure bypassed normal indexing. Recovery of those
observations never promotes a failed case.
