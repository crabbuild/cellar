<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Object-store cost and durability

Purpose: Reduce requests and retained bytes per durable cell while preserving the object store as Cellar's recovery and coordination backbone.

**Proposed design at `3e6a39a71`.** Part of the [idle-state design](README.md)
and its [implementation plan](implementation.md). This work applies to active
RF3 groups as well as archived ranges. It introduces no external database.
Cellar still owns each cell's SQLite state. Object storage holds archive data
and authoritative coordination records. Their failure and cost profiles differ.

## Decision

Measure the complete bill first. Eliminate redundant background requests,
pack newly committed entries, then build bounded, incremental checkpoints
that can restore large groups. Keep small mutable authority records separate
from immutable data. Make collection aware of every shared dependency.
Evaluate cheaper storage classes last, using measured reads and restore times.

Do not lower RF3, lengthen promised recovery windows, delay foreground S3
receipts to fill a batch, or depend on an always-available cache. A Quorum
acknowledgement retains its existing minority-failure guarantee. An S3
acknowledgement still requires eligible independently verified coverage of
the requested result. Neither a successful upload nor an observed index is
that proof.

### Findings that change the sizing plan

| Current path | Consequence |
| --- | --- |
| [Tail append](../../../../crates/cellar/durability/raft/cell_groups/archive/tail.rs) iterates over captured entries, then writes the tail index. | One publication can cover many writes while still creating one object per distinct new entry. The earlier assumption of 0.01 PUT per mutation is unproven. |
| [Upload](../../../../crates/cellar/durability/raft/cell_groups/archive/upload.rs) imports protected parent identities and [immutable creation](../../../../crates/cellar/durability/raft/cell_groups/archive/objects.rs) confirms conditional writes by exact GET. | Unchanged bytes can avoid a PUT. Reuse still incurs a confirming read. A lost response is ambiguous. Preserve both collision and integrity checks. |
| [Checkpoint packing](../../../../crates/cellar/durability/raft/cell_groups/archive/checkpoint_packing.rs) originally combined compatible wire fragments up to 64 KiB. | Merely batching the network dispatch changes latency without necessarily reducing request count. Separate physical object size from transfer fragment size. |
| [Background verification reuse](../cell-groups/archive-verification-reuse.md) already checks bounded copies against held generations. Its 256-group observations identify registry, ownership and directory reads as important. | Instrument control traffic independently. Reused background verification cannot prove a foreground S3 output. |
| [Collection](../../../../crates/cellar/durability/raft/cell_groups/archive/collection.rs) marks protected dependencies and finishes listing before deleting candidates. | Larger graphs can increase LIST, metadata GET, RAM and cleanup costs. A complete mark and generation safety remain mandatory. |

**The planned 200 × 100 MB group cannot be assumed to checkpoint today.**
The [benchmark](../../../../tools/perf/raft_limits.rs) configures 256 MiB
of transfer. The [archive pool](../../../../crates/cellar/durability/raft/cell_groups/archive/mod.rs)
defaults to a 256 MiB checkpoint, 4,096 original fragments and a 1 MiB index.
Its validation ceilings are 1 GiB, 65,536 fragments and 8 MiB respectively.
A 20 GB payload alone would require at least 305,176 fragments at 64 KiB.
The [upload graph](../../../../crates/cellar/durability/raft/cell_groups/archive/upload.rs)
also defaults to 16,384 objects and caps at 65,536. A larger per-cell image
quota does not resolve these independent limits. Add a preflight refusal
and qualify the complete checkpoint, transfer, archive, mark and replay paths
before the large-state or source-retirement stages.

## Price the work

Run the [offline model](object_cost.py) from the repository root. The second
command prices illustrative monthly usage with 51,201 GiB-months, 1,000
Tier 1 requests and 2,000 Tier 2 requests.

```sh
python3 -B docs/design/multi-raft/idle-state/object_cost.py
python3 -B docs/design/multi-raft/idle-state/object_cost.py --usage 51201 1000 2000
python3 -B -m doctest docs/design/multi-raft/idle-state/object_cost.py
```

Use [S3 Standard pricing](https://aws.amazon.com/s3/pricing/) as an example.
The Oregon AWS Price List inputs checked on 2026-12-13 are $5 per million
Tier 1 requests and $0.40 per million Tier 2 requests. Storage costs $0.023,
$0.022 and $0.021 per GiB-month in successive bands starting at 0, 51,200
and 512,000 GiB. Reprice using the deployment's region, account-wide tiers,
provider contract and applicable request classes before making a decision.

For one million independent 100 MB images and one **full fresh** payload pass,
assume no sharing, compression, metadata, retries or framing. Round up per
cell. Price one create and one confirming read per fresh object. The first
row extrapolates the original packing unit beyond today's group limits.

| Physical data object target | Objects per cell | Objects per pass | PUT + confirmation GET per pass |
| --- | ---: | ---: | ---: |
| 64 KiB | 1,526 | 1.526 billion | $8,240.40 |
| 1 MiB | 96 | 96 million | $518.40 |
| 4 MiB | 24 | 24 million | $129.60 |

One logical copy costs about $2,100/month in storage alone. A full pass is
an event, not a monthly cadence. Another independent read of all 1.526
billion small objects would add $610.40 in requests. A repeated 4 MiB rewrite
for a single changed page could waste bytes, RAM and verification time.
Compare change patterns and pinned old generations before choosing a size.

Two other sensitivities use a 730-hour month. Do not add them to an observed
bill unless the work actually occurs.

* At one operation per cell per hour and 20% mutations, 146 million distinct
  new entries would cost $788.40/month for entry creates and confirmations.
  At one operation per minute the same calculation gives $47,304/month.
  Both assume one fresh entry per mutation and omit indexes, authority,
  verification and recovery. Measure actual entries per command and retry
  amplification. The earlier $232k fleet estimate included only a small PUT
  allowance. Replace its assumptions with measured costs.
* One extra GET every two seconds per group across 5,000 groups would cost
  $2,628/month for a single observer. This is a hypothetical polling loop.
  A scheduler interval does not imply any request occurred.

Replace the baseline archive and request lines in the [fleet model](README.md#economic-gate)
rather than adding the whole store cost twice. Include actual storage by
class and version, incomplete uploads, LIST pages, copies, retrieval and
minimum-duration charges, KMS calls, traffic, replication, verifier CPU,
cache, scrubbing and restore capacity. Show costs per successful mutation,
per quiet group-hour and per protected logical GB-month. Keep fixed catalog
costs visible when there are zero writes.

## Workstreams in implementation order

### O1. Measure at the owner and provider boundaries

**First implementation.** [Node startup](../../../../crates/cellar/node/raft_startup.rs)
wraps the store passed to the group host with
[MeasuredStore](../../../../crates/cellar/durability/raft/object_metrics.rs).
The [campaign](../../../../tools/perf/cell_group_campaign.py) sums the logical
starts below. The [validator](../../../../tools/perf/raft_metrics.py) accepts
older complete snapshots and rejects a schema change within a window.

| Observation | Interpretation |
| --- | --- |
| `object_get` | GET, single-range GET and HEAD. `object_head_requests` is a subset. Streamed GETs count bytes delivered through the last poll. |
| `object_put_create`, `object_put_update`, `object_put_overwrite` | Preserve conditional modes. A lost response leaves the bytes unconfirmed. |
| `object_list` | One stream or delimiter call. `object_list_entries` counts delivered objects, excluding common prefixes. Neither count gives the provider page count. |
| `object_delete` | One single-key delete attempt. Count a missing response according to the backend result. |
| `object_not_found`, `object_precondition_failures` | Subsets of failures. The second includes both AlreadyExists and Precondition errors. Never add either to request starts. |

A dropped GET or LIST stream records abandonment before EOF unless it already
reported an error. Bulk deletes, multi-range reads, multipart, copy and rename
still invalidate measurement. The wrapper cannot see internal retries or calls
through separately constructed stores. Do not extrapolate from these counters
to the whole bucket.

[Node attribution](../../../../crates/cellar/durability/raft/object_attribution.rs)
classifies each GET (including HEAD) and PUT at the configured catalog prefix.
The fixed families are catalog, directory, registry, checkpoint, tail (including
roots), payload and other. Counters for immutable confirmation, verification,
collection and seed download identify read subsets. Publication counters
identify foreground and background GET and PUT starts while that work is
polled. A nested purpose records the innermost read purpose. Separate workers
without the scope retain their key family. No key or tenant identifier is
exported. These subsets overlap families and must never be added to them.

Run the [cost reporter](../../../../tools/perf/raft_object_cost.py) against a
completed [local experiment](../../../../tools/perf/raft-performance.md).

```sh
python3 -B tools/perf/raft_object_cost.py /absolute/path/to/run
```

It replays the independent analyzer first. Startup and seed include all node
wrapper activity through the first phase boundary. Warmup, the gap between
phases, measurement and the final replica checks and archive drain have
separate totals. With `--observe-log-reclamation`, drain ends at the first
full poll inside the ten-second post-verification interval. Quiet cost uses
the first and last full polls in that interval, summing node rates before
dividing by the physical group count. Missing intervals are null. The rate
includes any control-plane activity during those seconds. A short sample
cannot establish a monthly floor.

The report prices starts at the illustrative rates above. Each LIST stream
counts once. Completion outcomes can refer to operations started before a
boundary. Measurement cost per completed command includes concurrent reads
and background traffic. A zero denominator, missing family data or mismatched
family totals yield no estimate for that field. Actual provider attempts and
bills remain null.

**Remaining coverage.** Trace Fleet, admin clients, backup tools and verifiers.

* Attribute work at the owner to catalog/directory, registry/hold, checkpoint,
  tail, confirmation, verification, payload, collection, scrub and restore.
  Separate foreground, background and retry. Use a bounded set of labels.
  Never export object paths, cell names or tenant IDs.
* Count logical operations, actual provider attempts where observable,
  outcomes including precondition failure and unknown completion, bytes
  requested/sent/confirmed/consumed, dropped streams, listing pages and
  multipart starts, parts, completions and aborts. Preserve the original
  backend methods, ordering, conditional semantics and cancellation. Calibrate
  against provider request categories and billed storage. Unseen calls and
  missing billing periods remain unknown.
* Report live unique and referenced bytes, obsolete pinned bytes by reason,
  eligible garbage, unclassified objects, uncommitted reservations and
  oldest age. Count an object once per actual location/version. Use protected
  manifests for reachability and periodic inventory for billing reconciliation.
  Never use a billing export to decide whether a key can be deleted.
* Export phase deltas beside the [counter evidence](../../../../examples/ec2-counter/density.md).
  Include enrollment, settled idle, mixed reads/writes, checkpoints, archive
  drain, scale-in, outage catch-up, collection and a restore to empty disks.
  Report quiet-time costs separately from initial writes and deferred cleanup.

### O2. Remove unnecessary work before changing formats

**First implementation.** The [collector](../../../../crates/cellar/durability/raft/cell_groups/archive/collection.rs)
uses the fresh, hash-checked root, tail index and checkpoint index reads
performed by [graph expansion](../../../../crates/cellar/durability/raft/cell_groups/archive/graph.rs)
in the same mark. It then reads and verifies every distinct chunk and entry
in the union. Each new inventory starts from a fresh protection observation.
No bytes cross scan boundaries. Shared indexes can still be read once per
root during expansion. Only the redundant final metadata pass is removed.

The [controller](../../../../crates/cellar/durability/raft/cell_groups/controller/archive/mod.rs)
ignores a late root-persistence notification when the same history already
has an observed application at least that far along and the published index
covers that application. This changes scheduling only. Existing queued work,
checkpoint installs, retries, predecessor retirement and foreground proof
requests retain their own triggers. No savings from notification coalescing
are included below.

#### Local collection measurement

The [two-generation fixture](../../../../crates/cellar/tests/support/cell_group_archive_publication.rs)
keeps a pending child on the old parent while another publisher advances.
In each storage mode the test store counted calls from immediately before
`begin_collection` through its return, before polling the inventory stream.
Both modes produced the same counts with the original and revised collector.

| Logical GETs per mark | Original | Revised |
| --- | ---: | ---: |
| Registry identity and state | 2 | 2 |
| Roots, tail indexes and checkpoint indexes | 12 | 6 |
| Leaf dependencies | 7 | 7 |
| Total | 21 | 15 |

This saves six GETs (28.6%) for this fixture. The general saving is one GET
per distinct metadata key in the mark. A large graph dominated by leaves
will see a smaller percentage. The test checks one immutable GET per protected
key in this fixture and corrupts the old root between inventories to verify
that the next mark refuses deletion. It also exercises releasing the pending
parent between scan turns. The measurement excludes LIST, deletion, writes,
provider retries, other background work and billed storage.

Run the focused comparison with the same fixture on both collectors. For
the original collector, capture the printed counts before the single-read
assertion, which intentionally rejects that behavior.

```sh
cargo nextest run --locked -p cellar-main --test native_cell_groups_archive \
  --test-threads=1 --success-output immediate archive_gc_retains_holds_and_pending_parents
```

#### Proof demand and idle retirement

The node's bounded queue distinguishes unpaid publication work from requests
that only need proof. Both selectors prune expired waiters before deciding
whether a turn remains. When the proof lane takes the last waiter on a clean
history, the queue no longer launches a second publication. An uncovered
waiter returns to the queue. Applied work, startup reconciliation, retries
and retirement keep their own triggers. A local pin on the previous hold can
defer a retirement attempt before reading authority. It cannot release the
hold. Actual retirement rechecks remote authority and local use.

#### Remaining work

Continue to use the bounded dirty queue in the
[existing controller](../../../../crates/cellar/durability/raft/cell_groups/controller/archive/mod.rs).
Coalesce redundant notifications for the same history. Avoid requeueing
unchanged clean work just to observe an unchanged index. Keep mandatory
trust, revocation, registry reconciliation, hold retirement, scrub and
discovery schedules. Rebuild pending work from durable state on restart.

Schedule by the earliest of foreground demand, oldest uncovered deadline,
byte or entry pressure, checkpoint/transfer demand and final drain. Prioritize
S3 waiters immediately and use fair, bounded background concurrency. A
controller timeout cannot abandon a physical producer or refund its permit.
After a store outage, pace catch-up separately from foreground work and
preserve the reserved progress budget.

Share immutable reads only where the existing proof contract permits it.
Keep the exact generation, digest, object kind, length and hold identity.
Recheck required opening and closing observations, rehash bytes, bound
retention and force full reads at the existing reuse horizon. No negative
cache for authority. Never use stale control data for admission, skip a
mandatory read after a conditional write or let a background proof settle
a waiting output. Coalesce advisory polling first. Preserve fresh roster,
catalog, directory, trust and fencing reads wherever required.

### O3. Pack the committed tail

In the archive writer, combine **already captured** contiguous entries of
one immutable cut into a bounded object. Start experiments at 256 KiB and
1 MiB or 128 entries, whichever binds first. Flush the final partial pack
immediately. A single large entry follows the existing bounded single-entry
path. Never wait for future writes to fill a pack. At 40 writes/group/hour
in the light example the mean interarrival is 90 seconds. A 100-entry batch
is an especially poor planning assumption there.

Bind group history, registry and generation, ordered first and last index,
term per entry, original lengths, offsets, entry digests, whole-pack digest
and predecessor checkpoint identity in the authenticated graph. Validate
exact coverage, length, ordering, overflow, gaps, overlaps and trailing bytes.
Keep inherited immutable prefixes protected. Never append to an uploaded
object or share it across independent registries.

Read and verify the full bounded pack before exposing decoded entries. Replay
the exact original entries through the existing deterministic apply path.
A packed publication must yield identical manifest roots, membership, cell
sequences and receipts. Preserve each waiter's admission boundary, requested
cut, durability proof and original deadline. Test outcomes when one waiter
expires or a later publication overtakes it. Measure requests **and** bytes
per entry with sparse and bursty traffic. Skip packing where it loses.

### O4. Stream large incremental checkpoints

**Implemented foundations.** The local runner's `--capacity-only` report
assigns seed bytes using the same route layout and cell order as the workload.
It counts one header, at least one page per cell and independently rounded
payload fragments. Known oversize groups stop a run before Docker allocation.
The reference workload still limits each seed to 8 MiB. A hypothetical
200 × 100 MB group needs at least 305,401 fragments including header and
pages, before extent manifests and actual SQLite overhead.

Capture accumulates checked byte and fragment minima during the existing
image walk. Upload refuses impossible byte, fragment, index or minimum
object counts before ticket reads or producer launch. This is a lower bound.
Existing checks on exact bytes, encoded index, unique object graph and
transfer remain mandatory. Unpacking validates the complete packed span
before exposing the first fragment, then copies a single wire fragment per
iteration. The authenticated object and flat index remain bounded by the
existing limits. This does not enable a 20 GB group.

**Incremental containers.** [Packing and recovery](../../../../crates/cellar/durability/raft/cell_groups/README.md#complete-group-checkpoint-storage)
now separate the 1 MiB object bound from the 64 KiB wire bound. For groups
of at least eight cells, a bounded metadata object isolates the changing tree
path from the payloads. The last object in the index carries that metadata
when `metadata_before` is nonempty. Each number counts preceding data
objects. Duplicate positions represent consecutive metadata fragments.
Readers check count, ordering, range, fragment kind, reconstructed continuity
and byte totals. Seed delivery still rechecks the live ticket per fragment.
The metadata container is subject to the same registry, generation, digest,
mark and confirmation rules as payload containers.

This first step reduces remote writes. It still reads and hashes the full
source image and requires the publisher to independently verify the new cut.
The [incremental test](../../../../crates/cellar/tests/support/cell_group_archive_checkpoint_window.rs)
changes one of seven nonempty images and checks exact object identity for
the other six, then verifies recovery and rejects reordered or corrupt
metadata. The default archive I/O pool now budgets 56 MiB per node to keep
two concurrent operations admissible. Include that change when sizing nodes.

**Remaining work.** Compare larger containers on representative large images.
Measure the CPU and local reads spent rescanning unchanged source data.
Retain cell boundaries and the protected-parent restriction.

Replace the single flat index with authenticated bounded pages. The root
commits to the original cut, total bytes, part and cell counts, codec,
ordered coverage and child digests. Validate the page fanout, depth, global
limits, contiguous ranges and manifest association before installation.
Stream a bounded number of verified containers through the current fragment
receiver with backpressure. Do not allocate a group-sized buffer. Pin the
source through physical completion. Charge encoded, decoded, staging,
index traversal, replay and mark memory together. A paged index alone
cannot fix the current source transfer or full-graph limits.

Extend [checkpoint admission](../../../../crates/cellar/durability/raft/cell_groups/checkpoint/mod.rs),
[graph verification](../../../../crates/cellar/durability/raft/cell_groups/archive/graph.rs),
publication, reuse, learner seeding, restore and collection as one format
contract. Prove worst-case bounds with sparse, incompressible and highly
fragmented inputs, including simultaneous held generations. Maintain a
complete bounded mark set, spilling authenticated sorted runs to funded
scratch if needed. Refuse oversized inventories before publication. On a
partial scan or failed merge, delete nothing. Profile compression separately
only after packing, with explicit decompression limits and end-to-end hashes.

### O5. Bound retained versions and collection cost

Keep [registry holds and pending tickets](../../../../crates/cellar/durability/raft/cell_groups/archive/ownership/mod.rs)
authoritative. Mark every selected head, held predecessor, in-flight parent,
protected payload, backup and pending cold-restore reference. No last-copy
deletion while a publication, unresolved output or recovery may depend on it.
Preserve never-reused generations and the collector's revision watermark.
Stage candidate keys only after the complete authenticated mark, finish
listing before deletion and reconcile ambiguous outcomes. Bound maintenance
by available headroom, garbage age and estimated reclaimable bytes. Avoid a
full scan on each mutation or idle tick.

Inventory noncurrent versions and abandoned multipart bytes separately.
A delete marker alone may leave billable history. Permit expiration only on
a separately scoped disposable prefix with proven ownership and no live
dependencies. Never attach a blanket time-based rule to archive, registry,
directory, catalog, recovery or payload prefixes. Keep control records,
required heads and online recovery dependencies immediately readable.
Evaluate colder classes only for independent backup copies after pricing
minimum sizes, residence, retrieval, transition, key access and the full
restore deadline.

## Five-node local comparison

The control `66b638b83` includes the collection and notification changes
above. The candidate `bb69a59b8` adds request attribution, proof scheduling,
retirement checks and checkpoint bounds. This comparison measures their
combined effect. It cannot measure the earlier six-GET saving again.

Both clean revisions used the lab Dockerfile, RustFS and a dedicated Colima
VM with eight CPUs and 21 GiB. Each run started with fresh credentials and
volumes. Use the [local runner](../../../../tools/perf/raft-performance.md)
with `--scenario healthy --observe-log-reclamation` and profiles `local-five`
(Quorum) and `local-five-s3` (S3). From each source checkout run the matching
analyzer, then use the candidate cost reporter on both directories.

Each run had 150 cells, 30 active, 4,096 padding bytes per cell, five shared
groups of up to 32 cells and three voters per group. The workload offered
10 operations/s with equal read and command probability, 30 seconds of warmup
and 120 seconds of measurement. All four runs had the same 1,200 offered
operation IDs, cells, operation types and schedule. The final series ran S3
control then candidate, followed by Quorum candidate then control. All four
reconciled their histories, verified 450 replicas and final archive coverage,
and passed memory checks. Final archive checks took 0.11–0.12 seconds.

| Mode | Build | Completed | Ops/s | p99 ms | Successful commands | GET / PUT starts | USD per million successful commands |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Quorum | Control | 1,200 | 10.000 | 39.6 | 609 | 27,463 / 2,302 | 36.94 |
| Quorum | Candidate | 1,200 | 10.000 | 37.5 | 609 | 27,867 / 2,334 | 37.47 |
| S3 | Control | 1,100 | 9.167 | 188.1 | 563 | 80,313 / 7,805 | 126.38 |
| S3 | Candidate | 1,107 | 9.225 | 165.2 | 567 | 80,617 / 7,825 | 125.88 |

**Quorum passed the local traffic objectives. S3 failed throughput and error
fraction on both builds.** All submitted operations completed. The generator
allows one outstanding operation per cell. It rejected 100 control and 93
candidate arrivals for busy cells, above the 1% budget. Both runs fell
short of 9.9 completions/s. S3 candidate p99 for commands alone was 180.9 ms,
versus 233.8 ms on the control. Preserve the serialization and offered
schedule when testing improvements to foreground checkpoint latency.

**No material cost saving established.** Measurement spend per completed
command rose 1.43% for Quorum and fell 0.40% for S3. The candidate's family
counts reconciled in every observed phase. Registry traffic accounted for
44.1% of Quorum measurement spend. Checkpoint traffic accounted for 54.3%
of S3 spend (43,055 GETs and 4,310 PUTs). From node wrapper startup through
the last quiet poll, aggregate logical request totals were $0.034269 and
$0.034245 for Quorum, $0.109462 and $0.109180 for S3, control then candidate.

In approximately 6.6 seconds between complete quiet polls, Quorum showed
60 GETs and 6 PUTs on the control and 50 GETs and 5 PUTs on the candidate.
The candidate reads split into 5 catalog, 25 directory and 20 registry calls.
All five PUTs were registry writes. S3 showed 30 GETs and 3 PUTs on the
control and none on the candidate. In all four runs the final two complete
polls showed no further starts. The timing of outstanding work affects these
short windows. They do not prove a sustained idle cost reduction.

**Earlier attempts on the shared Mac.** Before restarting the isolated VM,
concurrent compilation and host swap coincided with three reconciled runs
that missed traffic objectives (Quorum control and candidate, S3 candidate).
Two additional controls stopped on ambiguous histories, five commands in
Quorum and seven in S3. Neither was priced. The final series used the same
images and objectives after the restart. No compiler was observed at its run
boundaries. Keep the failures in the qualification record. One local series
does not establish causality, production capacity or provider billing.

## Incremental checkpoint qualification

The second experiment isolates the O4 changes. The control is the previous
candidate `bb69a59b8` and the new binary is `9d6ad6489`. The clean lab image
binary SHA-256 prefixes are `c4c47b13c33b` and `89de457bea5c`. Both use the
same five-node setup, profile files and analyzer described above. Start each
trial with new storage and run the profiles sequentially. Each pair ran again
with the build order reversed. Compare the two 120-second measurements per
build and mode. Prices include concurrent node work. Divide total modeled
request cost by the sum of completed commands across trials, then scale to a
million commands. Keep each trial's p99 separate.

| Mode | Pair | Build | Completed / 1,200 | Commands | p99 ms, all | p99 ms, commands | GET / PUT starts | USD per million commands |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| S3 | 1 | Control | 1,122 | 571 | 161.6 | 194.1 | 81,124 / 7,880 | 125.83 |
| S3 | 1 | Candidate | 1,138 | 582 | 157.3 | 172.9 | 77,847 / 5,234 | 98.47 |
| S3 | 2 | Control | 1,111 | 568 | 182.1 | 199.0 | 81,068 / 7,857 | 126.25 |
| S3 | 2 | Candidate | 1,136 | 575 | 159.0 | 168.7 | 76,962 / 5,171 | 98.50 |
| Quorum | 1 | Control | 1,200 | 609 | 31.9 | 32.9 | 27,831 / 2,333 | 37.43 |
| Quorum | 1 | Candidate | 1,200 | 609 | 37.0 | 39.6 | 27,103 / 2,173 | 35.64 |
| Quorum | 2 | Control | 1,200 | 609 | 38.0 | 39.5 | 27,363 / 2,293 | 36.80 |
| Quorum | 2 | Candidate | 1,200 | 609 | 39.4 | 40.6 | 26,958 / 2,147 | 35.33 |

**Foreground S3.** Checkpoint PUT starts fell from 8,683 to 3,233 (62.8%).
All PUTs fell 33.9%, confirmed bytes fell 35.2% and GETs fell 4.6%. Bytes
read fell only 0.5%. The independent verifier still consumes the full
checkpoint. Total modeled measurement spend fell 20.6% while completed
commands rose from 1,139 to 1,157. This reduces request cost per completed
command by 21.9%. Counting all phases from wrapper startup through the final
quiet poll, spend fell 18.2% ($0.2192 to $0.1793) across the two runs.

S3 command p99 improved in both orders. Mean time waiting for S3 coverage
was 86.4 and 91.1 ms on the control and 81.2 and 83.6 ms on the candidate.
At 10 arrivals/s, throughput increased from 9.304 to 9.475 ops/s. The
generator rejected 167 control and 126 candidate arrivals because a previous
operation on the same cell was still outstanding. All submitted operations
completed. The candidate rejection rate of 5.25% exceeds the 1% limit and
throughput misses 9.9 ops/s. Preserve this admission rule and the S3 proof
contract when reducing time spent waiting for coverage.

**Quorum.** Both builds completed every arrival at 10 ops/s. Request cost
per completed command fell 4.4% ($37.12 to $35.49). Checkpoint PUTs fell
from 518 to 194. All four runs passed the absolute traffic objectives.
The relative p99 guard remains open. Overall p99 increased 16.1% in the
first pair and 3.9% in the second. The first increase exceeds the 10% limit.
Check background I/O contention separately before widening deployment.

**Qualification limits.** All eight histories reconciled, each verified 450
replicas plus archive coverage, and all passed memory checks. Final archive
checks took 0.10–0.13 seconds. The offered operation IDs, cells, types and
schedule matched in all eight ledgers. No compiler activity was observed
at the trial boundaries. In the first series S3 ran control first and
Quorum ran candidate first. The second series reversed each pair.

The short quiet samples included 80 GETs and 8 PUTs across Quorum controls,
and 144 GETs and 14 PUTs across Quorum candidates. S3 candidates recorded
zero quiet requests and S3 controls recorded 10 GETs and one PUT in total.
Timing of retirement debt matters. These samples cannot establish recurring
idle savings. The local prices exclude provider retries, stored bytes and
external clients. The workload uses small images and does not exercise the
20 GB group or establish a production SLO across failure domains.

## Reusing SQLite checks on sealed archive images

The command's S3 coverage timer includes queueing, reservation, source capture,
upload, independent recovery, publication and receipt settlement. In a
diagnostic run of the incremental checkpoint build, 515 foreground publications
began during measurement and ran through settlement. The mean interval from
upload completion to verified publication preparation was 48.1 ms. Capture
completion to upload completion took 12.9 ms. These debug spans measure
individual publications. Several commands can wait for one publication.
With SQL reuse, the same stages across 555 foreground publications took
22.3 ms and 12.7 ms respectively. The verification stage includes root
readback and publication preparation. It fell by 54% while upload time
barely moved.

Each nonempty image previously needed a SQLite open to verify facets and
another to enumerate external dependencies. An archive store can now remember
the exact extent roots that passed both checks and yielded zero dependency
rows. The root commits to the cell history, schema, version, geometry and
ordered extent digests. Only a newly sealed image with the same root can
reuse that result. A KV value alone, a duplicate reference or an unconfirmed
handoff prevents insertion. Scan errors propagate. The bounded FIFO holds up
to 64 digests (2 KiB plus bookkeeping) per physical archive store. It holds
no image pins. Restart, eviction or a poisoned cache forces another scan.
A group larger than the FIFO may see few hits.

Every foreground publication still reads the whole remote closure. Physical
receive, extent authentication, sealing, replay, external payload reads,
cut comparison, registry fences and exact receipt lookup are unchanged.
Materialized images and engine snapshot receivers still run their full
checks. This optimization adds no persistent state or format change. The
earlier incremental index cutover and archive pool requirements still apply.

### Five-node verification comparison

Compared the incremental checkpoint build at `9d6ad6489` with `1cbf0d8d2`
on the same isolated Colima VM (8 CPUs, five nodes and RustFS). The
`local-five-s3` and `local-five` profiles each offer 1,200 operations over
120 seconds following a 30-second warmup. Each fresh run uses 150 small
cells across five RF3 groups with 30 active cells. The generator allows
one outstanding operation per cell. All eight ledgers matched on offered
IDs, cells, operations and schedule. The first pair ran S3 control first and
Quorum candidate first. The second reversed both orders. All histories
reconciled, all 450 replicas per run and final archive coverage verified,
and all memory checks passed. No compiler was active at trial boundaries.

| Mode and pair | Build | Completed | Ops/s | Mean S3 coverage ms | Overall p99 ms | Command p99 ms | Modeled USD per million commands |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| S3 1 | Control | 1,129 | 9.408 | 82.7 | 156.8 | 166.9 | 98.60 |
| S3 1 | Candidate | 1,191 | 9.925 | 58.4 | 117.6 | 136.7 | 97.69 |
| S3 2 | Control | 1,133 | 9.442 | 83.8 | 166.1 | 176.1 | 98.53 |
| S3 2 | Candidate | 1,194 | 9.950 | 59.0 | 120.1 | 144.4 | 97.70 |
| Quorum 1 | Control | 1,200 | 10 | — | 38.0 | 39.9 | 35.07 |
| Quorum 1 | Candidate | 1,200 | 10 | — | 38.1 | 40.5 | 35.79 |
| Quorum 2 | Control | 1,200 | 10 | — | 37.8 | 39.1 | 35.69 |
| Quorum 2 | Candidate | 1,200 | 10 | — | 38.6 | 40.7 | 35.71 |

**S3.** The weighted mean coverage wait fell from 83.24 to 58.72 ms
(29.5%). Both candidate runs met the 9.9 ops/s and 1% rejection objectives.
Busy cells accounted for all rejections, down from 138 of 2,400 arrivals
to 15 (0.625%). Every submitted operation completed. The candidate processed
1,212 commands against 1,157 for the control. Measurement-window logical
request spend increased 3.8%, while cost per million completed commands fell
0.9% from $98.57 to $97.70. Node CPU time across both windows fell from
106.0 to 70.1 CPU-seconds, excluding RustFS. These are local request models
and cgroup measurements. Provider retries, retained bytes and actual AWS
billing remain unmeasured.

**Quorum.** Overall p99 increased 0.3% and 2.1% using unrounded values.
Both are inside the proposed 10% guard against the incremental build. This
comparison does not establish parity with the earlier pre-incremental build.
The modeled cost per million completed commands increased 1.0% from $35.38
to $35.75. Across both windows the nodes used 72.0 CPU-seconds against
100.5 for the control, with no observed CPU throttling. Mean Raft file
sync took 2.43 ms against 2.39 ms, with 25 of 7,278 syncs above 10 ms
against 21 of 7,262. Mean SQL queue time was 0.051 ms against 0.049 ms.
Cgroup write counts increased from 50,309 to 51,210 across the five nodes.
These totals do not identify which request waited for a particular write.

### Quorum background work

Separate diagnostic runs enabled `cellar::raft::group_archive=debug`.
Match each group to its leader in the before and after topology snapshots.
Both snapshots agreed. Align guest timestamps to host monotonic time using
the midpoint of the lowest round-trip sample before and after each run.
The two clock offsets differed by less than 1 ms per run. Classify a command
as exposed if its leader had any zero-waiter archive job between launch and
settlement at the instant the client sent it. This avoids classifying a slow
command as exposed simply because it lasted longer. Only jobs with both
markers count. The sample excludes an initial diagnostic during which a
Docker disk-usage check overlapped the measurement window. None of these
diagnostics contributed to the scored runs above.

| Build | Leader archive work at send | Commands | Median wire ms | p95 wire ms |
| --- | --- | ---: | ---: | ---: |
| Control | Observed | 60 | 15.11 | 19.22 |
| Control | Unobserved | 549 | 15.32 | 24.50 |
| Candidate | Observed | 42 | 15.22 | 20.12 |
| Candidate | Unobserved | 567 | 15.82 | 25.36 |

The wire interval covers send through completion. It excludes generator
delay. Neither run shows a consistent slowdown at send. This observational
split cannot rule out later I/O on a voter, short storage stalls, unfinished
jobs or workload timing effects. The exposed samples are too small to
attribute a p99 change. Keep background concurrency unchanged. To isolate
the earlier regression, record individual Raft sync intervals across all
three voters and compare identical offered loads with and without separate
storage for background writes. For foreground S3, investigate the remaining
physical receive and upload time while retaining fresh remote readback.

## Overlapping checkpoint confirmations

The next [checkpoint implementation](../../../../crates/cellar/durability/raft/cell_groups/README.md#complete-group-checkpoint-storage)
overlaps confirmation of the checkpoint index and empty tail after confirming
the chunks. Both exact readbacks must succeed. An additional registry read
after the pair rejects a ticket aborted during I/O. The receiver restores
wire order locally, leaving the download window for payloads, and reuses its
admitted scratch buffer across extent seals. No change to storage format,
thread count, archive pool limits or durability policy was needed.

Compared `1cbf0d8d2` with `dd37b0059` in the same five-node environment and
opposite orders described above. Diagnostic runs used the archive debug
events separately from scored timings. The initial control diagnostic stopped
during warmup with two ambiguous commands and two explicit rejections. Its
replacement used fresh data. Among 553 control and 551 candidate foreground
publications that started during measurement and reached settlement, mean
upload time fell from 12.57 to 11.19 ms and mean upload-complete to verified
time fell from 23.50 to 21.94 ms. Medians fell from 12.21 to 10.97 ms and
from 21.64 to 20.38 ms respectively. These are single-run stage observations.

### Matched short runs

The two 120-second pairs per mode used the same 1,200 offered IDs, cells,
operations and schedule in each ledger. All eight histories reconciled.
Every submitted operation completed. Each run verified 450 replicas and
final archive coverage and passed memory checks. Compiler counts at the
boundaries were zero. Other host I/O was uncontrolled.

| Mode and pair | Build | Completed | Ops/s | Overall p99 ms | Command p99 ms | Mean S3 coverage ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| S3 1 | Control | 1,184 | 9.867 | 162.9 | 262.8 | 60.01 |
| S3 1 | Candidate | 1,184 | 9.867 | 173.9 | 219.9 | 58.47 |
| S3 2 | Control | 1,193 | 9.942 | 112.7 | 141.1 | 57.56 |
| S3 2 | Candidate | 1,193 | 9.942 | 111.5 | 119.6 | 56.06 |
| Quorum 1 | Control | 1,200 | 10 | 38.6 | 39.9 | — |
| Quorum 1 | Candidate | 1,200 | 10 | 37.4 | 38.9 | — |
| Quorum 2 | Control | 1,199 | 9.992 | 37.7 | 38.8 | — |
| Quorum 2 | Candidate | 1,200 | 10 | 38.2 | 40.5 | — |

S3 weighted mean coverage wait fell 2.6% from 58.78 to 57.26 ms. Each build
had 16 busy-cell rejections in the first pair and seven in the second.
Both missed the traffic objectives in the first pair and passed in the
second. The observed stage gains did not increase throughput. Modeled
request cost per million completed commands rose 0.9% from $97.49 to
$98.37. The new ticket check contributes to the extra reads. Quorum passed
both pairs and its modeled cost fell 0.4% from $36.04 to $35.89. Overall
p99 changes stayed below the proposed 10% regression limit in both modes.

### Sustained local load

Use the same healthy profiles and fresh storage. Change only
`timing.measurement_seconds` to 1,800 in a private copy of
`tools/perf/raft_profiles.json`. Keep the 30-second warmup, 10 arrivals/s,
five-second request deadline, original skew, one outstanding operation per
cell and all SLOs. The local runner supports this bounded measurement. It
refuses the separate fault-scheduled soak. This test does not qualify a
24-hour soak, cloud S3 or independent failure domains.

**Quorum candidate passed.** Of 18,000 arrivals, 17,992 completed including
9,076 commands. Eight arrived at busy cells. No submitted operation failed.
Overall throughput was 9.996 ops/s, overall p99 was 60.75 ms and command
p99 was 78.48 ms. All replicas, archive coverage, history and memory checks
passed. Overall p99 across successive five-minute intervals was 39.65,
42.39, 44.74, 55.69, 94.48 and 71.62 ms. No host compiler activity was
observed in the 20-second samples during measurement.

**S3 failed on both builds.** Each fresh 30-minute trial retained all 18,000
offered arrivals. The table counts the first ambiguous command by its
scheduled second. The client blocked future arrivals on an uncertain cell.
No trial established a reconciled history or a qualified request cost.

| Build | Completed | Explicit refusals | Ambiguous | Unsent | Of which blocked | First ambiguity (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | 13,222 | 3 | 20 | 4,755 | 3,719 | 1,370.7 |
| Candidate 1 | 8,134 | 10 | 13 | 9,843 | 9,141 | 740.5 |
| Candidate 2 | 8,019 | 10 | 26 | 9,945 | 9,475 | 712.5 |

The control also missed deadlines, although both candidates stalled earlier.
Compiler activity on the shared host overlapped all three runs. During the
control's fifth five-minute interval the guest's full I/O pressure peaked
at 66.55% over ten seconds. A one-minute engine file-sync mean reached
175 ms. Around the second candidate's first ambiguity, per-node mean sync
times reached 313–478 ms. Confirmed PUT bytes per local command grew from
about 191 to 383 KiB between the first and tenth minutes of that trial.
These observations warrant separate storage and growing-state experiments.
They cannot identify the cause of each timeout or determine whether the
unconfirmed mutations committed.

### Distributed throughput objective

The [distributed runner](../../../../tools/perf/raft-performance.md#distributed-traffic-across-1000-active-cells)
targets **1,000 completed fleet operations/s** on 1,000 active cells, RF3,
with three, four or five nodes. Score Quorum and S3 independently. Offer
1,020 operations/s, half leader mutations and half at-least follower reads.
All 1,000 cells must receive a successful response during measurement. Keep
overall p99 at or below 200 ms and errors including generator rejections
at or below 1%. Require reconciliation, all 3,000 replicas, archive and
memory checks. The original skewed 10 ops/s test remains a latency and
durability regression check. Its 9.9 ops/s gate measures delivery against
that offered load.

**Uniform pilot on `dd37b0059`.** Both modes used a 15-second measurement
without warmup, 4 KiB seed inputs, 64 or 1,024 byte updates, 50 groups of
20 cells and a 256-request limit. Each container had one vCPU and 3 GiB.
RustFS shared the VM and underlying disk. Other host builds overlapped.
The initial scan verified the expected leader for every logical cell in both runs.

* Quorum offered 15,300 arrivals across every cell, 3,010–3,121 per planned
  ingress. Only 307 reached dispatch across 285 cells. The generator skipped
  14,973 late arrivals, 19 busy cells and one quarantined cell. It recorded
  163 successful reads, 95 successful mutations, 15 overload refusals and
  34 ambiguous mutation deadlines. Only 195 successes arrived inside the
  window (13/s). Median invocation sync among successes was 26.09 ms.
  Local preparation averaged 3,401 ms, SQL staging 1,658 ms and engine file
  sync 94.5 ms. These are overlapping operations with different counts.
* S3 stopped during initialization on the 214th cell. A five-second deadline
  left that seed command ambiguous. No traffic window started.

Neither trial qualifies capacity. Preserve the original identities and
ledgers for diagnosis. A new trial always starts with a separate namespace.

**Generator calibration.** The original controller syncs a record at a time.
During stalls, recording each unsent arrival synchronously can keep the
scheduler behind even after the server recovers. The balanced schedule uses
a bounded journal batch, separate waiters for sync progress, a completion
queue and a phase barrier for unsent records. It preserves sync before
dispatch and before cell reuse.

To isolate controller cost, use the balanced schedule with a real journal
on the workspace volume and an in-process reference model. Sleep 10 ms for
reads and 30 ms for commands, return the expected state and group witness,
and check all 10,200 arrivals over ten seconds. Exclude replies after the
window. Two one-record journal trials achieved 25.6 and 28.8 ops/s. A
prototype with an 8 ms gather interval and a 128-record ceiling reached
1,016.0 and 1,014.2 ops/s. Two repeats with the integrated journal achieved
955.9 and 962.4 ops/s. All four batched trials reached every cell. These
measurements include journal I/O and omit HTTP, Raft, SQLite and object
storage. The generator itself still needs repeatable headroom.

**Balanced pilots on `f43a3c3ba`.** Use the distributed runner with
`--seconds 15 --warmup 0`, the same RF3 workload and fresh volumes per trial.
Every 50 arrivals visit all groups. All five-node runs verified leadership
before seeding. None of the three completed seeding. Compiler samples were
quiet during these trials. The serial seed latencies below include the
controller's invocation sync. Engine sync means use periodic node samples
between the first and last observations.

| Nodes | Mode | Seeds acknowledged | First ambiguous seed (one-based) | Seed p50 ms | Seed p99 ms | Mean engine sync ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 5 | Quorum | 803 | 804 | 35.17 | 1,108.51 | 28.61 |
| 5 | S3 | 907 | 908 | 178.19 | 1,476.04 | 19.92 |
| 5 | Quorum repeat | 998 | 999 | 100.88 | 1,850.00 | 59.41 |
| 3 | S3 | 811 | 812 | 113.01 | 2,914.42 | 17.20 |

Each listed failure returned a five-second deadline with an ambiguous
outcome. The five-node S3 group's voters all reported committed and applied index 42
and archive index 41. The Quorum repeat showed 42 and 39 respectively.
A group index cannot identify the exact command receipt. Keep these trials
unqualified and exclude them from throughput and cost comparisons.

**Three-node Quorum reached measurement.** The same balanced workload
completed initialization. The 15-second ledger contained all 15,300
arrivals across 1,000 cells, split evenly between reads and writes. Request
dispatch reached 957 cells. The generator recorded zero late arrivals but
skipped 8,329 for the in-flight limit, 3,270 for busy cells and 1,299 for
uncertain cells. In-window success reached 801 cells. These raw ledger
counts describe a failed trial. They do not certify a reconciled history.

| Planned ingress | Offered | Submitted | In-window reads | In-window mutations |
| --- | ---: | ---: | ---: | ---: |
| 1 | 5,049 | 791 | 361 | 238 |
| 2 | 5,202 | 818 | 389 | 234 |
| 3 | 5,049 | 793 | 394 | 229 |
| Total | 15,300 | 2,402 | 1,144 | 701 |

The observed rate was **123.0 ops/s**. Another 165 mutations succeeded
during drain. Of 1,258 submitted mutations, 81 were explicitly refused
and 311 returned ambiguous deadlines. Successful read and mutation p99
including drain were 90.4 ms and 4,932.1 ms. All submitted reads succeeded.
Mean command preparation was 3,250 ms and mean settle time was 90 ms.
The latter covers only commands that reached settlement.

**Admission pressure.** The same trial recorded 39,357 internal node SQL
reservation refusals, all at the stage boundary. A single request can
encounter many refusals while waiting for capacity. The [stage reservation](../../../../crates/cellar/durability/raft/host_sql/cell_groups/mod.rs)
charges four maximum encoded payloads, input, maximum result and 4 KiB.
The default 16 MiB envelope and 64 KiB result require more than 64 MiB
per stage. The 512 MiB node budget can therefore fund at most seven such
simultaneous full reservations. The sampled retained-byte peak was
470,397,433 bytes. This peak includes other retained owners and some
reservations can shrink. It does not count active staging operations.

The opt-in `--small-delta` experiment enforces a 1 MiB encoded delta across
execution, entry validation and archive readers. This cuts the fixed stage
charge from 64 MiB plus 68 KiB to 4 MiB plus 68 KiB without increasing
the byte budget. It changes the admitted workload contract. A small
request that causes a large SQL change can still exceed the new limit.
Production defaults remain unchanged.

**Smaller delta pilot on `e014b85b2`.** The balanced Quorum profiles
differed from the preceding ones only by the enforced ceiling. Every
sampled voter reported 1,048,576 bytes. The three-node trial acknowledged
692 seeds, then received a definite `NotLeader` refusal. All three replicas
reported voter roles in the immediate diagnostic. Five nodes acknowledged
702 seeds, then reported an ambiguous deadline. A fresh three-node retry
acknowledged 206 seeds before another ambiguous deadline. Host compiler
activity overlapped these experiments. None reached measurement, so the
effect on admission and throughput remains unknown. Isolate the disks and
repeat both limits on the same build before drawing conclusions.

### Admission, batching and committed tails on `25c42a520`

**Qualification failed.** The 1,000 ops/s objective requires a continuous
30-minute run with zero unresolved commands. The short trials below already
failed the history check. An ambiguous deadline can hide a committed write.
The generator quarantined each affected cell and never issued a replacement
mutation. Preserve those ledgers for receipt reconciliation. No short rate
below represents certified capacity.

The [distributed runner](../../../../tools/perf/raft-performance.md#distributed-traffic-across-1000-active-cells)
used the same 15-second profile with no warmup, 256 in flight, 1,020 offered/s,
five-second deadlines and fresh data. Each measured run offered 7,650 reads
and 7,650 mutations across 1,000 cells in 50 RF3 groups. Planned ingress on
three nodes was 5,049 / 5,202 / 5,049 requests. On five it was 3,060 per node.
One Colima VM hosted voters and RustFS on a shared filesystem. The optional
split-filesystem mode requires distinct guest mounts and remains unqualified.
These results cannot establish Amazon S3 latency or physical device isolation.

Counts of reads, mutations and distinct successful cells exclude drain.
The p99s cover successful responses including drain. Refusals and ambiguous
outcomes cover submitted mutations. Unsubmitted arrivals count against the
objective. Rates are the sum of successful reads and mutations divided by 15.

| Nodes | Mode | Delta MiB | Submitted | Reads | Mutations | Cells | Ops/s | Read p99 ms | Write p99 ms | Refused | Ambiguous |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | Quorum | 16 | 2,602 | 1,257 | 846 | 852 | 140.2 | 88.5 | 4,914.5 | 1 | 320 |
| 3 | S3 | 16 | 6,765 | 3,287 | 64 | 717 | 223.4 | 78.2 | 4,999.9 | 2,968 | 426 |
| 3 | Quorum | 1 | 11,182 | 5,325 | 707 | 983 | 402.1 | 790.5 | 4,965.7 | 4,867 | 31 |
| 5 | Quorum | 16 | 1,983 | 1,004 | 288 | 702 | 86.1 | 234.5 | 4,969.0 | 13 | 597 |

Five-node S3 verified placement and acknowledged 128 seeds. Seed 129
returned an ambiguous deadline before measurement. Host compiler activity
overlapped this attempt. Ten-second samples saw no active compiler in the
four measured trials. No trial met the prerequisites for sustained load.

**Admission.** An ordinary public command waiting on the node budget can
now claim the exact byte and item credit before repeating the authority and
writer checks. Other contenders wait for another release. On three nodes,
internal node refusals fell from 39,357 to 1,344 vs the prior Quorum pilot.
That counter records failed stage reservations and excludes unsuccessful
credit probes. Mean preparation remained high at 3,156 ms vs 3,250 ms.
In-window throughput rose 14% from 123.0 ops/s. Ambiguous commands rose from
311 to 320. The build and storage conditions changed between the two runs,
so the comparison cannot isolate the effect of SQL admission.

The 1 MiB profile eliminated node and group SQL budget refusals but had
4,863 pre-enqueue overloads and 4,349 worker queue waits. In-window mutations
fell from 846 to 707. Keep the default envelope. Instrument worker queue
occupancy, stage residence and private workspace acquisition before increasing
concurrency. Account for waits against the original request deadline.

**Persistence.** The owner can drain already queued work on a disk completion
or timer wake before the next poll, subject to the 64-request turn limit. The
default three-node Quorum trial persisted 6,012 group records across 3,133
engine file syncs (1.92 per sync, previously 1.93). This provides no evidence
of improved batch density. Mean engine sync took 13.24 ms on three nodes and
39.31 ms on five. Repeat on independent devices before attributing the change
to node count.

**S3.** Foreground publication can now reuse a journal-held checkpoint with
a committed suffix capped at two entries and 1 MiB total. It retains physical
replay and exact receipt validation. The three-node run recorded 510 S3
coverage operations averaging 3,487 ms, including failed attempts. Directory
and registry reads accounted for 50,715 and 34,496 of 116,777 logical GET
starts. The run recorded 1,384 PUT starts. These phase counters include
background activity and drain. They cannot establish a cost improvement.
Trace repeated authority lookups per exact cut and coalesce concurrent
proof work while retaining publication, fencing and revocation checks.

**Long-window verifier.** `--sustained --seconds 1800 --warmup 30` permits
1,866,600 balanced arrivals. Each minute needs 60,000 successful responses
and the full ledger must reconcile. A separate synthetic history exercised
3,735,200 ordered events including seeds, both phases and every completion.
The checker replayed 934,300 commands including seeds and 933,300 queries,
validated all ordinals and counted all 1,000 cells. Peak process RSS was
about 165 MiB. No cluster traffic was generated by this offline check.

### Remaining qualification work

1. **Measure SQL admission and avoid repeated contention.** Record outstanding
   byte and item credits separately, per-stage wait time, grants, wakeups
   and remaining deadline at application entry. Test fair queued admission
   under the original deadline and repeat authority checks after waiting.
   Preserve independent apply capacity and exact cancellation. Compare
   1, 4 and 16 MiB encoded limits on separate fresh data with the same
   node budgets. Keep the general default until applications can bound
   their largest encoded changes. Monitor whether pressure moves to
   workspace admission, sync, publication or reads.
2. **Recover uncertain commands and isolate storage stalls.** Retain command
   IDs, request bytes and original deadlines. Reconcile outcomes through
   durable receipt evidence within the supported retry window. Never infer
   non-commit from a timeout or issue a new ID to clear a blocked cell.
   Correlate per-voter Raft syncs with archive journal syncs, verifier writes,
   collection, object reads and VM I/O pressure. Compare a common disk with
   separately provisioned verifier and RustFS storage under the same limits.
   Require complete history reconciliation, all replicas and final archive
   coverage and no unresolved commands. Apply the distributed objectives
   above in repeated short runs, then in a continuous 30-minute measurement.
   At 1,020 arrivals/s the measurement alone needs 1,836,000 ledger entries
   for arrivals. Use the sustained verifier and inspect the individual
   minute counts for degradation hidden by the aggregate.
3. **Reduce foreground work as state grows.** Measure changed SQLite bytes,
   serialized checkpoint bytes and verified bytes per command. Compare
   bounded contiguous tails for small changes against full foreground
   checkpoints, including replay cost. A tail must independently
   reconstruct the same cut and preserve every payload dependency, receipt,
   authority and retention check. Avoid adding a batching delay for sparse
   writes. Require lower total request spend and bounded recovery debt.
4. **Protect Quorum latency.** Measure the complete voter path during sync
   stalls, follower adoption, checkpoint publication and collection. Bound
   background work without starving replication or accumulating archive lag.
   Keep matched overall p99 regression within 10% and the existing memory,
   archive-lag and recovery gates. Repeat across longer steady windows.
5. **Qualify large states and the cost model.** Complete paged indexes,
   bounded dependency marking and independent restore. Verify the O4 gates
   below with representative images before increasing group occupancy.
   Reconcile O1 counters with provider attempts, retained storage and billing.
   Exercise failover, fresh-disk recovery, scale-out and scale-in under load,
   then the separate long soak on isolated infrastructure.

## Rollout and stop conditions

O1 and O2 are independent of any cold service tier. Run O3 and O4 first in
a disposable namespace using test data. Use explicit capability checks
across every writer, reader, recovery tool and collector. Keep Cellar format
markers at 1 with a hard cutover. Do not introduce legacy readers. Never
expose an existing authoritative namespace to a new encoding without a
separately approved verified cutover. Keep collection disabled on experimental
outputs until O5 passes. Reserve enough disk and remote space for rehearsal.

Run the same ledger and faults against the control and each candidate.
Inject lost create and conditional-update replies, precondition conflicts,
stale cache hits, cancellation mid-body, missing or corrupt fragments, old
generation replay, GC during publication, concurrent restore, disk exhaustion
and a provider outage. Include process restarts between every publication
and retirement boundary. Assert identical acknowledged outcomes and replay
roots, no unauthorized reads or premature release, no proof from an incomplete
closure, and successful fresh-disk recovery for every accepted cut.

Proposed economic gates for matched workloads:

* O2 must halve avoidable idle request spend where a measurable idle floor
  exists. When already quiet, preserve zero requests for that work class.
* O3 must cut tail request spend by at least 50% on the burst profile with
  no new intentional wait for sparse S3 mutations.
* O4 must reduce full-pass payload requests by at least 90% for representative
  100 MB cells, pass a 20 GB group through checkpoint, replay, seed, collection
  and independent restore, and report changed bytes versus rewritten bytes.
* Across all changes require lower total store cost at the target traffic mix,
  no unbounded retention or backlog, no correctness regression and no more
  than 10% p99 regression at the same offered load. Respect the existing
  archive lag and recovery objectives. Reject any saving that transfers
  more cost to restore, compute or local capacity than it removes.

Disable optional scheduling first on regression. Retain uncertain tickets,
holds and old sources, reconcile under the compatible binary and block new
format publication until recovery succeeds. Never use an older binary to
roll back a namespace carrying unsupported references.
