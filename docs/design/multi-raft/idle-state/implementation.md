<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Idle-state implementation and qualification plan

Purpose: Deliver measured local RF3 savings first and gate any archive-backed storage class on independent safety, recovery and economic evidence.

[Technical design](README.md) · [Cell-group delivery status](../cell-groups/README.md) · [Fleet capacity policy](../fleet-operations/capacity-and-scaling.md)

**Proposed backlog.** All work below is open. This plan grants no acceptance
credit to the existing CG or fleet workstreams. The first merge should add
measurements and a repeatable experiment only. Do not provision the proposed
million-cell deployment as a starting point.

## Sequence and ownership

Each row defines a reviewable change or a series under one owner. Dependencies
are required before enabling a change. Build fault tests alongside each step.
Keep transitions and resource arithmetic pure in `cellar-logic`. Hosts execute
effects and return typed completion events. Use explicit runtime policies with
environment parsing confined to the CLI. Names below describe proposed work.

| Step | Depends on | Owner and deliverable | Required demonstration |
| --- | --- | --- | --- |
| 1. Account for physical state | — | LTX and host. Extend [extent observations](../../../../crates/cellar-ltx/src/extent/store/mod.rs), [retained-log usage](../../../../crates/cellar/durability/raft/cell_groups/log_retention.rs) and the performance exporter with the measurements below. | Reconcile allocated, reserved, shared and unreleased bytes after a clean run, interrupted cleanup and restart. No new authority or per-cell polling. |
| 2. Replay demand and sizes | 1 | Performance tooling. Add separate explicit profiles beside the [density workload](../../../../examples/ec2-counter/density.py). Project eligible time and placement against real range boundaries. | Compare scattered, correlated and adversarial traffic on identical data. Report units, refusals, archive work and costs for each candidate. |
| 3. Evict inactive execution | 1 | SQL host. Extend [admission](../../../../crates/cellar/durability/raft/host_sql/cell_groups/admission.rs) and [apply cache](../../../../crates/cellar/durability/raft/host_sql/cell_groups/apply_cache.rs) with bounded idle release and per-cell open coalescing. | Memory and scratch decline on mixed groups. Pinned readers, pending RPCs, retry identity and due work survive. Repeated requests cannot launch duplicate opens. |
| 4. Drain and park quiet groups | 1, 2 | Group controller. Add fair checkpoint scheduling to the existing [worker](../../../../crates/cellar/durability/raft/cell_groups/runtime/worker.rs), [archive controller](../../../../crates/cellar/durability/raft/cell_groups/archive/mod.rs) and managed park owner. | Final idle tails drain to an explained floor. Wake during drain is safe. The all-voter certificate, deadline index and wake barrier survive process failure. |
| 5. Compute capacity in shadow | 1, 2 | Logic and fleet. Extend the [ledger](../../../../crates/cellar-logic/raft_fleet/ledger.rs) and [physical reconciliation](../../../../crates/cellar/durability/raft/fleet_catalog/resources/ledger.rs) with per-pool high-water and owner evidence. | Compare existing and proposed decisions without affecting admission. Explain every proposed reduction and every unknown byte. Reject overflow and stale evidence. |
| 6. Enforce and consolidate | 3–5 | Storage, fleet and deployment. Enforce the concurrency matrix in the [workspace owner](../../../../crates/cellar-ltx/src/extent/store/workspace.rs), proposal/apply, recovery and movement paths. Introduce a separately validated deployment profile. | Exhaust every pool under faults. No previously accepted operation loses funding. Test a real evacuation and reduced host count. Keep the conservative profile available for fresh deployments. |
| 7. Decide on archive-backed service | 2, 6 | Product, operations and durability owners. Review trace economics, restore SLO, fault envelope, lifecycle, tenant consent and key retention. | Written go/no-go against the economic and availability criteria below. Stop here if the local design suffices. |
| 8. Model authority and archives | 7 | Logic, directory, archive and catalog. Add a pure state machine and model tests, exclusive operation identity, persistent holds, lineage fences, directory disposition, compatibility checks and inspection. | Crash and replay every edge. No second authority. Old readers and startup cannot recreate or serve an archived range. Disable retirement. |
| 9. Rehearse restore without deleting sources | 8 | Recovery and operations. Extend [managed recovery](../../../../crates/cellar/durability/raft/cell_groups/directory/recovery/mod.rs) for the new owner. Build isolated restore verification, local replacement and authorized asynchronous restore with bounded queues. | Restore from remote storage with no source reads. Prove exact roots and receipts and a single activation. Exercise interrupted seals and an unavailable archive with the source held. |
| 10. Retire in a disposable fleet | 9 | Fleet and storage. Integrate [source cleanup](../../../../crates/cellar/durability/raft/cell_groups/source_reclaim.rs), accounting, archive collection, scrub and catalog disaster recovery. | Verify irreversible fencing, physical refunds and repeated remote-only restore on fresh nodes. Recover the catalog and holds independently. Pass all release gates before a tenant canary. |

## Object-store implementation track

Run the [object-store workstreams](object-store.md#workstreams-in-implementation-order)
alongside local cost reduction. These changes apply even if step 7 rejects
an archived service class. Keep the small-state control runnable independently.

| Step | Start after | Owner and merge requirement |
| --- | --- | --- |
| O1. Attribute storage and request spend | With step 1 | Store adapters and performance tooling. Test transparent forwarding, partial reads, pagination, retries, unknown outcomes and unavailable measurements. Reconcile a complete isolated billing interval. |
| O2. Reduce quiet control traffic | O1 and step 2 | Controller and Fleet. Replay the idle trace with fresh authority checks, bounded polling and recovery after dropped notifications. Run both proof modes. |
| O3. Pack captured entries | O1 and step 2 | Archive writer and replay. Compare identical cuts for bursty and sparse traffic, including S3 waiters and interrupted uploads. Keep the experimental format isolated. |
| O4. Stream larger checkpoints | O1 and step 5 | Checkpoint, transfer and archive owners. Preflight all independent limits. Prove bounded source, receiver, index traversal, inherited-object protection and identical reconstruction. |
| O5. Reconcile retained objects | O4 and every enabled format change | Registry and collection owners. Prove marks, holds and restart safety with delayed deletes, versioned objects and pending publications before enabling disposal. |

O3 can be rejected independently if traffic rarely batches. Require O4 and
O5 in an isolated single-group rehearsal before the representative stage,
large-state rollout of step 6 or step 7. Run the full
[object-store gates](object-store.md#rollout-and-stop-conditions) on the
representative population before expansion. Compare against the existing
format only where it can admit the data. For larger sizes report absolute
results and a separately labeled analytical baseline.

## First change and evidence format

Use the fixed five-node run as a control. Add a periodic, bounded aggregate
sample keyed by run, phase and node ordinal. Read counters in the owning
execution domain. Keep raw owner identities in a private reconciliation
artifact. Export distributions and counts without tenant IDs, keys, payloads,
credentials, bucket names or high-cardinality metric labels. Sample once per
minute initially plus explicit before/after barriers. Record the interval,
sampling CPU and missing intervals. A missing observation is unknown.

| Measurement | Fields and oracle |
| --- | --- |
| Cohort | Total and eligible cells, groups, logical bytes and byte-hours by window, exclusion reasons, active fraction, size and growth percentiles, time to next demand, read/write skew |
| Host | Process RSS, CPU, descriptors, resident activations, queue waits, tick traffic, open and wake counts, per-pool high-water and refusal reasons |
| Storage | Apparent logical bytes, allocated filesystem blocks, unique retained extent bytes, object/root/reference counts, workspace and WAL high-water, pinned old generations, log bytes and segments, staging, orphan and quarantine debt |
| Progress | Persisted, committed, applied, durable, archived and checkpoint positions by history in private evidence. Export backlog bytes, oldest age, advancement rate and floor owner. Never compare indexes across histories. |
| Object store | Tier 1 and Tier 2 requests by owner, confirmation and proof reads, API calls versus provider attempts, byte-hours by class/version, dirty bytes versus rewritten bytes, oldest uncollected generation and unknown costs |
| Restore | Slots free by zone, queue wait, transferred and verified bytes, GET/PUT counts, restore duration, first successful linearizable read, activation failures and repair delay |
| Economics | Actual node-hours, allocated volume-hours, provisioned IOPS/throughput, archive byte-hours, requests, cross-zone and public traffic, extra verifier capacity, cost per logical GB-month and per idle cell-hour |

Start with the existing [counter evidence](../../../../examples/ec2-counter/density-results.json).
Add one workload with enrollment and no subsequent writes. Add another with
a full sweep, quiescence, due work and a second sweep. Account for final
checkpoint debt when the last client stops. Capture before drain, after drain,
after park, after restart and after physical evacuation. Keep a separate
per-cell command ledger and reconcile ambiguous mutations by original ID.
Never count an unresolved trial as successful throughput.

For each proposed idle interval (initial sweep of 5 minutes, 1 hour, 24 hours
and 7 days), replay a sufficiently long trace. Enforce minimum residence and
include commands, reads, peer work, scheduled tasks and all exclusion rules.
Measure byte-weighted eligibility as the integral of eligible bytes over time
divided by total byte-hours. Exclude unknown intervals from savings and
report their share. Replay whole groups through the real placement constraints.
An average eligible percentage alone cannot remove a host.

## Capacity proof before changing limits

1. Enumerate every allocation and refund site for host images, LTX extents,
   WAL/capture, replay, archive verification, incoming snapshots, movement,
   checkpoints and log retention. Give each a physical pool, a durable owner,
   a peak bound and a release proof. Classify bytes as allocated, promised,
   workspace or protected. Reject an incomplete table.
2. Derive worst-case root, reference, extent and scratch counts from page
   geometry, size classes and maximum retained versions. Include allocator
   overhead and cold-start reconstruction memory. Validate non-overlap of the
   physical pools on a shared volume. Maintain separate safety budgets for
   memory, log entries, log bytes, control progress and repair.
3. Generate simultaneous operation mixes from the enforced permits. Test
   competing reservations, process replacement, duplicated completions,
   partial materialization and disk-full paths. An allocation may consume
   only its own remaining reservation. On doubt, retain both charges and
   stop new work. Verify reconstruction with the same input after restart.
4. Compare both policies at proposal, placement and recovery boundaries.
   Retain evidence for every case where only the proposed policy would admit.
   Prove a bound for follower catch-up and replay through a crash with
   application writes, snapshot receive and compaction competing for space.
   If this cannot be proven, preserve the old charge for that path.
5. Add a dedicated large-state runner. Update Rust and Python validators,
   runtime limits, boot attestations and counterexample tests together.
   Exercise refusal when a quota or physical measurement is missing. Do not
   increase the existing EC2 profile's ceilings or multiply the tiny-counter
   sizing constants by a larger image size.

## Qualification ladder

Each step retains the binary revision, workload seed, placement, effective
policy, size distribution, requested versus observed rates, latencies,
retry outcomes, storage accounting, failure timeline and cleanup report.
Use deterministic, independent data per cell and a separate compressible
control. All sizes below are decimal. No new cloud deployment is authorized
by this plan.

| Stage | Population and topology | Question answered |
| --- | --- | --- |
| Local | Mock clocks, tiny bounded stores, RF3 native fixtures | Can the implementation reconcile faults and enforce every bound? |
| Distributed traffic | [1,000 active cells](object-store.md#distributed-throughput-objective), 50 groups, RF3, 3–5 nodes | Do Quorum and S3 each sustain 1,000 successful mixed operations/s across all cells within the latency and error budgets? |
| Control | Existing 50,000 tiny counters, 50 groups, five hosts | Did checkpoint progress, activation cost and idle resource use improve at the recorded density? |
| Archive rehearsal | One group, increasing from a small admissible control to 200 independent 100 MB images | Verify checkpoint, transfer to a learner, publication, GC and independent empty-disk restore. Record the first refusal at each unchanged legacy bound. |
| Representative | 2,000 × 100 MB, 10 groups of 200, 200 GB logical, RF3 | Do real multi-extent images recover, compact and fit? Repeat at 100 and 250 cells per group with size skew. |
| Resize | 10,000 × 100 MB, 50 groups, 1 TB logical, 5 → 10 → 5 nodes | Can the runtime sustain measured load, move voters, terminate evacuated hosts and wake safely? Use an explicit distinct-zone profile when testing zone loss. |
| Fleet | 100,000 × 100 MB, 500 groups, 12 nodes in three zones | Compare 12, 9 and 6 hosts only where measured eligibility and capacity allow. Exercise simultaneous restore, repair and a failed host in one zone. |
| Expansion | Ten independently admitted fleets with application-level routing | Validate aggregate traffic, fleet skew, archive contention and billing. Stop at one fleet until the previous gates pass. |

Use separate workloads for random activity and aligned ranges at 0%, 1%, 5%,
20% and 100% active. Include one hot cell per group, a hot large cell, a
long-tail size distribution and bursty tenant returns. Compare no optimization,
eviction, drain/park and capacity enforcement one change at a time. Run
sustained writes while resizing in addition to the settled-window comparison.
Load enough distinct payloads to defeat accidental sharing. Exercise both
Quorum and S3 acknowledgement modes independently.

### Required fault cases

| Injected failure | Pass condition |
| --- | --- |
| Cache eviction during pinned read, duplicate command or suspended RPC | No early release, second invocation, stale output or broken receipt lookup |
| No archive progress, checkpoint held by learner, saturated retained log | Bounded typed backpressure, preserved progress reserve, eventual catch-up after the blocker clears |
| Lost park acknowledgement, minority wake, alarm at park boundary, node restart | No parked serving, no skipped due work, one wake floor and fresh barrier before ordinary traffic |
| Disk full or cancellation at each reservation, sync, publication and unlink | Charges never disappear early. Reopen accounts for all live and uncertain owners. |
| Seal sent but response lost, stale controller, old leader or disk returns | Exact reconciliation, no source resurrection, no second seal decision or competing activation |
| Missing/corrupt object, expired key, stale hold, catalog loss or partial copy | Refuse unsafe retirement or restore. Verified alternate copy or local replacement only under exclusive authority. |
| Crash before and after every directory CAS, seed, activation, hold transfer and source removal | Same request resumes. Every acknowledged value and receipt survives. No gap can admit a fresh birth. |
| Whole tenant wakes during evacuation, object store throttles, one AZ disappears | Maintain isolation and repair reserves. Reject excess work before dispatch. Report unavailability when the contracted fault model is exceeded. |
| History or metadata bound reached, operator retries old request, GC races restore | Preserve recovery capacity, forbid ID reuse, keep the pinned generation readable and account for terminal records. |

## Release gates

The numerical targets below are initial engineering gates for comparison,
not public SLOs. Freeze them and the hardware profile before running trials.

* **Correctness.** Require zero lost or duplicate acknowledged commands,
  mismatched voter results, unauthorized stale reads, missing due effects or
  unresolved mutations in accepted runs. Verify every voter before and after
  movement or restore. Record each fault trial, including failed runs.
* **Steady state.** Run at least 24 hours with a fixed offered mix. Require
  bounded queues and no increasing checkpoint or retained-byte trend across
  the final six hourly samples under constant load. After quiescence require
  a return to the measured idle floor plus explicitly pinned debt within
  30 minutes. Identify a blocking owner for every remaining segment.
* **Local service.** Compare three matched runs. At the same offered load,
  require no more than 10% regression in active read and mutation p99 versus
  the qualified control, no increased unresolved work, and at least 20%
  reduction in idle CPU or resident memory on the targeted workload. Measure
  normal opens, retained-state wakes and election wakes separately. Verify
  the ordinary request deadline and every primitive's own guarantees.
* **Archive class.** Before removing any source, demonstrate complete recovery
  from each required copy, independent of the source. Before a canary, run
  a seven-day mixed soak, at least 100 restore cycles including crash cuts,
  and a coordinated burst with one node unavailable. Record p50, p95, maximum,
  queueing and failures. Require all admitted jobs to meet the predeclared
  restore deadline and verify each resulting voter. Reject a profile that
  cannot meet the deadline under the promised demand envelope.
* **Economics.** Require a smaller paid footprint with at least 20% lower
  modeled all-in cloud cost per logical GB-month under the same product
  objectives, including verification, spares, restores and churn. Compare
  against a matched control. Count no savings for shadow-only accounting.
  Record the maximum break-even restores per month as net fixed savings
  divided by marginal restore cost, with a separate sensitivity for step
  changes in host count. Revisit any lower SLO explicitly with the customer.

### Rollout and rollback

Deploy observation only first. Enable eviction and drain independently on a
canary. Disable new scheduling on regression, join in-flight physical work
and wake parked groups through their normal protocol. Shadow admission cannot
authorize work. Enforce a smaller reservation policy only after reconciliation
and restart proofs. To return to conservative accounting, freeze growth and
add capacity or evacuate until the prior limits fit. Never discard live data
to force a configuration downgrade.

Use a new disposable namespace for the archive experiment. Start with source
retention and compare restores from isolated remote copies. On failure, stop
new archives, keep all holds, reconcile the exact operation and complete
restoration or the sealed local replacement. Budget RF3 placement before
returning tenants to the local-only policy. A binary rollback across the new
directory disposition is unsafe. Drain and verify every affected range with
the compatible binary before a coordinated cutover.

### Existing validation entry points

Run from the checkout root on the configured build volume. These focused
targets exercise existing boundaries. Add the new cases at their owning
boundary and use the [qualification guide](../../../19-testing-qualification.md)
for larger harnesses.

```sh
cargo nextest run --locked -p cellar-logic --test raft_fleet_ledger --test raft_fleet_topology
cargo nextest run --locked -p cellar-ltx --test extent_store --test extent_workspace_admission
cargo nextest run --locked -p cellar-main --test-threads=1 \
  --test native_cell_groups_hibernate --test native_cell_groups_archive_controller \
  --test native_cell_groups_archive --test native_cell_groups_snapshot \
  --test native_cell_groups_disaster --test native_cell_groups_transition_service \
  --test native_raft_fleet_permits
python3 -B -m doctest docs/design/multi-raft/idle-state/object_cost.py
python3 -B -m unittest discover -s examples/ec2-counter
python3 -B -m unittest discover -s tools/perf -p 'test_raft_fleet*.py'
```

Do not mark sustained load, disaster recovery, hibernation or full primitive
coverage complete from this plan. Track measured results alongside the owning
[qualification record](../cell-groups/qualification.md).
