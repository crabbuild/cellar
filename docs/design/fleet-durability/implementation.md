<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Fleet durability implementation plan

Purpose: Deliver stronger ordinary Fleet durability in dependency order, from reproducible failure traces through controlled deployment and safe disk retirement.

[Technical design](README.md) · [Task inventory](tasks.json) · [Acceptance cases](qualification.md) · [Design library](../README.md)

**Delivery status.** [FD-01](fd-01.md), [FD-02](fd-02.md),
[FD-03](fd-03.md), [FD-04](fd-04.md), [FD-05](fd-05.md) and
[FD-06](fd-06.md) passed local acceptance. The
[native checks](fd-05.md#native-acceptance) and
[process matrix](fd-06.md#protected-process-matrix) record scope and
failed availability attempts. The [placement, retirement and recovery
report](fd-07-10.md) records local acceptance for FD-07 through FD-10.
The [ownership, cost and command report](fd-11-13.md) records local acceptance
for FD-11 through FD-13.
[FD-14 and FD-15](fd-14-15.md) remain blocked. The release decision is
**hold**. Keep the protected profile opt-in on disposable deployments.
Use the [release runbook](release-runbook.md) for the outstanding
[deployment campaign](qualification.md#deployment-campaign).
FD-01 through FD-15 form
the protected Fleet release. FD-16 and FD-17 are separate decisions that
can finish with a documented rejection.

## How to execute

Use the inventory for ownership, dependencies, case IDs and status. Each
task is a reviewable outcome. Split larger tasks into the ordered changes
below, keeping new behavior disabled until its prerequisites pass. Run
these commands from the repository root to validate the queue and find
unblocked work.

```sh
python3 docs/design/fleet-durability/plan.py check
python3 docs/design/fleet-durability/plan.py ready
```

Start with **FD-01**. Save a failing trace or an observed baseline before
changing behavior. For each task, record the candidate revision, commands,
results, limitations and reviewed evidence in a new package-relative report.
Reference it in the task's `evidence` field. Update the status in the same
change. Use `TODO`, `IN_PROGRESS`, `BLOCKED` or `DONE`. Blocked work keeps
its original failure record and a specific condition for resuming.

A successful queue check validates structure only. Reviewers must
verify the [evidence contract](qualification.md#evidence-and-release-decision).

| Milestone | Tasks | Exit decision |
| --- | --- | --- |
| Baseline and visibility | FD-01, FD-02 | Reconcile adapter observations with actor decisions and external receipts. |
| Predictable peer durability | FD-03–06 | Prove follower and resource limits with failures before enabling protected writes in a lab. |
| Placement and lifecycle | FD-07–09 | Demonstrate safe replacement and planned disk retirement, including lost replies and restarts. |
| Recovery and operating cost | FD-10–13 | Measure changes independently. Ship only improvements that preserve every proof. |
| Release | FD-14, FD-15 | Qualify a single candidate and deploy an opt-in canary with a tested stop path. |
| Separate architecture decisions | FD-16, FD-17 | Require separate authorization and designs before production implementation. |

## Baseline and visibility

### FD-01 · Reproduce follower loss and preserve pre-replay evidence

**Reproduce and audit the failure boundaries.** Extend
[the fault driver](../../../tools/perf/faults.py), its
[oracle tests](../../../tools/perf/test_faults.py) and
[the native workload](../../../tools/perf/fault_cells.rs).

1. Reuse the durable operation ledger, response-loss proxy and pre-replay
   audit. Record the exact lease generation, installed ensemble, follower
   disk identities, epoch, previous bucket coverage and observed failure cut.
2. Force the ordinary owner to form a single-follower ensemble. Hold
   cell and session uploads while leaving lease reads and writes usable.
   Require a successful peer-proven response before injecting failure.
3. Run two disposable branches. First restore from the retained follower.
   Then withhold that disk, require blocked recovery, restore the original
   evidence and retry. Keep the intentionally destructive case isolated
   from the retained-disk control. Repeat with two followers and one lost.
4. Save comparable Bucket and default Fleet traces including throughput,
   p99 latency, node RSS, request counts and recovery phases. Prove the
   auditor rejects a missing receipt, invented proof or unsupported cut.

The first pull request should contain fixtures, reproductions and a baseline
report. Do not modify admission or recovery rules to make a fixture pass.

### FD-02 · Expose proof decisions and recovery risk

[Implementation evidence](fd-02.md)

**Instrument final outcomes and publish an operator view.** Extend
[actor observations](../../../crates/cellar/actor/output_proofs.rs),
[the output gate](../../../crates/cellar-logic/output_gate.rs) and
[node management](../../../crates/cellar/fleet/management/nodes.rs).

1. Preserve adapter counters. Add final barrier decisions grouped by
   requirement, proof source and result. Count released outputs separately
   from barriers. Tie observations to the original operation for private
   audit without adding request identities to metrics.
2. Add a bounded owner snapshot of target, minimum, installed and eligible
   width, distinct domains, last coverage, outstanding rows/bytes/age,
   reservation use, degradation reason and blocked recovery phase.
   Mark unavailable fields unknown until their owning task supplies them.
3. Expose read-only SDK, authenticated admin and console views with timestamp,
   sampling completeness and restart identity. Label stale samples. Add
   operator actions for missing witnesses, pressure and failed leases to
   the [operations guide](../../17-operations.md). Test the UI with partial
   data, resets and empty fleets.

## Predictable peer durability

### FD-03 · Validate the deployment policy and enforce minimum width

[Implementation evidence](fd-03.md)

**Introduce the profile and minimum follower rule.** Add pure validation
and proof eligibility beside [log tier decisions](../../../crates/cellar-logic/log_tier.rs).
Wire the same validated type through [embedded startup](../../../crates/cellar/node/embedded.rs)
and [daemon startup](../../../crates/cellar/node/mod.rs). Add CLI parsing and
help only at the boundary. Keep the current daemon default and public
struct literals compiling. Test all allowed widths and invalid combinations.

Persist the immutable deployment policy and validate the digest on every
participating owner and follower, including bucket-only nodes serving tails.
Model unavailable, stale and conflicting identity separately. Add the minimum
check to installation, reconfiguration and proof credit. Wake direct sync
when blocked. Exercise both append transports and ordered empty rounds.
Use only isolated fresh storage for changed record shapes.

### FD-04 · Require independent failure domains

[Implementation evidence](fd-04.md)

**Enforce independent placement.** Add a bounded pure selector with
deterministic ties. Feed trusted host/zone facts and lineage through
[lease observations](../../../crates/cellar/fleet/ownership.rs). Recheck
admission in [the log manager](../../../crates/cellar/durability/log/mod.rs)
before publication and on the follower before durable acceptance.

Replace the unconditional healthy-width shortcut with a validated eligibility
check. Force an invalid set off the peer path before starting repair. Preserve
the drain, epoch CAS, activation marker and follower sealing protocol.
Include a same-width zone violation and a new disk reusing an old node name.

### FD-05 · Bound capture, transport, bundle and disk work

[Implementation evidence](fd-05.md)

**Bound actual memory and disk work.** Start with fixed limits and no
adaptive tuning. In [capture and upload](../../../crates/cellar/durability/replication/backend.rs)
replace all-dirty payload collection with resumable, fair scans. Reserve
against measured sizes before reads and copies. Include the
[bundle encoder](../../../crates/cellar-ltx/src/bundle.rs), peer windows,
hedges, indices and spool writes. Preserve marker 1 and exact row validation.

Implement prefix-aware credits for split batches, a funded oversized-entry
path or explicit refusal, and separate catch-up and control capacity. Instrument
high-water usage, outstanding physical workers and final refunds. Test store
stalls, filesystem exhaustion, cancellation and shutdown under saturation.

### FD-06 · Enforce outstanding history and age limits

[Implementation evidence](fd-06.md)

**Enforce exposure limits.** Implement the [exposure ledger](README.md#exposure-ledger)
and deterministic transition tests. Integrate reservation before submission,
ordered completion in `apply_round`, and coverage refund from both upload
paths. Include stopped tails and pipeline resets.

Carry an irrevocable bucket requirement on affected waits through actor
settlement. Wake the direct sync loop even when the ordinary shipper appears
healthy. Reject uncovered proofs that cross a policy trip in flight. Test
a partial store outage separately from complete lease loss. Report the
trigger and recovery low watermark. Prove admission resumes without restart.

## Placement and lifecycle

### FD-07 · Balance incoming follower load

**Balance follower work.** Add fresh pressure samples and receiver-local
disk, byte and stream reservations. Feed health, service time and existing
[eviction decisions](../../../crates/cellar-logic/log_evict.rs) into legal-set
ranking. Compare predicted choices against observed skew before enabling
moves. Bound concurrent swaps per owner and incoming transfers per receiver.
Report declines, churn and time at reduced width. Keep static legal placement
as the fallback when optimization inputs are unavailable.

### FD-08 · Protect incoming assignments against concurrent freeze

**Serialize disk freeze with new assignments.** Model the
[reservation protocol](README.md#closing-the-recruitment-race) before
adding I/O. Enumerate two competing owners, freeze, renewal, owner crash,
ambiguous writes and reordered completions. Assert that no publishable
ensemble can reference a removable disk.

Add the bounded CAS adapter beside [ownership](../../../crates/cellar/fleet/ownership.rs).
Persist intents, enforce exact owner guard use in the lease writer, bind
reservations into the ensemble record and implement restart reconciliation.
Make all protected ensemble creation paths use it, including repair and
startup. Test map exhaustion, partial acquisition and delayed publication.
Keep removal disabled until every participant enforces this interlock.

### FD-09 · Retire nodes with resumable evidence and exclusion

**Deliver resumable retirement.** Add the [operator state machine](README.md#operator-state-machine)
in the decision core. Keep [expired lease cleanup](../../../crates/cellar/fleet/retirement.rs)
separate. Wire the [drain owner](../../../crates/cellar/fleet/drain.rs),
follower recovery listener, signed peer calls and deployment exclusion
provider. Reserve enough space and worker capacity to finish blocked drains.

Deliver inspect and dry-run first, then authenticated begin, resume and
status. Use distinct read and retirement permissions, stable operation
receipts, audit history and typed block reasons. Render dependencies and
the last verified step in the console. Exercise a real isolated supervisor
adapter that can prevent restart. Disable terminal authorization when
provider evidence is absent. Never automate disk deletion in this task.

## Recovery and operating cost

### FD-10 · Reduce recovery work while preserving the takeover barrier

**Reduce recovery time.** Instrument lease wait, claim, seal, tail transfer,
bundle scan, fold, hydration, activation, first verified write and full audit.
Extend [checkpoint hints](../../../crates/cellar/durability/log/recovery_progress.rs)
and [bounded scan admission](../../../crates/cellar/durability/log/bundle_budget.rs)
only where the baseline shows repeated work. Test an interrupted recovery
with cold caches. Preserve claim refreshes, full history validation, ordering
and refusal on corruption. Compare time to first affected cell, active set
and full reconciliation independently.

### FD-11 · Balance dormant ownership by measured pressure

**Improve ownership balancing.** Extend [weighted-count planning](../../../crates/cellar-logic/rebalance.rs)
with normalized CPU, queue, memory, disk and follower pressure. Simulate
hot owners and skew with current weights as control. Require fresh samples,
sustained improvement, receiver headroom and a movement cooldown. First emit
recommendations only. Then reassign eligible dormant cells through existing
release and successor acquisition. Report an unsplittable hot cell explicitly.
Retain current behavior when pressure data is missing.

### FD-12 · Attribute store costs and adapt bounded batches

**Reduce request cost and tune batching.** Attribute LIST, GET, PUT, retries
and transferred bytes independently for leases, recovery, capture, bundles,
ownership checks and cleanup. Compare against the current tombstone reuse
and history scan backoff. Optimize one measured source at a time. Require
fresh authoritative decisions after any invalidation or uncertain result.

Then vary grouping time and bounded bundle targets using measured arrival
rate, oldest debt, memory and store latency. Never extend proof deadlines
or defer urgent bucket-required uploads. Compare fixed and adaptive variants
under identical workloads. Keep the fixed policy if the measured trade-off
misses the registered limits.

### FD-13 · Support explicit per-invocation bucket coverage

**Offer explicit bucket coverage for a Fleet invocation.** Scope the first
API to an opted-in native cell command with an application receipt. Bind the
strongest requested requirement to its identity before dispatch and propagate
it across forwarding, nested output, coalesced waits and receipt lookup.
Reject unsupported paths before side effects. Test a lost reply followed
by a weaker retry, including after takeover. A retry may strengthen proof
without repeating the mutation.

Require contiguous per-cell coverage and owner verification. Reconcile
ambiguous outcomes using the original receipt. Include a blocked-session
test even after bucket coverage. Document the [recovery limitation](README.md#recovery-cost-and-extension-boundaries)
in SDK and operator examples before exposing this API. Keep the feature
off if the receipt contract cannot enforce the requested minimum.

## Release and follow-ups

### FD-14 · Run distributed release qualification

**Qualify one immutable candidate.** Run the [complete matrix](qualification.md#deployment-campaign)
including mixed owner roles, both peer transports, storage faults and
independent domains. Audit the original ledgers before replay. Retain
failed attempts. Do not combine passes from unrelated revisions or infer
a deployment guarantee from a local run.

### FD-15 · Verify canary and safe recovery

**Deploy a protected canary.** Follow the [rollout and stop procedure](qualification.md#rollout-and-stop-procedure).
Deliver configuration, operator, recovery, CLI, SDK and alert documentation,
an isolated example and the release decision. Demonstrate a failed rollout
and safe return to service with the same histories. Keep existing defaults
until a separate default-change review.

### FD-16 · Evaluate warm standby for hot cells

**Evaluate warm standby.** Use FD-10 phase data to isolate hydration cost.
Prototype a disposable read-ineligible copy with lineage checks. Compare
time saved against disk and replication cost. Prove stale copies never
activate and ordinary recovery still handles lost caches. Record go/no-go
for a dedicated design. Do not change the ownership protocol here.

### FD-17 · Review cross-mode transfer authority

**Evaluate explicit transitions between durability modes.** Specify immutable
source and destination identities, source quiescence, sealed proof, receipt
and effect transfer, target validation, exclusive publication and restart
after every cut. Model stale routers and irreversible publication. A go
decision requires a separate authority review and implementation package.
Keep automated migration disabled.
