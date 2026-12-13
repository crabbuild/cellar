<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Phased implementation plan for cloud-neutral Cellar deployment

Purpose: Sequence a Crab Actions pilot, reusable compute contracts, and independent AWS, GCP and Azure sandbox autoscaling qualification.

[Deployment design](README.md) · [Autoscaling contract](autoscaling.md) · [Design library](../README.md)

**Proposed work.** Every phase below is open. The gates are acceptance
criteria for future builds. No implementation, live cloud run or performance
claim follows from publishing this plan.

## Delivery order

The first useful milestone is one private Crab job on a fixed Linux pool.
Prove safe execution before granting a controller permission to change VM
counts. Use AWS for the first managed pool, then repeat the same qualification
on GCP and Azure. Keep the portable contract open to corrections from all
three implementations.

| Phase | Prerequisite | Accountable component | Exit artifact |
| --- | --- | --- | --- |
| P0 | None | Cellar SDK and Crab integration | Pinned compatibility report and release blockers |
| P1 | P0 | Deployment tooling and native runtime | Reproducible fixed Linux fleet and validated binding plan |
| P2 | P1 | Crab Actions and Cellar sandbox | One captured commit through logs, result and cleanup |
| P3 | P1 and P2 | Compute policy and controller | Deterministic simulation, fault suite and read-only demand report |
| P4 | P3 | AWS adapter and operations | Isolated EC2 pilot and first managed-pool evidence |
| P5 | P4 contract review | GCP adapter and operations | Independent Compute Engine evidence |
| P6 | P4 contract review | Azure adapter and operations | Independent VM Scale Set evidence |
| P7 | P4, P5 and P6 | Release engineering and Crab owners | Comparative qualification, rollback drill and published support matrix |

P5 and P6 can proceed independently once the first cloud has exposed the
common contract gaps. A failing profile remains disabled even if another
profile passes.

## P0 — establish the executable baseline

1. Record the [source comparison](README.md#source-baseline-and-gaps).
   Resolve a published, compatible host and `cellar-container` pair against
   Crab's lockfile. Check package names, feature selections and the actual
   compiled class registration. Build a fixture outside the application first.
2. Exercise a native child with managed commands enabled. Require submit,
   observe, read, acknowledge and cancel. Prove that the ordinary executor
   rejects that profile and that a duplicate command ID cannot start a
   second process. Capture output before exit across two root invocations.
3. Check the current role and placement code, [engine configuration](../../../crates/cellar/containers/mod.rs),
   [network runtime validation](../../../crates/cellar/containers/network/mod.rs)
   and [capacity accounting](../../../crates/cellar/containers/capacity.rs).
   Record which isolation, role, routing and teardown checks need upstream work.
4. Pin the private pilot's architecture, runtime versions, image hashes,
   security policy, supported regions, budget ceilings and acceptance targets.
   Include a test for incompatible dependency resolution.

**Gate.** Produce a capability report for the exact binary. If a generic
primitive is missing, implement and release it in Cellar before Crab consumes
it. Never simulate long jobs by keeping an SDK request alive indefinitely.

## P1 — deploy a fixed fleet

1. Define a version-1 requirements schema, typed inventory, planner and
   redacted resolved plan. Store shared dependencies in the workspace. Keep
   environment parsing at the CLI boundary. Validate the
   [sample fragments](README.md#deployment-inputs) as fixtures. Reject
   mismatched regions, reused node roots, unsupported resources and privilege
   expansion before provisioning.
2. Build a reproducible runner image and startup service. Verify the package,
   archive, runtime and policy at startup. Separate privileged bootstrap,
   runtime identity and job privileges. Exercise enrollment, certificate
   rotation, revocation, duplicate identity and stale template rejection.
3. Start stable application nodes and two dedicated runners on existing Linux
   machines. Add execution-only placement and class eligibility checks where
   required. Prove serving nodes never open an engine and runners never acquire
   repository authority or indispensable application recovery duties.
4. Extend local admission and enforcement for CPU, scratch and PIDs. Race
   simultaneous starts against one remaining slot. Keep final admission local
   and preserve the cleanup path at full utilization.
5. Qualify offline `runsc` first. Implement and test a compatible restricted
   checkout route in a separate profile. Check effective network, identity,
   process, disk, memory and filesystem isolation from the job's perspective.

**Gate.** A fixed pool executes bounded commands, refuses unsafe profiles
before effects and reconciles lost startup replies without duplicates.
Exercise healthy handoff, forced loss and recovery refusal when evidence is
missing. Keep this mode available as the fallback during cloud development.

## P2 — integrate one Crab workflow

Crab owns this phase in its own repository. Update its
[runner proposal](https://github.com/crabbuild/crab/blob/6b6fca8d1a17753841b2cdd9e61b4bf5c7350d5b/crab/docs/architecture/crab-actions-runner.md)
with the selected release and test evidence. Keep reusable mechanisms in Cellar.

1. Add private runner startup and shared registration to the existing
   `crab-server` composition. Register the execution class, namespace, archive
   and profile digest on all required hosts. Gate manual dispatch behind an
   operator-controlled test repository allowlist.
2. Implement a minimal manual shell workflow and durable ActionRun. Reserve
   source roots and attempt permits, use the existing transactional outbox and
   alarm pattern, and derive the child identity from the attempt. No direct
   Docker operations, cloud calls or alternative placement leases in Crab.
3. Run the job driver for longer than a normal request. Stream both channels
   through bounded reads. Commit redacted chunks and their manifest receipts,
   then acknowledge. Exercise a lost reply after chunk commit and verify a
   single visible sequence.
4. Bind publication to the captured commit, workflow digest, attempt and
   execution provider. Keep existing GitHub results distinct. Cancel before
   submit, while running and after exit before publication. Verify retirement
   and permit release independently of job status.
5. Add two repositories, one noisy and one small, and a dependent two-job
   workflow. Validate fair admission, an enforced repository ceiling and the
   exclusion of dependency-blocked jobs from demand.

**Gate.** A retained job produces incremental logs and one correct check.
A new branch head, duplicate event, output loss, cancellation, runner crash
or stale callback cannot forge success. No descendants or leaked grants
survive confirmed retirement. A forced rerun receives a new attempt.

## P3 — implement capacity and reconciliation

| Proposed location | First deliverable |
| --- | --- |
| `crates/cellar-logic/` | Pure snapshot validation and capacity decisions with no dependencies, async tasks, I/O or cloud types |
| `crates/cellar-infra/` | Typed profiles, node identities, operation results, provider interfaces, bounded observation and conformance fixtures |
| `crates/cellar-controller/` | Stable pool records, durable effect submission, exclusive writer admission, drain coordination, metrics and pause controls |
| `crates/cellar/` and `crates/cellar-container/` | Native class eligibility, slot and cleanup observations, local drain admission and exact retirement evidence |
| `tools/` and `deploy/` | Deterministic simulator, isolated qualification runner, shared module inputs and redacted evidence collection |

These are proposed ownership boundaries. Reuse the existing execution domains
and authenticated routing. Keep provider SDKs optional and outside the core.
Introduce a separate crate only when it owns a contract or deployment unit.

1. Implement the [worked example](autoscaling.md#worked-burst-and-contraction)
   as table-driven tests. Cover rounding, zero denominators, integer overflow,
   stale and partial snapshots, quota reductions, scale oscillation and a
   duplicate shard after failover. Check that pending nodes never admit jobs.
2. Build a deterministic fake group with delayed completion, repeated events,
   accepted requests with lost responses, replacement under the same name,
   pagination failures and interrupted drains. Inject crashes before and
   after each durable transition and each external submission.
3. Prove exclusive writer recovery. Exercise an old writer resuming after a
   new epoch and delayed provider effects after cancellation. Keep mutations
   paused on unresolved authority. Check shutdown cancels and joins all work.
4. Run read-only decisions against the P2 fleet and compare recommended
   capacity with actual queue wait, observed fit, engine refusal and occupied
   reservations. Audit every discrepancy before enabling provider writes.

**Gate.** Replaying identical inputs yields identical decisions. No test
exceeds the configured growth step, replays an uncertain mutation, removes a
busy or replacement instance, or loses an unresolved receipt on restart.

## P4 through P6 — deliver cloud adapters

Create one optional adapter and one infrastructure module per provider.
Run each in an isolated account, project or subscription. Apply identical
release artifacts, a common application manifest and distinct environment
inventories. Record architectural or image differences explicitly.

| Phase | Proposed module and adapter | Provider-specific work and destructive test |
| --- | --- | --- |
| P4 AWS | `deploy/aws/`, `cellar-aws` | Bind VPC, EC2 template, Auto Scaling group, IAM roles, ECR, EBS and S3. Exercise an ambiguous capacity change, zone rebalance, protected occupied node and expired lifecycle hook. Verify exact termination and desired count. |
| P5 GCP | `deploy/gcp/`, `cellar-gcp` | Bind VPC, instance template, regional managed instance group, service accounts, Artifact Registry, disks and GCS. Test generation conflicts, delayed instance actions after operation completion, repaired VM identity and exact deletion. |
| P6 Azure | `deploy/azure/`, `cellar-azure` | Bind VNet, scale set model, managed identities, registry, disks and Blob account/container. Test ETag conflict, metadata naming, pagination, reused VM index, notification expiry and long-running operation recovery. |

For each provider, deliver the following increments in order.

1. **Provision and inspect.** Plan a new deployment and adoption of an
   existing dedicated pool. Require a second plan without unexpected drift.
   Show scoped permissions, machine template, network access, cost cap,
   recovery data retention and the sole writer for desired count.
2. **Qualify storage and serving.** Exercise real host credentials, renewal,
   conditional create and update races, ambiguous writes, paginated listings,
   ranged reads and restore after node loss. Prove durable receipt recovery
   and a new write after takeover. Demonstrate that incomplete recovery blocks
   admission. Keep controllers in observation mode.
3. **Enable growth.** Start with the minimum fixed capacity and a bounded
   maximum. Introduce a burst, delay enrollment, inject quota denial, lose a
   mutation response and restart the controller. Inspect the original operation
   through convergence. Measure cold and warm startup separately.
4. **Enable retirement separately.** Demonstrate protection against concurrent
   start, capacity drift, stale identity and incidental second-victim removal.
   Exercise a failed handoff, an interrupted cloud call and sudden VM loss.
   Require a complete [drain proof](autoscaling.md#planned-scale-in) for each
   voluntary removal.
5. **Canary and reverse.** Run the same P2 fixture, roll the image under
   load, pause writes, revert new admission to the previous compatible
   revision and finish old cleanup. Verify no unexpected capacity on either
   side of the rollout. Retain protected volumes and receipts during teardown.

**Per-cloud gate.** Publish separate results for fixed deployment, managed
growth and managed shrink. A provider unable to guarantee exact retirement
can qualify for growth only. Its operations guide must explain how to stop
growth at the cap and complete operator-controlled retirement safely.

## P7 — compare and release

### Qualification workload

The following initial fixture sizes are proposed test inputs. Before running
a trial, sign off a queue wait objective, maximum startup and cleanup times,
foreground latency budget, spend ceiling and success criteria for that
environment. A missing threshold blocks a performance claim.

| Campaign | Proposed input | Evidence required |
| --- | --- | --- |
| Baseline | Two fixed runners, one manual job followed by concurrent jobs from two repositories | Exact SHA, first log arrival before exit, checks, per-attempt resource use and clean retirement |
| Burst | Replay the six-slot example with 10 occupied and 18 newly eligible jobs, then drain. Repeat with a capped pool | Time series of decision inputs, provider target, ready count, admissions, queue age and saturation |
| Sustained load | Open-loop arrivals at 50%, 80% and 120% of measured baseline service rate, then a two-hour soak within budget | Offered and completed rates, p50/p95/p99 queue and launch latency, backlog recovery, rejected and unknown attempts, API latency |
| Faults | One cut per trial at intent, submission, enrollment, process start, log commit, cancellation, handoff and removal | Original identity and receipt ledger, authoritative exit or explicit unknown, no unintended replay, retained cleanup |
| Isolation | Missing runtime, denied service, exhausted limits, shared-cache scope change, credential rotation and invalid enrollment | Refusal or contained failure, no credential disclosure, no cross-repository access or unbounded resource use |
| Recovery | Controller replacement, runner loss, peer partition, object-store outage and a zone-loss exercise | Fencing, live recovery or explicit blocked state, exact result after restore, no missing acknowledged writes |
| Economics | Same workload with a cold pool and with prewarmed capacity | Billed VM time, idle time, storage, requests, image transfers, network charges and cost per successful job including failed attempts |

Use a disposable fixture and stop new load at the spend boundary. Include all
attempts, failed runs and censored waits. Never infer production throughput
from the local [fleet cleanup campaign](../../../crates/cellar-container/fleet-qualification.md),
which used a protocol peer. Record each provider's actual failure domains.

### Validation ownership

Start from the [child execution tests](../../../crates/cellar-container/tests/child_execution.rs),
[named allocation recovery](../../../crates/cellar-container/tests/named_allocations.rs)
and [fleet harness](../../../crates/cellar-container/tests/sandbox_fleet.rs).
Add controller and live-provider suites as separately named targets with
explicit credentials and cost limits. A disabled or empty selection supplies
no evidence.

These existing commands are starting points for future runtime changes.
Select feature modes and serial execution from the candidate's CI policy.

```sh
cargo nextest run --locked -p cellar-container --test child_execution --test named_allocations --test sandbox_fleet --test-threads=1
cargo clippy --locked -p cellar-container --all-targets
python3 tools/check_native_dependencies.py
python3 tools/docs/check.py
```

For each new adapter, run the identical contract suite against its simulator
and a live isolated group. Verify optional features build independently and
leave the native host dependency graph unchanged when disabled. Crab owns
its end-to-end API, workflow, Git, cancellation and required-check tests.

### Release decision

Publish a dated evidence record per provider and capability. Include source
SHAs, locked versions, target architecture, image and policy digests, redacted
plan, regions and zones, group mode, effective quotas, fault timeline, raw
samples, thresholds, operation receipts, teardown report and unresolved risks.
Keep credentials, sensitive job output and live fleet identifiers out of the
repository.

| Capability | AWS | GCP | Azure |
| --- | --- | --- | --- |
| Fixed deployment and durable restore | Open | Open | Open |
| Isolated managed Crab execution | Open | Open | Open |
| Automatic growth and controller recovery | Open | Open | Open |
| Safe automatic shrink and unexpected loss | Open | Open | Open |
| Sustained workload, cost and rollback | Open | Open | Open |

Require zero unauthorized starts, duplicate effects from controller replay,
false successful checks, unintended removals and silent loss of acknowledged
state. Every uncertain operation must remain visible through resolution.
At the end of a clean campaign require zero unexplained resources or permit
leaks. Record deliberately blocked recovery tests separately and prove
recovery or safe decommissioning before releasing their infrastructure.

Release only the profiles that meet these criteria and the agreed operating
envelope. A failed canary stops promotion. Pause controller writes, stop new
admission to the affected profile, retain observation and cleanup, and follow
the [rollback procedure](README.md#operational-boundaries). Full three-cloud
portability requires the same Crab workflow to pass on all three providers.
