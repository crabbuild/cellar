<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Compute and sandbox autoscaling across AWS, GCP and Azure

Purpose: Specify the capacity calculation, node lifecycle, cloud mutations and recovery rules for elastic Cellar sandbox runners serving Crab Actions.

[Deployment design](README.md) · [Implementation and qualification](implementation.md)

**Proposed contract.** A pool supplies machines for one immutable execution
profile. Cellar places sandbox children on eligible runners. The controller
changes pool size. An application can run with a fixed pool while the cloud
controller is disabled.

## Two decisions on different timescales

| Decision | Input | Authority | Result |
| --- | --- | --- | --- |
| Can this attempt start now? | Durable application permit, current child identity, class, live peer sample and local budget | Cellar placement followed by atomic admission on the executing host | One admitted child, proven refusal, or an unresolved outcome |
| How many machines should this pool have? | Eligible backlog, occupied slots, healthy inventory, pending launches, policy and quotas | A single authorized pool controller | A bounded target or a recorded reason to hold |

Keep the [existing placement rules](../../../crates/cellar-container/allocations.md#place-new-children-by-capacity).
A full owner remains reachable for observation and cleanup. A capacity sample
cannot reserve a slot, authorize a command or move an existing generation.
Retries after proven refusal use a bounded delay and the original queue
deadline. Lost responses go through reconciliation.

## Inputs and ownership

Key a pool by deployment ID, provider scope, immutable group identity,
profile digest and revision. Use one class per profile in the initial
implementation. Different sizes cannot compete for the same advertised slot.
Each input includes its source incarnation, sequence and observation time.
Reject out-of-order updates and invalidate observations after their freshness
budget. Use controller receipt time to bound freshness across clock domains.

| Record | Producer | Required contents |
| --- | --- | --- |
| Demand snapshot | Authenticated application admission owner | Pool, shard, ownership epoch, snapshot revision, count of runnable attempts, oldest eligible age, occupied or unresolved reservations and snapshot expiry |
| Runner sample | Cellar node | Node incarnation, cloud instance identity, class digest, lease and pressure state, total slots, reservations, advertised free slots, drain state and recovery obligations |
| Group inventory | Provider adapter | Group incarnation, template, configured target, instance IDs and boot identities, zones, pending changes, protection state, quota observations and observation deadline |
| Decision and receipt | Controller | Input revisions, policy digest, writer epoch, operation ID, prior and desired state, selected instance if any, submission status, provider references, result and next observation time |

A Crab attempt contributes to exactly one demand state. Derive counts from
the durable permit and queue records in the same snapshot. Eligible work has
passed workflow dependencies, trust policy and repository concurrency limits.
Exclude cancelled work, expired requests, blocked dependencies and jobs
waiting solely for permission. Reserve admission independently of machine
availability so an empty pool can report demand.

Partition demand by bounded application shards. Accept one current owner for
each expected shard. A complete revision replaces the prior snapshot. Duplicate
delivery never increments a counter. Do not count a runner reservation again
when it already appears in the application's occupied count. Require agreement
on permit identities during reconciliation. With gaps, stale inventory or a
conflicting owner, freeze destructive actions and refresh before resizing.

For scale, export aggregates in steady state and reconcile discrepancies
through bounded pages of opaque attempt IDs under a pinned revision. Restart
a scan if the revision changes. Rate-limit refreshes, bound the number of
outstanding pages and leave the pool unchanged on exhaustion. Keep names,
commands and job content out of this interface.

## Capacity calculation

A slot represents one job of the configured shape, including its helper costs.
For each resource, subtract measured host, controller, engine and recovery
reserves before division. Include output buffering and disk space for checkout
and cleanup. Reject a profile that cannot fit a single job.

```text
S = min(class_limit, host_instance_limit,
        floor(allocatable_cpu / job_cpu),
        floor(allocatable_memory / job_memory),
        floor(allocatable_scratch / job_scratch),
        floor(allocatable_pids / job_pids))
```

Use positive integer units and checked arithmetic. Profile limits must be
enforced locally even when a sample overstates capacity. The current
[host accounting](../../../crates/cellar/containers/capacity.rs) covers instance
and memory reservations. Add enforceable CPU, process and workspace admission
before qualifying the full formula.

For a complete snapshot, use the following inputs.

| Symbol | Meaning |
| --- | --- |
| `Q` | Eligible queued attempts assigned to this pool, without a committed slot charge |
| `O` | Charged slots from dispatch through confirmed release, including uncertain starts, retained cleanup and healthy in-flight work |
| `W` | Spare slots requested for the target queue latency |
| `T` | Current provider desired node count, including launches already requested |
| `R` | Healthy, ready, compatible, non-draining nodes |
| `P` | Distinct, compatible booting nodes and requested but unmaterialized launches within the startup deadline |
| `L, U` | Minimum and effective maximum nodes, with `U` capped by policy, quota and spend guardrails |

For each observation interval, reconcile any unfinished mutation before
issuing another. An example decision procedure follows.

```text
required = ceil((O + Q + W) / S)
target   = clamp(required, L, U)
deficit  = max(0, target - (R + P))
growth   = min(deficit, max(0, target - T), growth_step)
```

* If `growth > 0`, request the absolute count `T + growth`. A pending
  launch reduces the deficit but supplies no admission capacity.
* If `T` already covers demand while `R + P` falls short, investigate
  startup failures, health replacement, pressure, drains or incompatible
  machines. Reconcile the affected instances before requesting replacements.
  Never repeatedly add the same deficit to the group.
* If `required > U`, surface saturation, queued age and the limiting budget.
  Continue fair admission within the cap. Reject excess demand at a declared
  queue limit or deadline. Do not bypass cost limits or lower isolation.
* If `target < T`, use the [retirement protocol](#planned-scale-in). A lower
  target alone cannot authorize removal. If `U < L` or the effective cap
  falls below occupied capacity, alert and freeze unsafe reductions.

For the first managed profile keep at least one compatible successor available.
Scale-to-zero requires an independently available demand source, a tested wake
path and proof that the final runner can leave without stranding ownership.
Leave it disabled until those conditions are qualified.

### Worked burst and contraction

A fixture has 12 allocatable CPUs, 56 GiB of available memory, 140 GiB of
scratch and at least 1,536 available PIDs. Each job costs 2 CPUs, 8 GiB,
20 GiB and 256 PIDs, inclusive of per-job overhead. With both instance limits
at least six, `S = min(6, 7, 7, 6) = 6`.

Assume `L = 2`, `U = 20`, `W = 2` and a growth step of three nodes.
These are test inputs, not throughput measurements.

| Observation | O | Q | T | R | P | Target | Action |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Burst | 10 | 18 | 2 | 2 | 0 | 5 | Request five total nodes |
| Response confirmed, three booting | 10 | 18 | 5 | 2 | 3 | 5 | Hold. Dispatch only into confirmed free slots |
| All ready, queue admitted | 28 | 0 | 5 | 5 | 0 | 5 | Hold |
| Work complete and cleanup confirmed | 0 | 0 | 5 | 5 | 0 | 2 | After the idle window, drain one eligible node and reobserve |
| Independent quota case | 12 | 120 | 20 | 20 | 0 | 20 | Required count is 23. Report saturation and admit fairly |

Tune spare capacity using measured arrival bursts, job duration, initialization
latency and the queue wait objective. Publish the observation period, stale
sample threshold, startup deadline, idle window and maximum changes per period
in the resolved plan. Use jittered backoff on transient reads. A failed read
never means zero demand.

For a first simulation, sample every 15 seconds, expire input after three
missed intervals, allow five minutes for enrollment and require ten minutes
of continuous idle surplus before retiring one runner. Reset the idle timer
after a mutation, missing sample or renewed demand. Bound growth to one
step per interval. Replace these test values with measured policy before
enabling cloud writes.

## Controller and provider contract

Run the controller outside elastic groups. A proposed durable pool record
lives on the stable fleet under a single owner. Pure policy consumes immutable
snapshots and returns decisions. Execution-domain adapters perform bounded I/O
and deliver typed completions. Use supplied clocks, cancellation and joined
shutdown. Keep cloud SDKs and wall-clock reads out of `cellar-logic`.

| Proposed operation | Contract |
| --- | --- |
| `capabilities(scope)` | Report supported group type, immutable identity checks, protection, concurrency preconditions, target limits, request tokens and exact termination semantics. |
| `inspect(pool, cursor)` | Read all bounded inventory pages and pending operations against a consistent identity. Incomplete listings cannot prove absence. |
| `grow(pool, expected, absolute_target, operation)` | Validate the observed group, template, expected target and writer authority before increasing capacity. Never use a blind relative increment. |
| `retire(instance, drain_proof, operation)` | Remove only the verified incarnation after successful drain. Account for the provider's desired-count change exactly once. |
| `reconcile(original)` | Read original operation status and actual resources without issuing a new mutation. Return applied, proven refusal, pending or unknown. |

### Writer authority and lost replies

1. Read the current pool record with revision checks. Persist the observation
   digest, expected state, action, immutable operation ID, deadline and writer
   epoch through the required durability gate before dispatch.
2. Recheck authority immediately before the effect. Serialize mutations for
   the pool. Record submission intent before entering provider I/O. Persist
   provider request and operation references as available.
3. Separate acceptance from convergence. Reconcile through provider operation
   status and inventory, then verify enrollment or exact resource retirement.
   Return success only after committing that evidence.
4. A timeout, crash after intent, lease loss or missing receipt leaves possible
   submission. Observe the original ID, target and resource. A matching count
   alone cannot prove authorship or exclude a delayed request. Never replay
   a mutation on a transport retry or silently forget an unresolved operation.
5. A proven pre-effect refusal may admit a fresh decision after reobservation.
   Throttling, quota exhaustion, identity mismatch and policy rejection have
   distinct outcomes. Reconcile ambiguous responses even when an SDK would
   normally retry them automatically.

A Cellar lease cannot revoke a cloud request already accepted. Use a provider
precondition where available. Otherwise require an exclusive mutation path
with independent writer revocation and a durable operation journal. For the
first release, fence the old writer's infrastructure access and resolve all
potentially delayed effects before arming a successor. If that proof is
unavailable, keep mutation disabled and continue fixed-capacity execution
where ownership and isolation remain valid.

### Cloud operations

Pin the SDK/API version, permissions and group mode in each adapter test.
The following mappings give starting points for qualification.

| Cloud | Growth and observation | Retirement and special cases |
| --- | --- | --- |
| AWS | Read the Auto Scaling group ARN, launch template, desired count, activities and member IDs. Use [SetDesiredCapacity](https://docs.aws.amazon.com/autoscaling/ec2/APIReference/API_SetDesiredCapacity.html) with one instance per capacity unit. | [TerminateInstanceInAutoScalingGroup](https://docs.aws.amazon.com/autoscaling/ec2/APIReference/API_TerminateInstanceInAutoScalingGroup.html) with decrement can trigger zone rebalancing. Protect occupied instances and qualify collateral replacement. [Lifecycle hooks](https://docs.aws.amazon.com/autoscaling/ec2/userguide/lifecycle-hooks.html) provide finite time only. |
| GCP | Read the regional manager identity and template. [Resize](https://docs.cloud.google.com/compute/docs/reference/rest/v1/regionInstanceGroupManagers/resize) with the original request ID where supported. Check the operation and every managed instance action. | [Delete selected instances](https://docs.cloud.google.com/compute/docs/reference/rest/v1/regionInstanceGroupManagers/deleteInstances) reduces target size. Verify the instance URL still denotes the captured numeric identity. Operation completion can precede VM removal. |
| Azure | Pin a supported VM Scale Set mode, model and instance identity. [Update capacity](https://learn.microsoft.com/en-us/rest/api/compute/virtual-machine-scale-sets/update?view=rest-compute-2025-04-01) under an ETag precondition where supported. Observe long-running operations and instance views. | [Delete specific instances](https://learn.microsoft.com/en-us/rest/api/compute/virtual-machine-scale-sets/delete-instances?view=rest-compute-2025-04-01) and verify resulting capacity. Revalidate VM identity independently of a reused index. [Termination notifications](https://learn.microsoft.com/en-us/azure/virtual-machine-scale-sets/virtual-machine-scale-sets-terminate-notification) can expire. |

A name lookup followed by a delete can race with replacement. Require proof
that the target cannot be rebound during submission. If the selected provider
mode cannot guarantee safe removal or exclude an unapproved second victim,
disable automated shrink for that pool. Never follow an exact delete with a
generic scale-down to compensate for a stale target observation.

## Planned scale-in

```mermaid
stateDiagram-v2
    [*] --> Booting
    Booting --> Ready: enrollment and policy verified
    Booting --> Quarantined: identity or policy failure
    Ready --> Draining: persist intent and close admission
    Draining --> Ready: explicit abort before handoff and fresh checks
    Draining --> HandedOff: cleanup and successor proof
    HandedOff --> Removing: revalidate exact instance
    Removing --> Retired: confirmed absence and target observed
    Removing --> Uncertain: lost response
    Uncertain --> Retired: original operation reconciled
    Ready --> Lost: unexpected termination
    Draining --> Lost: interrupted handoff
    Lost --> Recovering: fence and inspect retained evidence
```

1. Require fresh, complete demand and inventory, no unresolved pool operation,
   no eligible backlog, no pending launches and a sustained surplus. Select
   at most one idle runner per decision. Preserve minimum capacity, zone
   policy and enough compatible successor capacity after removal.
2. Persist the candidate's instance and node incarnation. Atomically block
   local starts before withdrawing its advertised slots. Resolve racing
   admissions under the same guard. Continue existing observation, cancellation
   and cleanup. Recheck demand before committing to handoff.
3. Prove zero pending submissions, live processes, collectors, unacknowledged
   output, uncertain reservations and unresolved local cleanup. Confirm
   retained erasure and recovery obligations are either complete or durably
   assigned to a qualified successor with access to the required evidence.
4. Use [Handoff and the full stop report](../../17-operations.md#graceful-removal-or-restart).
   Require successor acknowledgement and closed local durability. Preserve
   the original root if proof is incomplete. Never remove the last required
   follower, recovery witness or compatible cleanup host.
5. Persist the report and identity in a single-use drain proof. Recheck pool
   generation, instance, authority and floor, then request exact removal.
   Reconcile both absence and the resulting group target before selecting
   another victim. Retain the operation receipt across controller restart.

A failed or timed-out drain leaves the instance protected and raises an
operator alert. After handoff, additional demand goes to healthy nodes or a
new launch. Reopening a handed-off incarnation requires normal enrollment
and recovery.

## Unplanned loss and degraded operation

| Event | Required behavior |
| --- | --- |
| Preemption, host failure or missed termination notice | Withdraw stale capacity. Use ordinary Cellar fencing and recovery. Preserve unresolved charges and distinguish proven termination from lost evidence. |
| Controller or cloud API outage | Continue safe work on current capacity. Bound the queue, serve observations and block new cloud mutations until reconciliation. |
| Storage or peer partition | Refuse operations missing required authority or durability proof. Preserve pending receipts. An expired lease cannot prove deletion or successful exit. |
| Bad image or failed enrollment | Advertise zero slots, quarantine the incarnation, bound replacement attempts and stop a failing rollout. |
| Pending cancellation and replacement | Apply cancellation to the original execution and generation. A stale response cannot affect the replacement. |
| Unknown job exit or lost output | Crab records infrastructure failure and blocks a successful check. A user-authorized rerun gets a new attempt. Keep retirement work independent. |

On-call operators need a read-only view of the last complete observation,
target and reason, protected instances, active controller epoch, unresolved
operation IDs, oldest cleanup and the next safe action. A pause switch stops
new cloud mutations while preserving inventory, collection, recovery and
cleanup. Never clear a journal or delete a node root to reset an alarm.
