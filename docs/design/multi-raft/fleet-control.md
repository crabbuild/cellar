<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Fleet control and recovery at scale

Purpose: Repair replicas and finish removals while keeping every fence and unresolved operation intact during a second failure.

Status: **Proposed** · [Scale profile](fleet-scale.md) · [Operator procedures](quorum-operations.md) · [Existing operations](fleet-operations.md)

## Reconcile desired and observed state

```mermaid
flowchart LR
    H["Foca hints"] --> Q["Bounded inspection queue"]
    C["Catalog and range roots"] --> P["Compare policy with verified state"]
    Q --> O["Fresh group and host observations"]
    O --> P
    P --> A["Admit one exact action"]
    A --> E["Raft group or platform owner"]
    E --> J["Journal receipt or unknown result"]
    J --> C
```

Use one active controller with a standby. Serialize admission through the
conditional catalog head. Bind each action to a controller generation, operation
ID, request digest, expected revision, policy and exact target. A replacement
claims a new generation, reconciles entered actions and retries the same
unknown requests before planning more work.

An old controller cannot admit new actions. An already dispatched action
can still complete. Require idempotent platform requests keyed by operation
and exact boot, durable receipts and existing group permit sequences.
Reject stale execution at the receiver. Leadership expiry releases no debt.

| Priority | Trigger | Action |
| --- | --- | --- |
| First | Pending stop, isolation, unknown reply, joint membership or sealed range | Resolve receipts or continue the authorized operation. Preserve holds and fences |
| Second | Lost majority or correlated failures | Freeze conflicting work and escalate to the operator. No automatic disaster restore |
| Third | One isolated host, lagging learner or under-replication | Confirm actual quorum, capacity and isolation. Resume authorized repair |
| Fourth | Disk pressure, archive lag, missing capacity or placement drift | Protect retention, restore headroom, defer risky movement |
| Last | Load skew or uneven leadership | Move eligible leaders first, then replicas only if policy permits |

Coalesce by group history or exact boot. Page the journal and reverse index.
Sweep without hints. Track cursor age, pending work and blocking reasons.
If an evidence provider closes, retain reservations and retry with backoff,
fresh catalog state and new evidence. Local shutdown still stops the worker.
Missing evidence leaves health unknown.

### Keep the inventory current

Use one-second passes with jitter. Reserve 256 live group summaries per pass
for coverage, independent of the 128 work items for targeted inspection.
Scanning 8,192 groups takes 32 nominal passes. Require a complete sweep within
45 seconds under healthy load. Flag stale or missing observations even when
the cursor advances. A summary cannot authorize an action.

Reserve 32 of the 128 work items for unknown actions. Age waiting work
within a priority. Cap elective changes at one per group per ten minutes
and require a sustained improvement across three samples. Revalidate boot,
group, policy and physical evidence at admission.

## Decide when to repair

The [detector](../../../crates/cellule/durability/raft/fleet_catalog/resources/execution/service/detection.rs)
schedules up to four active boots per round and reserves two slots for its sweep.
Reuse the verified roster only for the same catalog, observer and node root. Inactive boots count toward the witness threshold.
Age hints on the observer’s clock. They only prioritize probes. Isolation may need an extra round.

The [worker](../../../crates/cellule/durability/raft/fleet_catalog/resources/execution/service/recovery.rs)
requires one unavailable boot, three consecutive direct failures and no
other fresh suspicion for new automatic isolation intent. Repeated direct failures
on two active boots, or one alongside an isolation intent, raise a
[catalog hold](../../../crates/cellule/durability/raft/fleet_catalog/automation_hold.rs).

It blocks new automatic isolation, drains, maintenance and elective placement
across controller restarts. Existing obligations continue. After
[operator review](quorum-operations.md#management-api-cli-and-console), require
five uninterrupted minutes of clean checks covering every active peer.
A new overlap requires fresh review.

- Above 64 enrollments, require [direct failures](../../../crates/cellule/durability/raft/fleet_catalog/resources/execution/service/witness.rs) from another active host and zone for 30 seconds after local grace. Smaller fleets can enable `FleetFailureRecoveryPlatform::require_cross_zone_witness`.
- Set distinct zone labels. Upgrade controllers last. The [inspection RPC](../../../crates/cellule/durability/raft/node_inspection_transport.rs) binds both boots. Refusals, successful probes and gaps over five seconds break the streak.
- Check `witness_target`, `witness_boot`, `witness_failures` and `witness_age_ms`. [Discovery-only renewals](discovery-scale.md#protect-recovery-during-renewals) preserve probe authority. Existing isolation resumes from the catalog.

Run observation and proposal automatically. Default to explicit operator
approval for isolation, permanent replacement, stop and removal. A fleet
may delegate isolated single-host repair through a scoped, audited policy
with a platform authority and resource limits. Disaster recovery always
requires explicit approval of the selected archive and possible loss.

| State | Evidence and next action |
| --- | --- |
| Suspected | Foca down, failed RPC or missing heartbeat. Schedule direct checks. Retain traffic, reservations and votes |
| Unreachable | Three failed probe rounds over at least 30 seconds from two independent hosts in different zones. Check local scheduler health and catalog freshness |
| Investigating | Obtain platform status, current boot, affected histories and fresh quorum evidence. A responding authorized owner clears suspicion before isolation admission |
| Isolation pending | Persist exact intent before platform dispatch. Resolve a lost reply with the same ID. No automatic cancellation or substitution |
| Isolated | Verify platform proof that this exact boot and storage cannot resume writes. Block its routes and future boot claims. Admit only authorized replacement work |
| Repairing | For each affected group add a fresh learner, transfer and catch up, then commit joint and final configurations. Resume from actual log state |
| Settled | Confirm three eligible voters, physical coverage and terminal receipts. Keep old identity claims permanently |

Treat a whole-zone signal, two suspect voters in a group, or at least 1%
of the fleet newly unreachable in one minute as correlated failure. Suppress
new automatic isolation, drains and balancing. Continue safe reconciliation
of dispatched actions. Require operator review and a clean five-minute window
before resuming automation. These thresholds are proposed regional defaults.

A platform adapter must cover every scheduler, restart path and storage
attachment. Verify the signed result against a separately trusted authority,
the boot, disk, engine, action and request. If the platform cannot guarantee
isolation, leave the incident blocked. A timeout or operator assertion never
substitutes for the platform receipt.

## Finish removal with fresh evidence

The [terminal pass](../../../crates/cellule/durability/raft/fleet_catalog/finalization/refresh.rs)
checks a pinned enrollment map and groups work across pages by physical host.
Each [request](../../../crates/cellule/durability/raft/fleet_inspection_transport.rs) carries up to 32 checks for one boot.
All 24,576 observations for 8,192 live groups must meet the [60-second limit](../../../crates/cellule/durability/raft/fleet_catalog/finalization/terminal.rs).
Qualification at that load remains open.

### Separate durable preparation from the final check

1. Pin the operation, disruption slot, catalog basis, namespace roots, exact
   histories, fixed business cuts and permit state. Walk the complete inventory
   both ways. Preserve all current archive replay and physical reconciliation
   requirements. Reject unresolved births and missing or duplicate records.
2. Build immutable candidate pages sorted by history and an inverted work list
   by survivor boot. Give each live group exactly three expected response
   slots. Check the coverage digest, page counts and exact keys. A prepared
   candidate alone never authorizes release.
3. After preparation, issue bounded parallel requests grouped by physical host.
   Include the operation, pinned basis, fresh attempt nonce, history, exact
   member, configuration and fixed cut. Each receiver performs the existing
   per-group checks. One host health check cannot stand in for group evidence.
4. Verify each response against its expected slot, authenticated boot,
   current group proof, configuration, fixed cut and age. Reject omitted,
   repeated, foreign or conflicting rows. Refuse conflicting permits or
   changed roots. Distinguish parked groups from missing groups and obtain
   fresh proof through their authorized wake path where required.
5. Reprobe survivors and check deadlines. Revalidate namespace head digests,
   the basis, local owner, disruption and oldest sample immediately
   before the conditional terminal write. Release the slot only with the
   confirmed terminal receipt. Reconcile an ambiguous commit by request ID.

### Bound the last pass

The [scheduler](../../../crates/cellule/durability/raft/fleet_catalog/finalization/refresh.rs) allows eight concurrent single reads with 16 MiB of free control memory.
With 1 GiB and 32 free request slots it allows 16 concurrent [batches](../../../crates/cellule/durability/raft/fleet_quorum_batch.rs)
of 32, one per physical host. Requests split at 128 KiB.
Each row needs its own ReadIndex. Missing, repeated or mismatched results
invalidate the batch.

| Budget | Initial target |
| --- | --- |
| Fresh group observations | Complete within 40 seconds, requiring at least 615 verified observations per second at 8,192 groups |
| Process checks and final commit | Reserve 20 seconds combined. Check any stricter age limit separately at its point of use |
| Sample age | Use the requesting controller's monotonic start time and reported sample age conservatively. Include queue and transport time. Never compare raw clocks between machines |
| Changes or expiry | Abort the attempt, retain the slot and rerun the fresh phase. Rebuild invalidated preparation. Never carry proof across controller restart |

Pause elective mutations while a terminal attempt is underway. Urgent
revocations take priority and invalidate the attempt. Measure retries under
normal head churn. If the proof cannot complete inside the window, block
removal and the scale release. The initial design excludes no live group.
Any future narrowing requires a separate proof covering every mutation path.

## Escalate a second loss

Suppose A is isolated while repairing group A, B, C. B then loses its
disk before a replacement becomes a voter. C alone cannot complete the move.
[Failure isolation](../../../crates/cellule/durability/raft/fleet_catalog/failure_recovery.rs)
requires terminal removal to clear the slot. For stable histories an operator
can authorize a recovery child while keeping the original evacuation rooted.

```mermaid
stateDiagram-v2
    Repair --> Blocked: A second loss breaks quorum
    Blocked --> Repair: Original quorum returns safely
    Blocked --> Escalated: Conditional takeover in the same slot
    Escalated --> Held: Archive and capacity verified
    Held --> Fenced: Permanent platform fence
    Fenced --> Restoring: Seed and publish replacements
    Restoring --> Reconciling: New majority proves activation
    Reconciling --> Complete: Original obligations settled
```

### Keep one owner throughout

Use [escalate_stable_recovery](../../../crates/cellule/fleet/management/raft/stable_recovery.rs)
with the evacuation ID, pinned directory and up to 64 affected groups. Require
confirmed isolation and idle movement. [Retirement](../../../crates/cellule/durability/raft/fleet_catalog/managed_recovery_retirement.rs)
restores the same evacuation atomically. Check `resumed_evacuation` before continuing.
Unsettled moves and joint changes remain blocked. The general incident design follows.

- First try to restore a temporarily unavailable original voter under its
  authorized identity. Never restart an isolated process or reuse a lost disk.
  If the original majority returns before irreversible action, revalidate
  and resume the exact prior operation.
- For permanent loss require explicit incident approval. Freeze conflicting
  admissions, account for in-flight topology work, and reconcile every
  unresolved external effect. Preserve the original irreversible intent even
  if its reply is unknown. Resolve or permanently contain every possible outcome.
- Compute the affected set from both membership configurations, learners,
  transfers, prior bindings, stopped owners, sealed parents and published
  children. Expand it to include other groups affected by host-wide fencing.
  If coverage cannot be established, stay blocked.
- For stable ranges use an incident-scoped stable recovery child. For a
  transition use its own recovery owner and exact phase. A joint change with
  no quorum needs an explicit ambiguity check covering every possible voter set.
  Never assume its last proposal committed or select a convenient configuration.
- Before fencing, prove the selected archive belongs to the authorized
  history and that every possible outcome admits the same recovery cut, or
  record a separately approved conservative loss boundary. Missing ownership
  proof blocks recovery even if the operator accepts data loss.
- Execute the [recovery procedure](quorum-operations.md#restore-many-groups).
  After the first permanent fence, resume forward only. A delayed old permit
  must be consumed or fenced by the old quorum when possible. Otherwise require
  permanent containment of the entire old history and rejection by its successor.
- Record a successor mapping per range. Reconcile old capacity against physical
  cleanup evidence. Retain unavailable storage charges and identity tombstones.
  Require original terminal removal, or its incident-scoped equivalent with
  fresh successor proofs, before clearing the parent slot.

Every issuing path, including restart, finalization, topology, repair and
recovery, must recognize this owner. Child completion advances the parent
atomically. It cannot free the slot. Keep completed request identities for
replay. A repeated or overlapping failure extends the incident through another
checked revision and invalidates conflicting unfinished plans.

### Conditions that block progress

No majority, no usable archive, an unverifiable fence or missing physical
evidence can still prevent recovery. Surface the affected ranges, missing
proof, owning operation and next permitted action. Preserve service on
unaffected groups. Never add a force-release command or synthesize a quorum.

## Decisions

| Choice | Reason | Alternative considered |
| --- | --- | --- |
| One incident with child operations | Preserve prior obligations through overlapping failures | Cancel a pending isolation |
| Full inventory plus parallel fresh pass | Keep complete coverage and the original expiry | Trust only the reverse index |
| Explicit isolation policy | Separate investigation from platform authority | Replace nodes after a gossip timeout |

## Code map

| Concern | Existing source |
| --- | --- |
| Slot and permanent isolation | [disruption.rs](../../../crates/cellule/durability/raft/fleet_catalog/disruption.rs), [isolation.rs](../../../crates/cellule/durability/raft/fleet_catalog/isolation.rs) |
| Admission and movement | [resources](../../../crates/cellule/durability/raft/fleet_catalog/resources/mod.rs), [membership](../../../crates/cellule/durability/raft/cell_groups/membership.rs) |
| Inventory and terminal receipts | [inventory.rs](../../../crates/cellule/durability/raft/fleet_catalog/namespaces/inventory.rs), [receipts.rs](../../../crates/cellule/durability/raft/fleet_catalog/finalization/receipts.rs) |
| Transition recovery | [transition_verify.rs](../../../crates/cellule/fleet/management/raft/transition_verify.rs) |
