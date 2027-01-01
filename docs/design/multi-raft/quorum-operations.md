<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Operating a Multi-Raft quorum fleet

Purpose: Let operators distinguish discovery faults from lost quorum, roll compatible releases and resume a large recovery after interruption.

Status: **Proposed** · [Existing CLI](../../23-cli-reference.md#manage-a-raft-fleet) · [Controller](fleet-control.md) · [Discovery](discovery-operations.md)

## Triage an incident

```mermaid
flowchart TD
    S["Check authoritative evidence"] --> T{"Trust current?"}
    T -->|Unknown| U["Restore catalog access and block new authority"]
    T -->|Yes| Q{"Majority verified?"}
    Q -->|Yes| D{"Discovery impaired?"}
    D -->|Yes| F["Use targeted lookup and diagnose Foca"]
    D -->|No| M["Check placement and archive coverage"]
    Q -->|Unknown| I["Inspect owners and network paths"]
    Q -->|Lost| R["Restore an original voter if safe"]
    R -->|Permanent loss| A["Escalate and review archive loss"]
```

If discovery says A is down while A, B and C still replicate, keep serving.
Inspect credentials and scheduling before touching placement. If B and C
lose their disks, A alone cannot acknowledge quorum writes, even if the
discovery roster is entirely green. Open the [recovery incident](fleet-control.md#escalate-a-second-loss).

## Management API, CLI and console

- Read [observations](../../../crates/cellule-admin/raft.rs) with metadata read access at `GET /api/v1/fleets/{fleet}/raft/discovery`.
- Use the Cell groups panel or [CLI](../../23-cli-reference.md#manage-a-raft-fleet) for status, members and diagnosis.
- With `fleet_discovery`, use **Change discovery mode**, `discovery set-mode` or `POST` to that observer's `/discovery/mode`.
  The audit records the local change. The supervisor checks the boot, generation, revision and policy.

Member pages show 1–128 local peers and the zero-based `partition`. Restart on observer or revision change.
The `remote_participants` gauge counts other partitions’ peers. Revocation and rollout span all `partitions`.
The console polls every three seconds while visible without waking parked groups.
Its five-second trust window includes request time. Compare the sampled leaf and trust bundle fingerprints with the issuer.

Check `cellule raft fleet status` or **Raft operations** for a durable `automation_hold`.
Investigate both boots, inspect the original voters and reconcile platform actions before review.
Requalify each retained boot's capacity and activate it before repair.
Use the topology grant and repeat an uncertain review with the exact request and revision.

- [`controller`](../../../crates/cellule/fleet/management/raft/controller.rs) shows direct probes, witness failures,
  review progress and the last repair. A null report means no matching local sample.
- Each round covers a batch. Count missing, expired or mismatched evidence as unknown.
  Check the operation receipt and live voters independently before taking further action.

```sh
cellule raft fleet operation review-hold "$HOLD" --fleet production \
  --catalog-id "$CATALOG" --request-id "$REQUEST" --expected-revision "$REVISION"
```

`POST /api/v1/fleets/{fleet}/raft/automation-hold/review` records the review.
Only the controller can clear a hold after five clean minutes covering all active peers without disruption.
A roster change, restart, failed check or gap over five seconds restarts the window.
Review never changes votes, releases a fence or repairs a lost majority.

Scrape `GET /api/v1/fleets/{fleet}/raft/status/metrics` with metadata read access as `cellule-raft-status`.
The [alerts](../../../tools/multi-raft/discovery.rules.yml) cover missing status, pending review and holds lasting ten minutes after review.
Set the scrape label `controller="expected"` only on probe owners. A minute without a current round
then triggers `CelluleControllerProbesStale`. Catalog-only endpoints need no local Foca observer.

Other surfaces below are design targets under `cellule raft fleet`.

| Proposed surface | Show operators |
| --- | --- |
| `health` | Authoritative revision, observation age, sample coverage, serving capability, archive exposure and active disruption |
| `discovery diagnose` extensions | Per-peer direct verification and detailed certificate rejection reasons |
| `groups unhealthy`, `groups under-replicated`, `groups unavailable` | Range, owner, term, voter sets, leader, applied and durable progress, sampled quorum, missing proof and last error |
| `repair preview`, `rebalance preview`, `maintenance preview` | Exact affected groups, rejected candidates, peak bytes, quorum check, spare capacity, estimated time and blockers |
| `recovery status`, `recovery preview` | Parent and child IDs, holds, selected cuts, loss estimate, fencing coverage, remaining bytes and resume point |
| `operation explain` | Current phase, expected revision, outstanding receipts, time since progress, exact blocker and next allowed action |

Every response carries fleet and catalog IDs, source revision, observation
time, freshness, completeness and a cursor bound to that revision. Separate
healthy, degraded, unavailable and unknown. A partial page cannot certify
fleet health. Mark parked groups separately. Background dashboards must not
wake parked groups or generate thousands of simultaneous probes.

A preview cannot authorize a mutation. Expose separate grants for inspection,
planning, admission, stopping, isolation, disaster approval and execution.
Require a new preview when the basis changes. Use the existing
[management audit path](../management-console.md) for intent before dispatch,
principal, reason, request digest, expected revision and result or unknown.

Provide explicit actions to pause elective work, authorize a reviewed plan,
resume by operation ID and inspect receipts. Pin the exact target and digest
at confirmation. Never auto-retry an ambiguous mutation from the UI. Read
the journal first. Keep destructive authority separate from the dashboard.

## Alerts and first response

Use bounded labels for fleet, zone, reason and phase. Put high-cardinality
identities in paginated diagnostics. Show freshness and missing samples with
every aggregate. The thresholds below are proposed initial operating policy.

| Signal | Trigger | First action |
| --- | --- | --- |
| Quorum and route | Confirmed lost majority, conflicting authority or overlapping live ranges | Page immediately. Stop conflicting actions and inspect the exact histories |
| Under-replication | Fewer than three verified voters for 30 s | Inspect isolation and catch-up. Freeze elective stops on affected groups |
| Unknown coverage | Missing current evidence for 60 s | Page the control owner. Confirm reachability before declaring a loss |
| Discovery | Fallback beyond 60 s, lost timer, repeated defunct state or p99 endpoint convergence above 10 s for five minutes | Check boot generations, handshakes, queue lag and probe round trips |
| Trust | Five seconds without complete refresh, revoked session or incompatible root | Block new authority. Check the catalog and credential rollout |
| Catalog | Conditional conflicts above 10% for one minute or increasing admission queue | Reduce joins. Reserve revocation, recovery and maintenance return capacity |
| Replication | Learner makes no progress for five minutes or backlog grows continuously | Inspect source log retention, snapshot bandwidth and disk headroom |
| Archive | Missing verified archive, lag above the namespace loss budget or projected log exhaustion within 30 minutes | Pause elective copies and repair store access. Report exposed ranges |
| Operations | No progress on a disruption or unknown receipt for five minutes | Inspect owner, phase and last durable receipt. Never expire the slot |
| Capacity | Repair reserve breached, zone skew or sustained leader imbalance | Add qualified capacity before scheduling movement |
| Credentials | Remaining validity below rotation lead time or failed rollout | Stage the next valid chain. Verify every authorized boot before withdrawal |

Distinguish host liveness from readiness for a namespace or an operation.
A Foca outage alone cannot withdraw healthy voters or restart every host.
Deduplicate incident alerts by shared cause while retaining affected counts.
Clear only after two consecutive complete healthy observations.

## Roll a compatible release

The initial profile permits one planned stop. At two minutes per node,
1,000 serial stops require about 33 hours. Estimate the window from measured
drain, return, catch-up and verification times. Pause the campaign when
the window ends. An in-flight stop must still be reconciled.

1. Verify peer, discovery, storage, snapshot, class and management compatibility
   in both directions. Verify a rollback binary can reopen all written state.
   Require identical consensus-critical options. Refuse an unknown combination.
2. Snapshot the affected histories, versions, spare capacity and zone health.
   Confirm archive coverage, current majorities and a safe return path. Select
   one canary, then one per remaining zone in sequence.
3. Transfer leadership, obtain stop approval for the exact process, await
   signed closure and record the next process before restart. Preserve disk
   and node identity. Publish the new boot, requalify and verify catch-up.
4. Require healthy quorum, fresh ownership and archive progress through a
   steady window. Recompute the next batch. On regression stop scheduling,
   finish entered actions and roll back compatible hosts through the same path.

Keep Foca off until all peers support [reply-bearing receipts](gossip-discovery.md#wire-and-broadcast-contract). A shared ALPN alone cannot establish compatibility.
An incompatible internal layout uses fresh fleet, namespace and engine
identities with a separately verified transfer and fenced cutover. Keep
format markers at 1. No downgrade may reinterpret incompatible data.

### Gate parallel maintenance separately

Retain one root operation containing a fixed batch of child reservations.
Start with at most two hosts. Build a conflict graph over every active,
parked, joint, learning, sealed and recovering binding. Reject a batch if
any affected sets intersect or any required observation is missing.

- Count planned and already unavailable members together. Require healthy
  majorities in both voter sets after every prefix of stops. Exclude unsettled
  groups from parallel batches. Never assume an additional failure is survivable.
- Atomically reserve all members, boot IDs and affected groups. Reject
  conflicting births, moves, splits, recovery, leadership transfers and
  other stops at every admission path. Permit only the batch's own handoffs.
- Revalidate immediately before each stop. On a new failure freeze unissued
  stops, reconcile dispatched ones and restore available voters first.
  Escalate if necessary. Release only after all children prove return or
  approved recovery. Do not cancel an unknown stop.
- Require separate model and distributed evidence for each parallelism cap.
  If unsupported, stay serial. Report measured completion time and the
  maximum disruption exposure of each candidate batch.

## Restore many groups

The current [recovery interface](../../../crates/cellule/fleet/management/raft/stable_recovery.rs)
accepts up to 64 stable groups at once. Restoring 8,192 groups needs at least
128 batches. Namespace boundaries, encoded limits and interrupted transitions
can require more. Keep one [incident owner](fleet-control.md#escalate-a-second-loss)
for the whole campaign.

### Establish the loss boundary

For each history pin a verified archive cut, checkpoint, tail, object digests
and receipt coverage. Record its last known committed index, last proven
archived index and observation ages. Report the positive difference as a
known exposure in log positions. Do not equate positions with lost commands.

| Evidence | Recovery decision |
| --- | --- |
| Recoverable original majority | Resume original history whenever safe. Preserve all acknowledged writes |
| Permanent majority loss | Require platform fence and explicit acceptance of the per-group recovery point |
| Acknowledged at S3 | Require proof the selected archive covers every such acknowledgment. Refuse a conflicting or incomplete cut |
| Acknowledged at Quorum | Later writes can be absent. Report known missing command IDs where proven and mark unobserved suffixes unknown |
| Missing or corrupt archive | Block the affected restore. Preserve holds and investigate the storage backup |

Define maximum tolerable loss and time to restore per namespace before
deployment. Require archive-backed acknowledgments for workloads that cannot
tolerate losing the unarchived suffix after permanent quorum loss. A normal
replica repair has zero acknowledged-write loss. Never report a common
point in time across independent groups.

### Execute a resumable campaign

1. Freeze affected changes and gather the complete old ownership inventory.
   Use the [recovery freeze](../../../crates/cellule/durability/raft/cell_groups/archive/ownership/state.rs)
   to hold each winning archive head and bar later publication. Archive freeze
   alone cannot stop a partitioned majority accepting quorum writes.
2. Journal a manifest by namespace and range with stable IDs, digests,
   owner, original roots, expected successor chain, fence scope, target
   identities, capacity peaks and approval. Reject gaps, duplicates or a
   changed loss boundary. Hold every selected cut through final reconciliation.
3. Reserve histories, fresh disks and hosts in three zones. Estimate completion
   from verified bytes divided by sustained restore bandwidth plus fencing,
   verification and activation time. Require the namespace restoration budget
   or explicit incident escalation before proceeding.
4. Obtain permanent platform evidence covering every old voter and restart
   path, including prior bindings. Check incident and child receipts. Revalidate
   held cuts and account for exposure through the fence. Missing proof blocks
   activation. Renew approval if the loss estimate widens.
5. Run one publication batch at a time. Use the original transition owner for
   interrupted splits or merges. Bound seed work independently by node,
   zone, available bytes and transfer slots. Start with one stream per target
   and at most 25% of measured spare bandwidth per zone.
6. Verify each image, publish the exact successor ranges by conditional write
   and require a new majority to commit activation before serving. Record
   the resulting roots. Derive the next child request from those verified
   roots and the unchanged selection. Reject unrelated directory changes.
7. After a crash reopen the manifest and receipts. Reissue identical requests
   only after resolving unknown outcomes. Verify exact coverage, physical
   cleanup and old owner exclusion before settling the parent. Never repeat
   an irreversible fence with a different target.

At 1,000 hosts the 1,024 live slots allow only 24 extra enrollments.
Reserve replacement capacity before fencing. Today only [terminal removal](discovery-scale.md#replace-a-retired-host)
releases a slot. An earlier atomic exchange during incident recovery remains
proposed. It requires permanent isolation proof and retention of every old
claim, reservation and cleanup obligation until verified settlement.

Keep fenced records separately from the live index. Verify both indexes
during inventory. A slot exchange grants no capacity credit for an inaccessible
disk, no removal receipt and no right to restart the old boot. If replacement
hosts cannot be secured, stop before the irreversible step.

### Return service

Verify every restored group against its own archive cut and independent
acknowledgment witness. Publish a per-range loss report and elapsed times.
Invalidate old version tokens. Reconcile held outbox effects with recipients
before replay. Preserve receipts and handle missing suffixes as unknown.
Use the [client recovery contract](recovery.md#what-changes-for-clients).

## Code map

| Concern | Existing source |
| --- | --- |
| Command parsing and grants | [CLI](../../../crates/cellule/cli/raft_cli/options.rs), [admin](../../../crates/cellule-admin/lib.rs) |
| Maintenance | [operator](../../../crates/cellule/durability/raft/fleet_catalog/maintenance/operator/driver.rs), [return](../../../crates/cellule/durability/raft/fleet_catalog/maintenance/rejoin/boot.rs) |
| Recovery | [stable admission](../../../crates/cellule/durability/raft/fleet_catalog/managed_recovery_admission.rs), [reservation](../../../crates/cellule/durability/raft/fleet_catalog/managed_recovery_reservation.rs), [recovery example](../../../tools/multi-raft/node/managed_recovery.rs) |
