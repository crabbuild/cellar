<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Reducing the cost of idle durable cells

Purpose: Decide when to release execution resources, reclaim local storage, or move an inactive range to an explicitly archive-backed service class.

**Proposed for review.** Based on `origin/main` at `3e6a39a71`. No new API,
durability mode, savings or fleet size is qualified here. See the
[implementation and qualification plan](implementation.md).

## Decision

Treat [object-store efficiency](object-store.md) as a first-release
workstream. The same store carries durable group data and coordination
records even when every voter remains local. Measure control requests,
archive writes, verification reads, retained generations and recovery costs
alongside node usage. Preserve authority and proof boundaries without
introducing an external database.

Keep ordinary namespaces on three local voters (RF3). First measure the
idle population, close disposable SQL state, drain checkpoint debt and
reserve temporary disk by bounded concurrency. Use the existing park
protocol for completely quiet groups. Consolidate only after proving the
remaining hosts can absorb a failure and a burst of wakes.

Consider a second, opt-in service class for **long-lived, inactive ranges**
only if measured data shows enough removable disk to retire hosts. In that
class an archived range has no serving voters. An access must restore a new
RF3 group before it can run. This changes availability and recovery latency
and requires a separate product and durability decision. Never infer consent
from inactivity. Keep this path disabled in the default implementation.

| Action | Unit | Resource that can fall | What still has to be paid for |
| --- | --- | --- | --- |
| Close SQL activation and disposable caches | Cell | RAM, descriptors, private scratch | Durable images, receipts, group work |
| Park after the archive and checkpoint drain | Group | Ticks, elections, background CPU and network | All voter disks and group slots |
| Reclaim old generations and bound overlapping work | Node | Physical debt and future reservations | Live RF3 state, growth guarantees, repair capacity |
| Consolidate and remove hosts and volumes | Fleet | Provisioned compute and disk | Failure-domain headroom and wake capacity |
| Archive and retire an explicitly eligible range | Group | Local copies after fenced retirement | Remote data, metadata, verification and restoration |

Merely reducing a number in the placement ledger cannot reduce a provisioned
disk bill. Count savings when a smaller deployment passes the same service
objectives and the displaced resources can be released.

## Evidence from the current implementation

The [five-node experiment](../../../../examples/ec2-counter/density.md)
placed 50,000 small counters in 50 groups, verified 150,000 pinned reads
and used 3.05–3.14 GiB per host after the sweep. The
[dense profile](../../../../examples/ec2-counter/configure.py) allowed
256 KiB per image and 41 replica slots per host. Thirty were occupied.
All voters reported archive convergence after writes stopped, yet hosts
still had 56,247–66,386 positions between checkpoint and persisted indexes.
These are summed index distances. Measuring reclaimable bytes requires
separate accounting. The test did not prove recovery of 100 MB cells or sustained checkpoint progress.

The [benchmark validator](../../../../tools/perf/raft_fleet/config.rs)
charges eight image quotas per cell slot and also requires a separate extent
inventory covering group charges and workspace. The EC2 example caps an
image at 64 MiB and its image pool at 256 GiB. Its small-image object-count
assumptions do not cover multi-extent images. The
[native image policy](../../../../crates/cellar/durability/raft/host_image_limits.rs)
supports larger explicit quotas. The benchmark formula is neither observed
disk amplification nor a universal Raft requirement. Keep the current checks
until the new profile proves each obligation has an owner.

### Which groups could actually leave the fleet?

At one million cells averaging 100 decimal MB, live data is 100 TB before
replication and 300 TB with RF3, excluding history and scratch. At 200 cells
per group that gives 5,000 groups, 20 GB per replica and 15,000 local group
copies. The mean alone cannot set an image limit. Record the size histogram,
growth and largest image, including SQLite overhead and receipt headroom.

If each cell independently has probability `p` of being quiet for the **same
window**, the expected completely quiet fraction is `p^200`.

| Quiet cells | Expected quiet groups out of 5,000 |
| ---: | ---: |
| 80% | effectively 0 |
| 95% | 0.18 |
| 99% | 670 |
| 99.9% | 4,093 |

A second check uses the pricing scenario of one request per cell per hour.
With independent Poisson arrivals this is 200 requests per group per hour.
The mean interarrival time is 18 seconds. The chance of even five minutes
without a request in a given window is `exp(-200 × 5 / 60) ≈ 0.000000058`.
At that rate, optimize the active path and per-cell memory first. A low
request rate per cell alone gives almost no opportunity to offload groups.

These are sensitivity calculations. Real activity is correlated. Replay actual
range assignments and measure eligible **bytes × time**, including due work
and exclusions. If 80% of equal-size cells occupy exclusively quiet ranges,
4,000 groups could instead be candidates. Moving those groups could free up
to 240 TB of live replica data while keeping at least 80 TB of remote state.
Do not assume different tenants share physical objects. The archive may
already hold a copy.

Prefer assigning new populations by expected lifecycle within an authorized
namespace and placement class. Use the existing range split/merge protocol
only where the key order can isolate a cold interval and the savings pay for
the transition. Never rename existing cells, change tenant boundaries or
silently move them to another namespace. Scattered idle cells in busy groups
still benefit from SQL eviction. Defer per-cell remote paging until traces
justify its extra read, apply, quorum-repair and object-lifetime dependencies.

### Economic gate

For a concrete planning scenario, assume ten separate fleets. Each begins
with 12 hosts across three zones. Use the earlier Oregon planning inputs
below as editable hypotheses in USD. Obtain a fresh provider quote for rollout.

```python
host = 730 * 1.39464 + 8000 * 0.08 + 50  # compute, gp3 GiB, additional I/O
fixed = 25000 + 2100                     # other cloud costs and baseline archive
for hosts in (120, 90, 60):
    print(hosts, round(hosts * host + fixed), round((120 - hosts) * host))
```

| Hosts per fleet | Monthly baseline | Maximum monthly saving before new costs |
| ---: | ---: | ---: |
| 12 | $232,070 | $0 |
| 9 | $180,828 | $51,243 |
| 6 | $129,585 | $102,485 |

These figures include one logical S3 copy for storage only. They exclude
variable object operations. Replace the $2,100 allowance with the full
[storage and request model](object-store.md#price-the-work), separately for
each scenario. A reduction in hosts may increase remote traffic.

At six hosts per fleet, 100 active groups plus 25 concurrent restored groups
per fleet would place about 63 replicas per host. Losing one host in a zone
could put all 125 on its surviving peer, or 2.5 TB of mean live state before
overhead. Test actual per-zone bytes, leaders, slots, write load, repair and
scratch. Six hosts is an experiment, not an availability guarantee. A complete
zone outage cannot restore three-zone placement until a third zone is available.

Subtract incremental archive GB-months, requests, inter-zone traffic, scrub,
restore hosts, retained spares and operational costs from released node and
volume charges. Include a second archive if required. At 60 hosts the entire
additional cost budget to break even is about $102,485/month. Even a successful
halving of hosts would miss a $20,000/month target under these assumptions.
For the proposed 20% savings gate, additional monthly costs must stay below
about $4,829 at 90 hosts or $56,071 at 60 hosts. Compare at identical traffic
and recovery objectives, including partially occupied fleets. Reject
transitions that save no provisioned capacity.

The proposed 20 GB group exceeds the current checkpoint and archive limits.
Treat it as a qualification target. Require bounded streaming, authenticated
index pages and fresh-disk recovery before using it for fleet admission.
See [checkpoint constraints](object-store.md#findings-that-change-the-sizing-plan).

## First release path with local RF3

### 1. Detect idle work without waking it

The node aggregates timestamps and byte histograms from completed operations,
existing worker events and physical inventory. Use execution-domain monotonic
time for local intervals. Lost samples and restart give an unknown interval.
Require a new observation window. Only existing durable time and scheduling
rules may decide effect eligibility. Avoid per-cell timers, scans of SQLite
files and quorum polling for idleness.

An SQL owner can evict an idle activation after in-flight callers, transaction
guards, cursors, bindings and pinned query versions release it. Keep the
durable root, effect indexes, sequence floors and retry receipts. Reopen on
demand under existing execution admission. A cache miss cannot bootstrap a
missing cell. Limit the number and bytes of concurrent opens per node and
tenant. Prioritize already admitted work, recovery and due effects.

For a quiet group, drain eligible checkpoint work before requesting
[coordinated hibernation](../cell-groups/protocols.md#coordinated-hibernation).
Propose separate configurable observation windows for eviction and parking,
minimum active residence after wake and backoff after aborted negotiations.
Tune with replay. Require the exact term, membership, generation and **all**
voter acknowledgements. A partial response, learner, unsafe effect or pending
topology change defers parking. A healthy majority can continue active work.
Keep term, vote, log, deadline index and the durable wake floor. The
[park owner](../../../../crates/cellar/durability/raft/cell_groups/hibernate.rs)
retains its existing timeout and recovery rules. After closure, require the
fresh current-term barrier for linearizable admission. Never extend the
caller's deadline or retransmit an ambiguous mutation. Background status
collection cannot trigger wake.

### 2. Bound the last idle tail

On entry to the quiet window, coalesce a single drain request per history.
Also schedule by retained bytes and oldest uncheckpointed age under continuous
load. Service a bounded fair queue with reserved progress entries, bytes,
workers and I/O. A request only schedules work. It confers no right to compact.

Select an exact durable manifest. Flush through the required index first if
applied state is ahead. Drive the ordinary checkpoint and verified archive
path. Keep the [archive compaction gate](../../../../crates/cellar/durability/raft/cell_groups/archive_compaction.rs),
snapshot and learner guards, retained receipt/output proofs and every existing
log floor. Advance accounting only after actual compaction and durable local
reclamation. Continue tracking shared segments held by other histories. If a
new command arrives, release the scheduling fence and resume normal admission
subject to capacity. Back off on contention. If proof is missing, retain debt
and report the limiting owner. Never advance a floor on elapsed time or an
archive status counter.

### 3. Fund physical work once

Add a shadow capacity calculation for extent-backed deployments. Keep
materialized images on today's policy. For each backing filesystem, evaluate
the following disjoint charges in checked arithmetic.

```text
required = allocated_or_quarantined
         + unmaterialized_promises
         + additional_peak_workspace
         + protected_recovery_and_progress
         + filesystem_margin
```

* Count unique physical objects once within the owning inventory, plus roots,
  metadata, logs, WAL, partial downloads, retained sources and old generations.
  Respect [extent pins and reconciliation](../../../../crates/cellar-ltx/README.md).
  Do not sum overlapping directory and inventory counters. Treat unattributed
  bytes conservatively. Maintain independent limits for objects, roots, extent
  references, workspaces, file handles, memory, engine slots and leaders.
* Keep promised growth funded. For guaranteed quotas reserve remaining growth
  over all cells, including worst-case loss of sharing. Sharing today supplies
  no guarantee for tomorrow's writes. An elastic ceiling would require explicit
  opt-in and predictable out-of-capacity refusals. Defer that contract.
* For each permitted concurrent mix of writers, captures, flushes, restores,
  snapshots, movements and compactions, bound extra peak bytes including
  source/destination overlap. Reserve the maximum legal sum. Enforce the same
  concurrency matrix at runtime. Give repair, protocol progress and settlement
  independent protected budgets. A single workspace priced once requires a
  proven single-owner exclusion.
* Require each pool and the aggregate to fit, and check actual allocatable
  space before creating files. Bind reservations to node, disk, engine, boot,
  history, operation and policy revision. Convert reserved bytes to actual only
  on matching materialization evidence. Retain charges after timeout, aborted
  work or uncertain unlink until joined cleanup and sync prove release. Rebuild
  from durable owners before admitting new work after restart.

For example, compare guaranteed and occupied bytes for 25,000 local
cell copies averaging 100 MB. A uniform 128 MiB hard guarantee already commits
3.36 TB before temporary space, versus 2.5 TB of live state. Even if most
space is currently empty, the 0.86 TB difference remains committed. Higher
size classes increase this requirement. Model each class from measured data
and require every member to fit. Do not derive an enforceable quota from an
average.

An admitted log entry must be applicable after failover. New allocations need
a hard bound **before** proposal, including follower apply, retained replay and
the largest legal delta. Keep existing static funding where the bound cannot
be guaranteed on every required replica. A fresh disk sample alone cannot
provide such a guarantee. Preserve [fleet placement and disruption checks](../fleet-operations/capacity-and-scaling.md).
Placement consumes the same versioned resource contract as execution.
No smaller limit takes effect while outstanding commitments exceed it.

## Conditional design for archive-backed ranges

This is an offline class with asynchronous restoration. It is unsuitable for
ordinary low-latency reads or callers relying on access during a storage
outage. A customer must select the namespace policy, retention, fault domains,
maximum acceptable restore delay and availability terms. Require every
configured archive copy and independent restore evidence before retirement.
If the contract requires continued local quorum availability, stay on RF3.

Start with stable, managed, extent-backed ranges supporting only the verified
SQL subset. Reject pending effects, scheduled work (even distant alarms),
incomplete RPCs, external payloads without lifetime proofs, active sessions,
learner changes, pending outputs, administrative holds or topology conflicts.
Check eligibility again at the seal. Unknown state blocks archival. Do not
silently skip unsupported cells in the same group.

### Authority and persistent state

Reuse the [split/merge seal](../cell-groups/protocols.md#split-and-merge),
[archive ownership registry](../../../../crates/cellar/durability/raft/cell_groups/archive/ownership/mod.rs),
[verified coverage](../../../../crates/cellar/durability/raft/cell_groups/archive/fleet.rs)
and [stable recovery](../cell-groups/stable-managed-recovery.md) as building
blocks. None currently authorizes detaching a range. A park certificate can
be closed on wake and is unsafe for permanent retirement. A live RF3 voter
must never have its sole required base replaced by an unverified remote
reference.

Propose one new durable directory disposition, `Archived`, for an existing
range. It occupies the full key interval and prevents replacement by an empty
birth. Store bounded references to immutable manifests and paged receipts
under the authenticated tenant and deployment scope. Keep these facts durable:

| Owner | Required content |
| --- | --- |
| Fleet operation | Principal, operation ID, request digest, policy version, source and target identities, expected directory revision, reservation IDs, disruption slot and phase |
| Directory entry | Namespace, exact bounds, prior history and epoch, archive generation, seal digest, schema and contract digests, hold references and expected successor |
| Seal and fence evidence | Term, index, membership revision, manifest digest, all physical voter acknowledgements and old-lineage revocation receipts |
| Recovery manifest | Immutable checkpoint and contiguous tails through the seal, cell roots, sequences, receipt floors and results, primitive references, dependency digests, encryption key versions and copy locations |
| Completion records | Directory publication ID, superseded histories, irreversible wake floor, activation proof, cleanup progress and release evidence |

Fleet serializes conflicting work through its rooted disruption slot.
The range directory's conditional root publication chooses the externally
visible disposition. The Raft seal closes old execution. Never assume an atomic
write across these stores. Persist intent before effects, enforce expected
predecessor digests and reconcile a lost response by reading the same
operation. Reject a changed payload under an existing ID. Conflicting roots,
missing evidence or a stale boot block progress. Stale caches and old
processes must enforce the seal locally, even if directory refresh fails.

### Archive and restore protocol

| Step | Required transition and crash behavior |
| --- | --- |
| 1. Reserve | Start from a live, unparked, verified RF3 range. Wake first if necessary. Acquire the disruption slot and directory exclusion, budget staging and a recovery path, drain callers and recheck work. Before issuing a seal, a proven unstarted operation may abort and release its own holds. |
| 2. Seal | Commit an irreversible seal through ordinary Raft, flush the exact durable cut and persist the local non-serving fence on every voter. Revoke earlier lineages including retired boots, background work and stale access paths. An ambiguous seal is roll-forward only until reconciled. Keep every source byte. |
| 3. Verify | Pin a complete immutable archive generation for that cut. Independently reconstruct from each required remote copy on empty storage, compare all roots and receipt state, and bind the proof to the fence and generation. A successful upload, archive index or LIST result cannot pass this step. Failure retains local sources and exclusion. |
| 4. Publish archived | Conditionally replace the sealed range with the exact archived entry. Read back the winning root. Settle matching Fleet records and persist the source-retirement work. Only now may the normal joined retirement path release sources. Account for any retained disks until actual cleanup. Close the operation with a durable receipt. The archived entry and its holds outlive the disruption slot. |
| 5. Request restore | Authenticate and authorize the caller before scheduling. Coalesce by range and generation, persist a single restore identity and acquire the slot. Reserve placements on three qualified hosts and all seed, replay and growth resources. With no capacity, leave the range archived and refuse or queue under a bounded budget. |
| 6. Restore | Lock the archived predecessor. Verify the pinned cut again, reconstruct into fresh group and member identities and preserve stable cell identities, receipts, sequences and command expiries. Fence every historical lineage. Reuse managed seed, quorum, publication, attachment and activation ordering. Stage all voters without serving. Never select a newer head on retry. |
| 7. Activate | Publish the successor conditionally against the archived generation into the existing non-serving recovery phase. Require committed activation, current-term quorum barrier, matching directory proof and serving release before admitting business work. Lost replies resume the same successor. Keep the old hold until the new RF3 closure and independently verified successor archive are protected and all older readers and retention obligations are clear. |

```text
local RF3  <---- ordinary wake and park ---->  parked RF3
    |
    | explicit policy, exclusion and irreversible seal
    v
sealed source ---- verified held recovery set ----> archived range
                                                        |
                                       restore admission and fresh identities
                                                        v
new live RF3 <---- quorum activation and release ---- staged RF3
```

A sealed group whose archive cannot be completed needs a separately tested
**local replacement** path. Reconstruct a fresh RF3 successor from the held
sealed source with the same exclusion, fence and activation checks. Serialize
that choice against remote publication before starting either successor.
If no valid source survives, invoke the disaster procedure and report any
unrecoverable suffix. Never silently fall back to an older archive. Keep
destructive retirement disabled until this escape path is tested.

### Requests, lifecycle and failure isolation

* An archived route is neither missing nor readable. Fence all stale,
  follower, historical, query and command routes. Offer an explicit restore
  operation with progress and a proposed typed pre-dispatch refusal carrying
  a retry hint. Do not persist business request bodies in the scheduler.
  Authorized demand can request restore only by policy. After release, perform
  normal fresh discovery and identity checks. A lost mutation response may
  have committed. Reconcile the original ID and deadline without manufacturing
  a fresh request. Never extend a retry horizon across an archive interval.
* A restore is durable work independent of any individual waiter. Bound queues,
  concurrency, downloaded bytes, memory, object calls and per-tenant share.
  Reserve separate repair capacity and prioritize recovery over new archives.
  Run timers, I/O, joins and cancellation through the execution domain.
  Missing objects, wrong keys, corrupt manifests and unavailable catalogs
  keep the range closed. Alert on oldest waiting restore and blocked progress.
* Retain signed or otherwise authenticated metadata, encryption keys and hold
  references through disaster recovery. Protect archived ranges in fleet cuts,
  catalog backups, retention, scrubs and restore drills. Object expiration
  rules must respect the registry. Reconcile unknown holds and repair copies
  from an independently verified source. No lifecycle timer, operator timeout
  or missing local handle releases the last copy. Retain tombstones against
  replay. Tenant deletion requires separate authorized, auditable release of
  all obligations.
* Placement, balancing, startup, evacuation, inspection and disaster tooling
  must understand the new range disposition before enabling it. Archived
  ranges have no desired serving members. Never treat them as under-replicated
  live groups. Preserve their recovery reservations, distinguish residual
  source occupancy and prevent an old disk from rejoining. Loss of the
  directory or registry cannot be repaired by guessing from object names.
* Treat record and wire changes as a coordinated hard cutover. Keep Cellar
  markers at 1. Require a capability check and explicit fleet-wide upgrade
  before writing the new state. Fail closed on unknown records. No old binary
  may join a fleet that depends on archived ranges.

## Limits that can veto the proposal

At 20 GB per replica and an assumed 200 MB/s effective payload rate, a single
full copy takes at least 100 seconds. Three independent copies at that same
aggregate rate take at least 300 seconds before verification or election.
Measure actual restore bandwidth and request fanout. If a service needs
subsecond wake, keep it local.

A single disruption slot can serialize many minutes of work. Model queueing
and repair starvation before considering wider concurrency. The
[fleet catalog](../../../../crates/cellar/durability/raft/fleet_catalog/mod.rs)
bounds histories at 10,000. With 500 initial groups per fleet, a design
consuming one fresh history per restore would have at most 9,500 further
admissions before accounting for aborted operations, splits or other work.
Reserve future recovery identities before archive admission. Rate-limit churn
and stop new archives well before exhaustion. Long-term deployment requires
tested history lifecycle management or a bounded fleet replacement plan.
A larger constant alone cannot establish safe reuse.

If the eligible population, retention rules, availability target, history
budget or economic gate fails, ship only the local RF3 improvements. Keep
archive-backed service experimental until the [release gates](implementation.md#release-gates)
are met.
