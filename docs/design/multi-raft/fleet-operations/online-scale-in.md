<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Online scale-in for managed cell groups

Purpose: Design automatic planned host removal with uninterrupted business service, quorum-safe movement and bounded verification from 100 to 10,000 hosts.

[Overview](README.md) · [Placement](planning-details.md) · [Cell-group protocols](../cell-groups/protocols.md) · [Qualification](qualification.md)

**Partial implementation, default off.** The [implementation status](#implementation-status)
distinguishes the current controller from the proposed large-fleet protocol.
Production limits and qualification remain unchanged. The first target is one
managed fleet with stable three-voter groups (RF3). Count physical hosts by
failure identity, even when one machine runs several Cellar processes.

## Review summary

| Question | Proposed answer |
| --- | --- |
| Who chooses when a host leaves? | The platform requests a size. Cellar returns permission to retire each exact instance only after [verified evacuation](#retire-hosts-only-after-proof). |
| How much can move at once? | The [verified plan](#plan-the-entire-reduction-before-copying) covers the complete reduction. A feedback controller limits concurrent groups. One group replaces one voter at a time. |
| Can every group move? | Even all three voters can move in sequence. A [business dependency](#protect-business-operations) with no safe handoff pins its host. |
| What makes 10,000 hosts difficult? | [Admission across partitions](#scale-the-control-plane-without-splitting-authority) and [evidence freshness](#worked-reductions-and-bottlenecks) must scale with replica count. Prove both before increasing the current limits. |
| How do we start? | [Implement one automatic evacuation](#delivery-and-acceptance) under current limits, then compare the scalable implementation against it. |

## Decision and service contract

Give Cellar a desired set of survivors or a target count. Keep every departing
host powered, reachable and serving until Cellar has evacuated its responsibilities.
Move replicas of existing physical groups. Keep group histories, directory
ranges, cell identities, SQLite state, command IDs, receipts and version tokens
intact. Shrinking the host pool never requires merging cell groups.

**Do not reduce provider capacity first.** Install scale-in protection and
disable independent termination for the entire managed pool. A platform that
can only give a nonextendable shutdown notice cannot offer this contract.
Protect coordinators, ingress, storage, DNS, networking and archive dependencies
too. Moving data does not evacuate a co-located control service.

| Promise | Enforcement |
| --- | --- |
| Safety, even across crashes and partitions | Preserve consensus, acknowledged durability, read consistency and retry semantics. No stale writer, unsafe removal, silent data loss, duplicated committed mutation or forced membership reset. Missing proof stops progress. |
| Service during a healthy planned change | No maintenance window, rejected supported request, lost accepted work, forced disconnect or missed business deadline attributable to movement. Preserve the contracted latency, throughput, timer and delivery bounds per workload class. Include handoffs in those measurements. |
| Eventual automatic completion | Requires feasible resources, cooperative infrastructure, available catalog and archives, timely quorums, bounded workload growth, catch-up faster than writes and a qualified way to drain each workload. After one authorized request, no per-host approvals. Resume automatically after recoverable interruptions. |
| Infeasible or unqualified change | Refuse before moving, or pause a running plan while retaining live capacity and committed progress. Report the blocking dependency. Never remove a host to meet a date or target count. |

No asynchronous protocol guarantees an unchanged latency for every call.
An election, network partition, unbounded session or workload above the
admitted envelope can prevent uninterrupted service. Enforce a declared
service envelope and reject a strict online plan for any workload that cannot
meet it. A measured violation fails the run even if retries later succeed
outside the deadline.

An unexpected failure is a separate event. Preserve service wherever a quorum
survives, prioritize repair and pause discretionary movement. A group that
loses a majority must wait for eligible original members or undergo separately
authorized [fenced recovery](../cell-groups/stable-managed-recovery.md).
A verified archive may omit recent Quorum-only writes. Never automatically
switch a live history to a restored copy.

## Implementation status

The [management controller](../../../../crates/cellar/fleet/management/raft/scale_in.rs)
accepts an explicit keep set. Use a separate operation ID for each reduction.
The caller must protect every original instance, relocate or drain external
business work and direct ingress through survivors before granting stop
consent. Keep the automatic topology worker running on a survivor, with a
local observer and an archive verifier on the management handle. Call
`run_scale_in` to drive reconciliation or `advance_scale_in` to integrate a
bounded turn with an external control loop. Reuse the exact principal, catalog,
operation ID, policy, original revision and survivor IDs after an unknown
result. The [catalog journal](../../../../crates/cellar/durability/raft/fleet_catalog/scale_in.rs)
pins the boot roster. A changed boot or competing operation blocks retirement.
Recovering a changed controller boot requires fresh authorization.

The controller uses existing topology admission and serial movement. Once
placement converges, the [retirement decision](../../../../crates/cellar-logic/raft_fleet/scale_in.rs)
accepts only a prefix of removed nodes, at most one in progress and an
untouched suffix. Each child repeats physical archive verification before
finalization and after signed closure. `all_removed` covers catalog receipts.
The [Colima driver](../../../../tools/perf/raft_fleet.md#exercise-online-scale-in-through-shutdown)
separately checks exact container exits and foreground results. Keep at least
four eligible nodes for RF3 plus recovery headroom. No path can reconstruct
an unavailable majority from spare capacity.

Before fleet promotion, the [group owner](../../../../crates/cellar/durability/raft/cell_groups/owner.rs)
checks whether the current leader will leave the incoming voter set. If so,
it requires a drained execution fence and a recently active voter caught up
through the local log tip that will remain a voter. It requests Raft transfer
without proposing a configuration entry. The controller must observe a fresh
quorum and revalidate the authorized promotion on a later turn. Without a
safe transfer opportunity the move waits. Sustained saturation can delay it.
This path does not relax manual transfer or joint-consensus admission rules.

The [sparse planner](../../../../crates/cellar-logic/raft_fleet/topology/sparse.rs)
and [independent verifier](../../../../crates/cellar-logic/raft_fleet/topology/sparse_verify.rs)
operate on authenticated inputs supplied by the caller. They assume one node
per host and retain every existing safe seat. They pack voter-disjoint moves
into batches and charge all incoming peaks without credit for future cleanup.
They sum repair charges within each lost-host scenario before taking maxima.
A conservative rejection can occur when a more complex reshuffle would fit.
These are offline previews. The live catalog still has a single head and
the live topology worker still uses the bounded serial planner.

Run `python3 docs/design/multi-raft/fleet-operations/scale_in_failures.py` for
the [failure model](scale_in_failures.py). It enumerates two shard-local moves,
one shared destination and one departing boot, with one reversible outage,
one stale-cut opportunity, a delayed permit and repeatable controller crashes.
It checks safety and existence of a path to completion under recovery.
A separate graph covers two group partitions competing for the last host
slot. It checks partial prepare, cancellation, decision outages, replay,
exclusion and independent participant resolution. The models visit 3,580
movement and retirement states and 960 transaction states. Each of eight
deliberately weakened guards must yield a counterexample.
It does not prove progress under perpetual churn or model the Raft log itself.

Remaining release gates include durable cross-partition transactions, online
parallel permit execution, business-specific drain adapters, automatic count
selection, provider protection and retirement, controller handoff on boot
change, and the independent-host qualification below. The current controller
does not automatically stop cloud instances.

### Five-node functional results

On 2026-12-12, five single-use Counter containers shared one Colima VM and
one RustFS archive. Eight logical cells occupied four RF3 groups. A request
to retain nodes 1–4 moved two replicas. Node 5 joined shutdown, exited with
code 0 and had a removal receipt covering all four histories. Three placement
observations at revision 43 found three copies per retained node. Reissuing
the original request after restarting the topology worker on the same boot
returned the identical removal receipt. All 24 final linearizable reads
pinned to individual voters matched the eight expected counters.

**Strict continuity failed.** The 66 Quorum increments and 66 linearizable
reads completed, but increment 5 on cell 6 received two HTTP 503 responses
before the third attempt succeeded with the same command ID. Its observed
counter advanced once. Two of 51 management turns also returned HTTP 503.
The run recorded statuses without the typed refusal causes, so attribution
remains open. The probes ran between management calls and did not establish
a bound on stalls. This result covers functional reconciliation on one VM.
Independent-host EC2 tests at 10 and 20 nodes were pending at this run.
The later [five-ten-five EC2 run](../../../../examples/ec2-counter/README.md#live-redistribution-on-2026-12-13)
settled placement in both directions and failed its survivor write workload.
Twenty nodes, restore and sustained load remain untested.

The [native integration cases](../../../../crates/cellar/tests/support/cell_group_online_scale_in.rs)
also exercise five to four and six to four in process. The latter retires
one voter and one spare under the same parent. Both check changed-payload
refusal, signed receipt replay, original command results, linearizable reads
and new Quorum writes. The native tests include the subsequent stop transport
fix for lagging trust on a departing peer. The Colima image predates that fix.
Neither the fleet controller nor the test implicitly grants application
permissions through Raft membership. Provision the ingress policy on every
possible destination before the first movement.

#### Concurrent Counter run on 28b27840b

A fresh Colima deployment used the same five-to-four shape, eight cells and
four groups. The VM had seven CPUs and 20 GiB. Each node had one CPU and
3 GiB. A separate RustFS container had two CPUs and 4 GiB. All processes
shared a single physical host. The foreground driver rotated across all
four surviving ingress nodes while the controller reconciled the request.

| Observation | Result |
| --- | --- |
| Business traffic | 631 Quorum increments and 631 linearizable reads, no HTTP retries or resumed commands |
| Overlap | 615 pairs during reconciliation, including 425 writes and 68 reads overlapping a management RPC |
| Write latency | Median 395 ms, p99 2,988 ms, maximum 4,517 ms |
| Read latency | Median 4 ms, p99 378 ms, maximum 1,243 ms |
| Automatic retirement | Two replacements, four histories verified, node 5 exited with code 0, removal confirmed after 467.887 seconds |
| Final placement | Three observations at revision 43, three replicas on each survivor and all 24 voter reads correct |
| Control retries | 108 of 792 management requests returned HTTP 503 between exclusion and finalization. The original request completed without intervention. |

After restarting the topology worker on the same boot, the original request
returned the same receipt. All 24 voter reads still matched. The subsequent
version audit replayed each cell's latest unexpired command through another
ingress. Each returned the original result, sequence and commit index. All
631 original write tokens worked as minimum read versions. The audit was
run separately on this deployment and is now part of the driver.

**This sample passed the foreground retry check.** It does not explain the
two earlier business 503s. Both sampled leaders retained their terms during
replacement. A departing leader and independent-host failures still need
coverage. The driver sends the next pair only after the previous pair
finishes, so it cannot bound queueing under a fixed arrival rate.

Checkpoint availability also limited progress. The two source logs reported
25 busy checkpoint refusals, four invalid durable cuts and three expired
archive attempts. The first group took about four minutes to replace its
voter. Measure checkpoint admission and the age of the selected root under
concurrent publication before raising movement concurrency. Keep the exact
root and fresh quorum checks on every attempt.

#### Contention and verification changes

The archive seed source can retry a busy checkpoint admission or an apply
that overtook its sealed root before capture. It drops the failed selection
before waiting on the pool. Capacity waits share a 750 ms budget, with up
to three fresh selections under the original request deadline. Each needs
a new ReadIndex for the same learner, route, membership revision and term.
The barrier cannot regress. This loop ends before catalog I/O, journal
creation or upload. A wake gives no reservation and no authority to vote.

The earlier 108 management failures included a streak of 47. Their generic
error responses do not identify a cause. One path could discard a frozen
cut each time a newly read archive marker lagged the cut. Continuing writes
then moved the target. The controller now reports a read-only
`archive_coverage` blocker and retains that cut across turns. The history
count stays unchanged until actual retention and replay succeed. Conflict,
unknown journal writes and ambiguous hold outcomes remain errors.

#### Departing node 2 on 33161a519

**Failed the 15-minute and first-attempt gates.** The same Colima profile
ran with other compilation workloads on the physical Mac. This is a
contention sample, with no controlled throughput comparison. Node 4 was
a follower. That preflight issued eight warm-up writes and no movement
request. A separate driver invocation retained those exact counter IDs,
confirmed node 2 led group 1 in term 2 and requested keep set 1, 3, 4, 5.

| Observation | Result |
| --- | --- |
| Replacement progress | First admission at 3.66 s, second at 785.48 s, placement complete at 848.30 s. These bound observed phases, not individual Raft commits. |
| Archive seed refusals | 23 busy checkpoints, 20 expired archive attempts and two invalid durable cuts across the source logs |
| Management | 1,385 calls, four HTTP 503s (two overloads and two changed-input responses), one transport timeout. The longest failure streak was two. Twenty explicit archive waits did not advance their history. |
| Traffic | 483 pairs wholly inside the management interval. 24 writes encountered 45 HTTP 503s. The slowest write took 15.52 s including retries. No linearizable read retry was observed. |
| Handoff | Node 4 led group 1 in term 4 while the first group was still moving. The original group 1 voters were still present. Active-leader removal remains unproven. |

The timed run reached post-stop verification. After stopping the writer,
the driver reconciled one pending counter ID and resubmitted the same
scale-in request. Five further calls confirmed removal and four checked
histories. Node 2 exited cleanly. Three placement windows agreed at
revision 43. The 24 pinned reads matched all 500 increments. After eight
more writes, all eight final exact replays, 508 minimum-version reads and
24 further pinned reads passed. This recovery audit cannot turn the timed
run into a continuity pass.

The subsequent driver checks leadership before warm-up and requires the
original leader to report the eventual replacement learner in the same
term. A separate seed change permits two retries of a definitively expired
reservation under the existing deadline. It reconciles the prior journal
before allocating and does not retry an ambiguous result or an upload.
Neither change was present in this deployment.

#### Witnessed leader removal on baa01299c

**Automatic retirement passed. Strict foreground continuity failed.**
A fresh five-node Colima run kept nodes 1, 3, 4 and 5. It used the same
capacity profile and closed-loop workload. Before scale-in, one group
activation returned an unconfirmed outcome. Repeating the retained seed
request completed setup. No scale-in or counter request was resumed.

| Observation | Result |
| --- | --- |
| Placement | Movement admissions at 1.27 s and 12.18 s, placement complete at 35.95 s, all removal receipts at 55.12 s |
| Checkpoints | One invalid durable cut, no source refusal logged as busy or expired. Internal retries are not counted by these transport logs. |
| Management | 86 scale-in requests, all HTTP 200, including seven nonterminal archive waits |
| Leadership | Node 2 led group 1 in term 2 with voters 2, 3, 4 and learner 5. Voter 3 then observed leader 5 in term 3. The final quorum placed member 5 on node 1. |
| Traffic | 126 write/read pairs, 110 during reconciliation. On group 1, 13 completed pairs preceded the observation window and 14 followed it. |
| Integrity | Three placement windows at revision 43, all 24 pinned reads, eight final exact command replays and all 126 version floors passed. The removed container exited with code 0. |

Counter 4's eighth increment spanned the change. Seven attempts returned
`Unavailable` and one returned `NotLeader` without a leader hint, all
HTTP 503. The same command ID succeeded on attempt nine, 6.442 seconds
after the first attempt. All other writes and all linearizable reads
succeeded on their first attempts. The witness samples bracketed a term
change in 511 ms. They do not measure unavailability. The write began
about 3.66 seconds before the last old-term observation, so the election
alone does not explain the full delay.

After further increments, two other ingress nodes returned the original
result of 8 for the same command. Its [covering receipt version](../../../../crates/cellar/application/consensus/group_client/mod.rs)
had advanced from sequence 9 and index 24 to sequence 17 and index 40.
The final value remained 16. The audit repeated all 24 pinned reads and
confirmed the identical removal receipt. No duplicate increment was seen.

Other builds ran on the same physical host during both trials. The shorter
admission interval and fewer HTTP errors are observations from one run.
They establish neither a performance bound nor causation. Before expanding
movement concurrency, trace admission, routing and retries across joint
consensus and leader change. Require first-attempt continuity under a
declared arrival rate and deadline on independent hosts.

#### Handoff before promotion on 0c0d3a1dc

**The five-node first-attempt gate passed.** The earlier failure exposed
a gap between membership authority and execution authority. During joint
consensus an outgoing-only leader could still drive configuration while
the incoming-voter fence correctly blocked business execution. Routes
could still point at that leader. A leaderless refusal could also consume
the remaining dispatch attempts in one election turn. The original samples
cannot attribute each of the eight responses to a specific internal event.

The fleet now transfers before promotion as described above. The
[command dispatcher](../../../../crates/cellar/durability/raft/cell_groups/dispatch/command/owned.rs)
also backs off after a retryable, authenticated leaderless refusal within
the original deadline and attempt budget. An unknown outcome remains
ambiguous. The test still rejects any foreground HTTP retry.

The fresh Colima run removed node 2 again. This time it led group 0,
whereas the previous witness covered group 1. Eight counters shared four
RF3 groups. A closed-loop writer rotated through all four survivors,
waiting 100 ms after each quorum write and linearizable read pair.

| Observation | Result |
| --- | --- |
| Leadership | Node 2 led voters 1, 2, 3 with learner 4 in term 2. Node 1 was ready in term 3 at applied index 11 with the same voters and learner, then led final voters 1, 3, 4. |
| Overlap | Counter 5's third write spanned both leader samples and succeeded in 410 ms. The 110 ms observation interval does not measure downtime. |
| Management | All 56 requests returned HTTP 200, including nine archive waits. Movement admissions at 1.22 s and 7.44 s, placement complete at 17.87 s and removal confirmed at 32.27 s. |
| Traffic | All 195 pairs passed on their first HTTP attempts. 179 pairs ran in the background loop, 177 entirely within the management interval. Maximum loop latencies were 565 ms for writes and 40 ms for reads. |
| Integrity | Three placement windows agreed at revision 43. All 195 version floors, eight final command replays and 24 pinned replica reads passed. The departing container exited with code 0. |

Four additional exact replays through alternate ingress returned their
original results, including Counter 4's eighth increment and the overlapping
write. All 24 pinned reads passed again and the removal receipt was unchanged.
The first post-verification write took 3.68 s on its first attempt. The
run did not trace the cause of that latency. Other builds shared the Mac.
This sample establishes first-attempt success for this workload only.
Independent-host tests still need a declared arrival rate, latency budget
and coverage of sustained contention.

## Starting point

The following boundaries were inspected at `ad55cf497`.

| Current owner | Reuse | Required change or gate |
| --- | --- | --- |
| [Topology admission](../../../../crates/cellar/durability/raft/fleet_catalog/resources/intent/admission.rs) and [target definition](../../../../crates/cellar/durability/raft/fleet_catalog/resources/intent/records.rs) | Immutable operation identity, placement exclusion and revision checks | The current keep-set requires 4–64 nodes. Store a digest of a paged set. Keep the RF3 recovery-spare requirement. The proposed three-node exception in [capacity policy](capacity-and-scaling.md) stays out of this profile. |
| [Node registry](../../../../crates/cellar/durability/raft/fleet_catalog/nodes.rs), [catalog](../../../../crates/cellar/durability/raft/fleet_catalog/mod.rs) and [pure model](../../../../crates/cellar-logic/raft_fleet/topology/mod.rs) | Boot identity, durable receipts and conservative physical inventory | Current bounds include 64 nodes and 10,000 histories. Partition metadata, scans, discovery, trust distribution and verification. Qualify each bound independently. |
| [Balance search](../../../../crates/cellar-logic/raft_fleet/topology/balance.rs) and [resource owner](../../../../crates/cellar/durability/raft/fleet_catalog/resources/mod.rs) | Staged-path validation, reservations and recovery witnesses | Equal-copy search and two simultaneous resource-backed moves cannot be extrapolated to a large fleet. Add a streaming planner and partitioned admission. |
| [Automatic recovery](../../../../crates/cellar/durability/raft/fleet_catalog/resources/execution/service/recovery.rs) and [evacuation](../../../../crates/cellar/durability/raft/fleet_catalog/evacuation.rs) | One owner of conflicting disruptions, distinct failure isolation | Add a scale-in parent that coordinates children with the existing lifecycle owners. A blocked failure evacuation currently retains the shared slot. |
| [Removal verifier](../../../../crates/cellar/durability/raft/fleet_catalog/README.md#terminal-removal-and-recovery) | Full inventory, physical archive replay, fresh all-voter checks, exact joined stop and terminal receipt | Replace repeated fleet walks per node with shared verification per cohort. Preserve the current 60-second terminal freshness bound and all-history scope. |

## One request, one accountable result

A trusted autoscaler or operator submits a signed request through the existing
management boundary. This **proposed** request would shrink an enrolled fleet
of 10,000 distinct hosts using prequalified policy references.

```json
{
  "operation_id": "5a2da9f38b274a91a647364cf315fa24",
  "expected_generation": 42,
  "target_hosts": 5000,
  "failure_policy": "rf3-rebuild-one-host",
  "service_profile": "online-production",
  "budget_profile": "background-movement",
  "platform_policy": "protected-pool"
}
```

Bind the canonical bytes to fleet incarnation, authenticated principal, grants,
resolved policy digests and request ID. Allow exactly one of count or explicit
survivor set. Reject duplicates, conflicting retries, stale generations,
unqualified policies and impossible counts. Exact retries first read the
durable result, even after a response loss or generation change.

Preview returns the selected hosts, resource bottlenecks, migration bytes,
recovery witnesses, expected service impact and a range of completion times.
Preview grants no authority. Admission revalidates the inputs. Automatic mode
selects victims deterministically. Never substitute a different explicitly
named victim. Require a new authorized generation to change a pinned survivor
set. Supersession settles old children before new permissions take effect.

For autonomous count-based requests, the original grant can authorize the
controller to submit a successor generation under the same target, domain
rules, budget ceilings and service profile. For example, if a survivor fails
permanently, keep another still-eligible host instead. First fence the old
generation and reconcile its obligations. Never reuse a fenced boot, reverse
an accepted stop or silently change an explicit set.

```mermaid
flowchart LR
  R[Request] --> P[Prove complete plan]
  P -->|infeasible| X[Refuse with reason]
  P --> E[Exclude all departures from placement]
  E --> M[Move and verify group replicas]
  M -->|remaining work| M
  M --> D[Drain ingress and local work]
  D --> F[Fence boots and join stops]
  F --> V[Renew evidence and commit removal]
  V --> T[Reconcile provider retirement]
  T -->|another cohort| M
  T --> C[Verify actual fleet and complete]
  M -->|pressure or failure| H[Pause and reconcile]
  H -->|fresh feasible plan| M
```

Every stage can wait for evidence. Persist the stage, cause, retry condition,
last observed progress, exact children and unresolved obligations. A controller
restart reconstructs work from the journal. Its local queue has no authority.
A timeout is never sufficient evidence to start another mutation.

## Invariants and proof obligations

1. **Consensus owns membership.** Only the group can commit its configuration.
   Exactly one active membership change per physical group. A learner has no
   vote. Joint consensus requires both majorities. Preserve all ownership,
   term, incarnation, epoch, activation and durability checks.
2. **No new dependencies on departures.** After the exclusion transaction,
   every path that could create a new binding must reject excluded targets.
   All earlier permissions remain discoverable until consumed or durably
   fenced, including delayed requests.
3. **No unaccounted work.** Charge a move before issuing its permit. A timeout,
   process restart or missing sample cannot release charge. Never rely on
   later deletion of old disks to make an earlier prefix fit.
4. **No planned loss of redundancy.** The target must be caught up and ready
   before the old voter is displaced. Preserve the configured failure tolerance
   through preparation, joint state and settlement. No second replacement for
   this group until its preceding change is settled.
5. **No stop with a serving obligation.** Absence covers current and possible
   future authority, plus resident business work. A signed joined shutdown
   and a terminal removal receipt are distinct. Only the latter can authorize
   the platform to retire the exact instance.
6. **No weak fallback.** An ambiguous command retains its identity and original
   deadline. Neither leader advice nor catalog metadata establishes success.
   Preserve the existing external-effect contract, including uncertain outcomes
   and receiver deduplication. No new exactly-once claim for external systems.

## Plan the entire reduction before copying

### Pin the inputs

Take a consistent, paged inventory of namespaces, directory roots, all group
histories, active and outgoing voters, learners, prior and prospective bindings,
pending births, permits, retained images, transitions and unresolved actions.
Cross-check node inventories against authenticated membership and permanent
admissions. Reconcile differences before admitting a plan. Include cold,
parked, empty and dedicated hot groups.

Group by physical host, region, zone, rack and any shared fate declared by
policy. Collect effective capacity, resource floors, measured peaks, tenant
affinity, application/schema compatibility, traffic, leadership, backlog and
session dependencies. Mark missing or stale observations unknown. A closed
port proves neither isolation nor free capacity.

Separate durable inventory revisions from short-lived measurements. Stream
observations with their own observation times and conservative bounds. Renew
expiring inputs at the decision that uses them. A week-long transfer cannot
rely on last week's telemetry. Use only authenticated current boots when
debiting or granting authority.

### Select survivors and produce a checkable schedule

1. Reserve pinned services and failure-domain minima. For count requests,
   rank eligible removals by bytes, traffic, active leaders, nontransferable
   work, domain scarcity and correlated pair exposure. Break ties by stable
   host ID. Search alternatives before declaring failure.
2. Partition work by group history. Use capacity summaries per domain to
   generate bounded target lists, then inspect exact eligibility. Prefer
   retaining an existing safe voter over moving it for cosmetic balance.
   Exclude every future departure, existing or retired bindings, incompatible
   engines, colocated hosts and exhausted domains.
3. Assign the most constrained groups first. Minimize transferred bytes and
   leader changes subject to hard limits. Expand candidate lists and use
   bounded swaps or backtracking on contention. A search budget exhaustion
   returns `PlanUnproven`. Report `Infeasible` only with a checkable constraint
   violation. Never admit a partially solved plan.
4. Produce immutable pages containing each group's starting configuration,
   ordered one-voter replacements, final leader candidates, dependencies,
   staging peaks and per-failure repair choices. A separate deterministic
   verifier checks exact inventory coverage, every intermediate configuration,
   resource totals and scheduling constraints. It trusts no planner score.
5. Partition the schedule into bounded batches. Moves within a batch touch
   distinct groups. Reserve the sum of their worst overlapping demands,
   including any combination of unfinished and finished moves. Serialize
   dependencies on a released resource. This makes arbitrary completion order
   safe within the batch. Revalidate before opening the next batch.

For example, take `ABC` to `DEF` when all original hosts will retire. One
possible sequence is `ABC → DBC → DEC → DEF`. Each arrow is a full learner,
joint change, stable configuration and settlement. If A and D share a zone,
they can exchange that zone's seat on distinct hosts where policy permits.
Check both triples in each joint state. Never turn off A, B and C together
while they still hold votes. An intermediate domain violation invalidates
that sequence even if the final triple is legal.

### Prove capacity at every prefix

For each host and shared resource pool, compute the following vector inequality
component by component. Count slots, durable bytes, memory, CPU, IOPS, network,
leader capacity, archive replay, control-plane and provider limits. Account
for rate budgets over explicit time windows separately from resident resources.

```text
remaining physical use + unresolved debits + retained debt
  + peak additional demand of this batch
  + foreground growth allowance + emergency reserve
  <= qualified effective capacity
```

Use disjoint accounting categories. Credit materialization against an existing
debit only when the exact binding, owner and observed bytes match. Include WAL
growth, temporary fourth replicas, large-image promotion, pinned snapshots,
readers and the physical cost of source retention. A moved leader can shift
CPU and I/O before any bytes leave its source.

For every allowed single-host failure, remove its capacity and all dependent
services. Verify a surviving majority of each applicable voter set and find
a simultaneous RF3 repair assignment for **all** affected groups, including
leader load. A zone-loss profile repeats this over whole zones. Do not infer
zone recovery from a host-loss witness.

Store sparse charges keyed by failure scenario and resource owner. Sum
concurrent repairs within one scenario before taking a maximum across mutually
exclusive scenarios. For a batch, cover the worst reachable old, joint and new
states, including stranded learners and retained debits. A conservative upper
bound is acceptable. If the proof is too costly or fails, shrink the batch
or refuse. Restrict repairs to eligible survivors for the final target.

A failure in joint state first reconciles that exact transition under both
majorities. A witness must cover its legal completion or safe cancellation
point before planning a different repair. If a scenario needs two simultaneous
losses from one RF3 triple, refuse that failure policy.

## Scale the control plane without splitting authority

### Commit boundary

Keep the current object-store head CAS as the reference implementation for
small fleets. For large fleets propose a partitioned catalog with **durable,
strictly serializable transactions** over bounded key sets, conditional
versions, snapshot scans and exact operation lookup. This is a new backend
requirement. Independent object-store CAS calls on several keys do not supply it.

One implementation could use independent replicated metadata partitions with
durable prepare records, a replicated transaction decision and idempotent
participant recovery. A prepared participant keeps its locks and charges
until it proves the decision. An unavailable decision blocks conflicting work.
Readers must resolve intents consistently. Qualify transaction isolation and
crash recovery independently before enabling this backend.

Use one authoritative catalog per fleet incarnation. No dual admission via a
legacy root. Keep numeric format markers at 1 and use a hard protocol cutover
with matching binaries and a fresh compatible catalog. Converting a live
small-fleet catalog requires a separate authority-transfer design. Keep large
immutable plans, archive objects and proof pages content-addressed. A journal
transaction names verified digests before consumers may act on them.

| Partition key | Durable state and owner |
| --- | --- |
| Fleet incarnation | Infrequently changed policy, admission generation, survivor-set digest, parent operation and conflicting disruption owner |
| Namespace and group history | Current placement revision, member high-water mark, permit sequence, movement journal and dependency references |
| Host identity and boot | Lifecycle epoch, eligibility, conservative reverse index, capacity ledger, work and finalization guards |
| Resource pool and budget allocation | Bounded allocations to workers, repair reserves and outstanding charges |
| Operation and partition | Immutable page references, work cursor, completion evidence and retryable effects |

Read the current admission generation in every placement transaction. Avoid a
write to a common fleet counter on every move. Allocate disjoint portions of
shared budgets transactionally to partitions. Return only demonstrably unused
allocations. Expired worker leases affect scheduling alone. The fleet
generation intentionally serializes rare policy changes.

### Race-free exclusion and work admission

Publish the verified plan digest, pinned survivor set, parent operation and
new exclusion generation atomically against the validated inventory. Validate
large snapshots with per-partition revision fences and the cut protocol below.
A request with stale inputs must replan. Excluded hosts still run existing
work and consensus. Do not mark thousands of hosts offline.

All birth, split, merge, recovery, park/wake, operator, automatic placement and
repair writers must participate. An operation admitted before exclusion owns
a durable prospective reference. Reconcile it or commit its cancellation fence
before proving absence. A later admission checks the exclusion inside its
transaction, even if placement was computed earlier. New groups use survivors
and their reserved growth budget. Enrolling cells in an existing group still
charges projected growth.

A worker proposes the following admission as one bounded transaction.

```text
read parent generation, policy and exact group revision
require running scope, qualified source and target boots, eligible destination
require no conflicting group permit and fresh quorum evidence for that revision
validate current host, domain, failure reserve and shared budget versions
claim next group sequence and fresh member ID
write immutable move identity, debits, permit and all prospective reverse references
commit or resolve the same transaction ID
```

The exclusion generation permits one narrow exception for existing ownership.
A departing voter may remain in both halves of an intermediate swap, retain
its vote or lead while required for continuity. It cannot acquire a new
binding. Validate the configuration delta against the previous committed set
so exclusion does not accidentally prevent evacuation of a group with several
departing voters.

Perform no Raft or provider RPC inside that transaction. After commit the owner
rechecks exact group, configuration, term, boot, permit and resource claims
at execution. A new leader may resume the same operation from current proof.
The actual Raft configuration change is ordered by the group log. A stale
catalog observation cannot authorize a second live action.

A reverse reference is added before any action can create a dependency. Keep
old and new references through joint state, uncertain outcomes and worker
cleanup. Drop a reference only after proving the dependency gone and any
delayed grant ineffective. Store inactive disk debt separately. Audit the
index against the authoritative history and admission journals. An unexplained
mismatch blocks finalization.

### Bound the work

Use a fixed number of partition workers with bounded pages, bytes, outstanding
RPCs and durable cursors. Reassign work by generation and exact receipt.
Deliver only relevant routes and boot changes to each host. Use targeted
probes, hierarchical summaries and bounded fallback discovery. Never require
every host to poll every other host or hold the entire placement map.

With N hosts, G groups, M replacements and K candidate hosts per step, aim
for one streamed inventory pass over hosts, memberships and outstanding claims,
then about M × K candidate evaluations before bounded retries. Additional
failure proofs, constraint search and revalidation have separate work limits.
A full scan per victim is unacceptable. Large plans can spill to immutable
pages. Bound queue memory independently of fleet size and account for stored
plan, receipt and tombstone growth.

Keep metadata off the ordinary business acknowledgment path. Controller or
catalog loss stops new permissions, removals and placements. Established
groups retain normal quorum, archive and resource rules. Existing commands
may still depend on discovery, S3 or bounded log headroom. Never claim
unlimited service through a control-plane outage.

## Move a group while it serves

Each row is a restartable step under the same move ID. Persist the next
permitted effect before dispatch. Observe committed facts before advancing.

| Step | Required evidence and action |
| --- | --- |
| Prepare | Obtain fresh safe ReadIndex and durable apply for the exact configuration. Require three healthy voters, valid membership revision, published roots, no unfinished configuration and enough spare resources. Wake parked groups through their quorum protocol first. |
| Seed | Use the existing authorized learner path. Register the exact fresh binding, pin a consistent group checkpoint and install the full manifest, SQLite/LTX dependencies, receipts, client floors, pending effects and archive references. Bound and charge snapshot bytes, workers and retained log. |
| Catch up | Continue serving on existing voters. Stream committed deltas in order, validate checksums and a fresh committed barrier, persist and apply through that position. Recheck lag, sustained catch-up rate, schema, execution readiness and every resource gate. Snapshot completion alone is insufficient. |
| Handoff | If the leader must leave, select a current, caught-up eligible voter that will remain through the change. Warm its execution path. Transfer leadership under the existing authority checks. Observe an actual new term, leader, current quorum and published readiness before proceeding. |
| Replace | Recheck leader, permit and actual configuration. Commit promotion and old-voter removal through the existing joint protocol. Replicate and durably apply under both majorities. Finish leaving joint state. Never remove first or count the learner as a vote. |
| Settle | Obtain fresh proof of the exact stable triple, no outgoing voters or learners, matching history and consumptions, and all three published through the fixed cut. Verify route discovery and archive obligations. Join physical work, record retained charges and update references and receipts atomically. |

If no current voter survives the entire plan, elect a retained intermediate
leader for the first swap, then hand off to a qualified newly promoted voter
before the intermediate leader leaves. Keep old ingress reachable until the
replacement path is verified. A leader change does not by itself retire a
node, establish read authority or transfer a live socket.

Before joint entry, an abandoned learner requires actual Raft removal or proof
that it never entered, an effective fence against delayed admission, and
joined cleanup. After joint entry, reconcile the logged transition to a stable
state. Never infer its phase from a missing reply. Persist all charges while
the outcome is uncertain.

### Protect business operations

| Workload | Required continuity mechanism |
| --- | --- |
| Commands and strong reads | Keep multiple healthy ingress paths. Route through authenticated current members, invalidate stale advice and verify authority at the destination. Retain original command and retry window. Retry only where allowed and reconcile uncertain execution by the same ID and receipt. Never downgrade consistency or durability. |
| Long invocations and transactions | Complete entered work under existing ownership or use its durable interruption contract. An unresolved outcome blocks unsafe handoff. No replay of arbitrary handler code or external calls to hide a deadline miss. |
| Alarms, queues, workflows, outbox and external providers | Preserve committed schedules, cursors, leases, deduplication state and pending results. Fence previous owners, prove successor readiness and verify provider custody. Check overdue work independently of foreground latency. |
| HTTP streams and WebSockets | Route new connections away first. Hold the original transport until natural completion or a qualified transparent handoff. Application-level reconnect counts only when the service contract explicitly allows it. An unbounded nontransferable session pins its host. |
| Local handlers, volumes and auxiliary services | Inventory them before victim selection. Require an owning handoff and readiness proof or pin their hosts. Include service discovery, connection pools, background producers and all exposed ingress addresses. |

A strict profile needs a stable ingress endpoint independent of the pool being
shrunk, sufficient healthy routing alternatives and bounded handoff delays
inside the shortest supported deadline. Warm the next voter and release queued
calls only through its verified authority. Reject workloads that rely on an
unmovable address, process-local state or unbounded buffering. Test new cell
creation and cold reads during handoff as well as existing warm writes.

### Feedback and fairness

Reserve CPU, network, disk, apply queues, transport slots and control credit for
foreground work, replication, heartbeats, elections and emergency repair.
Issue separate rate and concurrency budgets for seeding, log catch-up, leader
handoff, archive verification and physical stops. Enforce them at source,
destination, network link, rack, zone and provider. Avoid simultaneous
handoffs of a tenant's critical groups.

Start with a representative canary including hot, cold and large groups.
Advance only after consecutive healthy observation windows covering the
service profile. Increase slowly within the verified batch budget. Reduce
concurrency immediately on pressure. Freeze new work on stale telemetry,
failed health checks, missed deadlines or depleted repair reserve. Already
admitted joint transitions retain dedicated progress capacity.

Track worst affected groups and tenants as well as fleet percentiles. A hot
group whose sustained write rate exceeds available catch-up bandwidth cannot
drain. Defer it, allocate qualified spare bandwidth or revise the plan. Do not
throttle business writes to manufacture a passing migration rate. Prevent
starvation with bounded per-tenant queues and age-based scheduling.

## Retire hosts only after proof

A **cohort** is a set of departing hosts sharing one removal verification.
Use one host per cohort initially. Larger cohorts require a qualified parent
disruption owner and disjoint, durable child stop grants. Never interpret a
batch of independent single-host stop requests as such a grant.

Prefer a single final cohort after all replica movement if protected capacity
can remain online that long. For staged infrastructure release, compute the
complete final placement first, then retire successive cohorts. Future
departures remain excluded as destinations and continue existing service.
Every cohort must leave a feasible remaining schedule and reserve. Never
issue a stop to any host that still serves a dependency.

### Consistent cut across catalog partitions

A plan or proof cannot combine unrelated snapshots. Use this proposed barrier
for decisions spanning more keys than one bounded transaction can validate.

1. Pin the fleet generation, immutable partition map and expected partition
   ranges. Scan versioned pages and reconcile a gap-free journal of changes
   since the scan began. Track newly created, retired and changing histories.
   Verify exact range coverage and content digests, including empty ranges.
2. Issue a unique barrier ID for one operation, phase and revision. Every
   participating partition atomically checks its revision and seals the
   relevant mutation classes against that ID. Mutations conflict on the
   same local guard. Resolve earlier prepared transactions first. Recompute
   changed pages. No missing partition may be counted as empty.
3. Aggregate immutable, authenticated acknowledgments in a bounded tree.
   Bind each to the same barrier, root, scope, range, revision, inventory
   digest, proof challenges and expiration constraints. Check ordered,
   disjoint coverage up to the pinned root. A sealed partition cannot unseal
   unilaterally or accept a conflicting mutation.
4. A single durable parent decision commits the verified result or aborts
   the barrier. An abort cannot undo prior committed physical effects. Each
   participant reads that exact decision and installs the new generation
   before reopening. A lost decision reply is reconciled by ID. Never unlock
   on timeout alone. Fence partition splits and ownership changes throughout.

Seal only at the end of preparation. Keep seals short by bounding work and
aborting incomplete rounds early. Stage expensive archive replay and page
verification outside the seal. Ordinary Raft writes do not take a placement
guard. Reserve precreated group capacity for births. If a conflicting operation
is needed for service, abort the barrier for it and retry with new evidence.
If this cannot fit the declared deadlines, refuse online admission.

Use a common verifier's monotonic challenge start to bound the age of all
fresh responses, including transit, tree reduction, queueing and commit.
Require a decision primitive that enforces the time bound at the commit
point or conservatively includes a proven commit bound. Never compare raw
monotonic clocks across hosts. On verifier replacement, discard volatile
health evidence and issue a fresh challenge. Keep historical archive cuts.

The terminal challenge runs after expensive preparation. Partition verifiers
issue their probes concurrently, return a digest plus complete range coverage
and retain the exact observations for audit. Each aggregation level checks
the challenge nonce, membership revisions and authenticated participants.
The coordinator can commit only before the original deadline. No renewal of
a page or subtree extends that deadline.

### Proof and physical lifecycle

1. **Drain.** Require an empty conservative dependency index for every retiring
   boot, reconciliation against complete inventory, zero unresolved grants
   involving it and physical worker closure. Prove load balancer withdrawal,
   client route convergence and application drain independently. Preserve
   access needed by the controller and existing peers.
2. **Verify before stop.** For each live group establish a fixed committed
   publication cut, three verified surviving published positions, stable
   configuration and physical replay of the exact immutable archive closure.
   Every member of the cohort must be absent. Later business writes can
   advance without resetting that cut. Changed configurations or new histories
   require new evidence. Verify full coverage and current health at the barrier.
3. **Fence new boots.** Atomically commit the cohort's Finalizing decision
   binding exact instances, boots, processes, engines, disks, epochs and
   selectors. A concurrent restart either invalidates the proof or loses to
   the fence. Preserve the existing separation between finalization and stop
   permission. Recheck inputs before each bounded stop grant.
4. **Join.** Each host validates the rooted selector, synchronizes acceptance
   with its durable local stop guard, shuts down in Preserve mode and joins
   all owners. Require the exact signed closure. A lost reply reopens that
   request. An unreachable process or failed closure publication stays
   unresolved. Permanent isolation uses its separate trusted failure path.
5. **Renew and remove.** Reopen the verifier after physical joins. Repeat
   required archive verification. Renew safe ReadIndex and published position
   evidence from all three replicas of every current live history at their
   fixed cuts. Reprobe every surviving process. Renew changed proofs and
   check the 60-second bound at the terminal decision. Commit one cohort
   receipt root with exact child receipts and permanently revoked identities.
6. **Release infrastructure.** The adapter consumes only committed child
   receipts. Terminate by immutable provider instance and generation, using
   an idempotency key. Reconcile unknown results by that exact identity.
   Never act by mutable host name or generic pool count. Keep retired disks,
   archives and tombstones under their own retention policies.

The shared sweep is valid only when it proves the **union** of the cohort's
obligations, including all current groups and all survivor checks. A change
after the pre-stop decision can block a subsequent grant or removal. Keep
already stopped boots fenced while refreshing evidence. A missing closure
prevents cohort completion. Do not silently drop a failed child.

The parent completes only after actual provider inventory matches the intended
survivors, all children and budgets reconcile, every live group has its
verified serving configuration, routes and service metrics have stabilized,
and the final recovery reserve is proven. Expose separate counts for moved
replicas, joined hosts, committed removals and confirmed platform retirements.

### Why removal is safe

Every possible reference was either admitted before exclusion and must be
settled, or is rejected by the new generation. Adding a reference precedes
physical authority. Removing it requires proof of effective revocation.
Consequently a verified empty set stays empty while excluded. This negative
fact survives controller restarts. Positive health and capacity facts expire.

A committed configuration transition preserves the group's history. Any two
majorities within one triple intersect. Raft's log freshness and commit rules
apply throughout the joint step, which requires a majority of each triple.
Induction over settled swaps preserves the committed
prefix even if the final triple is disjoint from the first. Removal follows
committed absence, so powering off a retired host removes no current vote.
This argument assumes correct Raft persistence, trusted boot fencing and
complete admission coverage. Qualification must try to falsify each assumption.

## Interruptions and recovery

| Event | Automatic response |
| --- | --- |
| Worker crash, duplicate controller or lost CAS/RPC reply | Read the exact decision, log, permit and physical receipt. Continue from the proven step. Reject a conflicting payload. No expiry-based reassignment of authority. |
| Failed voter or domain during movement | Stop optional starts, preserve joint progress and consume the preverified repair budget. Reconcile the current permit before any competing repair. Pause insufficient-quorum groups and escalate without forcing membership. |
| Emergency repair needs the disruption owner | Freeze the parent, settle or fence conflicting actions and record an exclusive handoff to the existing failure owner. Preserve exclusions and charges. Resume only after terminal repair and a new plan proof. If safe transfer is unavailable, stay blocked. |
| Controller, archive, platform or telemetry outage | Preserve current ownership. Retry with bounded backoff and jitter. No fabricated freshness, archive coverage or physical closure. Surface headroom until foreground impact. |
| New demand, invalid capacity or topology drift | Consume only reserved growth capacity. Stop new moves before exhausting it. Recompute the affected assignments and reverify the whole remaining schedule against a fresh cut. |
| Cancel or change target | Fence new admissions. Settle earlier grants, complete joint transitions and reconcile irrevocable stops and removals. Use the local stop fence for still-reversible work. Report partial effects and retained debt. Reopening requires a new eligibility proof. |
| Provider kills a protected instance early | Mark a platform contract violation and enter failure handling. Never represent the loss as a successful planned stop. |

Expose status with generation, stage, remaining bytes, slowest stage,
service budget consumption, affected groups, outstanding obligations, oldest
unconfirmed effect and exact blocker. Keep high-cardinality identities in
paged diagnostic records. Alert on safety disagreement, repeated stale cuts,
no progress, lost quorum, service regression and provider drift. Permanent
infeasibility needs a policy or capacity change, never a silent downgrade.

## Worked reductions and bottlenecks

Run the [offline model](scale_in_model.py) from the repository root.

```sh
python3 docs/design/multi-raft/fleet-operations/scale_in_model.py
```

The fixture has five equal zones, three distinct zones per group, equal slots,
fresh eligible bindings and no unrelated occupancy. It replaces each displaced
copy once in the same zone. Under these assumptions the number of moves reaches
the lower bound of one move per departing replica. It distributes the final
copies of each hypothetical failed host across its surviving zone peers.

| Hosts | Physical groups | Copies per host before → after | Moves | Maximum extra slots on a survivor after one final host loss |
| --- | ---: | ---: | ---: | ---: |
| 100 → 50 | 10,000 | 300 → 600 | 15,000 | 67 |
| 10,000 → 8,000 | 1,000,000 | 300 → 375 | 600,000 | 1 |
| 10,000 → 5,000 | 1,000,000 | 300 → 600 | 1,500,000 | 1 |

For the last row, 600 slots per survivor fit the steady state exactly.
Recovery still fails at that limit. With 1,000 hosts per remaining zone,
each of a failed host's 600 replicas can go to a different peer. This needs
at least 601 slots on the busiest target, before staging, debt, growth or
other limits. One extra slot is specific to this fixture.

At an illustrative 64 MiB per seed and 10 GiB/s of usable aggregate background
throughput, the two large reductions need at least 36.6 TiB and 91.6 TiB
of seed traffic, or 62.5 and 156.25 minutes respectively. WAL catch-up,
retries, checkpoints, leadership, archive replay and provider work add cost.
Doubling per-host load can violate the foreground envelope before disk fills.

For each stage, divide its work by its measured sustainable service rate.
Take the maximum across overlapping stages and account for serialized critical
paths. Check per-host and per-link bounds as well as aggregate throughput.
For example, one million live groups require three million fresh replica
observations per terminal sweep. A 60-second window requires **at least
50,000 replica observations/s**, plus process probes and decision time.
Batch transport while retaining independent group proofs. If that rate cannot
be sustained with headroom, this scale is unqualified. Reducing cohort size
alone cannot solve the full-sweep constraint.

The model also checks 648 single-host quorum combinations during replacement
of all three voters. It enumerates one permit racing exclusion and stop.
Ignoring a pending permit produces the counterexample
`admit → exclude → stop → deliver`. Keeping it until a committed fence or
settlement prevents that trace in the model. These checks cover arithmetic
and a small state space. They exercise no running cluster, resource timing,
Raft log implementation or distributed transaction backend.

## Delivery and acceptance

Keep this capability default-off. Qualify each stage before raising the
advertised envelope. Do not change historical FO or MR acceptance results.

| Stage | Owner and deliverable | Exit condition |
| --- | --- | --- |
| 1. Specify and model | Pure decisions in `cellar-logic`, exact request and receipt schemas, restartable parent and child state machines | Exhaustively explore small interleavings with delayed permits, cancellation, restart, duplicate delivery, stale generation, joint loss, partial cohort closure and lost decisions. Check invariants and eventual progress under fair healthy schedules. |
| 2. Single-cohort reference | Existing catalog adapter, SDK and authenticated fleet management, protected infrastructure test adapter | Within current bounds, automate a complete reduction through provider confirmation. Exercise all-voter replacement and live traffic with the current single disruption owner. Reject unsupported services and premature termination. |
| 3. Partition and verify | Partitioned catalog, reverse indexes, budget accounting, planner and independent verifier | Differentially compare small cases with the reference. Test serializability, phantom insertions, partial prepares, barrier crashes, partition reassignment, bounded scans and stale decision replay. Prove no admission bypass. |
| 4. Parallelize | Node-owned execution-domain workers, separate repair budgets, cohort verifier and lifecycle service | Demonstrate safe concurrency under saturation, cancellation and shutdown. Verify every original history, all three positions and archive coverage inside the specified gates. No unbounded per-cell tasks, queues or fan-out. |
| 5. Qualify | SDK, native and fleet harnesses, real provider and independent hosts | Pass the matrix below with retained observations. Enable only the tested workload, failure, capacity, storage and infrastructure profiles. |

### Required experiments

- Run small exhaustive layouts and 100, 1,000 and 10,000-host tiers. Include
  1%, 20% and 50% reductions, uneven zones, arbitrary explicit victims,
  repeated scale-out/scale-in, mixed hardware, groups with zero to three
  departing voters and simultaneous new demand. Test a final fit with no
  legal prefix, exhausted search and aggregate capacity hiding a scarce zone.
- Inject failures before and after every durable decision and external effect.
  Include a partitioned old leader, failed target after seed, controller death
  in joint state, replayed permit, restart versus stop, partial provider success,
  pending birth during exclusion, concurrent split, corrupt archive, stale
  health proof, fenced boot return and a second failure removing quorum.
- Maintain an independent per-cell command and effect ledger. Check
  linearizability, all acknowledged versions and results, exact receipt replay,
  client floors, absence of duplicate committed changes, external delivery
  obligations and read consistency through restart. Audit every removal
  against real memberships, placement grants, physical workers, provider
  inventory and retained disks. Verify restore from the promised archive cuts.
- Drive production-like hot and cold SQL, KV, queue, alarm, workflow, provider,
  streaming and session traffic through SDK and public ingress. Record original
  deadlines, redirects, retries, lost replies, ambiguous results, time to first
  success after handoff, deadline misses, tail latencies, successful throughput,
  backlog age and disconnects. Count probes of every quiet group. Include
  elections and all failed attempts in the report.
- Predeclare workload, service bounds and matched controls. Require zero
  correctness violations in every run and zero movement-induced service
  failures in the healthy online profile. Any unexplained breach fails
  qualification. Measure emergency recovery separately. Repeat matched runs
  and the [fleet soak](qualification.md) with enforced budgets, real failure
  domains and actual storage and termination adapters.
- Record exact source, policy, placement, seeds, fault schedule, peak resources,
  per-stage rates, transaction conflicts, proof age, pause reasons, retries and
  signed terminal evidence. A simulator can reject a design. Only deployed
  qualification can establish the 10,000-host service envelope.

### Extension boundaries

Keep deterministic selection, resource accounting, failure scenarios and
schedule verification separate from catalog transactions and physical effects.
Allow new placement heuristics, workload handoff adapters, provider drivers
and qualified failure-domain policies without letting them grant votes,
weaken the verifier or authorize stop. Unknown capabilities block selection.

RF5, cross-cluster migration and automatic recovery after lost quorum require
separate consensus, authority and qualification decisions. None is a
prerequisite for a healthy planned RF3 reduction.
