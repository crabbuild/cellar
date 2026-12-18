<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Fleet durability and safe node removal

Purpose: Specify when ordinary Fleet can acknowledge from peer disks, how to bound pending uploads, and how to retire a disk without losing another owner's recovery log.

**Proposal for review against `fd65e2e3e`.** All new names, records, limits
and operator actions below are proposed. No new runtime guarantees are in
force. Start with the [implementation plan](implementation.md), check the
[delivery queue](tasks.json) and use the [qualification protocol](qualification.md)
to accept each change.

[Design library](../README.md) · [Current topology](../../13-fleet-topology.md) · [Authority decision](../../adr/002-cell-authority-and-proof.md)

## Decision

Keep one bucket-leased owner per cell and one replicated log per owner node.
Allow deployments to require two independent follower disks before using
the peer path. When that path is ineligible, require bucket proof. Bound
the amount of acknowledged history still dependent on peers. Require
evidence that every dependency on a departing disk has ended before
authorizing its removal.

A three-zone installation illustrates the contract. A owns a cell and
recruits B and C in separate zones. Both must sync the write. If C stalls,
a success can still come from the bucket. If A and C later disappear, B's
sealed complete range and the bucket history can support recovery. Neither
the location of the next owner nor a recovery deadline follows from that proof.

The scope is ordinary bucket-backed `NamespaceMode::Fleet`, including
embedded applications, the daemon and nodes running bucket-only. Raft
voters, consensus, group archives and [managed Raft operations](../multi-raft/fleet-operations/README.md)
remain independent. This design assumes trusted hosts, reliable disk sync,
conditional object writes, complete listings and retained store contents.
It supplies no guarantee after destruction of every required copy.

## What exists and where to change it

| Boundary | Observed behavior at the baseline | Gap |
| --- | --- | --- |
| [Owner selection](../../../crates/cellar-logic/lib.rs) and [balancing](../../../crates/cellar-logic/rebalance.rs) | A node with room can claim an unowned cell. A conditional write serializes ownership. Balancing moves eligible dormant cells by weighted count. | Equal counts can hide hot owners and overloaded log followers. |
| [Log manager](../../../crates/cellar/durability/log/mod.rs) and [health decisions](../../../crates/cellar-logic/log_evict.rs) | Maintenance targets two live, eligible peers. One can form a healthy ensemble. Probes, hedges, quarantine and swap limits already exist. | Candidate order gives no domain separation or aggregate incoming-load guarantee. |
| [Log rules](../../../crates/cellar-logic/log_tier.rs) and [output barriers](../../../crates/cellar-logic/output_gate.rs) | All installed members must confirm a contiguous prefix. A covering bucket proof requires current ownership verification. | No explicit deployment minimum above one follower or per-operation bucket requirement. |
| [Replication policy](../../../crates/cellar/durability/replication/options.rs) and [replication loops](../../../crates/cellar/durability/replication/backend.rs) | Default flush cadence is two seconds. `ship_loop` pipelines captures. `bundle_loop` collects outstanding rows across dirty cells and [encodes](../../../crates/cellar-ltx/src/bundle.rs) a second contiguous payload. | A timer cannot guarantee coverage during a stalled PUT. Bound both pending peer history and transient buffers. |
| [Retention and recovery](../../../crates/cellar/durability/log/recovery_progress.rs) and [node leases](../../../crates/cellar/fleet/ownership.rs) | Recovery checkpoints can save repeat reads. The predecessor still needs a sealed complete follower witness when `may_have_fleet_acks` is set. | A donor's completed cell handoff alone cannot justify erasing incoming peer logs. |
| [Adapter counters](../../../crates/cellar/actor/output_proofs.rs) | Counts and elapsed time describe completed adapter waits before final authority checks. | Expose the final decision, actual placement, pending coverage and blocks separately. |

The [recorded loss of a sole follower](../outbox-implementation-status.md#2026-10-15-refuse-recovery-after-durability-proof-loss)
motivates the retirement protocol. A destination could no longer prove its
log after another node's disk disappeared. Current startup correctly refuses
a successor without evidence. Keep the [missing-witness regression](../../../crates/cellar/tests/native_node.rs)
and [corrupt-bundle regression](../../../crates/cellar/tests/native_log.rs)
as permanent release gates.

## Policy and responsibilities

Preserve existing Rust struct literals and entry points. Add an opt-in
`FleetDurabilityPolicy` through a new SDK startup builder or overload that
feeds the same internal start path as [Node](../../../crates/cellar/node/embedded.rs).
Keep [LogOptions](../../../crates/cellar/durability/log/options.rs) and
`ReplicationOptions` intact. Resolve daemon settings once at startup.
All replacement ensembles inherit the validated policy.

| Proposed input | Rule |
| --- | --- |
| Profile | Existing starts retain today's behavior. An explicit protected profile requires all applicable limits and deployment identity. Bucket-only always requires bucket proof. |
| Placement | `1 <= minimum_followers <= target_followers <= 2`. Count remote disks only. Require distinct physical hosts in protected mode. Optionally require distinct zones including the owner. |
| Topology identity | Trusted deployment mapping of node and persistent disk lineage to physical host, region and zone. Use a revision and digest. Never infer placement from IP or a peer's arbitrary label. |
| Exposure limits per owner | Positive maximum unique uncovered LTX bytes, LTX row count and oldest age. Count physical rows independently of request count. Cap metadata, pending operations and concurrent reservations too. |
| Work limits per node | Explicit ship, bundle, upload, follower spool, recovery scratch and control reserves. Validate peak memory, disk and item budgets together, including one largest supported entry. |
| Timing | Positive observation expiry, cooldown and proof deadlines. Reject arithmetic overflow, inconsistent thresholds and a profile whose configured upload paths cannot drain. |

Publish an immutable profile under the fleet's bucket prefix. Pin the expected
digest at deployment. Include that digest in protected lease, ensemble and
peer admissions. Reject missing or conflicting authority configuration at
startup. Keep the digest fixed until a coordinated cutover. A valid smaller
eligible set at runtime can force bucket proof. A profile mismatch cannot
silently select a weaker profile.

Use the following three profiles for the first lab campaign. The
protected profile is opt-in. All rows retain the existing takeover
interlock, including a bucket-only successor of a Fleet owner.

| Profile | Minimum / target remote followers | Successful output requires |
| --- | --- | --- |
| Bucket control | Peer path disabled | Verified bucket coverage and current cell ownership |
| Existing Fleet control | 1 / 2 | All installed followers or valid bucket proof |
| Protected three-zone trial | 2 / 2 | All installed followers across three distinct hosts and zones including the owner, within exposure limits, or valid bucket proof |

For deterministic boundary tests set the protected trial to 10 seconds,
256 MiB and 100,000 uncovered LTX rows per owner. Resume below half of
each threshold after at least one new coverage confirmation. Use smaller
limits for exhaustive tests. Size deployed limits from observed capture
rates, reserved disk, upload drain rate and tolerable recovery work.
For example, at 64 MiB/s with uploads stalled, the byte limit binds in
four seconds even if the age threshold has yet to fire.

Place pure policies, counters and transitions in focused `cellar-logic`
modules. Return effects to the actor for storage, clocks and peer operations.
The host owns bounded workers, physical reservations and completion events
on the execution domain. No synchronous guard crosses an await. A cancelled
waiter leaves entered work owned until completion, fencing or joined shutdown.

## Write and recovery invariants

```text
SQLite commit -> capture (cell, epoch, ticket, through TXID)
                   |                         |
             eligible peer path        bucket upload
             reserve before send       verify covered prefix
             every member syncs        validate bundle epoch if used
             confirm log activation    verify cell owner and epoch
                   |                         |
                   +--- eligible proof ------+
                                |
              actor validates position and live authority
                                |
                  release output or report failure
```

1. Bind every decision to the cell activation, owner epoch, ticket and
   required position. Bind peer work to owner node, lineage, generation,
   log epoch, immutable member set and policy digest. Never compare cell
   TXIDs to node-log offsets. A reused node name cannot inherit evidence.
2. Before the first peer credit, confirm the existing lease writer applied
   `may_have_fleet_acks=true` to the open epoch. Preserve it through every
   renewal and recovery claim. Never clear it in that epoch, even at zero lag.
3. Preserve `ack_fleet_allowed` for **every installed follower**. A minimum
   of one permits forming a one-member ensemble. In a two-member ensemble
   a single response never suffices. A failed append invalidates credit for
   the failed round and later speculative rounds. Keep reservations until
   late replies can no longer publish credit.
4. Accept bucket credit only for complete, ordered coverage of the required
   position. Preserve post-PUT open-log validation for bundles and
   `VerifyOwnership` for bucket output. A locally committed transaction,
   attempted PUT, stale cache, empty scan or timer expiry supplies no proof.
5. Keep all channels behind the same output rules, including dependent reads,
   outgoing calls, alarm settlement and delivery. An unknown post-submit
   outcome retains its identity. Reconcile the application's receipt before
   replay. Never retry a mutation with a new identity merely because proof
   timed out.
6. Before changing membership, stop new peer credits, settle outstanding
   rounds and force bucket coverage for active cells **and stopped tails**.
   Use `may_reconfigure` and `all_fragment_rows_tiered`. Conditionally install
   a new epoch, reset sequence and truncation state, then resume shipping.
   On an ambiguous publication reread the exact lease and reconcile.
7. Preserve recovery before lease replacement. Seal before certifying.
   Validate every retained bundle and the complete required follower range.
   Preserve the predecessor on missing, incomplete or corrupt evidence.
   Only authoritative epoch advancement or sealing permits fragment cleanup.
   A restored witness may unblock a retry. A loss diagnostic never does.

Membership change and final seal have different coverage requirements.
A verified bundle can cover the old epoch during reconfiguration. A
graceful seal requires per-cell coverage of all shipped history, no
in-flight batch and the same open epoch. Keep `graceful_seal_allowed`,
the final tail check and the uncovered bundle scan together. Never infer
successful sealing from a stop request or the end of the process.

## Selecting and replacing followers

Store the trusted host and zone mapping separately from sampled load.
Filter expired, self, draining, retiring, quarantined, incompatible and
capacity-exhausted candidates. Exclude duplicate physical disks. A missing
or stale placement fact excludes that candidate. If the owner's identity
cannot be verified, fence its peer path.

For up to two members, choose a legal set, preferring the target width.
Use bounded search over a deterministic candidate order. Among valid sets,
minimize the highest projected incoming disk utilization, then replicated
bytes per second, fsync p99 and number of changed members. Break ties with
a stable digest of owner and candidate identities. Charge incoming streams
against a follower-local admission budget before accepting appends.

A sample informs selection only. The receiver enforces its own limits and
validates the exact assignment. Re-evaluate a healthy full ensemble when
eligibility changes, even if a replacement has the same width. Retain the
current valid set on inconclusive load data. Require sustained benefit and
a cooldown for discretionary moves. Safety violations disable peer credit
immediately, independent of cooldown.

| Situation | New output behavior | Recovery action |
| --- | --- | --- |
| Valid set and exposure within bounds | First eligible covering peer or bucket proof | Continue paced uploads |
| Insufficient legal peers, lost assignment or failed append | Wake direct bucket sync immediately | Drain old epoch, repair and revalidate |
| Bucket unavailable, current lease and eligible peers | Peer credit only within remaining limits | Retry coverage with bounded workers |
| Exposure limit reached | Require bucket proof. Refuse new mutations before execution if no funded capacity remains. | Reserve capacity for drainage and lease renewal |
| Lease expires, authority conflicts or activation is fenced | Stop serving under that authority | Reconcile through ordinary predecessor recovery |

## Bounding exposure and memory

Use two separate ledgers. **Exposure** measures history that could require
a follower for recovery. **Work reservations** measure live memory, disk
and tasks, including duplicated buffers. Either can fill independently.

### Exposure ledger

The replication owner serializes reservation, ordered completion and coverage
advancement. Key rows by session, log epoch, cell, cell epoch and TXID.
Store lengths, first monotonic reservation time, associated ticket range
and phase. Retain compact contiguous ranges where safe. Count a row once
across retries. Multiple attempts still pay for every physical buffer.

- Before submitting an append, reserve the uncovered bytes and rows using
  checked addition. Include all in-flight submissions. Oversized or unknown
  costs select a funded bucket path. No speculative peer credit is allowed.
- At ordered `apply_round`, recheck the epoch, activation, admission and
  oldest age. Preserve successful physical append history even when policy
  withholds output. Carry grant identity and coverage through the gate.
  A previously advanced `shipped_seq` alone must not release a newly
  bucket-required ticket.
- Serialize the final choice of peer credit against changes to the limit
  state. Check the oldest age on that decision as well as timer wakes.
  Invalidate pending peer permissions on a trip and wake bucket waiters.
  Keep the original deadline. Do not turn an already committed mutation
  into a pre-execution refusal.
- Refund exposure only on verified contiguous bucket coverage or proof that
  an abandoned reservation could never earn credit. Keep stopped-cell
  watermarks alive. Reset a log epoch only through the reconfiguration
  barrier. An ordered empty round creates no new sequence or independent
  peer evidence. Preserve normal bucket ownership checks for bucket-only work.
- On restart, recover the old session before allocating a fresh budget.
  Unknown prior age stays unknown and blocks new peer credit. A new process's
  monotonic clock cannot date old writes.

A write that would exceed the byte or row cap uses the bucket path. When
the oldest outstanding age reaches the threshold, stop granting further
uncovered credits. Resume only below configured low watermarks with fresh
coverage progress and healthy membership. Age can keep increasing during
an outage. The threshold limits new exposure. Existing writes can remain
unarchived past that threshold. Zero uncovered bytes alone cannot retire
a witness.

### Physical work

Reserve before allocating payloads. Bound both `ship_loop` and `bundle_loop`
by items and bytes. Include source rows, encoding copy, footer, validation
index, transport duplication, hedges and outstanding workers. Reserve a
separate minimum for control, bucket catch-up and recovery so saturation
cannot prevent progress. Limit dirty-key scans and retained metadata as well.

Walk dirty cells fairly with resumable cursors. Split only at complete LTX
row boundaries. Advance a ticket only when its entire contiguous prefix is
covered. A gap stops credit for that cell. Never discard an earlier range
when a later upload wins. Route a single oversized row through an independently
bounded direct upload if supported. Otherwise return a typed failure and
preserve the repair obligation. Reject impossible profiles at startup.

Keep each reservation through the last physical consumer, including a
cancelled blocking worker. Protect follower disk headroom before writing
batches. On exhaustion decline the append, preserve committed fragments and
trigger bucket fallback. Never trim an open witness to create room.

## Disk retirement protocol

A node may own zero cells and still hold indispensable peer logs. Introduce
an explicit managed retirement workflow for deployments that require
permanent disk removal. Ordinary [Handoff and Preserve](../../17-operations.md#graceful-removal-or-restart)
keep their existing scope. A completed stop by itself never grants erasure.

### Closing the recruitment race

Use a bounded, conditionally updated record per target disk lineage under
a reserved fleet prefix. Its durable state contains a monotone revision,
admission state, exact target identity, optional retirement operation and
a bounded map of incoming reservations. Store the complete map in the same
conditional record for the first implementation. Refuse new reservations
at the encoded size or count limit. Never truncate the map.

1. Before publishing a protected ensemble, reserve every target in stable
   order. A reservation identifies the owner session, proposed log epoch,
   full member-set digest, unique intent, target lineage and policy digest.
   Only an accepting target grants a reservation. Persist the intent and
   exact expected owner lease guard before attempting publication.
2. Bind the reservation identities into the owner log record through the
   existing single lease writer. A follower verifies the authoritative
   assignment before it accepts the first append for that epoch. Require
   the same bindings on both peer transports and recovery paths.
3. Freezing the target and adding a reservation compete on the same
   compare-and-swap (CAS). A reservation that wins remains visible even
   if its owner publishes after the freeze. A losing request cannot publish
   that assignment. Keep existing appends and recovery reads available
   while the owner drains.
4. Release a reservation only with an authoritative successor epoch,
   sealed history, or conclusive exclusion of the proposed publication.
   For a pending intent, serialize cancellation with the owner writer.
   Invalidate the exact predecessor guard by a confirmed conditional
   transition and prohibit rebasing that intent onto a renewal. Check
   whether it already published before releasing. If uncertain, retain
   the reservation and resume reconciliation. TTL and negative listings
   are insufficient.
5. A crash after acquiring only some reservations is ordinary pending work.
   Retry with the same intent or prove cancellation for each acquired
   reservation. Preserve terminal identity to prevent delayed replays.
   Missing records after initialization block admission and removal.

This adds conditional writes on ensemble changes. Normal append rounds
reuse the installed assignment. The registry tracks dependencies only.
The owner lease and log record remain authoritative for durability.

### Operator state machine

| Durable step | Required transition evidence |
| --- | --- |
| Requested → frozen | Authenticated operation ID, request digest, expected revision, exact disk lineage and generation. Freeze inbound recruitment, prevent readmission and stop new cell claims. |
| Frozen → evacuating | Reconcile all reservations, including pending publications. Notify owners to reconfigure through the normal coverage barrier. A dead owner requires ordinary sealed recovery. |
| Evacuating → drained | Confirm no remaining inbound obligations. Complete local cell Handoff, verify successors, close the node's outbound log and join local tasks. Preserve any blocked predecessor. |
| Drained → excluded | Confirm the deployment provider stopped the exact process and prevents restart with that disk identity. Recheck the frozen record, empty map and terminal log evidence. |
| Excluded → removable | CAS a terminal tombstone with the operation, identity, policy digest, evidence references and completion revision. Return the durable receipt for that exact disk. |

A failure leaves the last confirmed step and a typed block reason. The
workflow resumes from its durable record after controller loss. Keep the
target reachable for tail recovery until inbound obligations clear. If a
process dies first, preserve its volume and allow only recovery service
under the frozen identity. An unreachable target can block removal.

If removing a target leaves no legal replacement set, its owners can
continue using bucket proof while they retain authority. That fallback
does not close the old epoch. Keep retirement blocked until capacity
returns or a coordinated owner handoff completes the full per-cell seal
and a fresh read confirms it. Serialize retirements that compete for
the same spare capacity. Never count a frozen target as a successor.

For example, if B follows A and A follows B, freeze B first. A drains
its current log to the bucket and replaces B with an eligible peer.
Only after that transition releases B's inbound reservation can B finish
its own handoff and seal. A's follower service remains available while B
drains. Failure at either step preserves both disks.

Support inspect, begin, resume and status through authenticated management
and the CLI. Bind mutations to principal, request ID, expected revision and
immutable input. Reconcile lost replies under the same identity. After
freeze, proceed forward or remain blocked. A replacement uses a fresh
lineage. The controller never deletes disks. Only the infrastructure owner
can consume a matching terminal receipt after rechecking exclusion.

## Recovery, cost and extension boundaries

- **Recovery.** Extend existing progress checkpoints and bounded spool
  readers. Prioritize verified foreground demand within the existing safe
  ordering. Preserve numeric bundle order, claim heartbeats, tail validation
  and predecessor sealing. Initially optimize work inside the barrier.
  Serving before full predecessor recovery requires a separate authority
  proof and is outside this release.
- **Owner balancing.** Combine CPU, queue delay, replication pressure,
  resident bytes and disk headroom with weighted counts. Start with shadow
  recommendations for dormant cells. Use existing handoff limits, fresh
  samples and cooldown. Never move an active cell by overriding its pins.
- **Cost.** Attribute requests and bytes to leases, discovery, bundling,
  folds and cleanup. Batch within time, memory and exposure budgets. Reuse
  immutable observations only with a matching storage token. Keep fresh
  reads for authority. Preserve the [current cleanup safeguards](../../18-recovery-backup.md#framework-recovery-contract).
  The [local batching comparison](fd-11-13.md#batching-decision) retained
  fixed batching because the adaptive candidate increased saturated PUTs.
- **Stronger individual writes.** A protected root cell can use
  [a native command](../../../crates/cellar/application/README.md#require-per-cell-bucket-coverage)
  with a Bucket minimum. Forward the complete command. A coalesced
  peer proof cannot release the result until the direct per-cell prefix
  and current ownership are verified. A weaker retry keeps the original
  minimum. Session recovery can still require a predecessor witness.
- **Warm replicas and mode changes.** Keep both as gated investigations.
  A materialized standby can accelerate hydration only after normal recovery
  and ownership fencing. Moving between Fleet and Raft requires a separately
  reviewed transfer of authority, receipts and pending effects. No implicit
  migration, automatic downgrade or cross-mode fallback is authorized.
