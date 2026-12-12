<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Qualification and evidence contract

Purpose: Failure oracles, workload profiles and evidence required for release.

Status: proposed workload contracts and release gates, not measured results.
`profiles.json` freezes candidate requirements. Change a missed target only through
an explicit reviewed profile revision, retaining the old run and its failure.
Do not silently raise budgets, remove failures, retry mutations with new IDs, or
compare different logical cell populations to manufacture an improvement.

## Tests and release levels

Every task has exact named native cases. Its executor brief first lists tests,
then runs each required case with `--exact --test-threads=1`. The evidence validator
requires the name in the inventory and a successful one-test result; Cargo exiting
zero after selecting no tests is a failure. These test targets are planned outputs,
not available commands until their owning task creates them.

Use real SQLite/LTX and Raft Engine for state assertions. Scheduler-only fixtures
with stub image markers can test fairness but cannot qualify durability. Both
materialized and extent state, empty enrollment, managed and unmanaged groups,
all read modes and mixed Quorum/S3 commands must appear in the matrix. Native
test execution is serial between fixtures, concurrent within each fixture.

| Level | Evidence | Claim allowed |
| --- | --- | --- |
| Package | Python validator/tests, source preflight and local links | Executable plan only |
| Native | All task cases on real engines plus injected crash/process cuts | Exact tested functional boundaries |
| Local deployment | Five owned Cellar containers/processes, actual RustFS, enforced resource limits and complete ledgers | Local measured workload only |
| Independent domains | Actual separate machines/failure domains and observed physical isolation under load | Only the measured topology/domain-loss envelope |
| Release | All tasks, regressions and required profiles at one immutable source | Complete cell-group capability within that envelope |

The final release requires all profiles marked required in `profiles.json`.
Container counts alone cannot satisfy the independent-domain profile. Million-cell
and Q2–Q4 scale claims remain separate larger experiments from the parent roadmap.

## Bounded TLA+ model checking

The [runner](../../../../tools/multi-raft/tla/check.py) checks selected
[protocol invariants](protocols.md#invariants) and separately reproduces open
design findings. From the repository root, use Java 17 and
[TLA+ tools 1.7.4](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4).
The checked jar's SHA-256 is
`936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`.

```sh
python3 tools/multi-raft/tla/check.py /path/to/tla2tools.jar --strict --output /tmp/cellar-tla-audit
```

Each case retains the module, effective `Model.cfg` and `tlc.log` in its own
subdirectory. Omit `--output` for temporary storage. Strict mode exits with
failure while open gaps reproduce. Without `--strict`, success means the
regression suite matched expectations, **including the known failures**.
Both modes fail on unexpected TLC results. `CHECK` requires complete exploration.
`OPEN GAP` checks a stronger obligation with the current rules and no injected
fault. `HISTORICAL` replays a failure with the previous policy. `MUTATION`
removes a guard to test an oracle. `WITNESS` negates a desired state to obtain a
trace reaching it. When closing a gap, move its property to the current-policy
configuration and remove its expected failure from `GAPS`.

### Audit results

On 2026-12-06, TLC 2.19 under Java 21 checked thirteen configurations at
`5491807` and explored 175,941 distinct states, again excluding
counterexample searches. Strict mode passed with no open gaps. The two
former gaps now hold on their current-policy configurations, and their
previous policies remain historical controls. TLC detected 43 weakened rules,
reached 24 requested states and reproduced four historical counterexamples.
The [closed gaps](#closed-progress-gaps) record what the models now assume.

On 2026-12-02, TLC 2.19 explored 163,459 distinct states summed across ten
separate configurations of the design at `f10a22fbf`. All configured baseline
and candidate properties passed. Four additional current-policy properties
failed. TLC detected 33 weakened rules and reached 14 requested states.
The counts below exclude counterexample searches.

| Model and protocol scope | Configurations and distinct states | What the expanded checks exercise |
| --- | --- | --- |
| [Durability](../../../../tools/multi-raft/tla/CellGroupDurability.tla), I02–04, I06 | 133,773 | Two independent RF3 logs, two sibling cells and one outside cell. Out-of-order image sync and remote object upload, crash before publication, contiguous root and persisted majority. The S3 oracle independently reconstructs membership in the selected prefix and checks every dependency. It catches a missing sibling and a borrowed index from the other group. |
| [Transfer](../../../../tools/multi-raft/tla/CellGroupTransfer.tla), I03, I07, I09 | Split 288, merge 368 | Two range slices, stale source addresses, independent seals, one route switch, child activation and preserved receipts. Reclamation now waits for each child's own archive through activation as well as transfer coverage and released reader pins. |
| [Recovery](../../../../tools/multi-raft/tla/CellGroupRecovery.tla), I06, I11 | Current 376, frozen registry 254 | One resolved publication side, one possible late child tail, three old lineages and launch revocation. Distinct admission, versioned storage request, last verification and directory publication. Both policies preserve S3 effects under the fencing premise. An unarchived Quorum tail can be lost. |
| [Archive collection](../../../../tools/multi-raft/tla/ArchiveCollection.tla), I07 | Continued inventory 982, cursor 388, first page 81 | Five ordered keys and two-key listing turns. The implemented collector marks once, lists the whole inventory across turns, caps candidates and deletes after the listing ends. Up to two cancellations discard the listing. Holds, pending parent, upload completion or abort and generation watermark interleave with every step. |
| [Strong reads](../../../../tools/multi-raft/tla/ReadAuthority.tla), I03, I05, I08, I10 | 27,852 | One delayed read across a term change, joint configuration, source seal or park/wake. Check the pinned prefix, exact target minimum and intersection with every old and incoming majority during joint consensus. A sibling update cannot satisfy the minimum. |
| [Invocation settlement](../../../../tools/multi-raft/tla/InvocationSettlement.tla), I03, I13 | Receipt owner 42, previous policy 37 | One durable parent checkpoint, child delivery, same-ID retry or absence seal, deadline, continuation loss and a pending final transaction racing interruption. Check child uniqueness and a single terminal outcome. |

### Binding reservation under saturation

The [binding reservation model](../../../../tools/multi-raft/tla/BindingReservation.tla)
starts with one durable prepare. It checks that the source advances its
sequence only after the reservation, that a pre-arm abort waits for the
target turn, and that an armed child commits once or is sealed using its
reserved footprint. The model explores all combinations of saturation of
receipt slots, client slots and physical bytes. Each resource is measured
in units of the charged reservation footprint.

Separate witnesses lose the reservation reply and the committed business
reply. Both change each owner after the loss and settle at full capacity.
The business witness retries on the successor and preserves one effect.
Three other witnesses isolate the resource limits, and an abort witness
leaves the tentative sequence free after both owner changes. Six deliberate
mutations exercise the safety oracles. The liveness property assumes an
expired source, eventually available owners and fair execution of durable
cleanup. TLC abstracts proof issuance and byte accounting. Runtime
qualification still needs to establish the exact receipt and state on
the original histories at Quorum and S3.

### Recovery progress when the archive advances

The historical `CellGroupRecovery-LateArchiveProgress` pinned the child
seed, locked recovery and admitted a newer archive head before the last check.
All old writers could be fenced while the original request remained locked
indefinitely. The source retained the fence receipt before checking the exact
hold again. Exact retry could not choose a new cut. Dropping stale-cut checks
loses an acknowledged child effect in the separate `IgnoreLateArchive` mutation.
[Protocol](protocols.md#zero-quorum-recovery-and-transition-closure) ·
[Fence confirmation](../../../../crates/cellar/durability/raft/fleet_catalog/managed_recovery_fence.rs)

The earlier model made the head check and directory
publication atomic. `CellGroupRecovery-LateArchiveCAS` completes a registry
update between those steps. The model invalidates an earlier write version
when taking the hold and permits a pending publication to send against the
new version before permanent fencing. The replacement can publish from an
older head. The trace violates freshness at publication. S3 preservation
still holds because the model forbids issuing new S3 success after permanent
fencing. Runtime reachability depends on whether outstanding storage writes
can complete after the fence. The directory and registry have separate CAS
operations. [Registry retry](../../../../crates/cellar/durability/raft/cell_groups/archive/ownership/mod.rs) ·
[Final checks](../../../../crates/cellar/durability/raft/fleet_catalog/managed_recovery_quorum.rs) ·
[Directory CAS](../../../../crates/cellar/durability/raft/cell_groups/directory/recovery/managed_publication.rs)

`ManagedFrozenRecovery` models the implemented order. The directory first
selects the operation. Each registry then freezes and retains its current
head in one CAS. TLC checks freshness, preservation of acknowledged S3 effects,
permanent fencing and eventual serving from the selected directory lock. The
search reaches both a freeze that includes a newly acknowledged effect and a
freeze that prevents a pending write from landing. The `FreezeOnlySender`
mutation still fails freshness. This model abstracts one selected registry.

The [native disaster harness](../../../../crates/cellar/tests/native_cell_groups_disaster.rs)
issues a new S3 acknowledgement after intent staging, loses confirmation of
the directory lock and frozen cut record, and reopens the original operation
on a fresh controller. It checks the recovered receipt, fresh identity and
refusal of old tokens. `rustfs_stable_disaster_preserves_late_archive_write`
passed using Docker-hosted RustFS with materialized and extent images at both
Quorum and S3 namespace minima. The Raft voters ran in one host process. A
separate cold operator process reverified the cut and the signed fence. The
original request deadlines applied throughout the run. The accompanying
transition regression passed for unpublished parents and published children
in both image modes on the same backend.

### Closed progress gaps

Both former open gaps close against the implemented rules. Strict mode
fails again if either property stops holding on its current configuration.

**Unfinished parent.** `InvocationSettlement` now enables the receipt owner.
Under fairness, an invocation whose continuation is lost after its deadline
reaches exactly one terminal outcome. The settle command interrupts only an
*Unfinished* row at its exact step after the pinned due time, and only once
every child intent has settled in phase 3. It compares and swaps the original
identity. Later checkpoint and completion writes require the *Unfinished*
step, so a final proposal that applies after interruption changes nothing
([settlement](../../../../crates/cellar/durability/raft/receipts.rs),
[dispatch](../../../../crates/cellar/durability/raft/cell_groups/controller/binding_settlement.rs)).
The model takes the leader's frame exclusion as the boundary of a live
continuation. A continuation on a deposed leader is lost, and its in-flight
final proposal can still race. `PreOwnerSettlement-UnfinishedParent` keeps the
earlier policy's counterexample. The physical leader-loss, deadline, park and
retained-restart runs in the [owner design](unfinished-invocations.md#qualification)
remain required.

**Collection starvation.** The current `ArchiveCollection` configuration
models the continued inventory from #312. One verified mark fixes the
protected set and generation watermark. The
[collector](../../../../crates/cellar/durability/raft/cell_groups/archive/collection.rs)
then lists the whole inventory in bounded turns and caps its candidates. It
issues `DELETE` only after the listing ends, so a protected prefix cannot hide
later garbage. Safety holds while holds drop and uploads start, complete or
abort during a multi-turn listing. Every permanently unreachable key is
eventually deleted if cancellations are finite and the owner keeps starting
collections. Ad hoc runs at caps of one to three deletions, with up to three
cancellations, also passed. `RestartCollection-StarvedCollection` keeps the
first-page counterexample. Production has no owner that drives collection
yet. The owning restart and real RustFS listing order, a lost `DELETE` reply
and concurrent creation at the scan limit still need qualification.

### Bounds and use in design review

These are finite protocol checks. The models share assumptions and run separately.
Weak fairness means continuously enabled steps eventually run. Recovery and
settlement assume reachable authorities, quorums and child targets. The models
allow intentional idle or refused states. Most configurations disable generic
deadlock detection and use explicit progress properties where specified.

The write model has one command per cell and a fixed log per group. It assumes
Raft log agreement and atomic root sync. Duplicate proposal suppression is an
admission premise. The read model assumes an ordered configuration transition
and same-context votes, and conservatively requires unchanged authority at
output. It checks one read through the output gate. Native conformance needs
delayed replies across membership changes and wake, including whether source
epochs invalidate every affected pin. [Read cohorts](../../../../crates/cellar/durability/raft/cell_groups/runtime/reads.rs) ·
[Output checks](../../../../crates/cellar/durability/raft/cell_groups/read_authority.rs)

Open verification work includes elections and conflicting suffixes, joint
configuration persistence, multiple concurrent commands and receipt pruning,
full split/merge recovery across registries, storage corruption, physical
fencing and external effects. Shared-store stalls and physical disk limits
need load and fault tests. The [lease-stall measurements](progress.md#archive-adoption-reuses-verified-objects--2026-11-30)
motivate isolating control traffic from archive pressure. Replay counterexamples
on a single release executable through the [fault schedule](#required-fault-schedule).
The candidate policies are model experiments. Deployment qualification and
Rust conformance remain separate obligations.

## Managed S3 component verification

The managed native target now implements these explicit backend cases:

- `bootstrap::lifecycle::rustfs_managed_s3_group_replacement_and_joined_restart`
- `bootstrap::lifecycle::maintenance::rustfs_managed_archive_maintenance_stop_return_and_resume`
- `bootstrap::lifecycle::maintenance::loss::rustfs_managed_maintenance_recovers_one_lost_membership_observation`
- `bootstrap::lifecycle::s3::rustfs_managed_s3_seed_refusal_and_source_failover`
- `bootstrap::lifecycle::isolation::rustfs_managed_isolated_voter_s3_replacement_retains_disk_and_fence`
- `bootstrap::lifecycle::recovery::rustfs_managed_failure_recovery_restarts_and_verifies_s3_before_removal`
- `bootstrap::requests::rustfs_managed_native_axum_read_write_and_retained_restart`

Run each by its exact name with `--ignored --exact --test-threads=1` in
`native_cell_groups_managed`. Configure an owned local backend with
`CELLAR_CELL_GROUPS_RUSTFS_ENDPOINT`, `CELLAR_CELL_GROUPS_RUSTFS_BUCKET`,
`CELLAR_CELL_GROUPS_RUSTFS_PREFIX`, `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY`. The helper accepts only a loopback HTTP endpoint,
requires an isolated prefix and supplies explicit credentials; absence fails.
Use a fresh prefix for every run. Never copy the private credential file into
evidence or a PR. Build first, record and copy the executables, then run cases
serially after writeback. Record and verify the pinned backend image, actual
resource limits and signed conditional-write/read-after-write probe separately.

Both image forms run. Replacement checks real S3 payload transfer, independent
SQLite histories/receipts, joint finish, lost settlement replies, owned drain and
retained joined-member restart. Maintenance covers initial and joined voters,
owned stop, offline confirmation, paused return and fresh resume. The fault case
denies target payload GETs before attachment, requires retained nonserving owner
and debit, refuses a peer-mode change, stops the source service and requires a
fresh election and completed repair. Replacement-local queries verify actual
responder, values and versions; new writes require S3 proof. A surviving original
voter's missing physical inventory must block catalog settlement and retain its
debit even after membership repair completes.

The isolated-voter case first joins the complete obsolete Node, then supplies
fixture isolation evidence. Reject evidence before rooted exclusion and reject
the wrong process binding without advancing the root. A saved pre-isolation
startup capability must return the typed catalog conflict, with both fleet root
and retained engine files unchanged. Replace that voter from S3, require fresh
stable RF3 and the exact `isolated_sources` receipt, lose the actual settlement
confirmation and reconcile the same request. Check both restored cell
images/receipts through replacement-local queries, explicit S3 writes, the
replacement's physical capacity floor and byte-identical retained obsolete log.
This fixture does not supply permanent Docker launch fencing or terminal node
removal. Keep the original eight reconciliation turns and five-second calls.

The managed HTTP case uses the counter's existing native and Axum adapters with
independently bound applications and catalog clients on three actual managed
Nodes. Cold startup must qualify capacity, reserve/publish/confirm group birth,
activate initial voters and replicate enrollment before HTTP admission. Check
independent cell state, immutable retry receipts, conflicting-input refusal and
cross-cell token refusal. Require a follower command refusal before explicit
write-origin admission, reject foreign namespaces and stale processes, revoke
one current process and require no mutation, then restore permission with a
newer revision and retry the same command. Require explicit S3 acknowledgement
through the follower as well as ordinary quorum responses. Force remote
minimum-version and linearizable reads
through every adapter/node, requiring the actual responder identity. Join the
leader, require successor service, then restart retained disks with new process
generations and require old receipts/version floors plus new writes. After two
joined voter stops, observe actual quorum loss and require both adapters to
refuse writes and linearizable reads. Shutdown joins every server and Node and
accounts for unresolved work; failures retain all voter directories. Both image
forms run. The same fixture supplies `ingress_cannot_cross_cell_authority` in
`native_cell_groups_public`, with the managed exact test names retained. These
local embedded Nodes and fixture capacity attestations are separate from the
complete lifecycle, independent voter-process, permanent fencing,
crash/partition and load gates.

The automatic recovery case uses the Node-owned failure service with the original
failure grace, probe interval and five-second turn limits. Hold an exact-boot
isolation callback, verify repair has not begun, refuse a duplicate worker, then
shut down and require
joined callback cancellation and released control admission. Restart the service
through S3 replacement while the independent verifier refuses payload GETs.
Require fresh replacement inventory, no terminal receipt and unchanged obsolete
disk. Stop again, restore reads and restart: require additional physical S3 GETs,
exact-operation terminal removal, no repeated committed isolation, empty movement
and reservation books, original receipts/new S3 writes and unchanged retained
obsolete disk. Both image forms start with cold private verifier inventories;
no business mutation drives the repair. These fixture attestations do not qualify
Docker launch revocation or the complete public lifecycle gate.

The lost-observation regression uses independently owned catalog clients over the
same actual backend. After handoff, hold one foreground local-member catalog read
without resuming it; background trust refresh and the controller's client remain
unaffected. The walk must return a transient refusal, retry that pending history,
and verify all three members within the original five-second renewal envelope.
Both image forms require one handoff and exactly one verified history. This case
ends at renewal; the unchanged full lifecycle case separately qualifies owned
stop, return, resume and capacity settlement. On failure, bounded read-only local
status and admission snapshots are recorded before cleanup; the original error
still fails the test.

Initial/final test handoffs reconcile actual leadership under one original
five-second envelope. Re-observe the current leader, capture its term and
membership revision, and use guarded transfer admission. NotReady or a lost
admission response requires observing actual state again; acceptance alone is
not election completion. Successful handoff still requires the target's actual
ready leader state. The original eight movement turns remain unchanged.

The fault case also blocks actual registry mutations after target payload
refusal. Require a witnessed denied write, retained pending journal and observable
cleanup error. Restore writes without issuing another learner request: the node's
idle owner must confirm retirement and sync the empty record. A second failed
retirement remains pending through source-service close; restore writes only after
that source joins so the surviving quorum can repair. Preserve the shared-backend
effect when the first fixture owns the underlying store.

After every old host joins shutdown, reopen only that source on its retained disk.
With registry writes denied, background discovery must find the original engine-
and archive-bound intent without a live quorum or another learner request. Restore
writes and require durable retirement without changing fleet authority. Gate an
actual archive read, start close, verify sealed admission and retained S3/sweep
ownership, cancel its waiter, then release the read and require joined shutdown.
Sample retained cell inventory before close seals engine I/O admission. Both image
forms run. Separate journal tests reject a foreign engine, ordinary archive-journal
purpose, missing state and missing identity; existing-only open cannot reconstruct
those records.

These are embedded native Nodes with separate domains, disks and TLS. Real RustFS
verifies the S3 adapter; it does not supply independent or resource-constrained
voter hosts. A source-service stop is distinct from process SIGKILL and permanent
platform fencing. Retain every missed five-second readiness window and failed
run; later passes cannot establish a fixed failover SLA or waive that failure.
Five-second calls and eight reconciliation turns remain unchanged. See
[progress](progress.md) for source-bound results and unresolved qualification.

## Shared-group workload harness

CG-14 provides `tools/perf/cell_groups.py` with source-pinned SQL/RustFS campaigns,
independent raw-evidence verification and owned process stop. The
[campaign guide](../../../../tools/perf/cell_groups.md) defines the implemented
private configuration and acceptance boundaries. CG-14's five named cases are
accepted at `23414b47`, with constrained five-process RF3/RustFS coverage and
bounded disks, archive-lag and logical-closure evidence. This closes the harness
feature task. Full release profiles remain CG-15/16 gates. The private S3 matrix
retains three ambiguous five-second writes; its passing minimized reproduction
is not a replacement for that failed matrix. See the latest [progress](progress.md).

The available CLI is:

```text
python3 tools/perf/cell_groups.py preflight --profile PROFILE --config PRIVATE_CONFIG
python3 tools/perf/cell_groups.py run --profile PROFILE --config PRIVATE_CONFIG --output FRESH_RUN_DIRECTORY
python3 tools/perf/cell_groups.py verify --run RUN_DIRECTORY
python3 tools/perf/cell_groups.py stop --run RUN_DIRECTORY
python3 tools/perf/cell_groups.py export --run RUN_DIRECTORY --evidence REPOSITORY_EVIDENCE_DIRECTORY
```

`export` writes the `plan.py` profile report for a qualified lifecycle run. The
`rustfs_disaster` plan, verifier and exporter exist; its scenario drivers do not,
so its preflight refuses before provisioning.

The complete harness configuration contract below also covers the remaining
deployment and recovery adapters. The private configuration must bind a run UUID, explicit Docker context or process
host inventory, immutable Cellar/RustFS image digests or executable manifest,
source revision, dedicated data roots, credentials-file paths, port allocation,
node CPU/memory/swap/disk limits, failure domains and fencing-authority endpoint.
Validate all required fields; missing values never fall back to the current Docker
context or a default data directory. Credentials and unrestricted Docker inspect
output stay out of reports. Unsupported resources fail before provisioning.

Use `tools/perf/raft_fleet.py` for managed-node provisioning patterns and the
shared-group daemon fixture under `crates/cellar/tests/native_raft_daemon.rs`
for native process kill and disk-erasure proof. Extend their existing owners. Own resources by immutable IDs, run labels and exact paths. The destructive
profile must confirm ownership and join stopped processes before removing only
the recorded voter roots. Keep RustFS data and retained evidence outside voter
roots, build cleanup and global prune paths. `stop` retains data for inspection.

## Workload accounting

Build once before timing. Record source, compiler/features, binary digest, actual
CPU/memory limits, disk/filesystem, host activity, RustFS digest and TLS topology.
Run cohorts serially with fresh identical initial data and a frozen arrival trace.
Compare the old one-cell baseline against the replacement, and compare group
occupancies 1/8/32/64/128 within the replacement. Capture measured actual groups,
not only configured target occupancy. Each logical cell has a separate SQLite DB.

The offered-load ledger records stable cell/client/sequence, input digest, request
start, deadline, response/timeout/cancel/refusal, returned result, cell version,
group witness and requested/achieved durability. Keep every offered request in
throughput/error denominators. Reconciliation is a separate phase and cannot
retroactively turn a timed-out request into a successful timed sample.

Independently verify all acknowledged effects and receipt results on every serving
replica and the selected recovery cut. Check per-cell real-time strong-read order,
at-most-once mutation by command identity, allowed ambiguous outcomes and no
overlapping writable owners. Deliberately corrupt oracle inputs to prove it detects
lost effects, borrowed versions, double execution and stale strong reads.

Measure CPU cores, process RSS, descriptors, group/cell counts, outgoing control
bytes below/above TLS with the exact boundary stated, log/image/manifest write
bytes, fsyncs, S3 PUT/GET bytes/requests and retained/archive lag. Report p50/p95/p99
and sample counts by durability, hot/cold cell and fault phase. Warmup, setup,
election, cache restore, archive drain and joined shutdown are separate intervals.

For ratios, require a positive meaningful matched baseline; a zero denominator
cannot pass a reduction gate. Resource peaks use actual OS/engine observations,
not configured limits or synthetic host metrics. A recovered follower is not proof
that every replica or every cell recovered. Selected-cut Quorum suffix loss is
reported separately from missing S3-protected history.

### Native transition history and process cuts

The `native_cell_groups_faults` target supplies scoped CG-15 checks.
`managed_split_history_rejects_cross_cell_loss_materialized` and
`managed_split_history_rejects_cross_cell_loss_extents` replay public SDK
receipts and local strong reads for two cells across all nine managed split
phases. They check both possible group owners at each stable cut. Once a
writer is active, it verifies the original receipt and exact replay, reads the
retained bytes from that writer and requires a typed refusal for the other
cell's minimum version token. The live trace's negative controls remove a
phase, substitute a logical version, lose an acknowledged value, introduce a
second writer and simulate duplicate execution.

`group_install_and_membership_survive_process_crash` kills an owned subprocess
at the six seed-install cuts and both joint-membership cuts in each image mode.
It reopens the child's retained Raft Engine and image state and checks the
selected closure.

`registered_writes_survive_process_crash` kills the whole three-voter process
during a registered creation and during a registered command, both through the
shared controller, in each image mode. For each write, one cut holds its
callback before any proposal, one holds the leader's manifest publication after
the write commits, and one follows the original acknowledgement. Every voter
reopens from its retained disks under a new process generation. Each selects
either the root before the write or a complete root after it, and the replicas
agree on whether the creation exists. Same-identity retries return the
committed creation record and command outcome. A separate synced ledger counts
callback executions across both processes; only a write killed inside its own
callback runs that callback again.

These cuts exposed a restart gap. A follower killed while writing a replayed
image or extent root left an incomplete file under the name that replay creates
again, and the restarted follower quarantined the group. Once host startup
retires such a never-adopted name, both image stores now delete it behind the
reclamation barrier and create it again. Importing an extent replaces a file
shorter than its identity. The restart helper retires reopened inventory as host
startup does.

The six CG-15 entry points require explicit external runs. Use the exact
selectors from the plan, including `--ignored` and `--show-output`. The
reclaim case runs physical reclamation and transition recovery against
RustFS. The crash and history cases combine retained inputs with live
subprocess and history controls. The other three cases check the retained
disaster, load, wake, soak and domain profiles. The validators cannot
produce the missing process cuts, primitive histories or physical runs.

## Required fault schedule

Kill/restart at image sync, manifest sync, marker commit, enrollment, snapshot
install, archive publication, reclaim, seal authorization, parent seal, child seed,
root publication, activation, retirement, park and wake generation closure.
Inject corrupt/missing objects, duplicate/delayed messages, stale routes, unknown
CAS responses, leader/controller loss, a slow/minority follower, disk-full/sync
failure, network partitions and bounded S3 outage. Run foreground writes and
strong reads while splitting/merging and moving replicas.

For zero-quorum tests, verify the archive/ledger boundary first, fence all possible
old voting lineages and demonstrate launch revocation. Delete all voter disks,
restore complete groups from real RustFS with no surviving peer images, verify
every cell and receipt, reject old tokens/old-host restart, acknowledge new writes,
and restart the fresh quorum on its new disks. Repeat before/after topology
publication and after reclamation. Managed inventory/transition journal failures
must fail closed. Unreconciled old-origin outbox work must remain refused.

## Full primitive compatibility (CG-17)

CG-17 is an implementation and qualification task. CG17-01 is in progress with
no accepted cases; the existing SQL and effect tests do not establish this broader
support. Its 32 exact cases are defined in `tasks.json` and displayed by
`plan.py show CG-17`. Implementations of those planned cases are required
outputs, not tests that this plan change has passed. CG-15 and CG-16 depend on
CG-17; the validator rejects removal of the task, required cases or cutover
dependencies.

The completion contract is that every existing public Cellar primitive works
through normal SDK declarations and host adapters on the shared runtime. Preserve
public behavior, transaction boundaries, error types, authorization, ordering and
retry semantics. Any necessary public API change needs an explicit contract
review; a blanket UnsupportedCapability, smaller supported product scope or
legacy per-cell fallback cannot satisfy compatibility. Unsupported configurations
must still refuse activation while their implementation is incomplete.

Build the inventory from all exports in `cellar::sdk`, their public application
modules, built-in cell classes, bindings and supported feature modes. Each entry
records public symbols/examples, the owning adapter, durable state and provider
dependencies, minimum acknowledgement proof, ordering/deduplication contract,
recovery behavior, tests and retained evidence. New exports must extend this
inventory. Every entry must map to a stateful family below or an exercised
stateless/ephemeral regression; unclassified entries fail the coverage oracle.

| Family | Required public behavior and state |
| --- | --- |
| Storage, SQL and KV | Transactions, conditional updates, list/query semantics, rollback, consistency modes and command receipts; preserve separate boundaries for bindings to other cells or providers. |
| Queue | Producers and consumer callbacks, delayed delivery, batch/lease generations, acknowledgement, retry, purge, retention and dead-letter transitions. |
| EventStream and outbox/inbox | Transactional emission, lane ordering/sealing, replay, subscription checkpoints, delivery identity and atomic receiver receipts. |
| Workflow | Creation, step results/journals, waits, timers, retries, streams, cancellation, retention and rollback. |
| Alarms and cron | Durable due times, generations, cancellation, occurrence identities and history; execution resumes without a client request. |
| Filesystem | SQLite-backed file data and metadata, file-plus-business transactions, descriptor/inode/cookie behavior, sync/fsync, quotas and revision-aware reclamation. |
| Blob and external payloads | Public object conditions, ranges, checksums and multipart behavior; ordinary KV external values and provider volumes retain explicit publication, recovery, fencing and retention contracts. In-SQL Raft Blob values are a separate storage mechanism. |
| HTTP, services, cell calls and RPC | Normal request/response, authorization, streaming, original deadlines, cancellation and explicit uncertain outcomes. |
| WebSockets | Upgrades, callbacks, attachments/tags, auto-responses, hibernation and defined reconnect behavior under fenced ownership. See the [session design](websocket-sessions.md). |
| Container, supervision and sandbox | Desired state, provider-enforced execution fencing, stable operation identity, restart and persistent storage recovery. |
| Other SDK exports | Assets, cache, facets, loader, streams, sockets, HTML rewriting, codecs and utilities retain their public behavior and applicable feature regressions. Record which resources are ephemeral. |

Use the existing replicated storage and effect services as the foundation.
Ordinary async callbacks need an owned leader-side orchestration adapter that
submits durable mutations through shared consensus. Keep synchronous SQL callbacks
restricted and keep locks out of await points. Persist intent atomically with
business state; schedule external work under current execution authority and
settle results through replicated commands. Failover must rediscover pending work
from committed state. Shared bounded schedulers, worker pools and due indexes
must not become one worker, timer or open SQLite connection per idle cell.

Compile declared primitive requirements into deployment validation before opening
ingress. Validate request/envelope sizes, result/receipt capacity, client identity
floors, scheduler metadata, images, archive dependencies and provider capabilities.
For example, the signed inbox envelope has a 60 KiB bound: a SQL-only 1 KiB input
profile must refuse that declaration, while an explicit sufficient bounded profile
must run it. Never silently increase deployment quotas or weaken capacity checks.

For every stateful family, the evidence matrix must contain:

1. Normal public requests and retries after a response is lost following commit.
   Verify business state independently, exact result identity, ordering and the
   primitive's actual deduplication/lease rules.
2. Actual leader process SIGKILL, partition/quorum loss, follower catch-up,
   joined-member replacement and retained restart. Reject minority writes and
   strong reads; exercise stale executor, callback and lease settlement.
3. Whole-cell movement, split, merge, placement and parked wake with pending work,
   including interrupted transition-controller operations. No work can disappear
   or acquire a new identity merely because its physical group changes.
4. Real RustFS outage, bounded archive debt, backend return, actual local log
   reclamation and independent restoration of complete data/metadata/receipt and
   payload closure. Newly live or elected leaders must attach their existing
   archive binding without requiring an extra restart to unstrand S3 effects.
5. Permanently fenced zero-quorum recovery after deleting all owned voter disks.
   Establish fresh incarnations and quorum, reject old writers/tokens/grants,
   verify the selected recovery cut and resume safe pending work.
6. Cancellation, capacity saturation, ownership revocation and joined shutdown
   during outstanding callbacks/provider operations, followed by recovery of
   unfinished durable obligations.

Run both materialized and extent images, managed and unmanaged namespaces,
Quorum and explicit S3 durability, occupancy one and multiple cells per group,
and at least two groups on the same nodes. Applicable SDK/native/Axum paths and
CLI/admin lifecycle must use normal registration and adapters. Use the CG-14
constrained RF3 process/RustFS harness and the real supported container provider
for execution tests. Native component checks supplement this campaign. Missing
providers or features cannot convert required cases into ignored or passing
tests. Feature-off behavior remains covered by the workspace regression matrix.

Quorum acknowledgements protect committed cell state; asynchronous archives may
lag. Measure the Quorum-only suffix/RPO separately from the S3-protected recovery
cut. Metadata replication alone cannot establish external payload durability.
External delivery is at least once unless the receiver's own protocol supplies
deduplication; arbitrary network effects are not universally exactly once.
Cross-cell calls remain separate transactions even within one group. Sockets,
streams, caches and process memory retain explicit transport/disposable semantics;
test the promised reconnect/restart behavior without inventing continuity.

After disaster recovery, old-origin effects with unknown outcomes require
authenticated reconciliation or an explicit unresolved refusal that retains the
work obligation. Never mint a new delivery identity to bypass ambiguity. A
provider without the required fencing/reconciliation contract keeps that adapter
unqualified and CG-17 open; stored metadata is not an execution proof.

The complete-coverage case must check the SDK inventory against actual family ×
scenario × configuration results, reject omissions/ignored/zero-selected tests,
and bind public application binaries, source hashes, configuration, process/fault
observations and state/effect ledgers to one source. Preserve failures and provider
limitations. CG-15 repeats the matrix with its combined fault campaign; CG-16
reruns all exact cases and the workspace/features release gates at the final
source. No full compatibility or cutover claim precedes those gates.

### Audit-driven delivery packages

The 2026-11-07 audit identified integration and contract gaps beyond the original
family-level cases. The eight packages below refine CG-17, not its completion
scope. Their exact actions, test names and oracles are in `tasks.json`; the
executor brief prints each package with its commands. All outputs and cases are
planned work until implemented and evidenced. No acceptance status changes merely
because this plan is more detailed.

| Package | Delivery | Ordering |
| --- | --- | --- |
| CG17-01 | Public API/capability inventory, explicit coverage requirements, report schema and independent acceptance validator with negative fixtures | Begin now on the CG-07/08 foundations; establish proof before family ports |
| CG17-02 | One shared activation/Storage backend, typed framework-operation authority, private transactions, receipts and output proof integration | After inventory contracts; reuse for every family |
| CG17-03 | Async invocation/transaction/attempt state machine, nested work and external executor fencing/reconciliation | After the storage bridge; preserve synchronous SQL callback restrictions |
| CG17-04 | Committed discovery and generation-specific settlement for every due-work reason, with clock and park/wake behavior | After storage and execution ownership |
| CG17-05 | Normal Storage/SQL/KV/filesystem APIs and actual external payload publication/recovery/GC | After applicable storage/execution contracts; reuse existing conformance suites |
| CG17-06 | Queue, EventStream and Workflow state machines, receipt horizons and schema/deployment changes | After storage, execution and work discovery; use payload support where required |
| CG17-07 | Remaining public/provider adapters, native/Axum/daemon/CLI/admin wiring and Fleet/bucket/mixed-mode regression | After each adapter's foundations; assert the selected backend |
| CG17-08 | Complete constrained RF3/RustFS/provider fault matrix, cancellation/resource proofs and release evidence | After packages 01–07 and every task-level lifecycle dependency |

Package checkpoints permit parallel feature delivery; they do not mark CG-17 DONE.
Its existing CG-07/08/10/12/13/14 acceptance dependencies remain. CG-15/16 still
require the complete task. Do not wait for the final crash campaign to begin the
shared Storage bridge or provider contracts.

### Shared execution and proof contract

The owning integration includes `cellar/application`, `cellar/runtime`,
`cellar/storage`, `cellar/node`, `cellar/execution`, the pure core, SQLite/LTX/value
adapters and supported language adapters. Changes belong beside those existing
owners, not in one catch-all primitive dispatcher. Python/JavaScript feature
regressions must preserve their supported contracts without pulling an optional
language engine into the native core.

Specify the invocation, transaction, attempt, command and external-operation
identities and their Prepared/Submitted/Applied/Ambiguous transitions before
implementing asynchronous adapters. Those names are semantic states to define,
not APIs already delivered. Distinguish:

- A synchronous local Storage/file operation returning to application code.
- Private preparation and local transaction completion.
- A quorum-committed and applied exact receipt.
- Protected output or external dispatch released by its required proof.
- Explicit sync/fsync and stronger S3 coverage.
- An uncertain submitted operation retaining its original recovery obligation.

Preserve ordinary nested/async transaction behavior: read-your-writes, child
drainage, rollback/panic, reentrancy, escaped-view refusal and cancellation. Awaiting
external work cannot publish half an atomic transaction, run I/O inside a
replicated SQL callback or let an obsolete continuation settle under a new leader.
Replaying one transaction is not permission to rerun an entire callback that
already committed other transactions. A later pre-admission rejection describes
only that attempt; it cannot clear earlier uncertainty.

The ordinary RPC adapter uses these identities and transitions:

- The invocation is the exact cell history, client/sequence, operation contract
  and request digest. Each root transaction has a monotonically increasing
  checkpoint number; nested transactions remain savepoints within that root.
- A Prepared checkpoint owns one private SQL image and a fresh proposal/preview
  identity. Submitted checkpoints retain their original producer, cell admission
  and byte reservation through response expiry until exact apply or newer-term
  reconciliation resolves them. A timeout supplies no non-commit proof.
- An Applied checkpoint updates the invocation's existing receipt row with its
  checkpoint number. It uses the original client floor, receipt count, retry
  horizon and physical receipt quota. A completed invocation replaces that marker
  with its final result. Partial commits survive later handler failure.
- An unfinished marker is an ambiguous invocation. Public receipt lookup refuses
  to describe it as completed or absent, and retry admission refuses to rerun its
  factory or callback. A new leader restores the marker, fences the obsolete
  in-memory continuation and preserves the already committed state. The effect
  owner settles an abandoned marker after its original deadline and after its
  journaled children settle. The resulting `CommandFailure::Interrupted`
  is definite and carries the number of committed checkpoints. A receipt or
  resend with an S3 minimum waits for verified archive coverage of settlement.
- The root callback retains its ordered slot and Rust return value until the
  exact checkpoint is applied. Explicit S3 durability additionally verifies that
  checkpoint's pending receipt from recovered archive bytes before continuation.
  Background archival for Quorum requests retains its documented RPO.

Native asynchronous callbacks can coalesce background archive attempts for their
group while producing dependent checkpoints. Quorum callbacks use an optional
scheduling hint; archive registration is not required for Quorum serving. The
hint grants no authority or durability, and Quorum completion cannot renew it.
For authenticated framework child callbacks with Quorum, that same finite window
also spans idle gaps between dependent calls. Ordinary Public/System callbacks
retain their existing post-return archival cadence. Later children cannot extend
the cohort's first deadline; expiry
opens the background lane even under continued traffic. A fresh final S3 proof
still ends an idle cohort immediately. An ordinary failed S3 call receives no
additional idle deferral. No proof, timer, task or physical archive pin is held
by this scheduling state.
The first original absolute deadline
bounds a cohort; later arrivals may shorten it. Expiry opens the normal background
lane until that cohort drains. A fresh final S3 receipt can finish an idle cohort
after all output gates pass; older receipt replays cannot renew it. Foreground S3
completion consumes its scheduling guard before response delivery, so a queued
completed invocation cannot extend the next call's cohort. Foreground S3
proofs and other groups continue through the existing scheduler. Physical archive
verification, current authority and request deadlines remain required. Mixed
Quorum/S3 release qualification must measure the resulting asynchronous archive
lag against the selected profile's existing bounds.

Ordinary RPC `Storage::sync()` reserves an owned boundary in the same call-order
queue as root transactions. It checkpoints preceding private SQL/KV writes and
waits for the invocation's exact quorum/S3 proof before completing. Dropping its
result future does not remove the admitted boundary. Sync inside an open
transaction refuses before scheduling: it cannot publish a savepoint or split an
atomic callback. Synchronous registered commands and immutable queries retain
their separate completion contracts and cannot schedule RPC checkpoints.

Canonical SDK commands, queries, receipt inspection and enrollment from ordinary
RPCs capture target bounds, namespace admission and an absolute deadline at the
call boundary. Their owned task proves the ordered source checkpoint before
actual dispatch. Target durability and consistency remain independent, and the
caller persists its original target identity/input. A dropped response retains
admitted child work and gates parent output; this is not a cross-cell transaction
or an automatic handler-recovery protocol. Synchronous callbacks, immutable
queries and open atomic transactions cannot acquire this dispatch permit.

New private command entry may overlap only independently certified mutations
for other cells in the committed suffix. Recheck this authority after acquiring
the cell writer, before any callback enters. The owning regression holds actual
physical image/page sync, requires another cell's callback to enter, and refuses
its response until contiguous durable publication; exact replay must not rerun
the callback. This grants no read lease or background-effect/S3 output authority.
The held-I/O fixture uses two SQL workers; original public qualification retains
its one-worker profile, request budgets and admission quotas.

A proven SDK wait can release the source writer, including for a recursive call
to the same cell. If the child reaches admission before its parent parks, only
a received writer-lease refusal before enqueue grants a wait under the original
request identity, inputs, route ticket and deadline. A worker/callback error or
lost reply never grants callback replay. Leader, route, history, activation and
original deadline checks fence the continuation and preserve uncertain outcomes.

Ordinary cell instances are activation-owned caches, not replayable application
state. Constructor Storage handles may enter later invocations of that same live
activation; invocation handles retain a distinct non-reusable token. A successful
quorum-applied final receipt admits the instance back to the idle cache.
Normal public receipt reconciliation may retain the instance only at its exact
prepared final image with the original leader fence still current. Preparation
failure, rejected proposals and changed-term reconciliation retire it.
Receipt/input refusals before native execution preserve an untouched instance
only while its original cache fence remains current.
Cache reuse requires the same class
factory, exact cell version, physical engine, route and leader term. Its weak
fence retains no image, log reservation or engine owner. Node-wide instance
capacity uses the configured SQL pending-cell ceiling; idle instances expire
after sixty seconds, with bounded pruning on existing SQL workers. Eviction,
leadership/routing changes and joined shutdown retire constructor handles too.

These transitions are delivery contracts, not acceptance claims. Complete their
public recovery, fault and feature matrix before accepting CG-17. The receipt
schema adds a protected pending-checkpoint field under the existing format-1
internal hard cutover; matching nodes and applications require a rebuild, and
older receipt images are not migrated by this change.

The common kernel reuses existing command/receipt, LTX, alarm and outbox/inbox
owners. Built-in schemas and internal operations retain separate host-minted
authority. Bind publish/read/consume/admin and provider grants to the correct
origin, target and operation; caller arguments cannot mint internal provenance.
Record transitive binding dependencies before activation. A caller's Quorum
setting neither joins another binding's transaction nor proves its provider data.

For external execution, define intent persistence, operation identity, execution
fence, result settlement, provider lookup/reconciliation and idempotency horizon.
Exercise callbacks that continue after timeout. A Workflow generation is not by
itself a current leadership or infrastructure fence. An already transmitted
arbitrary request cannot be unsent; preserve its documented at-least-once/unknown
outcome. Require real provider enforcement only where that adapter promises it;
otherwise report the weaker external contract explicitly without weakening the
cell's replicated state proof.

### Storage SQL cursor ownership

`Storage::sql_cursor` uses the existing lazy typed SQL engine in native turns,
private Raft commands and committed Raft queries. The worker owns statements and
cache entries in the exact command/query frame. Public tokens contain owned
column/row buffers and cancellation signals, never raw SQLite handles or image
pins. Query exit, command completion/abort and frame destruction finalize every
statement before the connection or committed-image owner is released.

A cursor created through constructor-cached Storage binds the current invocation;
the cached Storage itself may be reused, but its SQL/KV cursor may not enter a
later invocation. Cursors retain ordinary savepoint behavior within the live
invocation. Between proven roots, a live read VM may retain its source connection,
capture VFS, file lock and physical workspace reservation while releasing writer
admission. A same-cell child uses another image slot; the parent continuation
rechecks its original receipt and opens the latest committed image under current
authority. Its existing VM continues reading its source image; fresh Storage
operations use the new command image. Neither can read a child's private writes.
There are at most 64 physical image slots per cell. Extent slots independently
reserve their full image/WAL/capture bounds in the node inventory; exhaustion
refuses admission. Materialized slots use a fixed bounded set of sibling
directories, cleaned under their own locks before reuse, including after crashes.
Idle caches are cleared before parking and retained VMs are detached from the
cache so their statements cannot enter a different connection's cache. The worker
closes retained images after their last VM is consumed/cancelled, or at invocation
completion/abort. No image is retained in the idle native activation cache.

Committed WAL inspection may stream in bounded 64-KiB windows and reuse its
frame/page buffers. It must still verify every frame, salt, checksum and selected
committed boundary, plus the full prefix when required. Each observation rereads
actual WAL bytes; a prior verified cut is not a cache of proof. Short reads and
corruption across windows must refuse the image, including 64-KiB SQLite pages.
See the [source-scoped regression and public qualification](progress.md#cg-17-eventstream-and-bounded-file-read-follow-up).

Dropped tokens outside a turn only signal cancellation; the owning worker prunes
them before its next poll/checkpoint. They cannot append unbounded cleanup work
to an idle activation or finalize another invocation's VM.

Schema rollback can invalidate an existing SQLite read VM. Native and Raft
cursors preserve the already-prefetched row and deliver the following step's
error on the next call. A rollback-free checkpoint success test must remain
separate from the paired native/Raft schema-rollback oracle.

Unfinished write/`RETURNING` statements must be consumed or dropped before exact
checkpoint or final-output publication. A statement failure retains the existing
SQLite transaction-poisoning rules. Immutable queries preserve their read-only
and framework-table authorizer on every prepare/step, including automatic schema
recompilation. No output or child dispatch acquires weaker durability.

`SqlLimits` retains finite live-cursor count and sampled statement/bind-byte
budgets in the unrestricted profile. Native and Raft paths share the same lazy
parser, prefix execution, typed values, deferred errors and row/write counters;
this does not eagerly materialize arbitrary result sets or relax SQLite limits.
The byte budget is not a page-cache, sorter, application-buffer or RSS ceiling.

Qualification must exercise typed BLOB/non-finite values, aliases, multi-statement
prefixes, concurrent cursors, `RETURNING`, failed/missing bindings, protected SQL,
limits before mutating steps, transaction boundaries, independent roots,
constructor-cached handles, escaped command/query tokens, cancellation and joined
teardown. Keep native Storage regressions and both image/Quorum/S3 RustFS cases.
This ownership delivery does not waive complete named bindings, committed due
work, family adapters or any full CG-17 scenario/configuration gate.

### Storage keyset cursors

`Storage::list_cursor` uses the same keyset range implementation in ordinary
Fleet storage and shared Raft command/query storage. Each step reads one owned
row; it retains no SQL statement, connection, worker or image pin. Prefix,
start/end/start-after, reverse traversal and limits retain their existing
semantics. Inserts/deletes around the last key cannot shift an offset.

Raft cursors validate their original invocation or committed query on every
step. Starting another iterator on the same Storage owner invalidates the older
one with a non-wrapping generation. The Storage owner retains only the current
range; invalidated handles retain no old range buffers. Dropping an old handle
cannot clear a newer iterator. A cursor may continue across a transaction
boundary in its live invocation, reading the then-current image. After rollback,
subsequent steps read the surviving image rather than a retained private snapshot.
A cursor cannot enter a different invocation. Query cursors
remain bound to their selected committed image and cannot escape its callback.
Cursor positions are ephemeral and are not restartable durable work.

The public RF3 and RustFS Storage cases must check structured values, empty KV
schema, all range/limit directions, mutation between steps, invalidation, rollback,
expired views and exact cell/version isolation. The ordinary RPC case must hold
an iterator across an independently proven async root and observe the newly
inserted key. Preserve the ordinary native Storage conformance regression.
These checks qualify this API boundary; SQL cursors, other Storage methods,
named namespace KV bindings and the full family matrix remain separate work.

### Logical-name discovery

`RaftCells::resolve_cell_history` observes an existing name's current enrollment
through a fresh quorum read. It returns the selected incarnation or absence and
never initializes a name. Only linearizable consistency is admitted. The lookup
uses the existing namespace read authorization, including current-voter access,
and authenticated, purpose-specific bounded wire frames. A command grant or
version-token signing key is not required. Source and
replica routing retain the original admission, attempt budget and deadline,
including a future first polled after its deadline.

Inside an ordinary JSON RPC, lookup waits for the source root's exact requested
durability proof. The resulting exact-history handle may be constructed in the
current invocation, while its command/query still requires separate admission and
source proof. Synchronous commands, immutable queries and open atomic callbacks
refuse before dispatch. Discovery neither supplies invocation authority nor
resolves whether an earlier mutation committed; a returned absence cannot clear
an uncertain outcome. A caller persists and reuses the original child identity.

The native and isolated RustFS name-discovery cases must check read-only remote
resolution without constructing the application, absent names, source-proof
ordering, handle construction inside an ordinary RPC, exact replay, callback
refusal/rollback, original deadline expiry, follower resolution after leader
transfer and refusal without quorum. The wire tests must reject cross-purpose,
truncated, oversized and foreign-name/schema frames. These component cases do
not establish declared `Context` binding support, automatic enrollment, a typed
RPC port, automatic invocation recovery or complete CG-17 acceptance.

### Additional primitive-specific oracles

The twelve audit-driven cases supplement all twenty original cases:

| Contract | Additional oracle |
| --- | --- |
| Activation/Storage bridge | Actual shared-group histories and isolated private state; ordinary factory/storage handles cannot hide a Fleet implementation behind a Quorum response |
| Async transactions/output gates | Hold work across awaits and leader replacement, including nested children and partial multi-transaction invocations; verify original identities and precise output boundaries |
| External execution | Hold a provider request through timeout, movement and owner replacement; enforce or reconcile the original operation under its real provider contract |
| Due work | Recover outbox, stream/resource/filesystem maintenance and sandbox cleanup plus Queue/Workflow/cron obligations without client requests; completing one installation preserves other deadlines |
| Payload closure | Fault upload/reference/archive ordering; retain pending uploads, readers, checkpoints and older archive cuts; inspect actual restored bytes after newer values are replaced/deleted |
| SQL/KV bindings | Use ordinary Database/Session/KV APIs; preserve session/bookmark, conditional revision, TTL, list/cursor, bulk/streamed-value and independent-provider semantics |
| Filesystem | Reuse descriptor, inode, rename/unlink, offset, directory-cookie, sparse-chunk, transaction, sync/fsync and quota/GC conformance, including typed uncertain outcomes |
| Receipt horizons | Explicit pruning, retention, partial batches/DLQ transfer, purge and delete/recreate; preserve documented ended-deduplication behavior and required identity floors |
| Schema/deployment | Declare supported change/refusal protocols for primitive tables and application/Workflow definitions; incompatible deployments and stale executors cannot silently operate together |
| Clocks/timers | Forward/backward wall changes, suspension and different leader clocks around leases, TTL, sleeps and cron; preserve monotonic request deadlines and generation fences |
| Coverage rejection | Independently reject incomplete API/scenario/configuration reports, even if every top-level test name prints a pass |
| Backend regressions | Explicit conformance factories for ordinary fleet and bucket durability, feature-off and supported mixed deployments; no requested Raft operation silently falls back |

Keep SQLite-backed filesystem chunks separate from external Blob/KV references
and provider volumes. Descriptor tokens are ephemeral even when their file data
is durable. Workflow output chunks and EventStream records are durable state;
ordinary network byte pipes are not. Fully qualified API identities prevent the
word "stream" or "bucket" from collapsing these different contracts.

The [immutable payload storage contract](payload-storage.md) specifies the
namespace-bound publication/read-back layer and its deliberate retention of
older references. Its protocol gates do not replace ordinary KV integration,
complete payload recovery closure or root-aware collection qualification.
The [shared-group filesystem and payload qualification proposal](filesystem-qualification.md)
maps cases 8, 25 and 27 to their public APIs, proof boundaries and fault cuts.

Derive a feasible capability profile from the intersection of public application
limits and actual envelope, result/receipt, private image, staging, worker,
scheduler, archive and provider limits. Bounded profiles must accept valid
applications and refuse intrinsically incompatible declarations before ingress.
Neither `CellLimits::unrestricted()` nor an adapter port can increase hard Raft or
deployment ceilings. Exhaustion must retain entered owners until joined completion.

For schemas and deployments, distinguish an application/primitive change contract
from conversion of existing Fleet data. Preserve normal supported SQL migration
operations; explicitly refuse incompatible class/definition changes before
activation when no reviewed transition exists. Do not infer a rolling upgrade
protocol, add old format readers or waive pending obligations after undeploy.

### Machine-readable inventory and acceptance evidence

CG17-01 owns the following outputs. The starter catalog, report schema,
independent gate and compiled export audit are present, and every compiled
export is classified. Every workload case has required cells. Cases 20
and 31 verify the report and the validator itself. The catalog remains
`partial` pending real drivers and review. A complete matrix definition
alone cannot qualify the deployment.
[SDK export classification](sdk-export-classification.md) records how exports
were assigned to entries, and the owner decisions that moved the others out of
`cellar::sdk`:

- `primitive-inventory.json`: fully qualified public operations, built-in resource
  classes, symbols/examples, feature conditions, owners and schemas, persistent
  versus ephemeral state, permissions, provider/binding boundaries, acknowledgement
  proof, ordering, retry/retention and recovery contracts.
- `primitive-coverage-requirements.json`: the reviewed mandatory coverage cells
  for that inventory and feature contract. Each cell has a stable ID, operation
  set, family, scenario/fault cuts and configuration requirements. Applicability
  derives from the public contract, never from which providers happened to run.
- `primitive-coverage.schema.json`: strict format-1 report fields and bounded
  types, distinguishing acceptance results from failed development attempts.
- `tools/multi-raft/primitive_coverage.py` and its negative tests: the independent
  validator called by the actual acceptance and release verifiers and CI.

The report must bind the exact inventory/requirements digests, frozen source,
public application and voter/CLI executable manifests, feature/provider settings
and hashed command/ledger artifacts. Each required cell names the actual selected
case and result, image form, namespace mode, durability minimum, occupancy/group
topology, applicable public path and provider. Stateful cases also retain physical
process/fault observations, required versus achieved proof, original request/
effect identities and state/payload/resource reconciliation. Several cells may be
covered by one real run, but every claimed cell must have its actual oracle and
configuration evidence. A manually asserted coverage label is not enough.

Compare the public export inventory with the supported build/deployment surfaces,
including aliases, built-ins and applicable macro/feature-generated APIs. New or
unclassified operations fail inventory validation. The
[compiled export audit](../../../../tools/multi-raft/README.md#compiled-export-audit)
derives `cellar::sdk` and `cellar_container` from rustdoc in the native,
native-no-default and mixed feature modes. Pre-existing documented
unsupported methods, such as an already unsupported utility operation, must be
classified and have refusal regressions; that exception cannot omit a supported
stateful family or excuse a missing new adapter.

Negative fixtures must remove one required API/family/scenario/image/namespace/
durability/feature/provider/path, duplicate or mislabel a cell, substitute an
ordinary backend, skip/select zero tests, omit physical fault/payload evidence,
corrupt hashes or mix source/binary revisions. All must refuse. Keep failed
attempts without letting them satisfy acceptance. No mandatory cell becomes
inapplicable because infrastructure is unavailable or a feature implementation is
missing. Feature-off regressions are separate required observations.

`plan.py check_evidence` invokes the independent verifier for CG-17 and CG-15/16
combined-source reruns. A reviewed catalog must give a required cell to every
CG-17 case except the verifier's own, `primitives_complete_coverage_evidence`
and `primitives_coverage_manifest_and_rejection`, so no case is accepted on its
named test alone. A `primitive_coverage` artifact in task evidence binds
the report to the contracts at its source revision. CG-15/16 additionally record
`primitive_test_executable_sha256`, separate from their campaign executable.
The [runner contract](../../../../tools/multi-raft/README.md#primitive-compatibility-evidence)
defines the test-emitted provenance and artifact shape. The
`primitives_complete_coverage_evidence` case must exercise that integration with
actual runtime artifacts; the current synthetic negative tests only qualify the
verifier's refusal behavior. Complete inventory, artifact producers and the
runtime matrix remain required before acceptance.

Use backend factories to reuse existing public conformance suites. Explicitly
exercise ordinary Fleet namespaces under both `fleet` and `bucket` durability,
alongside supported feature-off/mixed deployments. Keep these modes supported.
The forbidden fallback is acknowledging a requested Raft mutation through one of
those weaker proof paths. Co-located and cross-group bindings retain their own
transaction and provider boundaries in every mode.

## Task evidence

Store local raw evidence under an ignored repository-relative directory, for
example `.cellar/cell-groups-evidence/RUN/`; CI may download sanitized artifacts
there before validation. Do not commit credentials, cell data, opaque tokens or
the previously excluded MR-13/MR-14 progress JSON files. Add a relative record path
to a task's `evidence` only after its implementation and checks actually pass.

A task record uses this shape (example values are placeholders, not evidence):

```json
{
  "format": 1,
  "task_id": "CG-01",
  "source_revision": "FULL_40_HEX_COMMIT",
  "executable_sha256": "64_HEX",
  "qualified_executable_sha256": "DEPLOYED_CELLAR_BINARY_64_HEX_WHEN_PROFILES_ARE_PRESENT",
  "environment": "Actual compiler, features, OS and resource observations",
  "limitations": "Exact scope and untested boundaries",
  "source_inputs": [{"path": "crates/...", "sha256": "64_HEX"}],
  "commands": [{"argv": ["cargo", "+1.98.1", "test", "..."], "exit_code": 0,
                "output": ".cellar/.../stdout.log", "sha256": "64_HEX"}],
  "profiles": [{"path": ".cellar/.../profile.json", "sha256": "64_HEX"}]
}
```

`source_inputs` must include the task's pinned source anchor paths and its test
target; the validator verifies each hash against the named Git revision. Include
all runtime sources changed since the frozen `tasks.json` planned-at revision in
the record as well. Later source-baseline reviews do not rewrite this evidence
boundary or waive earlier implementation inputs. Test inventory and exact
one-test outputs must be hashed and retained. Every command in `plan.py show`
verification must appear with exit zero. Earlier failed runs stay in the run
directory and are described in the final report; do not aggregate passes across
different binaries into one task record.

### External recovery and campaign inputs

Run `tools/multi-raft/cell_groups.py` with `--suite cg13-recovery` or
`--suite cg15-reclaim`, an owned `--backend` and a fresh `--output` directory.
Each invocation captures native test logs and isolates its RustFS data.
CG-13 requires the exact store observations for both image modes under
`--show-output`, including cancellation and cold operator verification.
A memory-only CI run cannot satisfy the task. Keep the separate
36-deployment `rustfs_disaster` report.

Before running the remaining CG-15 cases or CG-17 case 20, export
`CELLAR_CELL_GROUPS_CAMPAIGN_RECORD` pointing to a repository-relative
input record. Use the task record fields above at a clean HEAD, with
the artifact references available before the test outputs are collected.
Use the CG-16 record for its combined rerun. To diagnose one input directly,
run the following from the repository root.

```sh
python3 docs/design/multi-raft/cell-groups/plan.py campaign-case \
  load_and_wake_profiles_complete "$CELLAR_CELL_GROUPS_CAMPAIGN_RECORD"
```

The profile cases read `profiles` and `qualified_executable_sha256`.
The history and complete coverage cases use the primitive report,
source inventory and primitive test digest described above. The final
task check independently verifies the retained evidence and exact logs.

CG-15 and CG-16 also require a `crash_cuts` artifact with `path` and
`sha256`. Its JSON contains `source_revision` and a `traces` array of
artifact references, one per cut in `plan.py`'s `CRASH_CUTS` for each
of `materialized` and `extents`. Each trace binds `source_revision`,
`image_mode`, `cut`, the retained `executable` artifact and an ordered
`events` array. Each event has a `kind` and a `launch_id`.

| Kind | Required observations |
| --- | --- |
| `started` | A unique launch, `disk` identity and `executable_sha256` |
| `held` | Same launch, selected `cut` and `acknowledged_sha256` for the acknowledged state |
| `reaped` | Same launch with `signal` 9 from the owned child wait result |
| `reopened` | New unique launch on the same `disk` with the same `executable_sha256` |
| `verified` | Restart launch, matching `replayed_sha256`, zero `duplicate_callbacks`, `partial_admission` false and `joined` true |

The release envelope binds the matrix digest. Retain the original
observations from the owned process harness. Synthetic verifier fixtures
cannot establish that a process was killed or that its disks recovered.

### Release binaries

For CG-16, retain the exact binaries as well as their digests. The release
record's `executables` object has three members, each a repository-relative
`{"path": "...", "sha256": "..."}` artifact. The validator hashes each file
and checks it against the corresponding field.

| Artifact | Digest field |
| --- | --- |
| `release_test` | `executable_sha256` |
| `primitive_test` | `primitive_test_executable_sha256` |
| `deployment` | `qualified_executable_sha256` |

Write `limitations` for publication. Keep private paths, host identifiers and
credentials out of this field. The envelope includes it verbatim. The verified
primitive matrix lists the entry, scenario, exact case and configuration for
every accepted combination. Publish the source-pinned primitive inventory
and requirements with the envelope so consumers can resolve the entry IDs.

One CG-16 record must contain all new tasks' verification commands at the same
release revision, plus the repository checks listed below and all required profile
reports. Dependencies' earlier passes alone cannot qualify a changed release.
The task record must match the executable inputs it verified. The release command
checks current executable inputs, primitive contracts, reviewed source anchors,
plan verifier code and the frozen profile catalog against the qualified source.
It rejects dirty inputs, including examples, vendor code and build configuration.
Task status and evidence paths may advance after qualification. Task cases,
invariants, dependencies and their other contract fields stay bound to the source.
Exact Cargo test commands use the package name at the evidence revision. The
library import remains `cellar` while the current package is `cellar-main`.

Profile reports bind `profile_id`, `source_revision`, `executable_sha256`, the
SHA-256 of the entire frozen `profiles.json`, actual environment observations,
numeric `metrics`, and hashed artifacts for `ledger`, `measurements`, `topology`,
`fault_schedule` and `verification`. The profile must retain its controls,
repetitions and parameter matrix in those artifacts. `plan.py` checks every numeric
gate, required topology and artifact hash. A bare `passed: true` is insufficient.
Values must be finite and nonnegative; null, missing, NaN and boolean measurements
refuse. The report and every replacement cohort must match the task record's
`qualified_executable_sha256`. The primary `executable_sha256` identifies the native
test artifact; these separate fields avoid equating it with the deployed server.

The measurements artifact is JSON with `metrics` equal to the report summary and
`cohorts` containing exactly the declared occupancy × image mode × repetition
matrix. Each cohort records:

```text
variant: replacement | historical
occupancy, image_mode, repetition
source_revision, executable_sha256, ledger_sha256
cells, nodes, voters, offered_requests_per_second, measured_seconds
metrics: numeric observations for that cohort
```

Historical controls are required only where `historical_control` is true, at
occupancy one and the pinned historical revision. Replacement controls and
candidates use the same qualified binary. Every cohort must meet its frozen
population, resources, arrival rate and minimum duration. Correctness/error gates
apply to every cohort, including historical and occupancy-one controls. Performance
gates apply to `gate_occupancies`. Summaries use the worst eligible cohort: maximum
for a max gate, minimum for a min gate, and equality in every cohort for an eq gate.
Never average a slow or failed cohort into a passing result.

Ratio observations must equal the numerator divided by the matching control's
denominator, with the same image mode and repetition; `ratios` defines the exact
metric names and control occupancy. A missing/zero control refuses the ratio.
Hibernation's active and parked rates are separate phases of the same cohort.
The native harness derives the other measurements from actual ledgers/OS samples;
the plan validator does not replace the workload oracle or establish physical
infrastructure truth from a self-reported number.

The topology artifact is JSON with `kind` and `nodes`, each containing `id`,
`physical_host` and `failure_domain`. Independent-domain runs require a different
physical host for each node and at least three failure domains. The verification
artifact records `source_revision`, `complete: true`, `ledger_sha256`,
`measurements_sha256`, `topology_sha256` and `fault_schedule_sha256`. The
history check binds all four artifacts to the same run. The RustFS disaster
ledger index must retain each of the 36 hashed JSONL files under its own
cohort and scenario. A missing, changed or substituted file fails the gate. Retain the detailed checks and physical isolation observations there,
not just these mandatory header fields. The fault schedule records requested and
observed events, timing, exact owned resource IDs and phase boundaries for every
cohort. Infrastructure evidence must still be reviewed before advertising a tier.

## CG-16 release envelope and cutover

After all task and profile evidence passes, run the normal release check and
publish its verified JSON beside the release artifacts. Keep the output outside
the checkout so it does not enter the executable input inventory.

```sh
python3 docs/design/multi-raft/cell-groups/plan.py release
python3 docs/design/multi-raft/cell-groups/plan.py release --json > /absolute/release/envelope.json
```

The envelope names the verified Git revision, accepted task and case counts and
the hashes of the CG-16 task record, release test executable, deployed executable,
primitive report and test executable, task contract and frozen profile catalog.
Each profile reports the topology, occupancy and image matrix, gated occupancies,
candidate duration, worst eligible metrics, and hashes of the report and retained
artifacts. Independent-domain summaries include counts of physical hosts and
failure domains. Keep detailed logs and node identities in the evidence record.

### Runtime cutover checks

The [release target](../../../../crates/cellar/tests/native_cell_groups_release.rs)
runs the RF3 counter at occupancy one and two, checks managed ingress and
split routing, exercises joined replacement and shutdown, and runs positive
and negative release validator controls. These are regressions. The outer
validator independently requires every exact task case, all nine deployment
profiles and the reviewed CG-17 report. A successful validator fixture cannot
supply any of that evidence.

| Boundary | Check before admitting traffic |
| --- | --- |
| Startup | [Embedded startup](../../../../crates/cellar/node/embedded.rs) attaches assigned groups through the [node owner](../../../../crates/cellar/node/raft_startup.rs). Compare observed group histories and logical occupancy on every voter, including groups holding one cell. |
| Query | [Shared SQL](../../../../crates/cellar/durability/raft/host_sql/cell_groups/query.rs) supplies the selected cell version and original witness. Call `context.version()` directly. A sibling write must leave the selected cell's sequence unchanged. |
| Transport | Bind the three listeners to `RaftTransport::start_shared` with a `CellGroupRuntime`. Use physical group routes and the checkpoint stream. Rebuild every peer together. Cell-scoped frames are rejected. |
| Operations | Check native and Axum ingress against the same principal and history, then exercise [placement, transitions and hibernation](../../../23-cli-reference.md#managed-raft-replica-placement). Retain the original request IDs through recovery. |

Plan the deployment against fresh compatible node and archive roots. Preserve
the previous disks, object store, binary and configuration as evidence and as a
recovery source. Complete and verify any supported import or restoration under
the selected group and cell identities before routing application traffic.
Confirm one writable owner, current-token acceptance, old-token refusal,
original receipts and settled pending work before admitting writes. If admission
fails, decide whether rollback is possible from the retained data and verified
fence state. Once the new histories accept writes, treat a return to the
previous roots as a recovery operation requiring a verified cut and fencing.
Maintain one writable authority per cell. See [fenced recovery](protocols.md#zero-quorum-recovery-and-transition-closure).

## Repository release checks

Run from the repository root with the pinned toolchain and configured build directory.

```sh
cargo +1.98.1 format --check
cargo +1.98.1 check-layout
python3 tools/native_test_shards.py check
python3 -m unittest discover -s docs/design/multi-raft/cell-groups -p test_plan.py
python3 tools/check_native_dependencies.py
python3 tools/docs/check.py
cargo +1.98.1 check -p cellar-main -p cellar-python --no-default-features --lib --locked
cargo +1.98.1 test -p cellar-main --no-default-features --test native_cell_groups_public --locked -- feature_off_fleet_contract_unchanged --exact --test-threads=1
cargo +1.98.1 test -p cellar-main --test native_cli --locked -- --test-threads=1
cargo +1.98.1 test -p cellar-admin --test console --locked -- --test-threads=1
cargo +1.98.1 test -p cellar-axum --no-default-features --locked
cargo +1.98.1 check --workspace --all-targets --all-features --locked
cargo +1.98.1 test --workspace --all-features --lib --tests --locked -- --test-threads=1
cargo +1.98.1 test --workspace --all-features --doc --locked
cargo +1.98.1 clippy --workspace --all-targets --all-features --locked -- -D warnings
python3 -m unittest discover -s tools/perf -p 'test_*.py'
```

Each separate Cargo test mode must report actual passing tests in its retained
log. Feature-specific and external consumer checks in the SDK CI workflow
remain required. Run both the package validator and the SDK CI workflow.

### Durable callback and Queue implementation

The [durable-work/Queue contract](queue-durable-work.md) records the shared
native callback owner, generation claims, source checkpoints and normal Queue
producer/consumer/operator paths. Run the scoped real-backend selection with:

```sh
python3 tools/multi-raft/cell_groups.py --suite queue-primitives \
  --backend /absolute/owned/rustfs-run --output /absolute/new/evidence-run \
  --target-directory /absolute/checkout-private/target
```

This runner retains exact source and executable hashes. Its host-native RF3
fixture and scoped Queue scenarios do not replace the complete CG-17 matrix.
