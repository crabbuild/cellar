<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Raft log as the apply write-ahead log

Purpose: Apply committed cell-group entries without per-entry syncs, persist durable roots lazily and rebuild applied state from the Raft log after a crash.

Status: proposed design, 2026-12-05. Implementation tracking belongs in
[optimization progress](optimization-progress.md).

## Intent

A cell group applies its committed entries one at a time, and every replica
syncs each entry's image, manifest pages and engine root before the next can
start. The leader also syncs a preview image before proposing. On the
three-node 2-vCPU/4-GiB profile, a single-client write spends about 3.5 engine
syncs in leader preparation and about 7 more before its receipt settles; group
throughput is bounded by that serial chain. The
[2026-12-05 measurements](optimization-progress.md#deferred-extent-syncs-in-image-publication--2026-12-05)
record the breakdown.

TiKV applies committed entries without making each one durable: the Raft log,
already synced on a quorum, is the write-ahead log, and the applied state is
persisted lazily and rebuilt from the log after a crash. This design brings
that model to cell groups. The goal is at least **2× write throughput and at
least 50 % lower median write latency** for SQL and KV in Quorum durability on
the profile above, while every Cellar primitive keeps its correctness.

## Durability contract

This design changes the durability proof for Quorum cell-group writes. The
owner of the decision approved the TiKV contract for this work.

| | Today | After |
| --- | --- | --- |
| Quorum write acknowledged after | Commit, then the leader's image, manifest and root are synced | Commit (a quorum has the entry in its synced log), then the leader has applied it |
| What survives any minority crash | Every acknowledged write | Every acknowledged write, rebuilt from the log on restart |
| Local applied state after a node crash | Exactly the last applied root | The last **durable** root; later committed entries replay |
| S3 durability receipts | After the archive covers the durable root | Unchanged; the archive still covers only durable roots, and its job requests the root flush |

An acknowledged write is lost only if a quorum loses its synced Raft logs,
the same condition as today. Apply must stay deterministic: replaying the
same committed entries from the same durable root yields the same roots,
images and receipts.

The approved change covers Quorum writes and the reads that serve them.
Every other consumer keeps its current guarantee, so each one is assigned to
a root:

| Root | Consumers |
| --- | --- |
| Applied | Execution, enrollment, read and reconciliation authorities; the owned command path; Quorum receipts; effect discovery from the `Applied` event; `CellGroupStatus.applied` |
| Durable | Checkpoints and follower snapshots; S3 archive tails, coverage proofs and S3-durability receipts; log compaction; recovery; quorum membership observation and the fleet operations built on it (park admission and wake, repair, topology membership, maintenance proofs, evacuation, finalization survivors); fleet cuts; learner seeding |

A durable-root consumer that finds the applied root ahead requests a flush
and waits for the durable root to reach the index it needs, instead of
returning `NotReady` until the two roots happen to meet. Status reports both
roots. This keeps the fleet catalog's contract that a fleet cut matches the
durable applied marker. The documented guarantees of every durable-root
consumer are unchanged; only their latency under write load grows by one
flush.

## Goals

- Remove image, manifest-page and root syncs from the per-entry apply path on
  every replica, and the preview-image sync from leader preparation.
- Persist the durable root lazily, in batches, after one flush of every file
  it references, and combine that root write with the group's next Raft log
  write when one is pending (item 3 of the request).
- Keep the Raft log until the durable root covers it, and replay committed
  entries above the durable root on restart.
- Recover after a power loss that drops unsynced data: files written after the
  durable root may be missing, short or wrong, and must never block recovery.
- Measure each step on the lab profile and record it.

## Non-goals

- Faster S3-durability receipts. They keep waiting for durable, archived roots
  and gain the flush latency, bounded as described under lazy flush.
- Fleet and bucket modes, and single-cell pipelining of several unapplied
  writes to the same cell.
- Format changes beyond what recovery needs. Cellar-owned markers stay at 1;
  any format change is a hard cutover with no legacy reader.

## Anti-goals

Any of these makes the work a failure even if it is faster:

- An acknowledged write is lost or changed after any minority crash, power
  loss included.
- A node refuses to start because of a file written after its durable root.
- A corrupted file that the durable root references is skipped or rebuilt
  silently. Only verification of the durable closure may refuse recovery, and
  it must still refuse.
- A read or receipt observes a state that recovery would not reproduce.

## Design

### Applied and durable roots

The owner keeps two roots. `current` becomes the applied root: it advances
when physical apply completes, without an engine write. `durable` is the root
in the engine cache (`group_manifest`, `applied`, manifest pins), which keeps
its meaning. `GroupLog` publishes an applied view (marker plus pins) next to
the cache (`CachedGroup::applied_root`, read through the `serving_*`
accessors). Execution, effect, enrollment and reconciliation authorities check
cell pins and commit coverage against that view, so serving proceeds from
applied state. The read authority and the owned command path check only the
group's route and activation, which change only at barrier entries, so they
keep reading the durable root. While both roots are equal, behaviour is
unchanged; that equal state is the first implementation step.

The engine root write may jump from the durable root to a later applied root.
`CachedGroup::changed` accepts a root above `applied + 1` when every entry in
the gap is committed, cached, and an ordinary mutation, and when the root's
base chain is the one the owner applied. The persisted commit index is raised
in the same write so that it never falls below the durable root.

### Barrier entries

Configuration changes, control entries (park, activate, seal, retire),
checkpoint installation and snapshot receipt stay synchronous. Before such an
entry applies, the owner flushes and persists the durable root up to the
previous entry; the entry itself then applies and persists as today. The
classification reuses the mutation-only rule of the existing commit deferral.

### Unsynced physical apply

Live committed apply runs its image and page work in a deferred scope
(`Storage::live`). Each store keeps an owed set: the descriptors whose file
syncs have not run, and whether a directory barrier is owed. A deferred
publication registers its files under a new generation of the owed set
instead of syncing them; a barrier is a store and a generation, and settling
it syncs every file registered at or before that generation, then the
directory once.

- **Images.** A deferred extent publication starts writeback on each new
  extent and on its root file, and registers them with the node extent
  store. A deferred recheck of an existing image accepts an extent or root
  that is still written but owed. The leader's cell-group preview
  (`preview_cell`) publishes the same way, because only committed apply,
  which rechecks that image, can make it durable. Initial enrollment and
  single-cell previews, archive replay, recovery, checkpoint receipt and
  every other writer stay synchronous. Materialized images also stay
  synchronous.
- **Manifest pages.** A pack is written and renamed after starting its
  writeback, and joins the page store's owed set, which also owes the batch's
  directory barrier. A page lookup does not resync an owed pack.
- **Readers.** Unsynced files are readable through the page cache, so the
  applied view and receipts work before a flush. A cached read of an owed
  extent rechecks every block against the proof this process verified and
  leaves the extent owed, rather than syncing it on the read path.

Every root that live apply returns carries `RootBarriers`: the page store's
barrier and, in extent mode, the extent store's, taken after its last
registration. A seal that promises local durability (`seal_image_root`,
`seal_root`) and both collectors settle the owed set first, so neither a
durable closure nor a deleted and recreated filename can bypass an owed
sync.

A failed deferred sync quarantines the store as today: the data may already
be lost, so no reopened descriptor may re-establish the proof.

### Lazy flush

The runtime settles a root's barriers before its write joins a storage batch,
so the engine never selects a root whose files may still be lost. Because a
barrier covers every earlier registration in its store, one settle covers the
newest applied root and every root before it, including the files other
groups wrote into the shared extent store. Each group settles on its own
blocking task, because the runtime keeps one storage batch in flight for all
of its groups: a settle inside the batch would delay every other group's log
sync. A failed settle fails the group without arming any publication. The
storage worker settles again before it prepares the batch fence; that check
finds the barriers settled and only refuses a write that bypassed the
runtime. A flush is bounded per group to one in
flight, which keeps the existing root-retention slots (current, pending,
checkpoint) sufficient.

A flush starts when the first of these holds:

- a barrier entry is next to apply;
- a durable-root consumer needs a durable root at or above some index;
- another apply is queued and the applied root leads by 256 entries;
- another apply is queued and unsealed packs crowd the page or byte quota;
- an idle tick observes a leading root and the optional interval has elapsed
  since the first unsealed apply.

The owner implements these as follows. Only an entry that decodes as an
ordinary cell mutation, applied while no park, seal, wake, configuration or
snapshot fence is pending, publishes its root lazily (`GroupLog::publish_applied`);
every other entry first persists the applied root and then applies with its own
synchronous root write. The applied root may lead by at most 256 entries, and
by fewer when the group's page quota is small. Every unsealed entry adds one
manifest path, about as many pages as the tree is deep, and
[live collection](manifest-page-packs.md#physical-reclamation) cannot release
those pages while their pack owes a sync. Reaching the quota fails the group,
so the owner also flushes once the owed packs hold at least as many pages, or
at least as many bytes, as the quota has left. Settled packs never cause that
flush.

A tick that finds the apply queue empty while the roots differ schedules a
root-only write. `RaftRuntimeOptions::root_seal_interval_ms` (default `None`)
gates that idle-tick write: with a value, the tick schedules the seal only
after the oldest unsealed applied entry has been applied for that many
milliseconds. The 256-entry cap, a crowded page quota, a non-lazy entry, an
explicit `persist_root` and a refused durable-root consumer still schedule the
seal regardless. The age is measured from the first entry of the current
unsealed run on the monotonic clock, and is evaluated on ticks, so the delay is
tick-granular; an unknown age flushes rather than deferring. The default `None`
keeps the immediate idle-tick seal. A seed read waiting for the durable root
retains its deadline and retries internally. Cell listing returns `NotReady`
to its caller. Both wake the group to drive the flush even with manual ticks.
Retirement requests a flush after removing the group from the tick set.
Durable-root consumers (checkpoint
capture and snapshot receipt, control proposals, source seal, park preparation
and acknowledgement, and transfer quorum) refuse with `NotReady` while the
roots differ; the refusal makes every apply persist its root for the next four
ticks, so the consumer's retry cannot starve behind later lazy entries.
`Applied` reports whether its root is durable, and `RootPersisted` reports a
later root write. A local `CellGroupStatus` reports both positions: `applied`
for the serving root and `durable` for the persisted one. Cell checkpoint
proofs are ordinary mutations:
a Quorum invocation resumes once its checkpoint applies, before the root write,
while an S3 acknowledgement still waits for archive coverage of a durable root. Archive
coverage follows only durable roots: each archive publication job, including
one that settles S3-durability waiters, first asks the owner to persist its
root and waits until the root applied at the request is durable
(`CellGroupRuntime::persist_root`). Archive cadence and S3 receipts then do
not wait for an idle tick; a refused request falls back to that tick. The
controller's checkpoint trigger starts a capture only when its base is the
durable root. A graceful runtime close writes the leading root of every idle
owner before its final log fence, so a clean restart has nothing to replay; a
close root that cannot be written leaves its entries to replay.

Replay length and log retention must stay within the existing log and memory
bounds. Entries above the durable root stay cached for the flush check because
log compaction follows only a checkpoint, which is captured at the durable root.

### Combined root and log write

When an ordinary applied-root flush comes due, the runtime settles its image
and page barriers outside the group's log write slot. The owner keeps the exact
applied root pinned and pauses further apply. Eligible peer messages and
proposals can produce Ready work during settlement. Each Ready uses the
existing log persistence and message fences, including any deferred commit.

After settlement, the next collected Ready can carry the root in its
`GroupWrite` if eligible. The engine publishes entries, hard state and the
selected root atomically in one batch. An eligible Ready has no term or vote
change and installs no snapshot. After one Ready opportunity the owner issues
a standalone root write if needed. Idle groups issue it immediately.
Durable-root requests finish after the engine selects the required index.
Checkpoints and root changes with a held continuation retain their ordered
persistence path.

`cell_root_settle` measures the runtime interval from scheduling the standalone
root's barrier work through its completion. `cell_root_settle_append_wait`
samples the first admitted append demand blocked by that settlement through the
same completion. These node-wide histograms keep the wait visible without
adding a metric series per group.

### Recovery and replay

On open, the durable root is selected and verified as today. Every file a
torn write can leave was written after the last flush, so no recovered root
references it. Recovery already re-synchronizes every pack, image and extent
that a recovered root reaches, which is what distinguishes the two kinds of
file:

- `ManifestPageStore::open` sets aside a pack whose framing fails validation
  instead of refusing. The pack stays charged but is never indexed, so a root
  that needs one of its pages still refuses during its own verification.
  Replay may publish a pack with the same identity over a discarded one, and
  collection unlinks the rest.
- A page write that finds its key already indexed, in a pack that no barrier
  from the current owner covers and none of whose pages is leased, discards
  that pack when the existing record fails its digest, and writes the page
  afresh. A failing record in a pack a recovered root reached still refuses.
- Materialized images and extents are reclaimed before replay. Startup adoption
  already replaces filename-derived references with the recovered roots' pins;
  it now drains both reclaimers to completion before the controller starts, so
  replay never meets a stale image, extent or extent root at a deterministic
  name. This removes only what the background collector would remove.

RawNode starts with `applied` at the durable root and re-delivers the
committed entries above it through ordinary apply.

### Checkpoints, archive and compaction

Checkpoint capture, follower snapshots, archive tails, coverage proofs and log
compaction keep reading the durable root, which is now possibly behind
`current`. The checkpoint trigger and the owner's capture switch from the
applied root to the durable root, and may request a flush first.

### Batched multi-entry apply

Item 2 of the request batched several committed entries into one manifest pack
and one root write. With lazy roots, root writes already cover many entries,
and the only remaining per-entry cost is preparing and writing unsynced pages.
Generalizing the prepared pair to a chain of entries is therefore deferred
until measurements after the lazy flush show page preparation on the critical
path. If needed, it follows the existing pair: distinct cells, a run ending at
barrier entries, and the 96-page batch bound.

## Implementation steps

Each step is one commit on `perf/multi-raft-apply-throughput`, measured on
the lab profile when it can change performance.

1. Prefetch reservation sized without a second image workspace (done in
   `8ed62fcf5`).
2. Applied view, no behaviour change: the owner's applied root and `GroupLog`
   applied view, with authorities switched to it.
3. Recovery hygiene: tolerant pack open, rebuild of failed non-retained image
   and extent entries, reclaim before attach. Testable before any sync is
   removed.
4. Lazy durability, in two commits. First the lazy root: flush triggers, the
   jumping root write, barrier entries, root folding into an election-stable
   Ready, and checkpoint and archive at the durable root, while every file is
   still synced before its root is applied. Then unsynced apply and preview
   publication with the flush set.
5. Combined root and log write, and proposals and peer messages during a
   root-only write.
6. Re-measure; implement the multi-entry chain only if page preparation is on
   the critical path.

## Verification

- **Crash cuts.** A fault filesystem that drops data not yet synced when a
  node is killed, so torn and missing files are exercised; kill -9 alone keeps
  the page cache. New cuts: applied but not durable; flush midway through file
  syncs; flush synced but root not written; root written. The existing crash
  tables and the batch-crash test are updated to accept a durable root at or
  below the commit, never to weaken what they check about acknowledged
  writes.
- **Primitive correctness.** The existing SQL, KV and Queue conformance,
  verified readback windows and managed daemon fault suites pass in both image
  modes.
- **Recovery after replay.** For every crash cut, every acknowledged write is
  readable after restart and the replayed roots equal the roots applied
  before the crash.
- **Performance.** Interleaved base and candidate runs on the lab profile at
  C1, C4 and C16 for SQL and KV Quorum, with every window verified. The
  primary comparison is raw write throughput and median latency between
  adjacent base and candidate runs. A fixed file-sync probe runs on the node
  disk before each run, and a pair counts only if the two probes agree within
  25 %; otherwise it is rerun. The candidate's own engine-sync mean is not a
  normalizer, because it makes fewer and larger syncs. Success is at least 2×
  write throughput at C4 and C16 and at least 50 % lower median latency at
  C1.

The 2× target is the goal of this work, not a merge gate on each step. If
step 5 misses it, the measurements and the remaining bottleneck are recorded,
and any further lever is proposed before it is built rather than added to
this scope.

## Documents to update

The contract sentences in the [Raft durability README](../../../../crates/cellar/durability/raft/README.md),
the cell-group protocols and design notes, the
[cell-groups index](README.md) and [manifest page packs](manifest-page-packs.md)
state that apply syncs its image, pages and root before settlement. They are
updated in the step that changes the behaviour.
