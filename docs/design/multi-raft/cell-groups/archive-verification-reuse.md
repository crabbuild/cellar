<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Archive verification without re-downloading verified objects

Purpose: Let a node verify each group archive cut without downloading again the
immutable objects that its own previous verification of the group already read,
while keeping every guarantee of independent verification.

Status: implemented in `crates/cellar/durability/raft/cell_groups/archive/object_reuse.rs`,
used by the node controller's archive job. Measured results are in
[Measurement](#measurement).

## Problem

Before a node publishes or adopts a group's archive cut, it recovers the cut
independently. [`verify_tail_recorded`](../../../../crates/cellar/durability/raft/cell_groups/archive/tail.rs)
reads the cut's tail index and every tail entry.
[`verify_admitted`](../../../../crates/cellar/durability/raft/cell_groups/archive/checkpoint.rs)
then reads the checkpoint index and every chunk of the base checkpoint. The
chunks are received into the node's private verifier store and the entries are
replayed onto them. The controller verifies in four places:

| Caller | When |
| --- | --- |
| `prepare_publication` | The leader publishes a cut it uploaded |
| `verify_hold` from `acquire` | A follower adopts a newer published cut |
| `verify_hold` from `drive` | A waiting S3 output needs the node's current head |
| `reconcile_publication` | A journaled publication is reconciled |

A successor cut reuses its predecessor's checkpoint and tail entries, so the
checkpoint is downloaded again for every cut until the next one. Every voter
verifies every group. The
[Workflow record](progress.md#workflow-at-1024-cells-archive-verification-saturates-the-store--2026-11-30)
measured, in 16 groups of 64 cells, about one verification per group every 9 s
on each node, each of about 110 chunks and 20 entries. Chunk GETs outnumbered
chunk PUTs 27 to 1, and archive chunk and entry GETs were about three quarters
of RustFS requests. The one-vCPU store saturated and node-lease renewals queued
behind those reads until every node self-fenced at C16.

## What verification proves

Each guarantee below must survive the change:

1. A node never publishes or adopts coverage it has not proven recoverable:
   every object in the cut's closure was read from the object store with its
   exact length and digest, the base checkpoint was physically received, and
   every entry was replayed.
2. Cuts are checked exactly. The replayed root, configuration and membership
   must equal the cut, and every object is named by the digest in the index
   that references it.
3. Holds and retention are respected. A closure is read while a registry
   allocation protects it, and the hold is confirmed again after the reads.
4. No upload receipt or source pin counts as proof.
5. An S3 output is acknowledged only after a verification that read every
   object of its closure from the store itself, and that started, or for a new
   publication completed, after the output was admitted. A dependency damaged
   or deleted before that verification refuses the acknowledgement.
   `s3_missing_sibling` and the corrupt-dependency scenario of
   `cell_group_archive_dependencies.rs` pin this. A proof admitted while a
   background publication runs may use that publication's verification
   (`s3_late_receipt_uses_completed_verification`).
6. A damaged or deleted dependency stops the next publication: a new cut is
   selected only after its publisher's own verification read every object of
   its closure. The corrupt-dependency scenario checks that the selected head
   stays before the refused write.

The closure of a root is the root object, its tail index, every entry the tail
names, the checkpoint index the tail names and every chunk that index names.
The [collector](../../../../crates/cellar/durability/raft/cell_groups/archive/collection.rs)
deletes an object only when it is outside the closures of the selected root,
every held root and every pending parent, outside every pending generation and
not newer than the collection's registry revision. It is the only code that
deletes archive objects. Archive objects are created only with conditional
create, under a path that includes their registry, generation, kind, length and
digest, and are never overwritten.

## Design

The node controller keeps, for each group it archives, the objects read by its
last completed verification of that group and the hold of the coverage that
verification produced. This is the retained closure, and the hold is its
anchor. A later verification of the same group that adopts or rechecks an
already selected cut, while no S3 output waits on the drive, may use a retained
copy instead of downloading the same object, under the rules below. That covers
a follower adopting the leader's newer cut, reconciliation of a journaled
publication, and a quiet recheck of the node's current head. Each voter leads
about a third of its groups and follows the rest, so adoption is about two
thirds of every node's verifications. A new publication, and any drive with an
S3 output waiting, reads every object as before. Nothing else about
verification changes: the base checkpoint is still received in full, every
tail entry is replayed, the cut is compared exactly, the dependency graph is
recorded from the indexes read, and payload dependencies are read as before.

1. **Source.** Only bytes this node GETs from the object store during a
   verification, after the existing length, range and digest checks, may be
   retained. Uploads, upload confirmation reads, upload content deduplication,
   source pins, receipts, peers, payload reads and collector marks never
   populate it.
2. **Commit.** A hold verification's reads are retained only when it returns
   coverage, after its closing registry observation. The anchor is the hold it
   verified, so the next adoption replaces the closure and moves it to the
   successor's hold. An attempt that fails or is dropped retains nothing.
   Publications retain nothing.
3. **Use.** A copy stands in for a download only if all of these hold:
   - its key (kind, registry, generation, digest and length) is exactly in the
     retained closure;
   - it has stood in for fewer than `max_object_reuses` consecutive
     verifications;
   - it still hashes to the key's digest and length;
   - the anchor is held in the verification's opening registry observation.
     Otherwise, the retained closure is discarded and every object is read.
4. **Close.** If any copy stood in, the anchor must also be held in the
   verification's closing registry observation, which follows every read: the
   existing final check of the hold being verified. If the anchor is gone, the
   verification refuses with `Expired`, discards the retained closure, and the
   retry downloads everything.
5. **Scope.** Only the node controller's archive job uses retained closures.
   Recovery, transitions, fleet replay, disaster recovery and seeding keep full
   downloads.
6. **Publications and S3 outputs.** A new publication, and a drive with an S3
   output waiting, read every object from the store, exactly as before, so
   guarantees 5 and 6 are unchanged. They neither use nor change the retained
   closure. Coverage whose verification used any retained copy is recorded as
   unable to prove an S3 output, so no output can be settled by it, by the
   proof lane, or by a later drive's reuse of retained coverage.
7. **Integrity failures.** A verification that refuses for any reason other
   than admission, shutdown, timeout, storage transport or registry contention
   discards the group's retained closure.

Both registry observations already existed: the anchor's presence is read from
the same registry state, so the change adds no registry request.

### Resources

Retained and staged copies are charged to one node-wide byte bank,
`CellGroupArchiveLimits::max_reused_bytes`, with a fixed overhead per object.
A verification stages the bytes it downloads only while the bank has room; once
it is full the verification continues and retains only what was staged.
Committing releases the group's previous closure before charging the new one.
Closures live in memory only, so a controller restart, group retirement or
shutdown releases them. Setting `max_reused_bytes` or `max_object_reuses` to
zero disables reuse and restores full downloads. The perf runner's
[`--archive-reuse-bytes`](../../../../tools/perf/primitive_compare.md) sizes or
disables the bank on the same image.

The defaults are 128 MiB and 16 reuses. For every adoption to use copies, the
bank must hold the archived state of the groups the node follows, about two
thirds of its groups. That state grows with the cells: the Workflow case adds
1,024 cells in each of its three batches. With a smaller bank, the groups that
commit first keep their closures and the rest download as before.

## Safety argument

Only adoption and rechecks substitute copies, and neither selects a new cut,
so the argument concerns recoverability of the coverage they produce. Consider
a verification V of root R that uses a retained copy of object K. The
copy was committed by an earlier verification V0, which read K from the store
at time t₀, and its anchor is the hold A of V0's coverage.

1. **K was protected at t₀.** V0 verified hold A, so A was held in V0's
   opening observation, before its reads, and in its closing observation.
2. **A stayed held.** Hold identities are fresh registry revisions and are
   never reissued after retirement, and the registry advances only by
   conditional writes. A is held in V's opening and closing observations, so
   it was held at every moment from its allocation until V's closing
   observation, which follows V's last read.
3. **K was in the store when V used it.** K is in the closure of A's root.
   The collector does not delete objects in the closure of a held root, which
   is the same rule the existing post-verification hold check relies on.
   Objects are never overwritten, so the store's K has the bytes V0 read, and V
   rehashes the copy against K's digest before using it.
4. **Recoverability.** V receives and replays exactly the bytes that a download
   at the same moment would return. It therefore proves recoverability to the
   same standard as before, and its own closing observation still requires the
   hold it verifies, as before.
5. **Exactness.** Copies are found by the complete key named in the index V
   reads from the store. A different generation, kind, digest or length is a
   different object and is downloaded. Every cut comparison is unchanged.
6. **Holds and retention.** No hold, reservation or registry write is added.
   The anchor is a hold the node itself verified. The controller journals a new
   head before it releases the previous one, and V commits the successor's
   anchor before that release. A released anchor makes V refuse; it never
   extends protection or retention.
7. **Receipts and source pins.** By rule 1, only verification reads feed the
   retained closure. The uploader's own reads are never retained, so the
   publisher's first verification of a new checkpoint downloads all of it.
8. **Publications and S3 outputs.** By rule 6, publications and drives with
   waiting outputs read exactly what they read before, and only coverage whose
   own verification read every object can prove an output. A damaged dependency
   therefore still stops the next publication and refuses the next proof.
9. **Missing and corrupt objects.** Every object without a usable copy is read
   from the store and refuses if it is missing or corrupt. That includes every
   object of a new checkpoint, every new entry, every object after the anchor
   is released, and every object after `max_object_reuses` uses. A damaged copy
   is read again.

### Faults outside the archive's model

The archive already assumes that the store keeps a protected object after it
was verified: coverage authorizes log compaction long after its verification,
without reading the objects again. For adopted coverage, reuse moves the start
of that assumption from V's read to V0's read. An operator deleting objects, a
lifecycle rule or media corruption is outside that model. Publications and S3
acknowledgements keep their stricter rule, so such damage still stops the next
publication and refuses the next proof. An adoption may miss it: a copy is used
in at most `max_object_reuses` consecutive verifications before the object is
read from the store again, and any integrity refusal discards the retained
closure.

## Alternatives considered

| Alternative | Why not |
| --- | --- |
| Retain the physically recovered state per group and replay only new entries | The receiver and replay workspaces are charged to banks sized for one or two concurrent verifications, about 32 MiB and 512 MiB per node, and the controller keeps one completed verification node-wide. Retaining one per group needs new accounting for pins and keeps extent-inventory roots alive. |
| Confirm each object with HEAD | One request per object remains, RustFS saturates on requests, and HEAD checks no digest. |
| Verify cuts at a bounded cadence | Follower adoption, S3 settlement and log compaction would wait longer. This is orthogonal and can be revisited after the per-cut cost drops. |
| Retain upload confirmation reads | The uploader's reads would then count toward its own publication's proof, which guarantee 4 rules out. |
| Use retained copies in publications too | A dependency damaged after the publisher's last read would no longer stop the next publication (guarantee 6), and the publication could no longer prove outputs admitted while it ran without reading chunks again (guarantee 5). |

## What is unchanged

- Upload confirmation reads after every PUT, and the confirming read when an
  upload reuses an object of its parent closure.
- Registry, ownership and directory reads. With 256 groups these, not
  verification reads, are most of the store's requests.
- Payload dependency reads and pins.
- Verifications outside the node controller's archive job.

## Tests

`archive/object_reuse_tests.rs` runs the reuse rules against an in-memory store
with a real registry, real holds and per-path GET counts:

- only a completed verification under a held anchor retains objects, and the
  next verification reads only new objects;
- a verification without a reuse attempt, as output proofs and publications
  run, reads every object, so damage after the earlier read refuses, and it
  leaves the retained closure untouched;
- a released anchor discards the closure, so a missing object refuses;
- an anchor released before the closing observation refuses the substitution;
- reuse is exact to kind, registry, generation, digest and length;
- a damaged copy is read again, and corrupt stored bytes refuse;
- integrity failures discard the closure and transient failures keep it;
- copies are read again after `max_object_reuses` uses;
- the node bank bounds staged and retained bytes across groups;
- disabled reuse downloads every object;
- registry observations report the anchor exactly, including a hold from
  another registry.

`controller/archive/reuse_tests.rs` adds that coverage built from retained
copies never proves an output.

The controller integration targets exercise the job paths with reuse enabled.

## Measurement

Workflow, Raft Quorum, 1,024 cells in 16 groups of 64, on the constrained
topology of the
[Workflow record](progress.md#workflow-at-1024-cells-archive-verification-saturates-the-store--2026-11-30):
three 1-vCPU / 2-GiB nodes and one 1-vCPU RustFS. Every run used the same image
(`af23982dd`); `--archive-reuse-bytes 0` turns reuse off. The full record is
[in progress](progress.md#archive-adoption-reuses-verified-objects--2026-11-30).

| Run | Bank | Outcome | GETs per committed entry, by node | GET bytes per entry | Slowest renewal |
| --- | --- | --- | --- | --- | --- |
| A | off | Node 2 fenced in the C1 batch | 9.3 / — / 8.7 | 157 / — / 151 KiB | 1,667 ms |
| B | off | A C1 create outlived its deadline | 10.1 / 9.5 / 9.6 | 171 / 169 / 171 KiB | 640 ms |
| C | 128 MiB | C1 and C4 passed; C16 failed on deadlines, no fence | 10.9 / 6.8 / 7.4 | 96 / 89 / 89 KiB | 830 ms |
| D | 384 MiB | All three nodes fenced in the C1 batch | — | — | 1,671 ms |

Runs that stop in different phases are not directly comparable: later batches
hold up to four times as many cells, so each checkpoint is larger. Within run
C, every copy that stood in for a download is a GET the previous design made.
Reuse avoided 19–28% of each node's GETs and 42–45% of its GET bytes; without
it, the same work would have cost 9.4–13.5 GETs per committed entry.
Adoptions used copies for about three quarters of their objects through C4,
and for about half during C16, when followed groups outgrew the 128 MiB bank.
The remaining reads are publications, which still read every object, upload
confirmation reads, and registry, ownership and directory reads.

Reuse does not settle the node-lease fences. A and D fenced, without and with
reuse; in both, RustFS was stalled on disk I/O with idle CPU while renewals
waited.

## Background archive cadence and lease renewal

For a group-led publisher, the quiet interval begins when a publication
finishes. The controller also uses the longer of that interval and its
ordinary retry interval for a retryable publication failure with no foreground
waiter. A new foreground S3 cohort can bypass one coalescing delay. Waiters
in that cohort share the attempt and its bounded retries. Each voter can still
launch work for other eligible groups, so a longer interval can leave RustFS
busy even when it reduces work for one group.

The [primitive comparison](../../../../tools/perf/primitive_compare.md) exposes
the interval and records the value from all three voters. Its lease trace
records renewal attempts and completed S3 requests separately. A timed-out
renewal may cancel the store call before a completion is logged and leave
the S3 outcome uncertain. The completed-call duration measures time at the
store boundary. Renewal overrun measures elapsed time beyond the actor's
wait bound, including time the caller waited to be polled.
Compare both with RustFS I/O and CPU pressure and with the Workflow
acknowledgements and archive lag. Run the separate foreground S3 and
socket-stall controls to check exact proof and fencing.

### Workflow cadence trial · 2026-12-11

The Linux lab ran Raft Quorum on 1,024 Workflow seeds across 16 RF3 groups of
64, with one CPU and 2 GiB per voter, one CPU and 2 GiB for RustFS, and a
128 MiB archive reuse bank. It used an instrumented build of `9339e7f77` and
fresh volumes on one Colima guest. Both arms ran the same immutable image
(`sha256:5ba1dd6e5d8203dd1fa91b9cab87f6b99edc2ca3aca13a4a2e037736c916ba32`).
The arms used separate Workflow instance identities, so individual instances
could land in different groups.

The first 2-second attempt `36245877df70` stopped at RustFS readiness.
Colima could not forward the assigned host port, which an existing SSH
listener already held. RustFS exited cleanly and the attempt emitted zero
load windows. The runnable arms therefore ran in 60-second, 2-second order.

All voters reported the 60-second setting in run `ab1db2568ee6`. C1 created
and verified all 1,024 new workflows. C4 verified all 474 acknowledged
workflows and retained four creates with unknown outcomes after deadlines.
C16 read passed. All voters self-fenced during the C16 creation phase, before
that phase could emit a terminal ledger. All three reported exit code 1 and
zero OOM flags.

The three watchdogs fenced within 525 ms. Their first ambiguous renewals around
the stall took 1,666–1,668 ms and exceeded the actor wait bound by 1–3 ms.
The final S3 readbacks took 6.820–7.391 seconds and completed after the
watchdogs fired. Eight RustFS samples spanning 17.0 seconds around those
fences showed 70.54% full I/O pressure, 3.46% of one CPU in use and no
CPU-throttled periods. The 60-second per-group interval left the voters
exposed to a storage stall on this guest.

The fresh 2-second run `319a5dace7e1` confirmed the configured interval on
all voters, then voter 1 fenced during Workflow seeding. Its last renewal
started 4.13 seconds after the preceding successful renewal completed, with
833 ms of authority left. The CAS attempt was ambiguous after 466 ms against
a 416 ms wait bound. Its 858 ms S3 readback completed after the fence. The
other voters also logged ambiguous renewals and stayed up until teardown.
Two RustFS samples around the fence covered 14.6 seconds and recorded 12.88%
full CPU pressure and 1.71% full I/O pressure. The sampled interval and late
renewal start limit what this run establishes about the source of the stall.

The 2-second run emitted zero timed windows. The pair shows that the longer
per-group interval left lease renewal exposed in this lab and provides no
matched C1, C4 or C16 measurements for estimating a speedup. Both runs
retained their failed status and original evidence.

The 24-cell 60-second S3 SQL smoke `8162cf08d102` passed the conditional
S3 probe. All three watchdogs fenced during startup and the smoke emitted
zero acknowledgement or readback windows.

The fresh three-cell S3 SQL smoke `a3791d3c70db` used the same image and
60-second interval on all three voters. All four windows passed. The write
window acknowledged nine writes under RF3 quorum and shared-store
publication and verified exact final write readback for all three keys.
The 21-operation history rechecked with zero violations. RustFS passed
conditional creation, CAS and stale-CAS rejection. All five containers
exited with code zero. This qualifies the small foreground S3 control at
the longer interval. The Workflow runs establish the behavior of that
interval under their larger Quorum workload.

Three native archive-controller checks passed on `1d52fb1e6`, the separate
append-settlement follow-up. They verified exact archived command results,
foreground S3 progress while background publication was held, and preservation
of the background cadence after a foreground credit waiter expired. These are
controller contract checks with their fixture timing.

The native filesystem bucket-proof test on the same revision passed with
intentional TCP forwarding stalls against a private RustFS. The fixture
observed nine stalled lease connections, one stalled publication connection
and two stalled recovery connections. The owner fenced on lease expiry,
the local write without a publication proof retained an unknown outcome,
and the faulted recovery returned HTTP 500. Healthy recovery returned the
exact original acknowledged receipt. A later restart returned the exact
acknowledged takeover receipt. All three fault proxies joined with zero
connections remaining. This test exercises bucket-proof recovery and uses
its own fixture timing.
