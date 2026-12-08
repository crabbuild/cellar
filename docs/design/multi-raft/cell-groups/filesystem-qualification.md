<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Shared-group filesystem and payload qualification

Purpose: Define the shared-group filesystem conformance and payload recovery gates for CG17-05.

Status: proposed for cases 8, 25 and 27. The existing shared-group fixtures
cover part of this design. The primitive runner does not yet exercise these
families.

## Filesystem execution and authority

Use the existing SQLite filesystem from `Context::fs()` and
`Storage::fs()`, including the storage view passed to a transaction callback.
A shared-group command runs against the private
SQLite image for its cell history. It commits filesystem chunks, business
rows, receipts and work reasons through the same SQLite and Raft boundary.
An enrolled class declares its filesystem policy. Committed queries can read
their pinned image and must refuse mutations. The existing per-cell limits
and read-only policy apply throughout. [Filesystem API and contract](../../../../crates/cellar/application/filesystem/README.md)

File and directory descriptors bind the activation, invocation and exact
transaction that opened them. Open descriptions own the cursor and inode pin.
`dup` shares that description. A separate open has its own offset, and
positional I/O leaves the offset unchanged. Rename, unlink and replacement
leave live descriptors on their original inode until the final pin is gone.
Persistent state carries inode identities, chunk revisions and maintenance
work. Reopen a path on the successor and compare the old handle's typed
refusal if a continuation still owns it. Directory cookies are opaque
positions. A different cell or directory must refuse them.

## Reclamation and proof

Each GC turn reads the current activation's pins and acts on the exact
committed `filesystem-maintenance` installation. A discarded range carries
a revision cutoff. Rewriting a chunk before the next turn gives it a newer
revision, which the old turn must preserve. Unpinned orphan inodes with a
version at or before the oldest range's cutoff can use the bounded turn.
Newer orphans wait while that range advances. Exercise both paths with a
one-chunk budget, an open unlinked file and truncation before each turn.
A bounded turn can schedule more work. Pending garbage stays charged to the
cell until reclaimed. On owner replacement the successor discovers the
pending installation without client traffic.
[SQLite collector](../../../../crates/cellar/storage/sqlite/filesystem/gc.rs),
[filesystem maintenance entry point](../../../../crates/cellar/application/filesystem/mod.rs)

The shared-group work invocation enters the retained storage authority and
proves its claim before collecting. It can drain bounded batches even when the
application constructor fails on cold activation. Completion clears only its
own claimed installation, preserving a successor scheduled for remaining debt.
The cold-constructor fixture observes group publications before its first read
and then checks reclaimed quota, the surviving file and business state.

Exercise `Storage::delete_all` with linked entries, open pins on unlinked
inodes and unfinished reclamation in separate cuts. Each call refuses before
changing business or framework state. After the final pin retires and
bounded collection finishes, the quiescent case clears business storage and
preserves the filesystem schema, root, identity counters and Raft receipts.
Verify the original command can still be reconciled after the clear.

Use the existing per-cell proof boundary for `sync` and file/directory
`fsync`. A transaction-scope or authority refusal before any work is
`NotApplied`. A known locally applied prefix carries `LocallyCommitted`
and its exact confirmed byte count. An ambiguous submitted operation carries
`Unknown` until the original command's receipt and independently observed
state resolve it. Withhold acknowledgement while the selected quorum or S3
proof is unavailable. Hold the original command identity, input and retry
horizon through cancellation, replacement and the lost reply.

## Payload recovery and collection

| Storage | What the gate proves |
| --- | --- |
| External KV and Blob objects | Verify exact immutable bytes before the reference is acknowledged. Keep each allocation reachable from a live image, pending publication, entered reader or transfer, or retained recovery cut. Use the owning provider's publication and collection APIs. |
| In-SQL Raft Blob bytes | Check the complete SQLite images and the Blob version/chunk reference graph. Reopen old bytes from an earlier cut after newer bytes are replaced or deleted. |
| Filesystem chunks | Compare both file bytes and business rows from the same cell image. Verify sparse holes, discarded-range revision cutoffs and the pending-work installation after recovery. |
| Provider volumes | Verify provider workload fencing and the independently acknowledged provider checkpoint before restored Cellar metadata can authorize attachment. [Provider-volume recovery](provider-volume-recovery.md) |

At the external payload boundary, hold and release the upload before and after
verification, then cut before and after the reference commit and archive
selection. At each cut, inspect the retained allocation and the authoritative
reference independently. Losing a successful reply must reconcile the original
allocation or command. A collector invoked while a reader, transfer, pending
upload or older cut still owns the object must retain it. Once all authorities
retire, verify that bounded collection can delete the old object without
deleting a later allocation of identical content.

Restore the prior retained cut to an empty destination and retrieve the exact
original bytes through the ordinary API. Compare length and digest against the
fixture input and retain the recovered bytes in the run artifacts. Repeat with
the required object removed or corrupted and assert recovery refuses before
the destination serves. Restore the object before running subsequent controls.
[Immutable payload publication and retention](payload-storage.md)

## Delivery and evidence

1. Reuse the [filesystem conformance assertions](../../../../crates/cellar/tests/support/filesystem_contracts.rs)
   through the [shared-group fixture](../../../../crates/cellar/tests/support/cell_group_filesystem.rs).
   Run them in both image modes and at both durability minima. Extend the
   existing descriptor and rollback assertions with revision-aware GC, quota
   accounting and the three independent `delete_all` refusal cuts. Keep the
   Fleet conformance profile as an independent control.
   The `filesystem-conformance` RustFS suite now invokes the same assertions
   in shared RF3 commands under both minima, then reconciles the I/O receipt
   and reads its files and business rows through another voter after retained
   restart. The authority check now holds the opening invocation across the
   foreign call and requires `ESTALE`. After that invocation joins, the same
   descriptor must refuse with `EBADF`. Both cuts exercise relative and
   absolute paths, transaction rollback, and unchanged data in both cells.
   All four native RF3 profiles and the Fleet control passed at `c19b2e74c`.
   The combined-source and RustFS conformance runs remain open.
   The S3 profiles arm the archive-write hold after the invocation opens the
   staged file. Earlier admission proofs can complete before the fixture holds
   the file checkpoint publication. The fixture requires `fsync` to wait for
   proof and lets the unchanged invocation deadline cut the final response.
   It checks the original command's ambiguous response, then its proved
   interruption with one checkpoint. A follower reads the exact file and
   business row before and after retained restart.
2. Exercise the same public surfaces after losing a successful reply, after
   losing the leader and current quorum, and through retained restart,
   movement, park/wake and archive recovery. The successor must observe the
   same committed bytes and receipt. Use current authority before testing the
   next mutation.
3. Join the [immutable-payload protocol controls](../../../../crates/cellar/tests/raft_cell_group_payloads.rs)
   to the actual public KV, Blob and filesystem drivers. Exercise both live
   and archived retention roots across the publication fault cuts. Keep
   provider-volume evidence under its separate contract.
   The filesystem disk-loss fixture selects an older retained archive after
   a later write replaces the file, sparse extents and business row. It first
   verifies the later archive from its own empty receiver, then seeds fresh
   voters from the older cut and checks the exact images and receipts. The
   restored registered operation reads file bytes and business state through
   the SDK before reclaiming the archived chunk debt. The fixture covers
   materialized and extent images. The first native run stopped before the
   overwrite when both source receipt slots remained occupied. The native run
   at `0dbd70d78` passed both modes after advancing the captured source
   clock past the oldest live receipt's horizon. The older cut still contains
   both original receipts for exact replay. The combined-source and real
   RustFS runs remain open.
4. Emit case 8, 25 and 27 driver ledgers from the exact primitive runner
   commands. Include the operation identity, typed outcome, configured proof,
   observed state and restored bytes. Retain the Docker journal for each
   physical fault and preserve the existing deadlines and occupancy checks.
   [Primitive runner](primitive-runner.md),
   [acceptance oracles](primitive-acceptance-cases.md)
