<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Immutable manifest page packs

Purpose: Candidate page packing, publication barriers, physical accounting and bounded compaction.

This candidate implements the persistence-amplification part of OPT-06. The
authenticated AVL tree and persistent root pins already make updates proportional
to the changed path. The remaining local amplification was one file barrier per
new AVL page. At native source `0c4e8c34`, the retained
`manifest-pack-negative-control` reproduces that cost: the existing 64-image,
changed-path storage test fails its new one-file-barrier assertion on the second
insertion. It builds with Rust 1.98.1, test opt-level 1, debug information disabled,
and assertions and overflow checks enabled. No request or resource limit changes.

## Publication

The [page store](../../../../crates/cellar/durability/raft/cell_groups/page_store/mod.rs)
streams one AVL update into one bounded immutable container. It retains at most
96 frame descriptors and streams each existing bounded page buffer. Sealed
containers retain only the actual record count in a boxed index; operation admission
includes the bounded writer/sealed-index overlap. This avoids retaining the
maximum writer capacity for every one-page checkpoint container. Reads during
the update use a separate injected file handle; the writer's cursor never moves.
The final footer precedes a single file sync, final rename and directory sync.
Only then may the root escape the update scope. Live committed apply instead
starts the pack's writeback, renames it, and registers the open descriptor and
the directory barrier with the owner's owed set; its root escapes carrying that
barrier, which the storage worker settles before persisting the root. A page
lookup does not resync an owed pack, collection settles the owed set before it
relocates or deletes any pack, and a failed settle quarantines the owner.
Quota, I/O failure or unwind after any physical change quarantines the owner
and releases no physical quota.

The local marker-1 container begins with `CLRCMP01`. Each frame contains the
unchanged logical page digest, a big-endian u32 byte length and the unchanged page
bytes. A `CLRCMS01` footer binds record count, data end and a domain-separated
SHA-256 digest of ordered frame keys, offsets and lengths. Each container has
1–96 records, each at most 16 KiB. Strict lowercase digest filenames end in
`.pack`; partial writes use `.pending`.

Startup validates bounded framing, duplicate keys, exact lengths, filename and
index identity. Each logical use independently reads and authenticates its frame
and complete page payload. Completed sync observations belong to this open owner;
they never replace integrity checks. A changed-path read still performs one
bounded physical read per page. Reopened files must establish fresh barriers.

This is a local format hard cutover: old `.page` directories are refused, with no
legacy reader or migration. Use fresh matching local namespaces/binaries and the
existing authenticated archive recovery path. Replicated logical page bytes,
root digests and checkpoint/archive page streams do not change. An exclusively
locked opener may discard an incomplete `.pending` file because no selected
root can name one; it completes a directory barrier before returning.

Checkpoint and archive receivers buffer at most 64 KiB of encoded pages and
96 descriptors before importing them together. The existing receiver bank
charges that window, its descriptors and the pack writer's sealing overlap;
its configured byte and source limits stay unchanged. Header page counts include
buffered pages, and digest, order, route, cut and image checks still run for
every received leaf. Small four-page checkpoints share one physical pack.

Each import preflights the complete bounded batch against the destination's
existing page and byte quotas before writing. A capacity refusal therefore
leaves the page store usable. The batch's file and directory barriers complete
before its page pins are retained, and the final batch completes before a
prepared root escapes. The receiver rechecks its target binding after that
flush. Cancellation discards unflushed bytes; already flushed packs retain
ordinary pin and reclamation rules. No directory batch or mutex spans a network
await, and an append alone supplies no prepared-root or installation authority.

Complete-root preparation independently rereads every page and consumes each
pack's persistence observation on the exact open page-store owner. A cold pack
completes its file and directory barriers before any page pin is returned; pages
sharing that pack reuse those completed barriers. Warm preparation keeps the
physical reads while reusing the same observations, including the directory
barrier. Opening another owner clears the observations, and a failed page read
invalidates the affected pack's observation. Complete-root preparation performs
no additional directory mutation that requires another directory-only sync.

## Physical reclamation

Usage counts all resident encoded record copies, full encoded file lengths and
container files, including obsolete and duplicate records. A pending write
conservatively includes its framing and reserved footer. These counters describe
encoded files, not filesystem allocation blocks or a new hard disk quota.

The [collector](../../../../crates/cellar/durability/raft/cell_groups/page_store/collection.rs)
deletes wholly unpinned packs. For a partly live pack it admits a replacement alongside
the source within the unchanged page and byte caps, authenticates each live page,
and completes the new file and directory barriers before relocating its index.
Original logical leases survive relocation, including leases held by readers,
archive streams and snapshots. Only a subsequent source unlink and final shared
directory barrier release the source allocation. Failed copies and uncertain
deletions remain charged and quarantine the owner.

A hosted group runs bounded collection before physical apply at half its page
or byte quota, using the headroom below the hard quota for replacement packs.
The group-exclusive store recovers its durable and checkpoint roots before
joining the runtime. Its apply owner serializes page preparation, pin
acquisition and collection. Applied and pending roots, readers and retained
checkpoint, archive and transfer work protect pages by holding leases. A
collection turn skips packs that owe a file or directory sync, and waits
for a later apply if the engine's selected root is changing. The owner
therefore [settles the owed packs](lazy-apply-durability.md) before they can
take up the quota that collection would otherwise have returned. Each turn scans
at most 256 records, unlinks at most eight files and relocates at most 96
records. Engine-wide offline maintenance still requires a reconciled root
inventory and joined runtime and SQL ownership.

A scan counts physical page records, preserving the existing page-scan ceiling.
A bounded container reference and record cursor resume across maintenance calls;
no file is removed before its complete record scan. Creating a new page pin marks
it live even if a preceding scan step observed it unpinned. The file deletion
budget separately counts actual container unlinks. At most 96 live records
are read/relocated across one node-wide maintenance request; one page buffer and
bounded source/destination indices stay within its existing scratch reservation.
Whole orphan deletions share the final directory barrier. If a copy cannot fit,
the report records a blocked compaction, with no write, credit or quarantine;
other orphan files may still release headroom. No claim of completed physical
release follows from such a refusal.

An interrupted copy may leave two completed containers. Reopening charges both
and deterministically indexes each logical key. Reuse authenticates the actual
completed destination and establishes fresh barriers before deleting the source.
Cleanup completion checks container emptiness, rather than logical index size.

## Sustained RF3 FleetCare run

On December 11, 2026, the live reclamation change based on `cdf75766f`
passed the [FleetCare reclamation test](../../../../examples/fleetcare/README.md#quorum-console-on-raft-cell-groups).
The Linux `lab` build used Rust 1.98.1 and image manifest
`sha256:80d6f4d963bca6afa7866f4807d4f2a42ec0793aa1d27c7cba50e15ebccdaad9`.
Three Quorum voters with materialized images shared one Colima VM and a
RustFS instance. Each voter had one vCPU, 2 GiB of memory and a separate
4 GiB loop-backed ext4 disk.

The test replenished four fixed Inventory cells over 20 windows of 128
writes before killing the leader. Every voter started at 162 pages after
seeding. The table covers the samples taken during steady writes and the
final sample after restart. Counts come from the physical packs in each
voter's live Inventory store. The pack lengths count encoded bytes.

| Voter | Observed pages | Peak encoded bytes | Final pages |
| --- | ---: | ---: | ---: |
| 1 | 479–514 | 1,219,132 | 507 |
| 2 | 471–513 | 1,216,895 | 504 |
| 3 | 476–510 | 1,206,643 | 491 |

All three passed the plateau checks with a hard limit of 1,024 pages per
group. After a SIGKILL of voter 2, the Inventory leader, the two surviving
voters completed another 128 writes. Voter 2 restarted on its retained disk
with a fresh process generation and caught up past the survivors' recorded
floor of index 3,435. The test sent a further 128 writes after rejoin.

The run completed 2,816 acknowledged writes in 574.44 seconds and recorded
12 HTTP retries. Verification through the restarted voter found exact
matches for 296 sampled receipts. Four original commands returned their
original receipts on replay and left stock unchanged. All four Inventory
cells ended at stock 1,000,704 and version 705. A follow-up observation found
applied and committed index 4,964 on all three voters, with voter 3 leading
in term 8.

The six focused page-store tests also passed, including live relocation with a
held page pin and an owed pack sync. The FleetCare run covers single-VM
steady-state reclamation and retained-disk process recovery. Independent
failure domains and power loss during pack relocation require separate runs.
The harness writes the per-window evidence and recovery results to
`.cellar/fleetcare-quorum/reclamation-gc1.json` in the checkout.

## Qualification scope

The existing changed-path, independent-image, old-reader, corruption, quota,
engine-publication and process-crash assertions remain required. Physical fault
locations use an independent fixture decoder. New owning storage tests cover
reader-preserving relocation, a late pin between one-record scan steps, exact encoded-file accounting, refused copy
headroom, file/rename/directory/unlink failures, interrupted-copy duplicates,
pending cleanup and malformed framing. A successful focused check alone is not
OPT-04/06 acceptance.

The expanded existing process harness additionally requires 52 SIGKILL cuts
across both image modes. Pack-copy cases independently inspect the real partial
or completed replacement and old source before reopening, then verify the exact
selected SQL state/receipts and the durable once-only callback ledger. This
matrix has separate source-bound execution evidence; its existence is not a
passing qualification result.

The full native profile-1 storage/lifecycle matrix, matching real RustFS and
constrained Linux campaigns, original occupancy-128 gate, repeated measurements
and remaining held-owner/failure-domain/release gates still need current-source
evidence. The preceding occupancy-128 failure remains failed. No measured speedup,
full CG-13/CG-17 or OPT-01–08 acceptance is claimed.
