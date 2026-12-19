<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# cellar-ltx

Capture committed SQLite write-ahead log (WAL) data as LTX replication segments.
`cellar-ltx` writes and reads replicas, restores databases, compacts history and
supports page-on-demand access. It is an in-process library used by the
[`cellar` host](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar/README.md).

![SQLite WAL capture produces L0 LTX segments; replica storage supports restoration or page-on-demand access.](https://raw.githubusercontent.com/crabbuild/cellar/v0.2.4/docs/diagrams/ltx-replication.svg)

Read the top row from source commits to captured segments, then follow storage
and restoration on the lower row. Capturing LTX alone does not prove a fleet
write. The host adds ownership, epoch fencing, replicated logs and output gates;
see [write durability](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/06-storage-transactions.md#durability-and-external-side-effects).

## Find the replication API

| Task | Entry point | Source |
| --- | --- | --- |
| Capture WAL commits | `Db` | [Database capture](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/db/mod.rs) |
| Drive replication | `Replica` | [Replication loop](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/replica.rs) |
| Implement a storage backend | `ReplicaClient` | [Client trait](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/client/mod.rs) |
| Store local replicas | `FileReplicaClient` | [Filesystem client](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/client/file.rs) |
| Restore a database | `restore` | [Restore implementation](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/replica.rs) |
| Read bundled L0 segments | `BundleOverlayClient` | [Bundle client](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/client/bundle.rs) |
| Read pages on demand | `paged`, `paged_vfs` | [Page map](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/paged.rs), [SQLite virtual filesystem](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/paged_vfs.rs) |
| Verify bounded consensus LTX | `ltx::decode_file_bounded` | [Strict decoder](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/bounded_ltx.rs) |
| Materialize and retain immutable images | `GenerationStore` | [Apply contracts](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/apply.rs), [Generation owner](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/generation.rs) |
| Query an immutable image | `generation::open_immutable` | [Read-only virtual filesystem](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/generation_vfs.rs) |
| Supply host tasks and files | `LtxHost`, `FileSystem` | [Host contract](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/host.rs) |

The database implementation lives in `src/db/`: lifecycle and capture in
`mod.rs`, committed image/extent observations in `image.rs` and `extents.rs`,
and WAL inspection in `overlay.rs` and `wal_index.rs`. Immutable extent
identities, files, cached images and persistent storage live together in
[`src/extent/`](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/src/extent/mod.rs), with the node inventory in `store/`.
Public `Db`/`db` paths and the `internal` verification facade remain unchanged.

`GenerationStore::recheck_owned` rereads a materialized image completely while
reusing the file and directory barriers completed by that exact open inventory.
Only the live local prepared-apply handoff uses this optimization. Read or sync
failures invalidate the observation; subsequent reuse must sync again. Cold
adoption and independent `GenerationPin::verify_and_sync` retain both barriers.
Root publication, archive proof and consensus authority remain separate.

`GenerationStore::pin_prepared` reopens an exactly identified materialized image
for a preparation retry. It verifies cold image bytes and persistence barriers,
preserves the existing host retention flag, and refuses missing or mismatched
images. Its pin prevents reclamation while borrowed; it supplies no apply,
publication or serving authority. The caller must obtain the expected state from
its committed input and publish the resulting complete manifest separately.

`GenerationReceive` independently checks the incoming anonymous spool without
syncing it. The spool is never adopted or renamed into an immutable image. A new
destination is copied, independently checked and synced with its directory;
reusing an existing destination still rereads it and completes both barriers.
Cancellation or spool loss cannot produce a pin, and a failed destination
barrier still refuses the receive.

`RootView::read_extent` supplies one complete dependency to an admitted blocking
transfer owner. The caller reserves its at-most-4-MiB output. It refuses objects
outside the pinned root and returns bytes only after the full extent identity
has matched, rechecking even previously sealed data through bounded 64 KiB file
reads. This does not create a recovery or native admission capability.
`NodeExtentStore::owns_image` checks the exact open inventory behind a complete
image seal. An identical root from another directory cannot substitute for that
local physical capability.

`NodeExtentStore::has_current_image_seal` checks the known persistence
observations behind an existing local `SealedImageRoot` without I/O. It creates
no seal and verifies no new bytes. Foreign inventory owners are ineligible;
quarantine refuses reuse, and a known failed dependency read requires full
verification before eligibility returns. Callers must separately bind any reuse
to their exact verified input and current publication authority. Ordinary image
preparation and untrusted archive replay retain their independent byte checks.

`NodeExtentStore::prepare_transient_image_root` runs the same bounded LTX,
geometry, closure and persistence checks as `prepare_image_root`, but a fresh
root does not keep an additional permanent host reference. Its returned image
pin protects the complete closure; an existing root keeps its prior retention.
The shared-group host transfers that pin into its complete manifest graph,
whose current, checkpoint and uncertain publication roots stay pinned. Startup
recovers every local group's selected graphs before releasing conservative
filename retention. Collection still requires a reconciled node inventory,
respects reader/archive pins, and refunds capacity only after synced deletion.
`NodeExtentStore::needs_reclaim` provides a metadata-only scheduling hint after
reference reconciliation. It notices the last reader's release without requiring
another write; an idle, already marked inventory needs no file scan. It supplies
no collection authority. `reclaim_working_bytes` computes checked temporary-memory
admission for a bounded physical turn. Marking includes only locally present
objects, preserving dependencies imported under a pinned, incomplete receive.
When a root is already authenticated in this open inventory, collection
uses its immutable dependency list to protect objects from deletion. It
streams uncached root files individually. Marking grants no image seal,
and recovery and publication still perform their own verification.
The shared-group host schedules one node-owned collector for the serving and
independent verifier stores. Its existing control admission and shutdown registry
retain inventory handles and working memory through physical completion. This
does not authorize manifest-page collection, Raft log truncation or S3 coverage,
and does not qualify sustained load.

Image preparation shares one final inventory-directory barrier across the bounded
LTX chain's changed extents and exact result-root file. Every new file still
completes its file sync and independent destination verification. File-only
observations remain distinct from complete local persistence; no closure seal
escapes before the shared barrier succeeds and all dependency observations are
rechecked. Existing unchanged files retain their completed barriers, while full
byte verification still runs when reused by preparation. Ordinary imports and
readers retain their own barriers. A failed shared directory sync quarantines
mutation and preserves all charges until recovery; reopening clears volatile
proofs and requires ordinary verification. Fresh transient root metadata adds no
permanent host reference, including when final sealing fails. This batching adds
neither an asynchronous wait nor a new quota, and supplies no Raft acknowledgement
or archive authority by itself.

When the host file accepts a writeback hint (Linux
`sync_file_range(SYNC_FILE_RANGE_WRITE)` on the native provider), a new extent
defers its file sync to the publication's seal. It keeps its original
descriptor open, so a later sync observes any writeback error. The seal syncs
the result root first and then each deferred extent that the root references,
so a single journal commit can cover every file the publication created. Only
then does it run the shared directory barrier. Deferred extents read back
during preparation are not synced early. Superseded intermediate extents and
any extent left unsynced when preparation fails return to unverified. A failed
deferred sync quarantines the inventory like a failed barrier: the written
pages may already be lost, so no reopened descriptor may re-establish the
proof in this process. A failed hint removes its new file like a failed sync.
Providers without the hint keep the immediate file sync.

A deferred publication (`prepare_deferred_image_root`,
`prepare_deferred_transient_image_root`, `recheck_image_root`) skips even the
seal's syncs. It registers its descriptors, its new root file and the
directory barrier with the inventory's owed set under a new generation, and
returns a verified root that is not yet durable. `NodeExtentStore::barrier`
captures the current generation; settling an `ExtentBarrier` syncs every file
registered at or before it, then the directory once, and only then marks
those files durable. The host must settle the barrier before any durable
record selects the root. A seal that promises durability and reclamation
settle the owed set first, and a cached read of an owed extent rechecks its
block proof without syncing it. The owed set holds at most 1,024 descriptors;
a publication that fills it settles inline. A failed settle quarantines the
inventory.

Each committed LTX cut independently checks its physical SQLite header and
lock-page geometry. The last cut supplies the final geometry check before the
exact result binding and commitment are sealed. Empty chains are refused, and a
later valid cut cannot hide invalid intermediate geometry. Destination byte
verification and the existing file and directory barriers remain required.

Root metadata keeps a volatile observation of completed file and directory
barriers on its exact open inventory owner. A repeated seal still reads and
checks the entire root file and SQLite image bytes, while reusing those completed
barriers for unchanged immutable files. Reopening clears the observation; a failed
root read also invalidates it. A metadata-only read supplies no persistence proof,
and an incomplete or failed barrier cannot be reused. This observation supplies
neither a SQLite image seal by itself nor remote archive coverage.

`NodeExtentStore::put_extent_bytes` borrows a complete, already admitted extent
through the existing at-most-4-MiB positional write window. Native providers
avoid splitting it into allocated 64 KiB source chunks; injected providers keep
their bounded positional-write fallback. Capacity admission, exclusive creation,
source identity, file sync, independent destination verification and directory
sync still precede a reusable local proof. Buffered imports check their supplied
bytes against the extent identity even when the destination already exists.
Existing objects are independently reverified rather than overwritten. Peer and
archive receives share this path, as does an image update whose changed extent
already occupies its admitted workspace. Streaming source callbacks retain the
separate 64 KiB contract. A crash between exclusive creation and the file barrier
can leave an object shorter than the length its identity names, or an incomplete
root manifest. No root or reader can accept such an object, so an import of the
same identity deletes it behind a directory barrier and creates it again. A root
is deleted and staged again only after recovery retired it and while no view,
reference or earlier write or read of this owner selected it. It then counts as
newly created, so a transient receive root stays reclaimable once its view
closes. Any other root is verified.

`RootView::image` caches read-only handles to its pinned local extents. Full
independent verification derives bounded block hashes that the inventory retains
across descriptor eviction. Each later read checks the opened file's length and
rechecks every block covering the request before exposing bytes. Extents up to
256 KiB use 4 KiB verification blocks. Larger extents use 64 KiB blocks.
This avoids scanning a complete 4 MiB extent again for every cold query handle.
On Linux, the direct filesystem requests `O_NOATIME` for immutable inventory
files to avoid journaling a timestamp on first read. Unsupported filesystems
and readers without permission for this flag use normal read-only opens.
Neither admission nor reclamation uses access time.
Proofs use at most 2 KiB of hash data per object, bounded by `max_objects`
(32 MiB at the default 16,384 objects), plus proofs retained by admitted reader
handles and bounded in-flight verification metadata. Reader pins prevent
reclamation of their objects and normally share the inventory's proofs.
The hashes do not survive inventory restart: reopened bytes require complete
verification and file/directory persistence barriers before reuse. Each cache
miss retains the ordinary byte/file reservation. Already verified local extents
need no anonymous copy or cache sync. Handles retain their root and inventory
lock until their last reader closes; generic `ExtentSource` downloads retain
their separate scratch files, destination verification and synchronization.
Writable workspace hydration explicitly checks the complete source extent
before copying its first block, then independently checks the destination.
Local read failures invalidate the inventory's seal eligibility. Reusing a query
proof cannot override a failed full verification; admission needs a fresh full
verification with the normal persistence barriers.

L0 segments capture commits before higher-level compaction. The paged SQLite
virtual filesystem loads each page on first use through indexes in retained
segments. A paged epoch continues the history from which it was opened.
Read the [LTX format notes](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/reference/ltx-format.md) before changing the codec.

Incremental capture scans new WAL frames once per successful tail read. Each
larger read window resumes from the preceding frame's checksum. Page offsets
stay pending until the transaction commits, even across window boundaries.
Capture stops at the first invalid frame. A failed seek retries against the
complete WAL. The LTX encoder borrows pages from the WAL image and reuses one
SQLite VFS page for gaps and snapshots. The WAL image, indexes and encoded
file still consume memory proportional to the cut.

For restore, `ReplicaClient::ltx_levels` returns an inventory grouped by
level. The object-store client streams a single paginated prefix per visited
epoch, while other clients can use the default bounded per-level listings.
Compaction retains its separate bounded seek. The bundle overlay merges
pending L0 rows by exact transaction range before epoch clipping.

The host builds `PageSource::from_plan` directly. Its sparse index stores one
object number, offset and frame size per page and shares the plan metadata.
The VFS tracks hydration in 64-page bitsets, excluding the lock page and
writes beyond the cut from progress. Callers needing individual locators
can still use `build_page_map`.

The fleet host uses `Db::capture` for proof-bound work and schedules
`Db::checkpoint_if_due` separately, visiting one resident every 10 ms with one
maintenance job in flight. This spreads age-triggered checkpoints across cells.
Size-triggered checkpoints still run during capture. Both paths share exclusive
database ownership and the same WAL sealing and LTX staging rules; maintenance
does not acknowledge writes. Standalone `Db::sync` retains its combined policy.
A checkpoint captures its own sealing write before clearing maintenance state,
so a later capture cannot re-arm idle maintenance from that control write.

`Db::open_disposable_with_host` is an explicit mode for a private command
workspace rebuilt from an independently authoritative image. It omits SQLite
syncs on the managed connections and syncs of captured LTX files, while retaining
WAL capture, bounded decoding, checkpointing and atomic file replacement. It
refuses existing sidecars or capture metadata before opening SQLite. Every
restart must discard that workspace; captured bytes need a separate durability
proof before acknowledgement. Ordinary `Db` constructors retain durable capture.
The Raft host uses this mode only for private command execution: its verified
preview, committed immutable image and Raft log keep their persistence barriers.

`NodeWorkspace` is created under an exclusively locked extent inventory whose
open already completed the ancestor barriers. `NodeExtentStore::create_workspace`
syncs the new child directory and its parent before returning its owner.
`create_disposable_workspace` reserves the complete working image, WAL and
capture bound. Disposable creation omits creation syncs. Its contents may
disappear after a crash. The Raft host can also use `create_growing_workspace`
with `ExtentWorkspace::admitted` for eligible single-stage commands. This
reserves the main image, capture files and housekeeping up front. The VFS
reserves WAL capacity in 1 MiB windows before writes and extensions up to
the original ceiling. Truncation keeps the high-water charge. A refused
extension returns `SQLITE_FULL` before writing. Captured bytes still require
independently persisted images and Raft proof before acknowledgement.
Arbitrary materialized paths establish their own barriers.
All three APIs retain the node lock and reservation until every physical user closes.
Last-pin cleanup removes files and syncs deletion before refunding capacity.
Failed creation or cleanup quarantines the inventory and keeps the complete
reservation. Reopen discards leftover private directories before new admission.
Anonymous read-cache directories use ordinary creation because they are rebuilt
after a crash. Neither those files nor the directory owner supplies an immutable
image seal, a Raft acknowledgement or recovery authority.

`Db::require_incremental_capture` restricts disposable capture to incremental
updates after its initial or seeded TXID. A lost WAL continuation or checkpoint
boundary that needs a full image returns `CaptureRebuildRequired` before snapshot
page collection. Initial bootstrap still uses bounded snapshot capture. Refusal
does not roll back SQLite or already captured cuts: discard the private residency
and rebuild from its independently authoritative base. Native extent writers use
this guard in addition to disabling routine checkpoints and recycling their WAL.
Durable capture owners cannot enable it and retain their full-snapshot recovery.

`Db::capture_with_files` also returns the newly encoded L0 cuts in a bounded
batch, including cuts generated by size-triggered checkpoints. The Raft host
uses this handoff to avoid listing and rereading files it just captured. Local
capture writes retain their configured durability; the returned bytes are the
encoder's output, not a read-back proof. Limits or capture errors return no
partial batch, although the local database may already have advanced. Private
command execution then follows its existing discard/rebuild policy. Bounded
decoding, exact base/result checks, image sealing and Raft acknowledgement
proofs still run before a command succeeds.

## Verified immutable images

`GenerationStore::prepare` copies an exact pinned base into a new private file,
then applies a contiguous LTX chain. Both the base and result require SHA-256
digests, including when LTX rolling database checksums are disabled. The bounded
decoder verifies file integrity, physical index coverage, page identities,
snapshot completeness and compressed-frame bounds before retaining page data.
Apply checks transaction ranges, declared page/byte counts, growth coverage and
truncation against the resulting SQLite header and full image digest. Published
images are never patched in place. Supported filesystems use an exclusively
created copy-on-write clone; other providers use bounded copying. Both paths
independently inspect the destination before it can be used. Hard links are not
allowed, and a clone never replaces verification or publication barriers.

`GenerationStore::prepare_chain` replays several exact updates into one private
image. It verifies every intermediate image's digest, SQLite geometry and optional
rolling checksum before continuing, and seals only the final result. The existing
file, encoded-byte, decoded-byte and page budgets apply to the whole chain;
disk admission reserves twice the largest intermediate image, including growth
that is later truncated. No intermediate pin is exposed. Archive recovery uses
`limits()` to partition longer histories within the destination's captured limits,
retiring each previous batch only after its successor is sealed.

`stream_snapshot` encodes and verifies full v0.5.2 images using anonymous files,
bounded I/O buffers and a disk-spooled page index. Its default `IoProfile::Compact`
uses 64 KiB buffers. Explicit `IoProfile::Buffered` uses 2 MiB sequential codec
buffers under the caller's memory admission; `max_working_bytes()` bounds the
codec-owned buffers separately from caller-owned source and transport windows.
Both profiles produce identical encoded bytes and run the same integrity checks.
Source callbacks remain bounded at 64 KiB. Decoded destination pages use the
selected profile's 64 KiB or 2 MiB positional window, included in that profile's
existing working-memory allowance. Native files write each window directly;
injected providers retain 64 KiB random writes without a sequential-cursor
assumption. Verification-only calls allocate no destination buffer.
`HostFile` accepts caller-owned read/write windows through 4 MiB; native files
operate directly on those buffers, while existing injected providers retain a
64 KiB fallback. Positional windows check the complete offset range before I/O
and report activity only after the whole window succeeds. `SnapshotFile::read_into` and `Download::append_window` use this
contract without allocating another complete transport window. Uncertain partial
writes poison the download just as ordinary appends do. The native archive
selects the buffered codec for actual logical images of at least 256 MiB within
its existing physical working-memory reservation. Compression and configured
maximum quotas do not select it. Logical image quotas extend to
decimal 10 GB independently of command-delta decode budgets. Offsets stay `u64`;
the reserved SQLite lock page is omitted from LTX and represented by canonical
zeros in the full physical image digest. `Download` owns ordered scratch writes
and refuses reuse after an uncertain append. A complete transport digest alone
does not establish physical validity or a durable generation.

`GenerationStore::prepare_snapshot_chain` decodes this file-backed source and
applies its bounded tail in one private destination. It independently re-reads
the written image, checks every intermediate result and shares ordinary image
reservation, cleanup and publication barriers. File-backed snapshot callers do
not raise command `max_decoded_bytes`, `max_pages` or encoded-envelope bounds to
the full image quota. All synchronous work belongs to the owning blocking domain.
Optional `host::IoActivity` counters observe completed operations on owned file
handles during encoding, reading and destination replay. Pending/failed I/O and
metadata inspection do not advance the counter. The native archive uses these
observations only to schedule competing publishers; they never establish byte
integrity, persistence or permission to acknowledge a write.
Native transfer and archive receive spools use the configured replica volume;
generation snapshot sources use a separate sibling scratch directory outside
the generation inventory. Anonymous handles retain their storage through
blocking work and cancellation. `ScratchPool` supplies shared byte/file admission:
encoders reserve a complete body/index bound before file creation and receivers
reserve the declared complete file. Charges survive cloning, failed appends and
cancellation until the last physical file owner closes. Generation stores opened
with `open_with_scratch` and archive/receive callers can share the same pool.
Standalone generation stores use a separate default 2 GiB snapshot scratch pool;
configure a shared larger pool explicitly for larger standalone snapshots.

Snapshot encoder body/index files and receive spools request the injected
`HostFileIo::advise_streaming` policy when the **logical image** is at least
256 MiB. Compression and configured maximum quotas do not select this policy.
The direct macOS provider uses `F_NOCACHE` for these anonymous sequential files;
other direct providers currently return `Unsupported` and retain ordinary
bounded I/O. Injected providers may also decline the hint with `Unsupported`.
Other I/O failures abort preparation and close files before releasing scratch
admission. The hint does not change encoded bytes, physical verification, syncs,
ownership or admission, and supplies no memory bound or recovery-time guarantee.
Small snapshots and hot immutable-generation files retain their normal policy.

`Db::committed_image_digest` independently observes the committed main-file/WAL
overlay without SQLite serialization. Writers must remain exclusively quiescent
during that scan. Main-file reads use SQLite's VFS, including demand-loaded
images; complete WAL transactions supply the page overlay. The live WAL index's
two matching, checksum-verified headers fix the committed frame boundary,
geometry, salts and last-frame checksum. Corrupt or missing committed bytes
refuse observation instead of selecting an older transaction with the same
database length. Uncommitted spilled frames remain outside that boundary.
WAL verification streams through 64 KiB read windows and reuses its frame
buffers. Frames crossing a window, including 64 KiB SQLite pages, retain their
ordinary checksum, salt and committed-boundary checks. Extent observations
still hash the entire actual committed prefix on every call; no verified WAL
bytes are cached across observations. Short reads refuse the observation.
The metadata sample borrows the WAL write lock for its 96-byte copy and refuses
contention; it does not checkpoint. Unsupported WAL-index formats also refuse
observation.
All writers and checkpoints must remain quiescent throughout inspection.
This still scans the
full image and is not an incremental identity or fast-takeover qualification.

Image preparation also removes up to eight eligible retired files before its
final directory sync, sharing that barrier with the new image's creation. Selected
files stay busy and fully charged until the shared sync succeeds. Existing pins,
retention and monotonic references exclude an image from selection. If space is
needed before reserving the new image, bounded reclamation completes a separate
directory sync first; it never spends unsynced deletion capacity. A failed
removal or shared barrier quarantines admission and returns no new image pin.
Explicit `reclaim` similarly batches its selected names under one directory sync.

File operations use the injected `FileSystem` synchronously on the host's owning
blocking/execution domain. Preparation exclusively creates the final image name
through `create_read_write`, verifies the complete image through that owned
handle, syncs the file, then syncs the directory. It does not create a staging
file or rename over a placeholder. The in-progress entry stays busy: adoption
cannot expose it before both barriers complete. A final filename alone grants
no authority, including after a crash; recovery still requires an exact durable
marker and verifies its image. A crash can therefore leave a partial image under
the name that replay of the same committed input prepares again. Once recovery
has retired that never-adopted name, and no pin, reference or operation holds
it, preparation deletes it behind the ordinary reclamation barrier, then creates
the name exclusively again. Any other existing name still refuses with `Exists`.

Directory creation also syncs ancestor entries,
each once, up to the filesystem's durable root or `/`. A node establishes that
root with `RootedFileSystem::acquire_root`, one full walk of its data directory.
Unsupported operations fail. Failed creation with uncertain ownership or failed
cleanup quarantines the store until it is closed and recovered; it does not
refund unknown disk usage or overwrite an unexpected image.

A returned pin proves physical image sealing. The Raft host must still persist
the corresponding engine apply marker before making that pin queryable or
settling a command. Recovery inventories retained files within configured bounds
and `adopt` verifies the image selected by an authoritative marker. It never
selects the newest filename. The host calls `retire` only after all durable
marker, recovery and archive references are gone. Reader pins retain both the
image and directory lock; bounded reclamation syncs deletion before refunding
capacity. Default admission allows 64 generations and 512 MiB, reserving twice
the largest intermediate image while an update is in progress.

`GenerationStore::open_observed` attaches a `GenerationAccounting` observer to
the same physical owner. Its constant-size snapshot reports open stores,
generations, charged bytes, retained/busy images and aggregate capacities without
I/O or directory enumeration. Pins retain the registration after store handles
drop; reclamation refunds only synced deletion. Quarantine, poison or accounting
overflow makes that observer unavailable for its remaining lifetime. Closing a
store removes its reservations, but does not delete its durable image files;
these observations do not inventory closed directories or grant reclamation
authority. The ordinary `open` path does not enable accounting.

After recovery adopts the complete authoritative reference set, `retain_only`
retires the other inventory without selecting files by age or name. Every
supplied reference must already be adopted; validation finishes before any
retention flag changes. Live reader/archive pins still prevent reclamation.
The Raft host uses this at startup for both the applied image and the durable
Raft snapshot image, and its archive verifier uses an empty set for disposable verification copies. A newer
durable committed image can replace the older image's future full-archive path;
retiring that older image does not revoke an existing reader or archive pin.

`GenerationPin::retain_reference` establishes a no-I/O reference to an already
verified image under a nonzero key and monotonic revision. At most 64 keys,
including released tombstones, are admitted per store. Equal revisions must bind
the same image ID and complete state; a reused name cannot reinterpret a revision.
Stale retains/releases cannot revoke a newer selection. An exact release preserves
its tombstone. Active references protect bytes independently of ordinary retirement
and live pins. They are reconstructed from authoritative markers after opening a
store; they are not separate on-disk consensus state. The Raft adapter uses distinct
prospective and durable snapshot references so uncertain storage completion cannot
erase its candidate image or replace the old durable recovery boundary prematurely.

`generation::open_immutable` opens only the pin's virtual filename. Its SQLite
VFS reads through the injected filesystem, refuses writes, sidecars and native
path access, and receives clock/randomness callbacks through `ReadServices`.
Descriptors use a process-lifetime pool capped at 4,096 concurrent owners; idle
slots retain no pins, services or files and can be reused after their owner and
all files close. Permanent descriptors avoid dangling SQLite registry pointers.
The host's `cellar::storage::open_immutable_generation` adds its SQL limits and
read authorizer without initializing framework tables. Query registration and
Raft publication authority remain the host's responsibility.

The unstable verification API also provides `ExtentImage` and
`open_extent_image` for actual SQLite reads over an authenticated extent root.
It shares this read-only VFS, fetching, independently verifying and caching only
the extents needed by each read. Cache byte/file limits and a shared scratch
pool bound retained and in-flight files separately. Eviction keeps the root
fixed; live reads retain their physical files and charges. Concurrent misses for
the same extent share one receive and its independently verified file, including
across residency eviction. Distinct extents can fetch concurrently within the
shared scratch budget. A failed or panicked producer releases its incomplete
receive before waking waiting readers to retry; failed bytes are never cached.
Sources execute on
the owning blocking domain and append through an already admitted download.
Verified extent files retain at most 2 KiB of local block digests and check each
later read against them before exposing bytes, including after cache insertion.
An unaligned read needs at most two 64 KiB reads, with no complete extent rescan.
The caller must authenticate the manifest and retain its dependency closure.
`NodeExtentStore` supplies a persistent, exclusively locked inventory shared by
all groups on one node. It inventories bounded names and lengths without scanning
extent bodies, charges files even when cell handles close, and opens only the
exact `ExtentRootReference` supplied by its caller. A `RootView` supports verified
demand reads after restart; a `SealedRoot` additionally requires the complete
locally verified, synced extent closure. Reopening filenames grants neither
that seal nor native admission authority. The host must reconstruct its complete
authoritative references before reclamation. Live views, monotonic references
and closed retained roots protect shared objects; synced deletion precedes every
capacity refund. Ambiguous creation, failed cleanup or an interrupted mutation
quarantines further mutation until the owner is closed and recovered.

`SealedImageRoot` adds SQLite geometry, canonical lock-page and optional LTX
checksum verification to a complete local closure. `prepare_image_root` derives
changed extents from bounded LTX files and independently verifies their result;
unchanged extents are shared. `ExtentWorkspace` creates a disposable writable
sparse main file from that exact base. `ExtentWorkspace::from_source` accepts
an authenticated manifest and an `ExtentSource` whose owner retains its complete
dependency closure, allowing private writes before the base is fully local.
Local and source-backed constructors fault extents through the same admitted,
independently verified cache and track actual main-file changes across checkpoints.
`ExtentWorkspace::empty` validates a transaction-zero binding and opens an
initializer without allocating or sealing a durable empty root. It retains the
caller's private-file admission through every open SQLite/VFS handle. The
initialized result still requires its independent publication and image proofs.
Open SQLite handles
retain the source even after the workspace registration closes; this includes an
empty base. The source contract does not persist a remote reference or grant a
durable image seal. Its caller must separately establish and maintain those proofs.
WAL and locks stay with
the injected SQLite VFS. Quota-sized metadata uses one slot per extent; private
file disk admission and cleanup remain the caller's responsibility. Ordinary
VFS observations retain their conservative full-image fallback. Native namespaces
can select extent storage and restore complete local closures through peer and
object-store transfer. Admission with retained remote dependencies and command
execution before complete hydration still requires the separate recovery proof.

Run `cargo test --locked -p cellar-ltx --test extent_store` for owning-boundary
restart, actual SQLite demand-read, quota, publication, cleanup and retention
checks, including an abrupt child-process exit after root-file sync. Sources and
inventory work belong to the owning blocking domain. Keep the separate anonymous
read cache outside the inventory directory and give it its own scratch admission.
This standalone view remains a data-access component; the native host adds
authenticated selection, complete-local installation and command/archive
integration. Verified remote retention and admission before complete hydration
remain open. See the
[extent image contract](https://github.com/crabbuild/cellar/blob/v0.2.4/docs/design/multi-raft/extent-root-contract.md).

Run `cargo test -p cellar-main --test native_raft_ltx --locked -- --test-threads=1`
for real SQLite images, checksum/chain corruption, retained readers, injected
I/O failures and process-kill publication cuts. Those cuts use a fixture marker;
engine marker atomicity and private command capture are exercised separately
by the host's [Raft command/apply integration](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar/durability/raft/README.md).

## Select backend features

The default feature is `s3`. The manifest also exposes `gcs` and `azure` backend
features; see [Cargo.toml](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/Cargo.toml) for their dependency mappings.
`ObjectStoreClient` and its configuration exports are gated by `s3` in the
current API. Feature selection alone does not configure credentials or qualify
a provider's durability behavior.

Check the core and complete feature builds from the repository root:

```sh
cargo check -p cellar-ltx --no-default-features --locked
cargo check -p cellar-ltx --all-features --locked
```

The workspace pins the native SQLite binding and retains checked unsigned
integer conversions. Native SDK CI checks the actual linked library against its
headers and requires the upstream WAL-reset fix (SQLite 3.51.3 or newer).
The Python interpreter's SQLite version does not establish the Rust host's
version. WAL capture, checkpointing, immutable readers and crash recovery must
be qualified when this dependency changes.

Follow [build guidance](https://github.com/crabbuild/cellar/blob/v0.2.4/AGENTS.md#build-and-validation). The ordinary library test
target is disabled; replication changes also need the owning host's integration
and recovery tests. Internal tests require their external harness.

## Provenance and attribution

Seeded on 2026-08-03 from a read-only snapshot of
[rustyriver](https://github.com/mikenomitch/rustyriver), a Rust reimplementation
of Litestream v0.5 and the LTX format. Cellar maintains this source independently
of the upstream branch.

Attribution for the vendored and ported work:

- **rustyriver** — Copyright 2026 The rustyriver authors, licensed under the
  Apache License, Version 2.0.
- **Litestream** (https://github.com/benbjohnson/litestream) — Copyright (c)
  Ben Johnson and the Litestream authors, licensed under the Apache License,
  Version 2.0. The original replication behavior comes from tag v0.5.11. The
  current block format follows tag v0.5.16 because it includes LTX v0.5.2.
- **LTX file format and reference implementation**
  (https://github.com/superfly/ltx), tag v0.5.2 — Copyright (c) Superfly, Inc.,
  licensed under the Apache License, Version 2.0.
- **pierrec/lz4 block compressor**
  (https://github.com/pierrec/lz4), tag v4.1.23 — Copyright (c) 2015 Pierre
  Curto, licensed under the BSD 3-Clause License. The Rust port preserves the
  exact compressed bytes that the LTX v0.5.2 writer produces.

Cellar omits Litestream's object-storage leaser. The unused port was removed
on 2026-08-06. Cellar instead uses a conditional ownership record carrying an
epoch and stamps that epoch into the LTX prefix. A separate replica lease would
introduce a competing ownership mechanism.

The full Apache License, Version 2.0 text is in [LICENSE](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/LICENSE). The full
BSD 3-Clause License text is in
[LICENSE.pierrec-lz4](https://github.com/crabbuild/cellar/blob/v0.2.4/crates/cellar-ltx/LICENSE.pierrec-lz4).

## File compatibility

Cellar's node-bundle envelope contains verbatim L0 files followed by row metadata,
a little-endian CRC64-ISO checksum, a little-endian u32 footer length and `CLB1`.
Integrity covers payload, footer, length and magic before row metadata can
authorize recovery or collection. Rows must partition the payload, have positive
epoch/TXID and agree with their L0 header transaction range. The development
layout hard-cutover retains marker 1: recreate earlier unchecksummed bundle state
and rebuild participants. There is no legacy bundle reader or migration. This
container change does not rewrite the upstream LTX files described below.

Cellar and Litestream v0.5.16 can read the new block files and the older frame
files. Litestream v0.5.11 can read only the older frame files. This is a reader
compatibility boundary because LTX keeps file version 3 for both layouts.

The ordinary Cellar L0 writer still emits the older frame representation. The
v0.5.2 encoder and compactor emit exact block files. Cellar contains a
node-wide scheduler that publishes additive L1 files, and the scheduler is on
by default. Every takeover target must have the dual decoder before the first
L1 publication, so a mixed fleet must set `CELLAR_LTX_COMPACTION=0` until all
nodes can read block files. The same reader-first requirement applies to a
later L0 writer switch.
