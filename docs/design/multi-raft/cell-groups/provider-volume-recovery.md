<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Provider-volume recovery on shared groups

Status: proposed for [case 25](primitive-acceptance-cases.md#25-primitives_payload_reference_publication_and_gc).

The Docker execution profile mounts a generation-owned volume at `/workspace`.
The independent controller fences and reconciles operations on that volume.
Quorum and S3 proofs for the cell cover its SQLite state and provider-operation
receipts. Docker volume contents require their own recovery proof. An
application process can modify files after an `exec` receipt returns, including
after the originating invocation or leader term ends.

## Recovery policy

Keep recovery limited to a retained provider volume by default. Add an explicit
policy for checkpointed volumes at deployment registration, bound to the
provider identity, class schema and mount set. For that policy, an operator
requests a checkpoint at a specific cell history and binding generation. The
operator receives the exact cell archive cut and volume manifest together once
both are durable. Writes after the selected cut belong to a later checkpoint.
A deployment that needs per-write durable volume acknowledgements needs a
provider with that contract.

Use an independently durable manifest over immutable chunks, following the
[payload closure rules](payload-storage.md). The manifest binds the cluster,
namespace, cell incarnation, binding, generation, original create request,
resource identity and volume layout. It records lengths, digests and metadata
for a declared file set, together with the provider's checkpoint identity and
fence proof. Mounts, file types and permission bits outside the supported
profile cause checkpoint creation to refuse. Bound the count and total bytes
before publishing the manifest. Restoring a name validates its path and
parent type relative to the new volume.

The first profile captures directories and regular files. Each name is a
nonempty UTF-8 sequence of relative path components. Reject empty, `.` and
`..` components, embedded NULs, duplicate paths and children without a
declared directory parent. Preserve name bytes and sort entries by those
bytes. Refuse links, special files and nested mounts. Retain ordinary permission bits and
modification times. The admitted provider sets ownership on the fresh mount
and refuses snapshots requiring set-user-ID, set-group-ID or sticky bits.
Reserve provider-owned paths such as `/workspace/.cellar-egress-ca.pem` at admission.
Exclude them from capture and recreate them from the replacement provider's
configuration after restore. Admission binds the limits for entries, name
length and depth, chunk size, manifest bytes and total bytes into the mounted
profile. Capture and restore enforce that same profile. A restore opens files
and directories relative to the fresh mount and refuses a path whose verified
parent or type changes before installation.

### Operator requests and outcomes

The checkpoint request names the original operation ID, exact cell history,
binding name, generation and volume identity. Its authority is a current
operator grant for that binding and a verified claim at the namespace minimum.
The controller checks the grant and the claim. The provider verifies the
binding and physical identity against its journal. The caller can inspect
the same operation through a successor claim. A completed receipt identifies
the volume manifest and the exact cell archive cut. It remains valid across
term changes. A retained provider volume continues to support ordinary
operations under its binding claim, with the durability of that provider's
retained disk.

The restore request names the original restore operation ID, the selected
archive cut and manifest from the checkpoint receipt, the old binding and
the destination history and binding. It carries independent authority to
permanently fence the old deployment. The controller records that authority's
verified outcome before creating its destination mount. A completed receipt
identifies the installed volume and its destination binding proof. A response
lost at either boundary is reconciled by the respective original operation ID.

## Capturing a cut

1. Admit one durable checkpoint operation for the exact active binding and
   unchanged original request identity. The cell records its intent before the
   provider acts. Acquire the provider's binding lifecycle admission and
   suspend new provider effects for this generation.
2. Close and join exec and relay custody. Stop and join the application
   namespace and verify that the engine has no other writer mounted on the
   volume. The backend takes physical custody of the volume for the duration
   of capture. This first implementation uses a quiesced volume cut.
3. The backend captures and uploads the sealed bytes. Record the verified
   manifest under the original checkpoint operation and keep write admission
   closed. A lost response reconciles that operation. An incomplete transfer
   retains its upload root and remains unselectable.
4. Publish a cell checkpoint that references the manifest, proving the exact
   binding and cut identity. The archive verifier must resolve and hash the
   complete manifest and chunks before that cell archive cut can be selected
   for volume recovery. A capture with no committed reference remains a
   provider-owned pending upload until the owner can prove it is unreachable.
5. Release admission after the owned physical and cell transitions settle.
   Only the fixed provider scaffold may restart automatically. A term change
   cannot extend a deadline or implicitly replace a checkpoint identity.

The controller owns the volume transition. The cell archive owns the replicated
reference and its retention. Shutdown joins both sides of an entered
transition. A deleting or replacing binding waits for settlement, or receives
a typed refusal while its outcome remains unknown.

The controller journals the closed write admission with the checkpoint
operation before quiescing the volume. The mount must be exclusive to the
controller's execution profile, including its file helpers. Verify the
provider's full attachment inventory, including stopped containers that could
restart. The ownership-filtered Docker inventory does not establish exclusivity.
The provider must control admission of new attachments and host-side writers
throughout the cut. On restart, closed admission stays in force while the
controller verifies that the same physical volume is present and all writers
have stopped. Bind the physical identity to the accepted engine and to a
provider attestation kept outside the application-writable mount. A Docker
name and labels do not prove physical identity after delete and recreate.
A missing journal, an unmanaged mount, or an unverifiable identity or writer
keeps the binding unavailable. A partial capture can restart from the same
quiesced bytes and operation while its upload hold remains durable.

The checkpoint operation first reconciles earlier unresolved provider
mutations for the binding. A failed reconciliation keeps the cut unavailable.
The cell checkpoint stores the exact immutable manifest digest and length
alongside the provider's checkpoint identity. The selected archive cut must
contain that reference. Reading a newer manifest for the same volume name or
generation cannot authorize recovery. If the run is lost after the provider
seals its manifest, the owner queries that same checkpoint operation before
attempting publication again.

### Operation states and retries

One checkpoint may own a binding generation at a time. The cell commits the
operation ID, original binding and volume identity, selected profile and
deadline before calling the provider. The provider journals each transition
under that same ID and rejects reuses with a different identity or profile.
Ownership changes use the current claim, and each receipt and fence stays bound
to the original operation. A successor reconciles the accepted operation under
its current claim.

| Durable state | Owner and recovery action |
| --- | --- |
| Intent | The cell owner queries the provider by the original ID. A terminal no-entry refusal permits the cell to close the intent. An absent or lost reply leaves it pending. |
| Write admission closed | The provider verifies the original mount and finishes joining its writers. New mutations and replacement remain fenced. |
| Cut sealed | The provider can resume only the upload of the sealed bytes. It retains its upload hold and returns the same manifest once verified. |
| Cell reference committed | The archive owner verifies the exact manifest and installs archive pins. The provider keeps its upload hold and closed admission. |
| Cut published | The original archive cut proves the receipt. The provider can release its hold and reopen the fixed scaffold once the current binding claim is verified. |
| Definitively abandoned | The cell has made publication impossible and the provider has finished entered work. Retire the upload with the catalog's guarded protocol. Reopening still requires the active binding claim. |

The original deadline limits entry to a new physical capture. A caller can time
out or cancel while the provider or archive owner is still completing entered
work. Its retry reads the same operation, and a term change cannot reopen write
admission or restart capture on a different volume. After expiry, only already
entered work and reconciliation may advance the journal. The provider records a
terminal refusal only when future entry and publication under that ID are both
impossible.

### Transferring the retention hold

The provider records the checkpoint operation and its upload hold before the
first chunk is written. The hold covers the sealed manifest and all referenced
chunks until the provider receives proof that the exact cell archive cut
retains them. A Quorum-committed reference alone cannot release the hold. A
lost proof response leaves the hold in place and is recovered by reading the
same archive cut and verifying its manifest reference. The provider releases an
abandoned hold only after the cell owner proves that publication cannot still
commit and that no retained cut references its manifest.

Extend the [payload ownership catalog](../../../../crates/cellar/durability/raft/cell_groups/payload/ownership.rs)
to represent the manifest and its chunks as scoped allocations. Record their
upload holds in that catalog before accepting any bytes. The provider's local
journal records checkpoint identity and progress. The archive and collector
can discover the durable upload holds with the provider offline.

The [archive owner](../../../../crates/cellar/durability/raft/cell_groups/archive/payloads.rs)
installs its scoped pins before making the cut selectable. Its pins cover the
same manifest digest, length and complete chunk set held by the provider.
Collection retires an allocation by comparing and swapping its ownership
record only when that record has no upload, archive or reader hold. Retirement
permanently closes new pins on that allocation. A deletion then targets the
retired allocation's immutable object identity.

The operator's checkpoint receipt names the cell archive cut, provider
checkpoint operation and manifest digest. A retry returns the same receipt
after both proofs exist. Provider operations that write to the volume stay
fenced until publication settles. The cell can continue committing unrelated
SQLite work because the selected archive cut identifies the transaction that
contains the manifest reference.

## Restore and collection

For a retained engine, verify the original provider journal and volume identity
before reopening. For a replacement engine, use the selected
[zero-quorum recovery set](protocols.md#zero-quorum-recovery-and-transition-closure).
Look up the immutable group cut named by the checkpoint receipt in that set.
The same manifest digest may still appear in a later cut after the provider
reopened write admission. Require the exact cut identity as well as the matching
binding, generation and manifest reference in its selected cell leaf. Pin every
required manifest in the verified set before starting reconstruction.
Independently fence the old execution lineages and old provider hosts before
admitting a replacement.
Verify chunks and reconstruct each volume into an isolated, fresh mount. Bind
the resulting resource identity to the fresh cell history, and keep it
unavailable until both the provider attestation and the group's fresh-quorum
activation are durable. Recover completed provider receipts with their original
provenance. Resolve pending effects before admitting new ones. Restore application
files without executing an old application command.

Recovery records the new resource identity alongside the source manifest and
the original checkpoint identity. It leaves identifiers in historical receipts
intact. Authorization for a new provider operation uses the replacement's
fresh binding and claim.

Before creating the replacement mount, durably bind a restore operation to the
selected archive cut, manifest, old binding and destination history. Retries
inspect or continue that same isolated mount. Snapshot pins remain in force
until the destination install is durable or the controller fences and disposes
of the isolated mount. Verify the reconstructed files and metadata and sync
them and their containing directories to the destination volume. Record the
mount identity and verified manifest in the provider journal before committing
the replacement binding. On restart, reopen the same isolated mount and verify
its identity and durable install record before admitting writes. A lost install
reply leaves the mount isolated until reconciliation proves both the binding
and the provider journal agree. The replacement must also reassert the old-host
fence on restart. These steps reuse the controller's
[history revocation contract](../../../../crates/cellar-container/controller.md#disaster-recovery-and-shutdown).

Collection must cover live references, parked and retained archive generations,
readers, transfers, recovery holds and pending uploads. A delete operation
removes the live mount only after physical fencing. Previously published
manifests remain collectible according to their retained roots. Missing bytes,
an incomplete old-host fence, and conflicting checkpoint outcomes keep the
affected binding unavailable.

## Qualification

- Capture actual provider bytes while a detached writer is active. Verify the
  capture fence halts writes and a stale grant cannot restart them.
- Inject lost replies and crash after each of the physical seal, first object
  upload, manifest addition, cell reference and archive publication. Replay
  the original checkpoint identity, and verify exactly one selected manifest.
- Crash immediately after fencing new writes. Verify that a retained
  controller resumes the quiesced operation with write admission still closed.
  Repeat with the journal removed and with an unmanaged writer and verify that
  the binding stays unavailable.
- Expire the caller and transfer the cell term after the physical cut seals.
  Verify the successor only reconciles the original operation and the provider
  cannot reopen writes until it verifies the published cut and current binding.
- Interrupt the transfer of the retention hold after each owner records its
  proof. Run collection before retrying and verify that the selected cut still
  restores every chunk. Collect an abandoned upload after proving its reference
  cannot commit.
- Restore an older retained cut after replacing and deleting newer volumes.
  Verify original bytes, metadata and operation receipts. Inject missing and
  corrupt objects and an unconfirmed old-host fence. Verify that the
  replacement writes fresh provider-managed files and refuses unsupported
  entries before publication.
- After a checkpoint, reopen writes and publish a later cell cut carrying the
  same manifest reference. Substitute that later cut for the one named in the
  checkpoint receipt. Restore must refuse before creating a replacement mount.
- Lose the replacement install reply. Verify the isolated mount only opens
  after replay of the original install and corroborating fresh binding state.
- Kill the replacement provider on each side of its durable install record.
  Reopen from the retained disk and verify that every reported file and its
  metadata survive. Recreate a mount under the same Docker name and labels
  and verify that the stale install record cannot authorize it.
- With independent provider and RF3 voters, erase the original voter and
  provider volumes, restore from RustFS, and verify public `read_file`,
  a newly acknowledged `write_file`, and a joined stop in both image modes.
