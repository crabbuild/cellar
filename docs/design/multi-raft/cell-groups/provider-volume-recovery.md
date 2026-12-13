<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Provider-volume recovery on shared groups

Purpose: Define provider-owned volume checkpoints, complete archive closure and recovery of an exact container volume cut.

Status: approved by the user on 2026-12-06 for
[case 25](primitive-acceptance-cases.md#25-primitives_payload_reference_publication_and_gc).
Approval accepts the policy, operation states and qualification below. It
does not admit any provider: the Docker local volume driver stays ineligible
until a provider proves exclusive physical custody, as stated below. The
provider side is implemented without a qualification run; see
[implementation status](#implementation-status).

The Docker local volume driver remains ineligible for checkpointed volumes.
In the Docker lab, a separately started container mounted and modified a volume
while its controller was absent. Deleting and recreating that volume under the
same name, driver and labels also returned the same mountpoint, options and
scope, while the original data was absent. The checkpointed profile requires a
separate provider authority that prevents such writes and verifies the original
instance across controller restarts. Until one is integrated, the supported
policy is recovery of a retained provider volume.

The Docker execution profile mounts a generation-owned volume at `/workspace`.
The independent controller fences and reconciles operations on that volume.
Quorum and S3 proofs for the cell cover its SQLite state and provider-operation
receipts. Docker volume contents require their own recovery proof. An
application process can modify files after an `exec` receipt returns, including
after the originating invocation or leader term ends.

## Implementation status

The provider side of this design is implemented, without a qualification run:

- An independent custody authority,
  [`controller::volume`](../../../../crates/cellar-container/controller/volume/mod.rs),
  enforces exclusive writes while the controller is offline and verifies the
  exact volume instance after a restart.
- It captures quiesced bytes into content-addressed manifests and installs a
  selected manifest into a fresh, isolated instance. It reconciles lost
  replies under the original operation IDs.
- The Docker backend's typed operator boundary for these steps is described
  in [checkpointed workspace volumes](../../../../crates/cellar-container/docker.md#checkpointed-workspace-volumes).

Still open:

- Cell-side binding of the manifest to the exact archive cut. This covers
  steps 4 and 5 of [capturing a cut](#capturing-a-cut) and
  [transferring the retention hold](#transferring-the-retention-hold).
  `release_volume` currently trusts the operator's publication evidence.
- Restore into a fresh incarnation of the same cell, which needs the
  controller's history recovery, and managed Sandbox recovery into a fresh
  cell history. Restore into another cell's fresh binding is implemented.
- Advertising the checkpointed profile in the class provider declaration.
- Payload catalog accounting. The authority's chunk and manifest writes go to
  its own object-store prefix and are not yet recorded as scoped allocations
  in the payload ownership catalog.

## Recovery policy

Keep recovery limited to a retained provider volume by default. Add an explicit
policy for checkpointed volumes at deployment registration, bound to the
exact provider identity, class schema, manifest version, payload catalog and
mount set. Advertise this capability through the admitted class provider
declaration only when the provider can prove exclusive physical custody and
reopen a sealed operation after restart. The current
[`ExecutionOperationKind`](../../../../crates/cellar/application/container_controller/values.rs)
and ordinary named and native adapters have no checkpoint or restore operation.
Use a typed operator boundary for those operations. For the checkpointed policy,
an operator requests a checkpoint at a specific cell history and binding
generation. The operator receives the exact cell archive cut and volume manifest
together once both are durable. Writes after the selected cut belong to a later
checkpoint.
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
binding name, generation, original create identity and physical volume identity.
Bind its canonical bytes to the admitted controller configuration, mount
profile, original deadline and effective durability minimum. Require a current
operator grant for that binding and an exact claim proved at that minimum.
The controller checks the grant and the claim. The provider verifies the
binding and physical identity against its journal. The caller can inspect
the same operation through a successor claim. A completed receipt identifies
the volume manifest and the exact cell archive cut. It remains valid across
term changes. A retained provider volume continues to support ordinary
operations under its binding claim, with the durability of that provider's
retained disk.

The restore request names the original restore operation ID, the selected
archive cut and manifest from the checkpoint receipt, the old binding and
the destination history, provider configuration, class schema and binding.
Bind its canonical bytes to the independently verified scope of old-host
fencing. The controller records that evidence before creating its destination
mount. A reused ID with different bytes refuses before acquiring pins or
creating a volume. A completed receipt identifies the installed volume and its
destination binding proof. A response lost at either boundary is reconciled
by the respective original operation ID.

## Capturing a cut

1. Admit one durable checkpoint operation for the exact active binding and
   unchanged original request identity. The cell records its intent before the
   provider acts. Acquire the provider's binding lifecycle admission and
   suspend new provider effects for this generation. Fence ordinary callbacks
   and maintenance mutations of this cell and join or settle already admitted
   turns, including parked writers, before sealing the mount. The cell owner
   keeps this barrier across term changes. Other cells in the group may commit.
2. Close and join exec and relay custody. Stop and join the application
   namespace and verify that the engine has no other writer mounted on the
   volume. The backend takes physical custody of the volume for the duration
   of capture. This first implementation uses a quiesced volume cut.
3. The backend captures and uploads the sealed bytes. Record the verified
   manifest under the original checkpoint operation and keep write admission
   closed. A lost response reconciles that operation. An incomplete transfer
   retains its upload root and remains unselectable.
4. Publish a cell checkpoint that references the manifest, proving the exact
   binding, committed cell version and image identity. The archive verifier
   resolves and hashes the complete manifest and chunks. Retain the exact
   verified group archive cut with a hold owned by the checkpoint operation.
   A durable catalog CAS selects the cut and hold under the checkpoint operation
   ID before releasing the cell barrier. A capture with no committed reference
   remains a pending upload until both admission and publication under its
   original ID are sealed.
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
throughout the cut, including when the controller is offline. A restarted
controller must verify continuous exclusion before reusing partially uploaded
bytes. A fresh inventory only establishes current attachments. Bind the
physical identity to the accepted engine and an independently verifiable
volume instance, with evidence retained outside the application-writable
mount. The existing [Docker volume inspection](../../../../crates/cellar-container/controller/docker/engine.rs)
checks the name, driver and labels. That evidence is reproducible after delete
and recreate. A provider that exposes only those checks cannot advertise this
profile. A missing journal, an unmanaged mount, or an unverifiable identity or
writer keeps the binding unavailable. With continuous exclusion and a durable
upload hold, a partial capture can restart from the same quiesced bytes and
operation.

The checkpoint operation first reconciles earlier unresolved provider
mutations for the binding. A failed reconciliation keeps the cut unavailable.
The cell checkpoint stores the provider's checkpoint identity and complete
immutable manifest reference, including its catalog, allocation identity,
digest and length. The selected archive leaf must cover the exact cell version,
commit witness and image that committed that reference. The winner record binds
that leaf and archive cut to the original request digest and its retention root.
Keep that record independently durable and readable after voter or provider disk
loss. A competing publisher or a lost CAS response reads the selected winner.
A later root carrying the same manifest can never replace it. If the provider's
seal reply is lost, query that same checkpoint operation before attempting
publication again.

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
| Intent | The cell owner queries the provider by the original ID. A durable no-entry tombstone excludes delayed provider submission. An absent or lost reply leaves it pending. |
| Write admission closed | The provider verifies the original mount and finishes joining its writers. New mutations and replacement remain fenced. |
| Cut sealed | The provider can resume only the upload of the sealed bytes. It retains its upload hold and returns the same manifest once verified. |
| Cell reference committed | The archive owner verifies the exact manifest and installs archive pins. The provider keeps its upload hold and closed admission. Finish selecting the cut under the original operation. |
| Cut published | The catalog winner and retained archive cut prove the receipt. The provider can release its hold and reopen the fixed scaffold once the current binding claim is verified. |
| Definitively abandoned | A terminal cell decision excludes reference publication under the original ID. Join or fence entered provider work before retiring the upload with the catalog's guarded protocol. Reopening still requires the active binding claim. |

The original deadline limits entry to a new physical capture. A caller can time
out or cancel while the provider or archive owner is still completing entered
work. Its retry reads the same operation, and a term change cannot reopen write
admission or restart capture on a different volume. After expiry, only already
entered work and reconciliation may advance the journal. Seal the cell intent
against future publication using the same conditional transition that commits the
manifest reference. The caller reconciles an unknown outcome against that record.
If the reference won, finish publishing its exact cut. If abandonment won,
the provider must still prove that late entry is fenced and entered work has
settled. A provider no-entry tombstone proves only provider entry refusal.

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

Give the checkpoint operation an explicit remote
[`CellGroupArchiveHold`](../../../../crates/cellar/durability/raft/cell_groups/archive/ownership/mod.rs)
before the winner CAS. Acquire it while that cut is the selected archive
head, or allocate the checkpoint's own hold in the CAS that publishes the
cut. Persist the hold allocation intent under the checkpoint operation so
a lost response reconciles the same hold. If the archive head advanced before
the hold could commit, reconcile the original intent before selecting a
candidate. A replacement candidate must prove the exact committed cell leaf
under the existing barrier and obtain its own hold before the winner CAS.
Collection reads the registry's root set after the ordinary archive publisher
advances its head and releases its own hold. Keep the checkpoint hold while
winner selection is unknown. Release a losing candidate only after a durable
decision excludes its selection. The winning hold stays with the checkpoint
receipt until retirement closes admission to new restores and every entered
restore has settled.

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
fenced until publication settles. The cell resumes ordinary work after the
winning catalog record is durable and the current owner rechecks the binding.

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
Reject a selected cut that loses S3-acknowledged effects in the recovery horizon
unless the operator explicitly authorizes that older rollback. The selected cut
determines which cell and provider receipts survive. Record unresolved original
effects as recovery debt for reconciliation under their original identities.
The new history cannot use missing old receipts to replay a provider operation.

### Changing provider identity

The existing [`recover_history`](../../../../crates/cellar/application/container_controller/mod.rs)
revokes the old incarnation in its original controller journal. Its recovery
credential authorizes that transition. The deployment's infrastructure fence
must also prove that the original execution can never resume, even if an old
controller, engine or voter is restarted. A new controller cannot supply that
proof by inspecting its own empty inventory.

The [`provider_binding` declaration](../../../../crates/cellar/application/consensus/class.rs)
binds the controller configuration into the namespace schema. When the
destination identity differs, recovery must durably admit the exact source and
destination provider declarations and schemas under the selected replacement
history. Bind that decision to the original restore request, archive cut and
independent fence. The destination verifies it before staging the volume. It
serves only after its fresh binding and schema are committed. The current
controller API cannot replace a provider identity in place. A deployment that
lacks the recovery admission or old-host evidence refuses the replacement.

### Installing the selected cut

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

Before creating the replacement mount, reserve its instance under the original
restore request in the destination journal. A lost create reply must reconcile
that reservation by attested instance identity. An absent lookup or a matching
name alone cannot authorize a second mount. Once identified, retries continue
that same isolated mount and verify its complete file set and profile before
install. Snapshot pins remain in force until the destination install is durable
or the controller fences and disposes of the isolated mount. Verify the files
and metadata and sync them and their containing directories to the destination
volume. Record the mount identity and verified manifest in the provider journal
before committing the replacement binding. On restart, reopen the same isolated
mount and verify its identity and durable install record before admitting writes.
A lost install reply leaves the mount isolated until reconciliation proves that
the binding and provider journal agree. The replacement must reassert the old-host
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
- Hold an already admitted same-cell callback after a storage checkpoint.
  Verify the volume capture barrier settles the callback before taking the cut,
  preserves the exact cell image while the archive publishes, and allows other
  cells to commit.
- Inject lost replies and crash after each of the physical seal, first object
  upload, manifest addition, cell reference and archive publication. Replay
  the original checkpoint identity, and verify exactly one selected manifest.
- Crash immediately after fencing new writes. Verify that a retained
  controller resumes the quiesced operation with write admission still closed.
  Repeat with the journal removed and with an unmanaged writer and verify that
  the binding stays unavailable. Attempt an attachment while the controller is
  offline and remove it before restart. Resume only if the provider can prove
  that attachment was fenced throughout the outage.
- Expire the caller and transfer the cell term after the physical cut seals.
  Verify the successor only reconciles the original operation and the provider
  cannot reopen writes until it verifies the published cut and current binding.
- Interrupt the transfer of the retention hold after each owner records its
  proof. Advance the ordinary archive head and release its predecessor hold
  while the checkpoint winner CAS response is lost. Run archive and payload
  collection before retrying. Verify that lookup returns the original cut and
  the cut restores every chunk. Collect an abandoned upload after proving its
  reference cannot commit.
- Race a delayed cell reference publication against abandonment under the
  original operation ID. The winning cell decision controls publication and
  provider hold release, including when its reply is lost.
- Restore an older retained cut after replacing and deleting newer volumes.
  Verify original bytes, metadata and operation receipts. Inject missing and
  corrupt objects and an unconfirmed old-host fence. Verify that the
  replacement writes fresh provider-managed files and refuses unsupported
  entries before publication.
- After a checkpoint, reopen writes and publish a later cell cut carrying the
  same manifest reference. Substitute that later cut for the one named in the
  checkpoint receipt. Restore must refuse before creating a replacement mount.
  Lose the original catalog selection reply and verify checkpoint lookup
  returns the original cut.
- Nominate a different controller, altered class schema or mount profile under
  the original restore ID. Verify that a valid checkpoint and an operator
  credential alone cannot admit that destination. After a verified replacement,
  restart the old controller and submit an old claim with a higher sequence.
  The old claim must still refuse before provider work.
- Lose the replacement install reply. Verify the isolated mount only opens
  after replay of the original install and corroborating fresh binding state.
  Also lose the earlier volume create reply and verify that replay produces
  exactly one attested mount instance.
- Kill the replacement provider on each side of its durable install record.
  Reopen from the retained disk and verify that every reported file and its
  metadata survive. Recreate a mount under the same Docker name and labels
  and verify that the stale install record cannot authorize it.
- With independent provider and RF3 voters, erase the original voter and
  provider volumes, restore from RustFS, and verify public `read_file`,
  a newly acknowledged `write_file`, and a joined stop in both image modes.
