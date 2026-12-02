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

Keep ephemeral volumes as the default. Add an explicit policy for checkpointed
volumes at deployment registration, bound to the provider identity, class
schema and mount set. For that policy, an operator requests a checkpoint at a
specific cell history and binding generation. The operator receives the exact
cell archive cut and volume manifest together once both are durable. Writes
after the selected cut belong to a later checkpoint. A deployment that needs
per-write durable volume acknowledgements needs a provider with that contract.

Use an independently durable manifest over immutable chunks, following the
[payload closure rules](payload-storage.md). The manifest binds the cluster,
namespace, cell incarnation, binding, generation, original create request,
resource identity and volume layout. It records lengths, digests and metadata
for a declared file set, together with the provider's checkpoint identity and
fence proof. Mounts, file types and permission bits outside the supported
profile cause checkpoint creation to refuse. Bound the count and total bytes
before publishing the manifest. Restoring a name validates its path and
parent type relative to the new volume.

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
   manifest under the original checkpoint operation before releasing the
   physical hold. A lost response reconciles that operation. An incomplete
   transfer retains its upload root and remains unselectable.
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

The checkpoint operation first reconciles earlier unresolved provider
mutations for the binding. A failed reconciliation keeps the cut unavailable.
The cell checkpoint stores the exact immutable manifest digest and length
alongside the provider's checkpoint identity. The selected archive cut must
contain that reference. Reading a newer manifest for the same volume name or
generation cannot authorize recovery. If the run is lost after the provider
seals its manifest, the owner queries that same checkpoint operation before
attempting publication again.

### Transferring the retention hold

The provider records the checkpoint operation and its upload hold before the
first chunk is written. The hold covers the sealed manifest and all referenced
chunks until the provider receives proof that the exact cell archive cut
retains them. A Quorum-committed reference alone cannot release the hold. A
lost proof response leaves the hold in place and is recovered by reading the
same archive cut and verifying its manifest reference. The provider releases an
abandoned hold only after the cell owner proves that publication cannot still
commit and that no retained cut references its manifest.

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
Pin every required volume manifest in that exact set. Independently fence the
old execution lineages and old provider hosts before admitting a replacement.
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
- Interrupt the transfer of the retention hold after each owner records its
  proof. Run collection before retrying and verify that the selected cut still
  restores every chunk. Collect an abandoned upload after proving its reference
  cannot commit.
- Restore an older retained cut after replacing and deleting newer volumes.
  Verify original bytes, metadata and operation receipts. Inject missing and
  corrupt objects and an unconfirmed old-host fence.
- With independent provider and RF3 voters, erase the original voter and
  provider volumes, restore from RustFS, and verify public `read_file`,
  a newly acknowledged `write_file`, and a joined stop in both image modes.
