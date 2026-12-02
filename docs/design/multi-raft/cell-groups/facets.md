<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Facet images on shared groups

Status: proposed for [case 12](primitive-acceptance-cases.md#12-primitives_stateless_bindings_and_ephemeral_resources).
`Context::facets` still requires the Fleet activation path. Shared groups can
enable it once this storage and execution contract has been reviewed and
qualified.

Fleet facets use separate SQLite databases, have nested names and own their
activation lifecycle. The shared-group command selects one durable cell image
before it enters. The selected image must cover each reachable facet database
and its generation. A directory of local databases beside the cell image
would leave archives, movement and cold recovery unable to verify that closure.

## Image layout

Use a compound cell root with one primary SQLite image and an authenticated
ordered map of child SQLite roots. A child key is the complete parent-relative
facet path, with a durable generation from its parent. Keep nested names as
canonical length-delimited UTF-8 segments and enforce the existing depth and
name bounds. Give a deleted and recreated name a new generation. Bind each
member's schema, SQLite position and content digest to the exact parent cell
history. The cell's deployment schema commits to its allowed facet factories
and child schemas. A dynamic factory can serve a child only when its selected
identity resolves from that admitted deployment.

For materialized images, store all component SQLite bytes under the compound
root. For extent images, store each component as a normal immutable SQLite
extent root. Include the path map and all component roots in the cell root's
digest in both modes. Place the exact child set in snapshots, transfers,
archive verification and recovery. A parent query, child query and operator
inspection then select a coherent cut from the same group barrier.

## Mutation and custody

One parent cell owns the private writer for its entire facet tree. A new
facet name or generation starts in that writer. Execute child SQL against
private copies under the parent's current incarnation, group/term and deadline.
Collect all changed child LTX deltas and tombstones together with the primary
delta and the original invocation receipt. Publish them as one data entry
from the original compound root to the resulting compound root. Apply must
verify every input, materialize every changed member and publish the new root
only when the entire entry is ready. Discard private copies on a refused or
aborted mutation. SQLite WAL transactions across separate database files alone
cannot provide the required one-entry durability boundary.

Keep the existing facet API's activation, abort and deletion semantics.
`abort` retires live child handles and drains their owned work while keeping
the durable child image. `delete` additionally commits the subtree tombstone.
A replacement generation waits for that barrier. On leadership or deployment
change, invalidate old handles and join child continuations before a new owner
can execute against their images. Admission bounds cover total staged bytes,
children, SQLite workspaces, readers and effect owners per parent and group.
Child code inherits the parent authority limits and cannot mutate a different
cell under this writer.

Child callbacks and asynchronous work need stable identities under the parent.
An interrupted invocation follows the
[same receipt and settlement contract](unfinished-invocations.md). For timers
or other due work, project the child path and generation into the parent effect
summary. On discovery the current parent owner checks that generation before
invoking the child. A retired child's work cannot reach a recreated name.

## Movement, recovery and acceptance

Retain the compound root during split, merge, park and wake. Pin every child
reachable from retained roots, active readers and accepted transfer/recovery
operations. After zero-quorum restore, bind every child to the fresh parent
incarnation and prove complete archive closure before activation. A missing
or corrupt child prevents admission of the affected cell. Garbage collection
follows the roots instead of the current list of live facet names.

1. Add the compound image codec, bounded apply and complete archive verifier.
   Qualify atomic primary/child mutations and tombstones in both image modes.
2. Enable parent-owned facet invocation and lifecycle through the ordinary
   Rust APIs. Exercise nested names, repeated factory calls, abort, concurrent
   delete, delete/recreate, fenced old handles and deployment changes.
3. Run those workloads on independent RF3 voters under both durability minima.
   Inject loss during child mutation, move and park the parent, corrupt one
   archived member, and restore a prior child generation from RustFS with all
   original voters erased. Compare child bytes and canonical receipts with an
   independent ledger before serving again.
