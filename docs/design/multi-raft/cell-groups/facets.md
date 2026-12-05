<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Facet images on shared groups

The image layer covers separate child databases for registered shared-group
commands and committed queries. The activation and lifecycle work for
[`Context::facets` in case 12](primitive-acceptance-cases.md#12-primitives_stateless_bindings_and_ephemeral_resources)
is still pending.

Fleet facets use separate SQLite databases, have nested names and own their
activation lifecycle. The shared-group command selects one durable cell image
before it enters. The selected image must cover each reachable facet database
and its generation. A directory of local databases beside the cell image
would leave archives, movement and cold recovery unable to verify that closure.

## Image layout

The primary SQLite image contains a protected directory of serialized,
standalone child databases. A key holds the complete parent-relative path as
length-delimited UTF-8 segments, with a maximum of three segments of 256 bytes
each. One durable allocator in the parent image assigns each new child a
generation. Deletion preserves the allocator so a recreated name receives a
new generation.

The materialized image digest and the immutable extent root both commit to
the directory and child bytes through the parent SQLite pages. Each directory
row also binds the exact path, generation and image bytes to a digest. Apply
and recovery check the directory, ancestor closure and child SQLite health
before publishing the image. The directory allows 64 children, 1 MiB per
child and 8 MiB of child images per parent, within the existing parent image
and command limits.

## Mutation and custody

Registered commands use `CommandTransaction::with_facet_database` to work on
a private child connection. A successful callback updates the directory in
the open parent transaction. `delete_facet_subtree` stages a subtree deletion
in the same transaction. The parent transaction commits child changes,
primary changes and the invocation receipt through one Raft data entry.
`QueryContext::read_facet_database` reads the exact child generation from the
same pinned committed image as the parent query.

The ordinary facet API also needs factory admission by deployment schema and
its existing activation, abort and deletion semantics.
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

Snapshot transfer and archive recovery carry the child set in the exact
parent image. A fresh-incarnation import checks the copied parent and child
closure before publishing the recovery seed. Retained parent pins also retain
their child bytes after a later deletion.

1. Qualify the image layer's atomic primary/child mutations and tombstones in
   both image modes, including fresh recovery from the selected archive.
2. Enable parent-owned facet invocation and lifecycle through the ordinary
   Rust APIs. Exercise nested names, repeated factory calls, abort, concurrent
   delete, delete/recreate, fenced old handles and deployment changes.
3. Run those workloads on independent RF3 voters under both durability minima.
   Inject loss during child mutation, move and park the parent, corrupt one
   archived member, and restore a prior child generation from RustFS with all
   original voters erased. Compare child bytes and canonical receipts with an
   independent ledger before serving again.
