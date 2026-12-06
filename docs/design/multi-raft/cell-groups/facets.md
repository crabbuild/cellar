<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Facet images on shared groups

Registered commands, committed queries and native shared-group
[`Context::facets`](primitive-acceptance-cases.md#12-primitives_stateless_bindings_and_ephemeral_resources)
use the same durable child databases.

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

Declare factories on the parent `RaftClass` with `facet_class`. Factory
names and schema digests enter the parent deployment digest. A child
generation durably binds its factory, startup identity and encoded props.
The current parent activation owns the in-memory child instances and their
handles. A new leader reconstructs instances through the same admitted
factory and must match the persisted startup binding.

The parent polls buffered Fetch and RPC callbacks under its original
deadline. One active child branch may descend through three levels. Each
child has a separate private SQLite connection and a parent savepoint that
covers its subtree's writes. A failed child discards its private copy and
rolls back staged descendant changes. The parent can observe the error and
continue within the same command. `abort` retires the runtime subtree while
keeping its durable images. `delete` stages the subtree tombstone in the
parent transaction and refuses while that subtree has an active call.

Child SQL, KV and synchronous storage transactions use the child database.
Independent child checkpoints, scheduled alarms, leased RPC and streamed
Fetch are currently refused. An interrupted parent follows the same
[receipt and settlement contract](unfinished-invocations.md).

## Movement, recovery and acceptance

Snapshot transfer and archive recovery carry the child set in the exact
parent image. A fresh-incarnation import checks the copied parent and child
closure before publishing the recovery seed. Retained parent pins also retain
their child bytes after a later deletion.

1. Qualify the image layer's atomic primary/child mutations and tombstones in
   both image modes, including fresh recovery from the selected archive.
2. Exercise nested native calls, factory admission, rollback, abort and
   delete/recreate on independent RF3 voters under both durability minima.
   Erase the original disks, compare child state and exact receipts from
   RustFS, and verify all three recovered voters again after retained restart.
3. Case 12 also tracks the complete public primitive inventory, cutover and
   other ephemeral adapter regressions.
