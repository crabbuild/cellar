<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Facet images on shared groups

Purpose: Define compound cell images, execution ownership and recovery for nested facet databases.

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
generation stores its factory name, startup identity and encoded props with a
digest that binds all three to the registered factory schema. Existing
digest-only children acquire the values when next opened with matching startup.
The current parent activation owns the in-memory child instances and their
handles. A new leader reconstructs instances through the same admitted
factory and must match the persisted startup binding.

The parent polls Fetch and RPC callbacks under its original
deadline. One active child branch may descend through three levels. Each
child has a separate private SQLite connection and a parent savepoint that
covers its subtree's writes. A failed child discards its private copy and
rolls back staged descendant changes. The parent can observe the error and
continue within the same command. `abort` retires the runtime subtree while
keeping its durable images. `delete` stages the subtree tombstone in the
parent transaction and refuses while that subtree has an active call.

Child SQL, KV and synchronous storage transactions use the child database.
Fetch consumes owned request streams before entering the child savepoint.
The child drains response streams inside its savepoint before returning. Both
directions share the invocation's original deadline and result byte bound.
Stream failure rolls back the child and its descendants. A local RPC lease
stays usable within the original parent invocation and is revoked when that
invocation ends or the child retires. The shared network RPC receipt still
requires an owned, serializable value.

Declare `durable_callbacks` on the parent to enable child alarms. The child
stages alarm edits in its private SQL transaction. The parent stores the
installation, exact child generation and original durability minimum beside
the child image. The Raft scheduler discovers the earliest alarm from the
image, proves its claim, and reopens the child with the saved factory identity
and props. Deleting a subtree removes its pending alarms in the same
transaction. Aborting an activation preserves the alarms. A replacement alarm
has its own installation identity, so completing an older claim leaves the
replacement in place.

`Storage::sync()` inside an existing facet can prove a child-only
checkpoint under the original invocation ID, deadline and durability minimum.
The parent writer must be clean since the start of its current transaction.
The checkpoint commits the exact child generation and its alarm edit with an
unfinished parent receipt. Later failure leaves this checkpoint durable and
rolls back later child and parent writes. Initial creation, open storage
transactions and pending stream producers still join the parent transaction.
To prove the entire image, call parent
`Storage::sync()` after the facet returns. An interrupted parent follows the
same [receipt and settlement contract](unfinished-invocations.md).

## JavaScript and Python cells

The user decided on 2026-12-06 that JavaScript and Python cells get facets
rather than a typed refusal. Language facets reuse the native manager above;
the adapters add a declaration, three guest operations and a facade.

- **Declaration.** `Source::shared_facet(parent, child, schema_digest)` lets a
  shared class open a registered class as a facet. The child registers only a
  fetch handler and is not itself shared, so it has no namespace, alarms,
  sessions, filesystem or typed RPC. `cellar-guest` turns each declaration
  into `RaftClass::facet_class`, with a digest that binds the runtime, bridge
  format, child class name and schema digest into the parent's deployment
  contract. The adapter's ordinary cell factory constructs the child from its
  facet identity.
- **Operations.** `facet.get` validates the name, class, optional literal id
  and optional object props, then calls `Facets::get` with a startup callback
  that resolves `exported_cell_class` and applies the props. It returns an
  invocation-scoped handle, at most 64 per invocation. `facet.fetch` sends a
  buffered request through the handle's native `Facet::fetch`. `facet.abort`
  and `facet.delete` call the native lifecycle by name. All four are
  mutations. A handle opened before an abort or delete refuses with
  `FacetAborted`, as a native stub does. A Fleet language cell refuses every
  facet operation with `UnsupportedCapability`.
- **Child turns.** An adapter binds each operation to its invocation through
  `Context::invocation_authority`, which captures the command's dispatch
  permit. A child runs inside its parent's poll and cannot capture one, so
  for a facet authority the check instead requires the polled child of that
  invocation, the parent's current fence and its unexpired original
  deadline. A child's RPC budget inherits that deadline. Neither path grants
  the child a dispatch permit.
- **Facades.** JavaScript exposes `ctx.facets.get(name, startup)`,
  `abort(name, reason)` and `delete(name)`, and Python exposes the same through
  `ctx.facets`. `startup` is `{class, id?, props?}` or a function returning
  one. The facade opens the child on the first fetch, so `get` needs no await.
- **Not offered.** Language children do not receive untyped facet RPC, child
  alarms, `Storage::sync()` checkpoints or streamed facet responses. Those
  remain native-only until a guest contract is designed.

`crates/cellar-javascript/tests/shared_facets.rs` and
`crates/cellar-python/tests/shared_facets.rs` exercise nested children,
rollback of a failed child, abort with a stale handle, delete and recreate,
an undeclared class and a leader move on native RF3 voters, through the
[shared facet scenario](../../../../crates/cellar-javascript/tests/support/shared_facets.rs).
These in-process runs do not qualify the acceptance steps below.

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
