<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Extent root registry

Record in object storage which immutable extent roots are still in use, so that a
collector can tell live data from garbage.

[Recovery design](../../../../../../docs/design/multi-raft/recovery.md) · [Parent archive](../mod.rs) · [Tests](../../../../tests/support/raft_rooted_retention.rs)

This is a verification component of the single-cell archive. No host creates a
registry, and no collector reads one. Shared groups use their own
[archive ownership](../../cell_groups/archive/ownership/mod.rs).

```mermaid
stateDiagram-v2
    state "Reserved generation" as Reserved
    state "Referenced root" as Referenced
    state "Unprotected" as Gone
    [*] --> Reserved: commit a reserve intent
    Reserved --> Referenced: commit a bind intent
    Reserved --> Gone: abort
    Referenced --> Referenced: clone, select
    Referenced --> Gone: last reference released, root not selected
```

## Allocate in two steps

Prepare an intent, save it, then commit it:

```rust
let intent = registry.prepare_reserve([7; 32], None).await?;
let saved_intent = serde_json::to_vec(&intent)?; // Store this before the commit.
let RootAllocation::Reservation(ticket) = registry.commit(&intent).await? else {
    bail!("expected reservation");
};
// Upload and verify the extents, then bind their descriptor the same way.
let root = RootDescriptor::new(ticket, digest, metadata_bytes)?;
let intent = registry.prepare_bind(ticket, root, None).await?;
```

Preparing reads metadata and protects nothing. Only a committed intent does.

## Invariants

| Rule | Reason |
| --- | --- |
| Save the registry ID and the full intent before `commit` | They are the only way to reconcile a lost response |
| After `Unconfirmed` or a restart, commit the same intent again | It returns the live result. An expired intent refuses, so nothing is allocated twice |
| Reserve before uploading, and verify bytes before binding | A reservation protects the upload and its parent root. The registry never checks data |
| Release only after the owner durably retired every use | Dropping a handle releases nothing |
| Never expire an unknown owner by age | Its readers may still hold the root |
| Never reuse a generation | A delayed delete could remove newer data |
| Refuse a missing or corrupt registry | Recreating it would reset the revision counter |

`protection()` returns a mark input, not permission to delete. A collector must
verify every listed descriptor, expand its dependencies, keep pending generations,
and skip generations newer than the reported revision.

A reference proves ownership of an address. It does not prove the data, a log
position, voting rights or an acknowledgment.

## Module map

| File | Owns |
| --- | --- |
| [mod.rs](mod.rs) | Registry identity, conditional updates, release, selection and protection |
| [intent.rs](intent.rs) | Intents, and how a commit turns one into an allocation |
| [state.rs](state.rs) | The stored state, its limits and its transitions |

## Test a change

```sh
cargo nextest run --locked -p cellar-main --test native_raft_rooted --test-threads=1
```
