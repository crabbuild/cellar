<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Namespace imports

An import brings the groups of an existing namespace under the control of a fleet. Client
writes continue while it runs.

[Fleet catalog](../README.md) · [Namespaces](../namespaces/README.md) · [Cell groups](../../../../../../docs/design/multi-raft/cell-groups.md)

You need one only for a namespace that was created without a fleet. For a new namespace,
use [provisioning](../namespaces/README.md#create-a-namespace).

```mermaid
stateDiagram-v2
    [*] --> Preparing: freeze, then begin
    Preparing --> Inventory: claim the namespace
    Inventory --> Coverage: every group is recorded
    Coverage --> Handoff: every live group has proved its quorum
    Handoff --> Complete: the fleet owns new births
```

## Run an import

Freeze the namespace first. It stops new groups, splits and merges, and fixes the set
that the import must cover. Then advance in small steps:

```rust
let frozen = directory.freeze_group_births(operation).await?;
let root = catalog.read(timeout).await?;
catalog
    .begin_namespace_import(&root, &request, &directory, &frozen, timeout)
    .await?;

loop {
    let root = catalog.read(timeout).await?;
    let import = catalog.namespace_import(&root, &directory, timeout).await?;
    if import.phase() == FleetImportPhase::Complete {
        break;
    }
    let request = FleetRequestIdentity {
        id: new_request_id(), // save it before the call
        expected_revision: root.revision(),
        ..request.clone()
    };
    // In Coverage, `proof` is a fresh quorum observation of the next live group.
    catalog
        .advance_namespace_import(&root, &request, &directory, proof.as_ref(), timeout)
        .await?;
}
```

`next_namespace_import_birth` names the group that the next step needs. Every request
carries the operation ID of the freeze.

| Phase | One step |
| --- | --- |
| `Preparing` | Claims the namespace. A second fleet loses |
| `Inventory` | Records one group, or cancels a birth that was never selected |
| `Coverage` | Checks one live group: three enrolled voters and no repair in progress |
| `Handoff` | Checks the whole set again, then gives new births to the fleet |

## Rules to keep

- **Progress lives in the fleet root.** Never accept a list or a cursor from the caller.
- **After a lost reply, call `retry_namespace_import_request`** with the same request. It
  replays the stored one, with the original observation.
- **A group without a quorum blocks the import.** A timeout never cancels it.
- **`set_namespace_import_stopped` pauses and resumes.** It releases nothing, and the
  namespace stays frozen. After `Handoff` starts, the import must finish.
- **An import never recreates a group.** A missing disk stays missing.
- **`Complete` is not a health check.** It proves neither current quorums nor archives.

## Module map

| Concern | Source |
| --- | --- |
| Phases, stop and retry | [`mod.rs`](mod.rs) |
| Recording each group | [`inventory.rs`](inventory.rs) |
| Quorum checks and the final pass | [`coverage.rs`](coverage.rs) |
| Stored record | [`records.rs`](records.rs) |
| Freezing a namespace | [`directory/import.rs`](../../cell_groups/directory/import.rs) |

```sh
cargo nextest run --locked -p cellar-main --test native_cell_groups_catalog --test-threads=1
```
