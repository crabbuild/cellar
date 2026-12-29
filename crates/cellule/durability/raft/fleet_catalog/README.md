<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Fleet catalog

The fleet catalog records the nodes, groups and placement of one Raft fleet, and decides
which change may start next. This page is for contributors.

[Operate a fleet](../../../../../docs/design/multi-raft/fleet-operations.md) · [Namespaces](namespaces/README.md) · [Imports](imports/README.md) · [Raft component](../README.md)

It is a small database in object storage. Each commit writes immutable pages, then
replaces one root object on the condition that nobody else did so first.

```text
raft/<cluster>/fleet/
├── pin                 which fleet this is, written once
├── head                the root: revision, indexes, journal, disruption slot
├── requests/<id>       the exact body of every request
└── objects/<hash>      immutable pages of the indexes and the journal
```

**Only the new root admits a change.** Pages from a failed commit mean nothing.

The genesis pin fixes the [gossip partition count](../../../../../docs/design/multi-raft/discovery-scale.md#choose-the-gossip-partitions).
The catalog checks every head against this count. Discovery partitions
do not constrain replica placement or grant membership.

[Pending reservations](reservations.rs) live outside Nodes. Rooted claims
protect them across all partitions until cancellation or admission. The
Nodes table retains every admitted identity. A storage engine belongs to one
node, whether pinned at registration or on first boot. The
[discovery index](discovery_index.rs) permanently binds each published leaf
fingerprint to its first node. A signed renewal checks this claim by key.

Topology and trust use the current roster. Only a terminal removal publishes
a smaller roster, the final node record and permanent node, disk and engine
claims together. Inventory and recovery can still request a retired owner by ID. See
[retired nodes](retired_nodes.rs) and [replacement](../../../../../docs/design/multi-raft/discovery-scale.md#replace-a-retired-host).

## Commit a change

Every change carries an identity, so an unknown result can be settled later:

```rust
use cellule::raft::hosting::FleetRequestIdentity;
use cellule::raft::verification::FleetCatalog;

let catalog = FleetCatalog::new(&domain, bucket, cluster, incarnation, "coordination/")?;
catalog.initialize(timeout).await?;

let root = catalog.read(timeout).await?;
let request = FleetRequestIdentity {
    id: request_id,
    operation: operation_id,
    principal: "operator".into(),
    expected_revision: root.revision(),
};
let commit = catalog
    .declare_namespace(&root, &request, &namespace, "Counter", timeout)
    .await?;
```

Save the request before you send it. Then act on the error:

| `FleetCatalogError` | Meaning | What to do |
| --- | --- | --- |
| `Unconfirmed`, `Storage` | The result is unknown | Read the root and repeat the **same** request. The journal finds the first one |
| `Conflict` | The root moved, or the records disagree | Read again, decide again, and use a new request ID |
| `PayloadConflict` | This ID already has another body | Fix the caller. Never reuse an ID |
| `Overloaded` | This adapter is busy with its one call | Try again later. Nothing queues |
| `DisruptionInProgress` | Another operation holds the only slot | Finish or cancel that operation |
| `InventoryIncomplete` | Some group could not be accounted for | Find it. Never treat it as empty |
| `MissingRoot` | The pin exists but the root is gone | Stop. A root is never created twice |

## From intent to a Raft vote

The catalog cannot change a group. It issues a permit, and the group consumes the permit
in its own log.

```mermaid
sequenceDiagram
    participant C as Controller
    participant F as Fleet catalog
    participant G as Raft group
    C->>F: Reserve a move at revision N
    F->>F: Check nodes, capacity and placement, then replace the root
    F-->>C: Permit for one membership change
    C->>G: Configuration change with the permit
    G->>G: Commit it and consume its sequence number
    C->>G: Fresh quorum read, and physical state of each owner
    C->>F: Complete with that proof
    Note over F: Releases the reservation
```

A permit has no expiry. To cancel an unused one, the group commits a fence that consumes
its sequence number, so a delayed copy can never apply.

## Rules to keep

| Rule | Reason |
| --- | --- |
| No client write reads the catalog | A slow object store must not slow or fail writes |
| An unknown result keeps its reservation and its capacity charge | The process or the disk space may still be in use |
| A timeout, a missed heartbeat or a failed call proves nothing | The other side may still be working |
| A stored receipt never counts as a fresh proof | It only tells you what was true when it was written |
| Names, group IDs, births and receipts are permanent | A late writer must not find its old ID free |
| A missing or damaged page is an error, never an empty set | A group could be lost without notice |
| No decision lists objects | Every record is reached from the root |
| Capacity approval names one boot of one process | A restarted host may have changed |
| Planned stops, removals and repairs share one slot | Two nodes down can cost a group its quorum |

A format change needs a new fleet, new namespaces and new engine directories. Do not add
a compatibility reader.

## Choose how replicas are separated

`initialize` places the three voters of a group on three physical hosts. For development
on one machine, allow three nodes on the same host:

```rust
use cellule::raft::hosting::FleetReplicaSeparation;

catalog
    .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, timeout)
    .await?;
```

The choice is permanent. `Nodes` gives no protection when that host fails.

## Module map

| Concern | Modules |
| --- | --- |
| Root, pages and journal | [`mod.rs`](mod.rs), [`records.rs`](records.rs), [`index.rs`](index.rs) |
| Nodes, boots and capacity | [`nodes.rs`](nodes.rs), [`boots.rs`](boots.rs), [`capacity.rs`](capacity.rs) |
| Namespaces and group births | [`namespaces/`](namespaces/mod.rs), [`histories.rs`](histories.rs), [`imports/`](imports/mod.rs) |
| Permits and placement | [`permits.rs`](permits.rs), [`placement.rs`](placement.rs), [`partition_placement.rs`](partition_placement.rs) |
| Reservations, moves and rebalancing | [`resources/`](resources/mod.rs) |
| Node removal | [`disruption.rs`](disruption.rs), [`evacuation.rs`](evacuation.rs), [`finalization/`](finalization/mod.rs), [`archive_replay.rs`](archive_replay.rs) |
| Automatic scale-in | [`scale_in.rs`](scale_in.rs) |
| Maintenance | [`maintenance/`](maintenance/mod.rs) |
| Failed nodes | [`isolation.rs`](isolation.rs), [`failure_recovery.rs`](failure_recovery.rs), [`resources/repair/`](resources/repair/mod.rs), [`docker_isolation/`](docker_isolation/mod.rs) |
| Splits, merges and parking | [`managed_transitions.rs`](managed_transitions.rs), [`managed_partition_work.rs`](managed_partition_work.rs), [`managed_park.rs`](managed_park.rs) |
| Groups without a quorum | [`managed_recovery_intent.rs`](managed_recovery_intent.rs) and its `managed_recovery_*` siblings |
| Work on another node | [`execution.rs`](execution.rs), [`resources/execution/`](resources/execution/mod.rs) |
| Read-only views for operators | [`topology_view.rs`](topology_view.rs) |

Pure placement decisions live in [`cellule-logic`](../../../../cellule-logic/raft_fleet/topology/mod.rs).
The management API reaches this component through
[`fleet/management/raft`](../../../fleet/management/raft/mod.rs).

## Test it

```sh
cargo nextest run --locked -p cellule --test-threads=1 \
  --test native_raft_fleet_catalog --test native_raft_fleet_permits
```

| Target | What it checks |
| --- | --- |
| [`native_raft_fleet_catalog`](../../../tests/native_raft_fleet_catalog.rs) | Concurrent commits, lost replies, damaged records and missing roots |
| [`native_raft_fleet_enrollment`](../../../tests/native_raft_fleet_enrollment.rs) | One winner for each group birth |
| [`native_raft_fleet_permits`](../../../tests/native_raft_fleet_permits.rs) | Delayed, cancelled and recovered permits |
| [`native_raft_fleet_operator`](../../../tests/native_raft_fleet_operator.rs) | CLI receipts, exit codes and waits |
| [`native_cell_groups_managed`](../../../tests/native_cell_groups_managed.rs) | Moves, removal, maintenance, splits and merges on real groups |

Add a lost-reply case for every new step: fail the response after the root was replaced,
open a new adapter, and repeat the same request.
