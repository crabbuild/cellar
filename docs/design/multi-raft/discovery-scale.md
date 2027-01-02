<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Discovery at tens of thousands of nodes

Purpose: Locate verified services across a growing fleet without making every observer maintain a live session or gossip record for every registration.

Status: **Experimental** · [Foca](gossip-discovery.md) · [Service listeners](service-listeners.md) · [Placement](fleet-scale.md)

Target 1,000 live owners for quorum qualification. Larger populations
remain optional stress tests. Size deployments by measured memory,
network, catalog and recovery budgets.
Replica count, group density and voting rights are separate decisions.

## Current boundary

The [catalog](../../../crates/cellule/durability/raft/fleet_catalog/nodes.rs)
allows 1,024 managed enrollments. Each partition can also host 512
[service-only bindings](service-listeners.md) backed by reserved identities.
A [terminal removal](../../../crates/cellule/durability/raft/fleet_catalog/retired_nodes.rs)
frees a slot and retains the old node, disk and engine claims.

Each [owner](../../../crates/cellule/durability/raft/discovery/service.rs)
tracks only its own gossip partition. The independent trust reader still
holds the entire managed roster. A single partition requires 999,000
directed observations for full coverage at 1,000 owners and would require
2,499,950,000 at 50,000.

## Choose the gossip partitions

Set a nonzero partition count at [catalog creation](../../../crates/cellule/durability/raft/fleet_catalog/mod.rs).
The default is one. A later initializer must match the original count.

```rust
let cut = catalog.initialize_with_discovery_partitions(
    FleetReplicaSeparation::PhysicalHosts,
    std::num::NonZeroU16::new(7).unwrap(),
    timeout,
).await?;
let partition = cut.discovery_partition(node_id);
```

The [assignment](../../../crates/cellule/durability/raft/fleet_catalog/discovery_index.rs)
uses the first eight SHA-256 bytes of the node ID as a big-endian integer
modulo the pinned count. Check the distribution of proposed IDs before
enrollment. Adding, removing or rotating other nodes never moves a member.
There is no online repartitioning.

Foca exchanges stay local. Voters replicate across partitions through
the verified Raft directory. A partition's only managed host can
[retire old roots](discovery-operations.md#replace-the-fleet-trust-roots)
without peer traffic after the issuer barriers. A silent managed peer can stall rotation.

The [seed index](../../../crates/cellule/durability/raft/discovery/seeds.rs)
selects up to three local peers. A changed generation reenters the
missing set. Each selection resolves the current verified binding.

The [verified discovery index](../../../crates/cellule/durability/raft/fleet_catalog/discovery_index.rs)
shares unchanged buckets between local snapshots. A signed replacement
copies one bucket. A receiver that skipped revisions checks every changed
bucket against its own prior view. The catalog still serializes admission
and publication across all partitions.

## Stage identities before managed admission

A provisioner can [reserve a node](../../../crates/cellule/durability/raft/fleet_catalog/reservations.rs)
while the managed roster is full. Each partition has an immutable index.
One head update publishes its root and the exclusive node, disk, label
and optional engine claims. Every managed registration and first engine
pin checks these claims. The provisioner must authenticate the workload.

```rust
let staged = catalog.reserve_node(&cut, &reserve, &spec, timeout).await?;
let cut = staged.snapshot;
let pending = catalog.node_reservation(&cut, spec.node, timeout).await?.unwrap();
// Use a fresh request ID with expected_revision equal to cut.revision().
let admitted = catalog.register_reserved_node(&cut, &admit, &pending, timeout).await?;
```

Use `node_reservation_count` on the snapshot and `node_reservation_page`
on the catalog for inventory. A cursor follows one immutable partition.
Retry an ambiguous write with its original request and payload. A receipt
proves the earlier action. Check the latest cut for current eligibility.

- A reservation alone grants no boot, Foca session, capacity or vote.
  Withdraw any service binding before cancellation or managed admission.
- Admission consumes the exact reservation and creates a registered node
  in one commit. A full roster leaves the reservation intact.
- `cancel_node_reservation` releases only a matching pending request.
  Admitted and retired identities retain the normal removal rules.
- Reservations share the head, journal and control revision. Pace bulk
  enrollment during recovery. The API currently serves Rust provisioners.

## Replace a retired host

The permanent Nodes table and the live roster share a root until the first
terminal removal. The same conditional write publishes the removal receipt,
retains the final node record, reserves its identities, drops the discovery
generation and removes the roster entry. Isolation alone releases nothing.

| Action | Certificate claim |
| --- | --- |
| Boot or signed publication | Reserve the leaf fingerprint for that node in the same conditional write |
| Rotation or removal | Keep the reservation. Another node needs a different leaf even for the same DNS name |
| Revocation | Reject the leaf even for its original owner |

For example, a fleet with 1,000 registrations loses a voter. After both
repair and terminal removal it can admit 25 new nodes. Its topology then
has 1,024 slots and its permanent table has 1,025 records. A replacement
needs fresh identities and separate placement approval.

Readers verify disappeared members against the permanent index. Inventory,
scale-in replay and recovery look up historical owners by ID when needed.
Keep using removal receipts to diagnose completed operations. A missing
topology row alone proves neither successful removal nor physical cleanup.

## Separate admission from discovery

A single join operation should expose each durable step and its receipt.
The caller can reconcile an interrupted join by request ID. A seed supplies
a contact address. Only a verified catalog authorizes a boot.

```text
credential and disk proof → permanent identity claims → admitted boot
                                                        │
                                    publish verified address and capabilities
                                                        │
                  local gossip ← discovery partition ← catalog revision
                       │
                 refresh hint → targeted resolution → authenticated service
                                                        │
                                   placement decision → Raft membership change
```

1. Authenticate the joining workload against a configured fleet identity.
   Validate the cluster, fleet, node, disk lineage, physical host, service
   name, protocol and failure domain before admitting any identity.
2. Reserve uniqueness claims and the live registration under one conditional
   catalog decision. Bind the process and generation, sync local lifecycle
   state, then publish the endpoint. Reconcile lost responses before retry.
3. Admit gossip only for a current authorized boot with a distinct pinned
   certificate. Publish readiness separately for each service. An operator
   must be able to see why a registered node cannot yet serve.
4. Verify capacity, recovery state and placement constraints independently.
   Only group-specific learner catch-up and committed membership changes
   create a new voting replica.

## Share hints across durability modes

Managed hosts and service listeners share one catalog. A shared resolver
should key refreshes by fleet incarnation, service and node. Coalesce
duplicate hints and resolve only active dependencies. Return the verified
process, endpoint, protocol and expiry to the caller. A process change
invalidates old connections even when the address stays the same.

| Consumer | Verify after a hint | Independent decision |
| --- | --- | --- |
| Managed Raft | Current catalog boot, pinned storage and published process view | The group determines voters and quorum |
| [Fleet durability](../fleet-durability.md) | Current [node lease](../../../crates/cellule/deployment/fleet.rs), generation and signed peer response | Ownership and installed followers determine who serves and which proofs count |

An ordinary fleet can publish its lease without a Raft catalog. Bind the
discovery credential to that lease generation before accepting packets.
Keep direct reads and periodic reconciliation available with gossip off.
Test address reuse, stale generations, lease expiry and an unreachable
follower during writes. Require the same durability proofs in both runs.

## Partition by stable identity

The [service directory](../../../crates/cellule/durability/raft/fleet_catalog/discovery_services.rs)
stores live publication roots by partition. Managed boots still share a
single roster. Keep the global uniqueness claims for disks, engines,
names and certificate pins after retirement. Release live slots only with
the appropriate removal or fenced replacement receipt.

For example, 50,000 participants across 100 equal partitions give 500
per partition. Real hash assignments vary. Use more partitions if any
would exceed the local limit. With 500 participants each owner tracks 499 peers.
Full local coverage requires 24,950,000 directed observations across the
fleet. Measure remote lookups separately. A popular service or skewed
placement can still overload one partition.

| Operation | Proposed contract |
| --- | --- |
| Join | Choose a partition with headroom. Publish its new root and the ID mapping atomically. Never choose a partition from gossip |
| Local discovery | Run one Foca owner against its verified partition. Seed across failure domains. Bound timers, retained identities, bytes, handshakes and retries per owner |
| Remote demand | Resolve the node ID through the authenticated partition index. Fetch the selected record and verify the current pin and process. Cache only bounded dependencies |
| Remote change | Subscribe to revisions for active dependencies. Coalesce hints by node. Poll authoritative changes independently and invalidate stale sessions even during a gossip outage |
| Split or move | Publish a durable versioned ownership decision. Fence stale advertisements and invalidate old cursors. Maintain targeted lookup during handoff. Never run two authoritative owners for one boot |
| Removal | Keep permanent identity claims in a separate rooted index. Preserve all group, archive, isolation and terminal proof obligations |

For example, a client in partition A can route to a voter in partition B
without joining B. A route miss reads the exact range, resolves its voter
IDs and verifies a live membership response. A down notification can
prioritize verification. It cannot change a route, reclaim a disk or grant
a vote.

Keep the independent trust poll. Bound its work by the local partition
and active remote dependencies. A regional cache can share immutable
objects. It cannot extend a trust deadline, conceal a revocation or authorize
a boot. Bound the work of publishing new roots under concurrent joins.

## Protect recovery during renewals

Every [renewal](../../../crates/cellule/durability/raft/fleet_catalog/discovery_index.rs)
advances the catalog head. The [control revision](../../../crates/cellule/durability/raft/fleet_catalog/records.rs)
survives verified managed publications and service generation increments
alone. New service bindings, withdrawals and trust floor changes advance
both revisions. A control change
during a [detection round](fleet-control.md#decide-when-to-repair) invalidates its samples.

Direct probes and witnesses require the control revision. The controller
rereads the head, checks that revision and every authority field, then
submits a conditional write. Evidence still expires on schedule. Concurrent
publication can still cause a write conflict.

Give each partition its own publication path. A renewal must name the
authorized boot, its admission revision and the preceding generation.
Reject stale publications on read even if their write raced a revocation.

Bind evidence to all three boots, node inventory, trust policy, isolation
state and recovery authority. Comparing the node table alone misses holds
and revocations.

- Run unrelated renewals throughout a witnessed loss. Require timely repair
  with the existing deadlines.
- Repeat with a replaced witness, a revoked target, a new hold and a second
  failure. Each must interrupt new isolation decisions.
- Count invalidated rounds by cause and report the age of the last successful
  probe separately from gossip liveness.

## Qualify the boundaries separately

| Test | Required evidence |
| --- | --- |
| Seed selection | Cover cold ranks, sparse joins, replacement generations and delayed notifications at several population sizes |
| Registration | Admit concurrent joins, reconcile duplicates and interrupted publications, and replace more nodes than the initial spare count without reusing retired identities |
| Partitioned discovery | Exercise real listeners, churn, revocation, partition splits and healing. Measure local convergence and remote lookup success, latency and freshness separately |
| Overload | Measure per-owner memory, handshake CPU, retries, queue depth, catalog traffic and stale trust during mass rejoin. Preserve control progress and targeted fallback |
| Raft durability | Measure repair, archive replay, fencing and fresh voter proofs on storage hosts across independent zones. Keep each group’s durability contract intact |

The [scale runner](../../../tools/multi-raft/discovery_scale.py) distinguishes
index tests from live loopback trials. Use `--quorum-loopback` for the
1,000-owner cases and a mixed fleet of 16 managed owners and 1,024
services across seven partitions. Production qualification needs
independent machines and a real isolation provider. Retain the existing
all-peer checks for the single-partition case.
