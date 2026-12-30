<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Shared discovery for Fleet and Multi-Raft

Purpose: Register workloads automatically and connect callers to verified services as discovery, storage and Raft groups grow independently.

Status: **Proposed** · [Fleet durability](fleet-durability.md) · [Managed Foca](multi-raft/gossip-discovery.md) · [Service listeners](multi-raft/service-listeners.md)

A managed catalog can publish a service, track listener
[availability](multi-raft/service-listeners.md#check-availability-after-a-crash)
and verify an application connection by node ID. Ordinary Fleet reads node leases independently.
This proposal gives both paths a shared resolver and embeds Foca in
the host. Each durability mode retains its own authority.

Use the [discovery contracts](discovery-contracts.md) for the record keys,
state transitions, errors and adapter boundaries. The
[implementation plan](https://github.com/crabbuild/cellar/issues/607)
lists dependencies, test fixtures and release criteria.

## How a caller finds a service

```mermaid
flowchart LR
    F["Embedded Foca"] -->|Local hints| Q["Bounded refresh queue"]
    Q --> R["Resolver"]
    C["Application or host"] -->|Service name or peer ID| R
    R --> A["Service publication and readiness"]
    R --> L["Fleet lease and signed peer proof"]
    R --> B["Managed boot, storage pin and process"]
    A --> V["Verify connection against current authority"]
    L --> V
    B --> V
    V --> C
```

A host owns one Foca instance per local identity, trust scope and assigned
partition. Services and groups on that identity share it. A scope includes
the deployment, fleet incarnation, authority kind and authority identifier.
Keep caches, credentials and queues separate across scopes.

The SDK offers service selection, verified connections and bounded watches.
Host adapters resolve specific storage peers. A service name can select
another ready instance. A request for a particular voter or installed
follower must resolve that exact peer.

| Consumer | Required evidence | Who decides whether a write can complete |
| --- | --- | --- |
| Application | Current publication, readiness, protocol, capability and application identity on the connection | The application and its chosen durability mode |
| Fleet | Unexpired lease, lineage, node, process generation, address and proof against the lease key | Fleet checks installed follower syncs or the existing bucket proof with ownership revalidation |
| Multi-Raft | Authorized boot, pinned storage, current process view and authenticated peer connection | Each group enforces its committed membership and durability proof |

A suspicion can prioritize a direct probe. Only the existing
[recovery controller](multi-raft/fleet-control.md) may act on the required
witness and isolation evidence. A discovery event cannot evict a voter,
grant ownership or acknowledge a write.

## Register a workload automatically

1. Verify a scoped grant for the workload, service names, roles and allowed
   endpoints. Seeds supply contact addresses. Only the configured authority
   can admit a participant.
2. Bind the listeners and preflight credentials. Persist an operation ID,
   payload digest and expected predecessor before requesting admission.
   Reconcile an interrupted operation before publishing a replacement.
3. Fleet binds discovery to the current lease generation and key. Managed
   Raft requires its existing enrollment, boot and process publication.
   A service-only grant confers no storage or placement rights.
4. Publish each service instance as starting. Read back the committed
   binding. Advertise readiness only after the application passes its
   protocol and reachability checks. Targeted resolution works with gossip off.
5. Renew availability with jitter under a bounded grant. On graceful shutdown,
   mark the instance draining, stop new assignments, finish bounded work,
   withdraw the exact boot and join all owned tasks.

Keep separate records for admission, service availability and gossip
generation. A process crash expires availability. Durable identity claims
survive expiry. An old heartbeat cannot restore an expired boot. A defunct
Foca instance may advance its own gossip generation without changing the
storage boot or reopening a withdrawn service.

Store a receipt with each authoritative mutation. Retry a lost response with
the original operation ID and payload. Reject a different payload under the
same ID. A later catalog revision alone cannot prove that a request committed.

## Follow an address through a restart

Suppose an inventory service restarts on its previous address. This fragment
from the [existing replacement test](../../crates/cellule/durability/raft/discovery/service_owner_tests.rs)
shows what the catalog can establish today.

```rust,ignore
let updated = catalog
    .resolve_service(id, TIMEOUT)
    .await?
    .context("current endpoint")?;
ensure!(
    updated.process == service.process
        && updated.address == service.address
        && updated.discovery_certificate == next.advertise.certificate
        && updated.boot.bytes() == req.id
);
```

The [exact-ID resolver](multi-raft/service-listeners.md#resolve-a-dependency)
supports one assignment over separate application TLS. Name selection,
availability leases and pooled connections remain proposed.

1. Resolve a scoped name through a paged index of candidate IDs, or read
   the requested ID directly. Verify current admission, boot, process,
   protocol, capability and availability. Apply locality preferences only
   to eligible instances.
2. Bind a fresh challenge to the authenticated channel and expected service.
   Verify the negotiated protocol, process and readiness. Reject a response
   for another instance at the same address.
3. Check for supersession during the dial before returning the connection.
   Key pools by caller scope, role, instance, boot, process, binding,
   endpoint, protocol and credential epoch.
4. At checkout enforce the earliest applicable lease, grant, trust,
   credential and route deadline. Cancel obsolete dials and invalidate
   old pools on replacement or denial. Keep ownership and group checks
   at the point of use.

Coalesce hints for active dependencies. On a missed watch revision, obtain
a fresh snapshot. Periodic targeted reads and dial failures also trigger
refresh across partitions. One caller deadline covers verification and
fallback. Never replay a mutation whose outcome is unknown.

| Lookup outcome | Caller behavior |
| --- | --- |
| Verified absence | Briefly cache absence for this scope |
| Known service with no ready instances | Wait for a watch update or retry within the caller deadline |
| Incomplete index or authority outage | Report unavailable and avoid negative caching |
| Denial, stale generation or incompatible protocol | Refuse the connection and expose the failed check |

## Scale each population independently

| Population | Resource bound | Example of independent growth |
| --- | --- | --- |
| Discovery participants | Local partition roster, bounded probes and active dependencies | A service-only participant consumes no managed slot |
| Service instances | Paged name index, publication and availability records | A second service on a host shares its Foca instance |
| Storage hosts | Verified active peer set and paged controller inventory | Storage admission authorizes placement evaluation |
| Raft groups | Local replicas, replication load and concurrent movement | A new group on existing hosts creates no new gossip participants |

At 50,000 participants across 256 partitions the mean is about 195.
Size for the largest actual partition and leave headroom for replacement.
Separately, 8,192 groups with three replicas each require 24,576 replica
placements. Neither calculation establishes production capacity.

### Partition frequent updates

Keep permanent identity claims under serialized admission. Bind each grant
to a home partition and a monotonic policy epoch. Use independently
conditional partition roots for frequent publications. An availability
renewal must compare the exact boot and predecessor. A name index may lag
because resolution verifies each selected record.

When admission and publication occupy different keys, verify the admission
epoch around the partition read. Retry on a changed epoch. Reject rows
from an obsolete grant even if a delayed write succeeded. Revocation
overrides overlapping trust bundles. Only updates proven irrelevant to
storage recovery may bypass its control revision.

Share immutable pages by digest and apply changes only to their exact
predecessor. Preserve the original verification time. Give lease renewal,
revocation and Raft control independent budgets. Shed elective joins and
hint work first. A cache hit cannot extend trust or lease deadlines.

### Protect admission during churn

Keep frequent availability updates on separate conditional records or
bounded partition batches. Never rewrite a storage control root for each heartbeat.
A partition writer cannot grant a storage role or clear a denial.

If admission itself saturates, assign each unique claim a canonical owner.
Reserve claims in deterministic order against one durable intent. Prepared
claims exclude competitors. Activate only after every reservation is
confirmed. Reconcile incomplete intents by receipt. Release unused claims
only after an irreversible abort.

Share a verified authority reader within each compatible host scope. At
50,000 independent listeners, a 500 ms interval schedules about 100,000
polls per second before latency and retries. A change feed can reduce reads
but cannot extend proof validity. On gaps, read authority directly or
refuse new routes.

### Move a partition safely

Copy an immutable snapshot and replay deltas. Verify counts and digests.
Fence the old writer at a known sequence before committing a higher routing
epoch. Require the new writer to present that epoch. Use targeted reads
during cutover. Stop migration if exclusive write authority is uncertain.
After cutover, rollback requires a fresh forward migration.

### Protect recovery

Controllers need a complete, revision-consistent inventory even when a host
reads only its active peers. Validate reverse placement indexes against the
authoritative group inventory. Block removal on missing or stale evidence.
Preserve fencing, learner catch-up, committed membership changes and final
archive checks through a controller handoff.

Before raising storage capacity, check authorization, transport, inspection,
placement, recovery and management for fixed roster assumptions. Budget
spare capacity and learner copies by node and zone. Test a second failure
during movement and refuse unsafe transitions after loss of quorum.

## Limits and operations

The [current catalog](multi-raft/discovery-scale.md) allows 1,024 managed
slots and 512 service-only publications per partition. Partition count is
fixed at creation. Listeners still read the managed roster. Service bindings
survive a crash until withdrawn or replaced. Listener heartbeats expire
independently. Shared publication writes can contend with storage control.

Expose registered, ready, gossip-visible, storage-eligible and voting states
separately. Report the last failed check, evidence age and fallback reason.
Measure local convergence and remote lookup independently. Compare active
gossip and targeted operation under identical failures and writes.

Keep the [existing rotation procedure](multi-raft/service-listeners.md#replace-or-withdraw-a-boot)
until both roles support overlapping trust anchors and verified adoption.
A revoked credential must stop working even during rotation.

## Verify the boundaries

Compare active gossip with targeted reads under the same writes and faults.
Vary participants, instances per participant, storage hosts and group count
independently. Keep failed starters in the denominator. A partition of
size N needs N × (N − 1) directed observations for full local coverage.
Verify remote connections separately.

Require the same durability guarantees, rejection of stale identities and
bounded shutdown. Combine service churn with voter loss and controller
replacement. Test real isolation and archive recovery across independent
machines before advertising a combined capacity.

## Code map

| Existing responsibility | Source |
| --- | --- |
| Lease identity and expiry | [Ownership](../../crates/cellule/fleet/ownership.rs) and [targeted reads](../../crates/cellule/deployment/fleet.rs) |
| Independent lease renewal | [Lease runtime](../../crates/cellule/fleet/lease_runtime.rs) |
| Signed peer diagnostics | [Peer probe](../../crates/cellule/fleet/peer/probe.rs) |
| Foca transport and supervision | [Owner](../../crates/cellule/durability/raft/discovery/service.rs) and [supervisor](../../crates/cellule/durability/raft/discovery/supervisor.rs) |
| Service publication and lookup | [Catalog](../../crates/cellule/durability/raft/fleet_catalog/discovery_services.rs) and [listener](../../crates/cellule/durability/raft/discovery/listener.rs) |
