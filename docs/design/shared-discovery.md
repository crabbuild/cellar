<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Shared discovery for Fleet and Multi-Raft

Purpose: Register workloads automatically and connect callers to verified services as discovery, storage and Raft groups grow independently.

Status: **Proposed** · [Fleet durability](fleet-durability.md) · [Managed Foca](multi-raft/gossip-discovery.md) · [Service listeners](multi-raft/service-listeners.md)

The hybrid design keeps admission, revocation and recovery receipts in the
S3-backed catalog. Foca tells a host which dependencies to check first.
Prefer shared application reads and signed heartbeat batches. Ordinary Fleet keeps
its own leases. Each Raft group retains its own voting configuration.

See the [embedded Rust SDK](../../tools/cellule-rpc-codegen/README.md#call-a-named-service-from-rust), [discovery contracts](discovery-contracts.md) and
[implementation plan](https://github.com/crabbuild/cellar/issues/607).

## How a caller finds a service

```mermaid
flowchart LR
    F["Embedded Foca"] -->|Local hints| Q["Bounded refresh queue"]
    Q --> R["Resolver and verified page cache"]
    C["Application or host"] -->|Service name or peer ID| R
    R --> A["S3 publication and availability"]
    R --> L["Fleet lease and signed peer proof"]
    R --> B["Managed boot, storage pin and process"]
    A --> V["Verify identity and readiness on the connection"]
    L --> V
    B --> V
    V --> C
```

Use `Node::start_with_lease_discovery` for [node-owned Fleet discovery](discovery-contracts.md#fleet).
To reuse a service listener, map IDs to names with `Node::follow_service_discovery`.
Hints schedule due lease refreshes. Stop and await caller-owned consumers before shutdown.

Use [FleetServiceBindings](../../examples/team-services/fleet.rs) for ordinary Fleet Worker calls. Explicit grants bind deployment and service contract. Direct reads check one shard at a time without gossip.
The [shared builder](../../tools/cellule-rpc-codegen/README.md) supports verified selection and bounded watches with either authority.
A name can select another ready instance. A voter or installed follower lookup must resolve that exact peer.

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

1. Supply a ready Fleet node and an outer execution domain to [the workload supervisor](../../crates/cellule/application/rpc/discovery/host/workload.rs). Check the node, lease generation, namespace, contract and dependencies against platform policy.
   Issue fresh mTLS credentials, scoped peers, an absolute expiry and optional Foca settings.
   Managed services retain their enrollment journal.
2. Bind the listeners and preflight credentials. Managed enrollment persists an operation ID,
   payload digest and expected predecessor before requesting admission.
   Reconcile an interrupted operation before publishing a replacement.
3. Fleet binds discovery to the current lease generation and key. Managed
   Raft requires its existing enrollment, boot and process publication.
   A service-only grant confers no storage or placement rights.
4. Publish each service instance as starting. Read back the committed
   binding. Advertise readiness only after the application passes its
   protocol and reachability checks. Targeted resolution works with gossip off.
5. Renew before expiry. Fleet retries failed issuance with jitter and refuses expired grants. On shutdown,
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
supports one assignment over separate application TLS. The
[client](../../crates/cellule/durability/raft/discovery/application/client.rs)
checks status before and after the challenge. The
[server](../../crates/cellule/durability/raft/discovery/application/server.rs)
checks the endpoint and authenticated caller against one authority cut before dispatch.
[Named resolution](../../crates/cellule/durability/raft/discovery/application/names.rs)
shares checks per instance and [caller generation](../../tools/cellule-rpc-codegen/README.md#rotate-a-caller-certificate). Connections are single use.

For [ordinary Fleet](../../crates/cellule/fleet/peer/lease.rs), direct
lease refresh requires a fresh response signed by the previously observed
process key over the challenge and exact lease bytes. A different address,
lineage, generation or incompatible protocol requires a bucket read.
The actor still enforces the lease deadline and ownership checks.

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

The single-process [mixed benchmark](../../tools/multi-raft/full_fleet.py) runs 996 services, four hosts and two three-voter groups.
Qualify [1,000 storage hosts](multi-raft/fleet-scale.md#scope-and-sizing) separately. Check idle and loaded reads with
`--idle-reads-under 100 --assignment-reads-per-thousand-under 50`. Use `--production-archive` for the default 10-second interval instead of 100 ms.

[Granted reads](discovery-contracts.md) share one catalog family and execution domain. Use [`--reader-domains 100`](../../tools/multi-raft/full_fleet.py) for separate callers with a shared provider catalog. At continuous demand, 100 readers refreshing pin, head and gate every 1.75 seconds cost about 171 GETs/s before page or heartbeat reads. This alone exceeds 50 reads per 1,000 assignments at 1,000/s.

| Source of S3 requests | Nominal requests per second before retries | What can change |
| --- | ---: | --- |
| Managed pin and head, 250 ms interval | 8,000 for 1,000 hosts | Preserve direct [safety polls](multi-raft/discovery-operations.md#keep-trust-current) |
| Mixed pin and head, 500 ms for services | 3,984 for listeners plus 32 for managed hosts | [Collect](../../crates/cellule/durability/raft/fleet_catalog/service_observations.rs) listener and renewal checks for 225 ms before I/O. Listeners sleep 275 ms between checks |
| Mixed service heartbeats, five-second mean before contention | 199.2 individual PUTs | 32 staggered batches average 6.4 PUTs. Group opted-in confirmation GETs by shard and policy for 4 ms before I/O. Verify each receipt |

These are sizing calculations. Count index pages, receipt reads, retries,
version storage and transferred bytes separately. The batch estimate assumes
one successful write per shard per round. Verify the largest shard fits.
With Foca unavailable, read active dependencies directly within their
original deadlines. Never renew a proof from a notification.

### Partition frequent updates

Keep permanent identity claims under serialized admission. Bind each grant
to a home partition and a monotonic policy epoch. Use independently
conditional partition roots for frequent publications. An availability
renewal must compare the exact boot and predecessor. A name index may lag
because resolution verifies each selected record.

When admission and publication occupy different keys, verify the admission
epoch around the partition read. Retry on a changed epoch. Reject rows
from an obsolete grant even if a delayed write succeeded. Revocation
overrides overlapping trust bundles. Only updates proven irrelevant to storage recovery may bypass its control revision.

Follow the [read and renewal contracts](discovery-contracts.md#resolve-authenticate-and-reuse).
Reserve independent budgets for leases, revocation and Raft control. Shed elective joins and hint work first.

### Protect admission during churn

Prefer [batched service heartbeats](multi-raft/service-listeners.md#check-availability-after-a-crash)
with pinned writers and version retention. Unconfigured catalogs use individual heartbeats.
No heartbeat changes the fleet head, grants a storage role or clears a denial.

If admission itself saturates, assign each unique claim a canonical owner.
Reserve claims in deterministic order against one durable intent. Prepared
claims exclude competitors. Activate only after every reservation is
confirmed. Reconcile incomplete intents by receipt. Release unused claims only after an irreversible abort.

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
Preserve fencing, learner catch-up, committed membership changes and final archive checks through a controller handoff.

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

Report registration, readiness, gossip visibility, storage eligibility and
votes separately. Show the last failed check, evidence age and fallback reason.

Keep the [existing rotation procedure](multi-raft/service-listeners.md#replace-or-withdraw-a-boot)
until both roles support overlapping trust anchors and verified adoption.
A revoked credential must stop working even during rotation.

## Verify the boundaries

Vary read sharing and heartbeat batching independently. Replay identical
writes and faults with active Foca and targeted-only discovery.
Vary participants, instances per participant, storage hosts and group count
independently. Keep failed starters in the denominator. A partition of
size N needs N × (N − 1) directed observations for full local coverage. Verify remote connections separately.

Require the same durability guarantees, rejection of stale identities and
bounded shutdown. Combine service churn with voter loss and controller
replacement. Test real isolation and archive recovery across independent machines before advertising a combined capacity.

## Code map

| Existing responsibility | Source |
| --- | --- |
| Lease identity and expiry | [Ownership](../../crates/cellule/fleet/ownership.rs) and [targeted reads](../../crates/cellule/deployment/fleet.rs) |
| Independent lease renewal | [Lease runtime](../../crates/cellule/fleet/lease_runtime.rs) |
| Signed peer diagnostics | [Peer probe](../../crates/cellule/fleet/peer/probe.rs) |
| Foca transport and supervision | [Owner](../../crates/cellule/discovery/runtime.rs) and [supervisor](../../crates/cellule/durability/raft/discovery/supervisor.rs) |
| Service publication and lookup | [Catalog](../../crates/cellule/durability/raft/fleet_catalog/discovery_services.rs) and [listener](../../crates/cellule/durability/raft/discovery/listener.rs) |
