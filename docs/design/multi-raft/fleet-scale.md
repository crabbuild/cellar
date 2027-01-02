<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Scaling a Multi-Raft fleet

Purpose: Spread independent three-voter groups across storage hosts using Foca for discovery, a paged catalog for placement and Raft for quorum durability.

Status: **Proposed** · [Foca discovery](gossip-discovery.md) · [Control and repair](fleet-control.md) · [Runbook](quorum-operations.md) · [Catalog](../../../crates/cellule/durability/raft/fleet_catalog/README.md)

## Scope and sizing

One managed fleet in one region spans three zones. Each node has a stable disk
on a distinct physical host. Each group runs independent Raft with one voter
per zone. Any two durable replicas can commit in a stable group. Adding hosts
changes available capacity, never the majority required by another group.

```text
                         One fleet catalog
                identities, capacity, permits, receipts
                                 │
                placement and recovery controller
                                 │
       Range                Zone A      Zone B      Zone C
       [00,40)  ── group 1   A12 (L)     B17         C29
       [40,80)  ── group 2   A76         B89 (L)     C01
       [80,c0)  ── group 3   A12         B24         C65 (L)
       [c0,ff]  ── group 4   A43         B17 (L)     C22
```

The diagram uses the first hash byte for illustration. A12 and B17 both
participate in two groups. Losing A12 affects groups 1 and 3. Only group 1
needs a new leader. Neither the controller nor the gossip network votes.

Both examples use 1,000 storage hosts. Measure [discovery participants](discovery-scale.md)
separately, including hosts that serve no replicas.

| Proposed qualification case | Live groups | Replica seats | Mean seats per host | Mean leaders per host |
| --- | ---: | ---: | ---: | ---: |
| Fleet membership and movement | 8,192 | 24,576 | 24.576 | 8.192 |
| Separate density experiment | 100,000 | 300,000 | 300 | 100 |

These figures describe distribution, not throughput. Budget peak seats, open
files, retained bytes, parked groups, workers, replication traffic, queues and
recovery headroom per host. The first case proves nothing about the second.

## How Foca scales with the fleet

Run one [Foca instance](gossip-discovery.md) per participating host in the
fleet. In the first case 1,000 instances serve 8,192 groups. With one
discovery partition each can learn 999 other identities. One instance per replica would multiply timers
and gossip traffic by the number of local replica seats.

| Layer | State on one host | What triggers work |
| --- | --- | --- |
| Catalog trust | Current boot and optional discovery address for each enrolled participant | Boot, removal, isolation or a change to the trusted index |
| Foca | Lightweight member records and bounded discovery sessions | Timers, authenticated packets and published view changes |
| Raft transport | Assigned voters, learners, joint configurations and requested routes | Attachment, verified endpoint change or route demand |
| Placement | Exact group and boot evidence for a proposed change | An authorized planning operation, independent of Foca liveness |

At startup the [adapter](../../../crates/cellule/durability/raft/discovery/managed.rs)
selects three-second probes above 64 local participants or 64 reservations
per partition on average. Otherwise probes run every second until restart.
Reservations influence scheduling only. At 1,000 connected large-profile
hosts, budget for roughly 333 direct probes and up to 1,000 gossip
destinations per second, plus replies, indirect probes, announcements and TLS.

Cache discovery addresses by authorized boot. Do not issue an object read
for every random probe or open a full mesh of Raft pools. Count discovery
handshakes and index reads alongside pin and view reads. Reject a design
that saves endpoint lookups by overloading the catalog or starving Raft.

## Where today's bounds matter

| Path | Current behavior | Proposed boundary |
| --- | --- | --- |
| [Registration](../../../crates/cellule/durability/raft/fleet_catalog/nodes.rs) | [Pending identities](discovery-scale.md#stage-identities-before-managed-admission) use partition pages. [Terminal removal](discovery-scale.md#replace-a-retired-host) frees one of 1,024 managed slots | Partition live enrollments. Qualify a separate [incident exchange](quorum-operations.md#execute-a-resumable-campaign) before replacing isolated hosts early |
| [Catalog](../../../crates/cellule/durability/raft/fleet_catalog/mod.rs) | 49,152 ordinary histories, 65,536 total with managed recovery | Verify actual recovery headroom before fencing |
| [Startup](../../../crates/cellule/durability/raft/group_host/directory.rs) | Default reads every eligible endpoint. Targeted mode resolves dependencies separately from the pool bound | Qualify churn, sparse routing and cold attachment at fleet scale |
| [Topology](../../../crates/cellule/durability/raft/fleet_catalog/resources/topology/inputs.rs) and [repair](../../../crates/cellule/durability/raft/fleet_catalog/resources/repair/planning.rs) | Up to 1,024 nodes, eight concurrent probes and 32 spares per large repair pass | Qualify control memory, deadlines and repair time under churn |
| [Host](../../../crates/cellule/durability/raft/host.rs) and [transport](../../../crates/cellule/durability/raft/transport_options.rs) | Defaults of 128 groups and 128 replication pools. Managed inspection budgets and epoch records cover 1,024 nodes | Size groups, connections, origins and queues independently from measured placement |
| [Movement](../../../crates/cellule/durability/raft/fleet_catalog/resources/mod.rs) | Two active moves and five-second sample freshness | Increase concurrency only for verified disjoint moves. Refresh physical evidence at admission and settlement |
| [Maintenance](fleet-operations.md#guarantees) | One disruptive operation | Keep one root owner. Start with serial stops. Gate disjoint maintenance batches on separate qualification |

A namespace built by binary splits from one group to G live groups consumes
at least 2G − 1 historical identities if each split creates two children.
For 8,192 groups that is 16,383 histories. Merges, failed reservations and
recovery consume more.

Cap ordinary allocation at 49,152 and preserve space
for two full sets of 8,192 replacement identities. Reserve actual recovery
demand including pending claims before fencing. Pause growth until the reserve
is replenished or a larger profile is qualified.

## Bound catalog reads and writes

Keep the immutable page index and one conditional head update. The head orders
metadata changes. An orphan page grants no authority. Client commits stay local
to their group. Exclude probe reports, heartbeat counters and current load from
the catalog journal.

| Rooted index | Query and invariant |
| --- | --- |
| Current nodes by ID | Boot identity, discovery address, protocol and zone sampling. Eligibility for placement requires separate capacity approval |
| Discovery generations by boot | Bind each rejoin to the same authorized process. Advance independently of the Raft endpoint |
| Identity claims by node, disk and engine | Permanent claims survive removal. Release reusable labels only at proven removal |
| Group by history | Exact namespace, route, placement revision, pending permit and retention state |
| Bindings by node and history | Include active, learning, departing, retired and unresolved copies. A missing reverse entry must block removal |
| Capacity and operations | Keep peak reservations, boot bindings, permit sequence, request digest and terminal receipts |

Update the forward and reverse indexes in the same catalog commit. Maintain
counts and digests per partition. Page through immutable roots using a cursor
bound to the index, revision and last key. Reject gaps, duplicates, mismatched
roots or missing pages. Never truncate a roster or treat an incomplete scan as
proof of an empty node.

Cache immutable pages by digest. Follow the [trust polling rules](discovery-operations.md#keep-trust-current).
If all trust inputs are unchanged, reuse verified bindings. Otherwise verify local
ownership first and revalidate affected peers. A changed, unverified binding
cannot admit a new route. Pin one revision through each authorization decision.

Store large plans, rosters and proofs as bounded, content-addressed pages.
Journal a manifest containing the digest, counts, policy, operation and input
revision. Check all referenced pages before admission. Retain the existing
request and page byte bounds. Page management API results and stream CLI output.

### Handle a burst of joins

An authorized provisioner batches descriptors with bounded request sizes.
Hosts stagger boot claims behind a concurrency limit. Every boot still needs
its own conditional authorization and local sync. Use idempotent operations
with jittered backoff. A competing revision requires reconciliation before
building a fresh request.

Use one active planner for efficiency. Multiple planners can race safely only
through conditional admission. Preserve the original request and operation
identity on an unknown result. Read the journal before proceeding. A replacement
planner resumes accepted work from receipts. A timeout never releases capacity.

### Keep the head measurable

For N hosts and a poll period P seconds, budget about N/P head checks per
second before retries. At 1,000 hosts and 250 ms this is 4,000 checks per
second. Today's [snapshot reader](../../../crates/cellule/durability/raft/fleet_catalog/mod.rs)
also reads a pin each time, bringing the idealized total to 8,000 reads per
second before endpoint, index, route and lease reads. Measure each separately.

For J serialized mutations and mean time T between successful head commits,
the write path alone needs about J × T. At 50 ms per commit, 1,000 boots
need roughly 50 seconds even before retries. These are sizing examples. If
the head misses the admission budget, test bounded commit batching before
considering independently ordered catalogs.

## Assemble and place groups

1. Declare the namespace and observe its empty standby. Produce the existing
   [explicit first-group plan](../../../crates/cellule/fleet/management/raft/first_group.rs)
   with three qualified voter IDs. Reserve, publish, provision the archive
   and prove serving membership. Do not bootstrap from the first three replies.
2. Split selected ranges through the existing seal, transfer, archive, publish
   and activation protocol. Split ahead of load where possible. Stop admission
   for the affected range while sealed. Preserve receipts and version tokens.
3. On a join, fill deficits and move only enough replicas to meet capacity
   policy. Keep valid seats. Revisit leaders separately after copies settle.
   A change in the gossip view never recomputes placement.
4. For a request, hash the cell key, resolve the selected range, observe the
   group's membership and route to its leader. Cache bounded routes. Recheck
   history, epoch and term at the serving group. Preserve command IDs on retry.

### Select a destination

Build a reproducible snapshot of authorized boots, policy, placements, load and
resource ledgers. Index eligible hosts by zone and available resources. Require
the class capability and a current capacity approval. Exclude occupied bindings,
draining nodes, suppressed boots and failure domains already used by the group.

- Examine a bounded sample per eligible zone, using a deterministic permutation
  keyed by policy, history and seat. Rank by lowest projected maximum utilization
  across resource dimensions, then replica count, then stable node ID.
- For splits, keep the [bounded destination window](../../../crates/cellule-logic/cell_group_placement.rs).
  For moves, widen the search in deterministic pages within the work budget.
  If exhausted, defer with the reason. Never relax separation or capacity.
- Reserve the copy peak including seed, tail, image and workers. Charge existing
  retained files until cleanup is proven. Bound concurrent copies per node, zone
  and fleet by slots and bytes. Require a material improvement for elective moves.
- Verify every intermediate configuration and single-host failure scenario.
  For a failed host, account for all its groups together. Reserve the maximum
  incremental cost across mutually exclusive failures. Retry planning on stale
  facts. No heuristic result authorizes a vote.

Use the [sparse scale-in preview](../../../crates/cellule-logic/raft_fleet/topology/sparse.rs)
and [verifier](../../../crates/cellule-logic/raft_fleet/topology/sparse_verify.rs)
as a starting point for departures. They assume one node per host. A preview
neither solves arbitrary scale-out nor exercises the running catalog.

## Move and recover

```mermaid
sequenceDiagram
    participant P as Planner
    participant F as Catalog
    participant R as Group
    participant T as Target
    P->>F: Reserve peak and permit against current evidence
    P->>R: Commit learner with exact permit
    R->>T: Transfer snapshot and replay tail
    T->>R: Report durable progress
    R->>R: Enter joint configuration then leave it
    P->>R: Read fresh membership and physical evidence
    P->>F: Settle permit and account for retained copies
```

Before each move refresh the actual group configuration, boot identities,
capacity and reservations. Serialize changes within each group. During
[joint consensus](https://raft.github.io/raft.pdf), require majorities of both
configurations. A late permit must be consumed or fenced in the log. Resume
unknown work from durable state before issuing another change.

| Fault | Required response |
| --- | --- |
| One failed host | Surviving voters elect as needed. Require platform isolation proof before failed-host replacement. Schedule affected groups from the reverse index |
| Two unavailable voters | Refuse writes and fresh reads. Recover a voter or use [disaster recovery](recovery.md) under explicit authority |
| One zone unavailable | Preserve the surviving majority where reachable. Freeze elective moves. Defer restoration until a valid third zone is available |
| Catalog outage | Pause new admissions and moves. Existing groups obey lease, log and durability limits. No silent downgrade to bucket durability |
| Interrupted split or move | Reopen the original operation. Preserve seals, reservations, pinned history and unknown receipts until confirmed |
| Incomplete inventory | Block removal. Reconcile against every namespace and retained history before authorizing release |

Use the reverse index for scheduling. Keep the complete [bidirectional inventory](../../../crates/cellule/durability/raft/fleet_catalog/namespaces/inventory.rs)
for terminal proofs. Process it in bounded pages at pinned roots. Revalidate
the relevant roots and obtain fresh quorum and owner evidence before acting.
Apply the [parallel terminal proof](fleet-control.md#finish-removal-with-fresh-evidence) before releasing the slot.

## Decisions and qualification

| Decision | Reason | Alternative considered |
| --- | --- | --- |
| Small independent groups | Keep write fanout independent of fleet size | A single fleet-wide voting group |
| Foca plus targeted directory | Reuse SWIM and keep a recovery path during discovery loss | Maintain a custom gossip protocol or make SWIM a prerequisite for Raft |
| One conditional catalog head initially | Preserve atomic reservations and identity uniqueness | Shard authority before measuring contention |
| One durable disruption owner | Escalate overlapping losses without dropping fences | Release the slot on timeout |

Qualify active Foca and targeted-only fallback under the same steady load,
cold admission, burst joins, rolling maintenance and recovery. Disable all
Foca traffic mid-run and verify both boot revocation and successful failover.
Measure the [maintenance schedule](quorum-operations.md#roll-a-compatible-release)
and drill [overlapping failures](fleet-control.md#escalate-a-second-loss)
before enabling concurrent stops.

The larger density case needs its own retained-history budget and measurements
of peer fanout, scheduler lag, heartbeat cost, idle parking and recovery time.
A 1,000-node result alone cannot justify enabling that profile.
