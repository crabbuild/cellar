<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Designs

Purpose: Find why a feature works the way it does, what it guarantees, and where its
code lives.

To use a feature, start with its [guide](../README.md#guides). Open a design when you
need the reasons, the limits, or the code behind it.

```mermaid
flowchart LR
  entry["Entry points: HTTP, RPC, languages"] --> cell["Cell primitives: files, events, containers"]
  cell --> proof["Durability: bucket, fleet or quorum"]
  proof --> fleet["Fleet: placement, recovery, console"]
```

| Status | Meaning |
| --- | --- |
| Implemented | Shipped. The code decides any disagreement. |
| Experimental | Shipped behind an opt-in, or not yet qualified for production. |
| Proposed | Not built. |

## Entry points

| Design | It explains | Status |
| --- | --- | --- |
| [HTTP hosting and Axum](http-hosting.md) | Who serves public HTTP, and how a request reaches a cell | Implemented |
| [Typed RPC](typed-rpc.md) | One Protobuf contract for Rust, Python and TypeScript | Experimental |
| [Language runtimes](language-runtimes.md) | How Python, V8 and Node.js share a native invocation | Experimental |

## Cell primitives

| Design | It explains | Status |
| --- | --- | --- |
| [Cell primitives](cell-primitives.md) | What every cell gets, and the contract the primitives share | Implemented |
| [Filesystem](filesystem.md) | Files that commit in the same transaction as business state | Implemented |
| [Event delivery](event-delivery.md) | Atomic publication, ordered streams and safe redelivery | Experimental |
| [Containers](containers.md) | One container API over several providers | Implemented |

## Durability and fleets

| Design | It explains | Status |
| --- | --- | --- |
| [Fleet durability](fleet-durability.md) | Replying after follower disks hold a write | Implemented |
| [Multi-Raft](multi-raft/README.md) | When to choose quorum durability, and how to use it | Experimental |
| [Cell groups](multi-raft/cell-groups.md) | How many cells share one Raft group | Experimental |
| [Primitives on shared groups](multi-raft/primitives.md) | How alarms, queues, sockets and containers survive a leader change | Experimental |
| [Recovery](multi-raft/recovery.md) | Snapshots, archives, and what to do when a quorum is lost | Experimental |
| [Idle state](multi-raft/idle-state.md) | What an idle group costs, and how it wakes | Experimental |
| [Fleet operations](multi-raft/fleet-operations.md) | Joining, placing, draining and removing nodes | Experimental |
| [Management console](management-console.md) | What operators can see and change, and how it is audited | Implemented |

## Proposals

| Design | It proposes | Status |
| --- | --- | --- |
| [Shared discovery for Fleet and Multi-Raft](shared-discovery.md) | Registering services and verifying connections across durability modes | Proposed |
| [Discovery contracts](discovery-contracts.md) | Binding a service to its current process and recovering from stale registrations or ambiguous writes | Proposed |
| [Foca discovery](multi-raft/gossip-discovery.md) | Using SWIM to prioritize endpoint checks without granting votes | Experimental |
| [Discovery at tens of thousands of nodes](multi-raft/discovery-scale.md) | Partitioning registration, gossip and cross-partition lookups | Experimental |
| [Service-only Foca listeners](multi-raft/service-listeners.md) | Publishing, resolving and withdrawing application services without storage admission | Experimental |
| [Distribute service reads](multi-raft/service-read-relay.md) | Sharing protected S3 reads across independent callers with a trusted mTLS relay | Experimental |
| [Foca operations](multi-raft/discovery-operations.md) | Rejoining safely, rotating credentials and bounding discovery work | Proposed |
| [Fleet control and recovery](multi-raft/fleet-control.md) | Coordinating repairs, terminal proofs and overlapping failures | Proposed |
| [Quorum operations](multi-raft/quorum-operations.md) | Diagnosing incidents, upgrading and restoring a large fleet | Proposed |
| [Scaling a Multi-Raft fleet](multi-raft/fleet-scale.md) | Scaling the catalog, placement and recovery alongside Foca | Proposed |
| [Mounted filesystem](mounted-filesystem.md) | Opening a cell's files through an operating system mount | Proposed |
| [Cloud deployment](cloud-deployment.md) | Provisioning and autoscaling nodes on any cloud | Proposed |

[Decision records](../adr/README.md) hold the constraints that outlive one design. The
[documentation standard](../25-documentation-maintenance.md#write-a-design-document)
shows how to write a new design.
