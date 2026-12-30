<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Glossary

One definition per term. The guides, the designs and the code use these words in
this sense.

The ownership terms fit together in the life of one cell:

```mermaid
stateDiagram-v2
    [*] --> Unowned
    Unowned --> Resident: claim with a new epoch, restore state
    Resident --> Dormant: evict from memory
    Dormant --> Resident: next event
    Dormant --> Unowned: release ownership
    Resident --> Unowned: handoff
    Resident --> Fenced: node loses its lease
    Dormant --> Fenced: node loses its lease
```

## Cells and calls

| Term | Definition |
| --- | --- |
| Cell | A business object, such as an account or a room, with its own identity, code and SQLite database. See [cell modeling](04-cell-modeling.md). |
| Class | The registered type of a cell, such as `Counter`. |
| Identity | The application, class and name (or generated ID) that address one cell. |
| Binding | A name in the project file that gives a handler access to a resource, such as a namespace, a queue or a bucket. |
| Namespace | A binding that finds the cells of one class by name or ID. |
| Stub | A handle that calls one cell through its current owner. See [routing](07-routing-rpc.md). |
| Invocation | One event delivered to a handler: a request, a call, an alarm, a queue batch or a WebSocket message. |
| Context | The authority of one invocation: its storage, its bindings and its lifetime. See [SDK and lifetimes](05-sdk-and-lifetimes.md). |
| Facet | A child cell with its own storage that always runs on its root cell's owner. |

## Nodes and ownership

| Term | Definition |
| --- | --- |
| Node | A process that runs compiled applications and hosts cells. |
| Fleet | The nodes that share one object store for ownership and durable data. |
| Owner | The one node that a cell's ownership record names, and the only one that may serve the cell. |
| Conditional write | A write to the object store that succeeds only if nobody changed the object first. Ownership changes in no other way. |
| Epoch | The number of an ownership claim. Each new claim takes a higher one, and Cellule refuses work that carries an older one. |
| Activation | One in-memory instance of a cell, built by its factory and bound to one epoch. |
| Resident, dormant | A resident cell is in memory. A dormant cell is not, but this node still owns it. |
| Lease | The record that a node renews to prove that it is alive. One node lease covers every cell that the node owns. |
| Fence | To stop serving because the node can no longer prove its lease. A fenced node acknowledges nothing more. |
| Generation | Of a node: the identity of one process, recorded in its lease. Of an application: one loaded version, which finishes its work beside a newer one. |
| Cached route | A remembered owner that saves a lookup. It is a hint, never proof of ownership. |

## Durability

| Term | Definition |
| --- | --- |
| Input gate | Keeps other events out of a cell during a transaction or a critical section. |
| Output gate | Holds every reply, message and outbound call until the writes before it are proven durable. See [architecture](03-architecture.md#the-output-gate). |
| Durability proof | The evidence that a write survives the loss of its owner: a bucket proof, a fleet proof or a quorum. |
| Bucket proof | The object store holds the write, and the node still owns the cell. |
| Fleet proof | Every follower holds the write on disk. See [fleet durability](design/fleet-durability.md). |
| LTX | The file format that carries committed SQLite pages to replicas and back. See [cellule-ltx](../crates/cellule-ltx/README.md). |
| Node log | The ordered stream of every write that one node accepts for its cells. |
| Follower | A node that stores another node's log. |
| Follower log | The copy of a node log on a follower's disk. Recovery reads it when the owner is lost. |
| Seal | To close a node log for good, so that recovery reads its final content and the old owner can add nothing. |

## Stopping a node

| Term | Definition |
| --- | --- |
| Handoff | A stop that releases ownership, for a node that is leaving. Other nodes take over without waiting for its lease to expire. |
| Preserve | A stop that keeps ownership and local data, for a node that restarts with the same name and address. |
| Shutdown report | The result of each stop phase. A graceful stop has every phase complete. See [operations](17-operations.md). |

## Raft cell groups

[Multi-Raft](design/multi-raft/README.md) is experimental.

| Term | Definition |
| --- | --- |
| Cell group | Several cells that share one Raft log and replicate together. |
| Voter | A group member whose stored log counts toward the majority. |
| Learner | A group member that receives the log but has no vote until it is promoted. |
| Leader | The voter that orders the group's commands and runs its cells. |
| Quorum | A majority of the group's voters. |

## Commands and events

| Term | Definition |
| --- | --- |
| Command ID | The name a client gives to one intended change. Every retry repeats it. |
| Command receipt | The saved result of a command, committed in the same transaction as its change. See [safe retries](07-routing-rpc.md#retry-after-a-lost-reply). |
| Ambiguous outcome | What a lost reply leaves behind: the write may or may not have happened. |
| Transactional outbox | Events that commit with the state change and are delivered afterward. See [event delivery](26-event-delivery.md). |
| Stream | An ordered, retained history of events that consumers can replay. |
| Subscription | A named consumer's saved position in a stream. |
| Inbox receipt | A consumer's record that it applied an event, committed with the effect. |
| Saga | A process made of one local transaction per cell, with a compensating step for each one that may need to be undone. |

## Recovery objectives

| Term | Definition |
| --- | --- |
| RPO | Recovery point objective: the largest data loss that the business accepts. |
| RTO | Recovery time objective: the longest outage that the business accepts. |
| SLO | Service-level objective: the target for a measured service outcome, such as latency or success rate. |

Next: [find the code behind a term](22-api-reference.md#find-the-code), or go back to the
[overview](01-overview.md).
