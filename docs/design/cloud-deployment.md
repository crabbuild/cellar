<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cloud deployment and autoscaling

Purpose: Add and remove machines for a fleet on any cloud, without risking the data on them.

Status: **Proposed** · [Fleet operations today](../17-operations.md) · [Packaging](../12-packaging-deployment.md) · [Containers](containers.md)

Nothing on this page is built. You start and stop every machine yourself, and Cellule
contains no cloud compute client.

## The problem

- A fixed number of machines is wrong most of the time. Sandbox jobs queue during a
  burst, and idle machines cost money afterward.
- A cloud's own autoscaler watches processor load and picks its own victims. A Cellule
  node can hold the only extra copy of a recent write, a quorum vote or a running job.
- Every cloud has its own API, and any of them can accept a request and lose the reply.

## The idea

Split the fleet into two groups of machines. Only one of them changes size.

```mermaid
flowchart LR
    Demand["Application: waiting and running jobs"] --> Controller["Pool controller"]
    Controller -->|"Absolute size"| Group["One machine group"]
    Group --> Exec["Execution nodes: sandboxes"]
    Serving["Serving nodes: business cells, fixed size"] -->|"Start a job"| Exec
    Exec -->|"Free slots"| Controller
```

| Question | Answered by | How often |
| --- | --- | --- |
| Can this job start now? | Cellule. Placement picks a node, and that node accepts or refuses | Every job |
| How many machines should exist? | One controller for each pool, outside the pool | At a fixed interval |

The controller never starts a job, and Cellule never waits for the controller. If the
controller stops, the fleet keeps its current size.

## The control loop

```mermaid
sequenceDiagram
    participant P as Pool controller
    participant F as Cellule fleet
    participant J as Operation journal
    participant A as Cloud adapter
    loop Each interval
        P->>F: Read demand and nodes
        P->>A: Read the group and open operations
        Note over P: Choose a size, or hold
        P->>J: Save the intent with an operation ID
        P->>A: Set the absolute size
        A-->>P: Accepted, refused, or no reply
        P->>A: Look up the same operation
        P->>J: Save what happened
    end
```

```text
needed = ceil((occupied + queued + warm) / slots per node)
target = needed, kept between the minimum and the maximum, one step at a time
```

| Rule | Reason |
| --- | --- |
| Send an absolute size, never "add three" | A repeated request adds no extra machines |
| Count machines that are booting, but give them no jobs | The group does not grow again for the same demand |
| Hold when a reading is missing, old or incomplete | A failed read is not zero demand |
| After a lost reply, look up the operation first | A late request could overwrite a newer size |
| Allow one unfinished operation for each pool | Two changes cannot overlap |

## Remove a node safely

Growing is easy to undo. Removing the wrong machine is not, so every rule must hold:

1. Demand and inventory are fresh and complete, and the pool has been idle for a while.
2. Only one node leaves at a time. It runs no job, holds no uncertain start, and has no
   output that the application has not acknowledged.
3. The node stops taking jobs before its drain begins.
4. It hands off its work, and its
   [shutdown report](../17-operations.md#read-the-shutdown-report) shows a complete
   stop.
5. It is not the last node that another one needs to recover data, vote or clean up a
   sandbox.
6. The controller deletes that exact machine. Lowering the group's size would let the
   cloud choose another.
7. Its disk stays until the data is proven to exist elsewhere. A machine that has
   disappeared proves nothing.

If a step fails, the node stays protected and an operator is told.

## What it would build on

| Existing piece | What it gives |
| --- | --- |
| [Object storage](../../crates/cellule/storage/object/bucket.rs) | The same fleet storage on Amazon S3, Google Cloud Storage and Azure |
| [Container admission](../../crates/cellule/containers/capacity.rs) | A proven refusal before a full node starts anything |
| [Node leases](../../crates/cellule/fleet/ownership.rs) | Free sandbox slots for each class, which placement already uses |
| [Handoff](../17-operations.md#stop-a-node) | A drain that reports whether it finished |
| [Protected retirement](../../crates/cellule/fleet/management/retirement.rs) | A resumable drain with a removal check, run by `tools/fleet_retire.py` |
| [Quorum scale-in](../../crates/cellule/fleet/management/raft/scale_in.rs) | A Rust API that removes several quorum nodes in turn. The CLI handles one at a time, with `cellule raft fleet nodes` |

None of these creates or deletes a machine. The adapters would map one pool to each
cloud's own group:

| | AWS | Google Cloud | Azure |
| --- | --- | --- | --- |
| Machine group | EC2 Auto Scaling group | Regional managed instance group | Virtual Machine Scale Set |
| Node identity | IAM role | Service account | Managed identity |
| Fleet storage | `s3://` | `gs://` | `az://` |

## Decisions

| Decision | Reason | Rejected |
| --- | --- | --- |
| Keep business cells on a fixed group | A queue spike never moves them | One elastic group for everything |
| One controller, outside the pool it resizes | Two writers would undo each other | The cloud's own autoscaler |
| One job size in each pool | A slot means the same to admission and to sizing | Mixed sizes in one group |
| Ship fixed pools, then growth, then removal | Each step is useful alone, and the risky one comes last | Everything at once |
| Keep cloud clients in adapters | `cellule-logic` stays free of I/O | Cloud calls in the decision core |

## Open questions

- How do you stop an old controller after the cloud accepted its request? A Cellule lease
  cannot revoke that request.
- Which group types can delete one exact machine without replacing it or moving others?
- How does an application report its queue when its pool has no machines?
- How does placement keep business cells off execution nodes? `CELLULE_PLACEMENT_WEIGHT`
  can shrink a node's share, but not to zero.
- Admission counts containers and memory. Each container's processor share is capped but
  not counted, and nothing limits its disk. Should either one refuse a start?
- A gVisor sandbox can be offline or limited to public addresses. Intercepting its
  requests needs the `runc` runtime. Does a pool for untrusted code need both?

Moving a fleet between clouds, running one fleet across several, and automatic regional
failover are separate projects.
