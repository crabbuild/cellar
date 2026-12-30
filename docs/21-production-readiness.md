<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Production readiness

Prove these things with your own application, data and infrastructure before your
customers depend on them.

[Release checklist](templates/release-checklist.md) · [Incident record](templates/incident-record.md) · [Team delivery](20-team-delivery.md)

```mermaid
flowchart LR
    A["Check what is experimental"] --> B["Prove each area"]
    B --> C["Break things on purpose"]
    C --> D["Decide, and write it down"]
    D -->|Something changed| B
```

Cellule's own tests show that the framework works. They do not cover your data, your load,
your store or your network.

## Check what is experimental

Do not put a critical workload on these without your own tests. Their interfaces can
change too.

| Feature | Status | More |
| --- | --- | --- |
| HTTP hosting, cell storage, queues, cron, workflows, files | Implemented | [Designs](design/README.md) |
| Fleet and bucket durability | Implemented | [Fleet durability](design/fleet-durability.md) |
| Containers on a local Docker or Podman engine | Implemented | [Containers](design/containers.md) |
| Protected fleet profile, set with `CELLULE_FLEET_POLICY` | Experimental | [Protected profile](design/fleet-durability.md#protected-profile) |
| Raft cell groups | Experimental | [Multi-Raft](design/multi-raft/README.md) |
| Typed RPC | Experimental | [Typed RPC](design/typed-rpc.md) |
| Outbox, streams and subscriptions | Experimental | [Event delivery](26-event-delivery.md) |
| Python, JavaScript and Node.js handlers | Experimental | [Language runtimes](design/language-runtimes.md) |
| Hosted container providers | Experimental | [Providers](../crates/cellule-container/README.md) |

Cellule is pre-1.0. A release may change configuration and stored formats without a
migration, so rehearse every upgrade on a restored copy.

## Prove the application

| Prove that | How | Guide |
| --- | --- | --- |
| A command is safe to repeat | Drop a reply after the commit. Send the same command ID again, and expect the first result | [Retry a command](06-storage-transactions.md#make-a-command-safe-to-retry) |
| Work that runs twice has one effect | Deliver an alarm, a queue message and a workflow step twice | [Asynchronous work](08-asynchronous-work.md#expect-every-job-twice) |
| Acknowledged data survives | Kill the node during writes. Find every acknowledged command afterwards | [Recovery](18-recovery-backup.md) |
| One tenant cannot reach another | Use the wrong tenant's credentials on every entry: HTTP, RPC, WebSocket and messages | [Security](14-security-tenancy.md#authorize-before-you-name-a-cell) |
| Two versions work together | Run old and new code on one fleet, with data from both | [Compatibility](12-packaging-deployment.md#keep-both-versions-compatible) |
| A cell stays small enough | Fill your largest cell with a year of data. Measure its cold start | [Keep storage bounded](06-storage-transactions.md#keep-storage-bounded) |

## Prove the platform

| Prove that | How | Guide |
| --- | --- | --- |
| The object store keeps its promises | Run `cellule diagnose` from each network that runs nodes, with the production credentials | [Topology](13-fleet-topology.md#start-the-nodes) |
| Copies are where you think | Compare `durability.owner` in `/state` with your plan. Then stop a node, and a zone | [Topology](13-fleet-topology.md#know-how-many-copies-protect-a-write) |
| The load fits with a node missing | Send your expected rate and mix, then remove a node | [Capacity](16-capacity-scaling.md#measure-your-own-workload) |
| Only peers and operators reach the internal listener | Try it from a client's network, and expect no connection | [Security](14-security-tenancy.md#keep-the-internal-listener-private) |
| Nodes stop in time | Check that your platform waits longer than `CELLULE_SHUTDOWN_TOTAL_MS` | [Stop a node](17-operations.md#stop-a-node) |
| Nothing expires your data | Look for lifecycle rules and cleanup jobs on the fleet's prefix. Only unfinished uploads may expire | [Backup](18-recovery-backup.md#back-up-a-fleet) |

## Prove the operation

| Prove that | How | Guide |
| --- | --- | --- |
| You can restore | Restore a backup into an empty prefix. Write down the time and the missing data | [Practice it](18-recovery-backup.md#practice-it) |
| You can roll forward and back | Do both, under load | [Roll a new version](17-operations.md#roll-a-new-version), [roll back](12-packaging-deployment.md#roll-back) |
| A stop is clean | Read the whole report. Exit code 0 alone is not proof | [Shutdown report](17-operations.md#read-the-shutdown-report) |
| You notice trouble first | Trigger each alert on purpose | [Signals](15-observability.md#alert-on-these-signals) |
| Somebody decides | Name who is on call, who can halt a rollout, and who reconciles unknown commands | [Team delivery](20-team-delivery.md) |

## Break things on purpose

Run these on a copy of production, with traffic. Keep a list of every command that you
send, and of every answer.

| Break this | What you should see |
| --- | --- |
| Kill the node that owns a busy cell | A short pause, then another node serves the cell. Every acknowledged command is there |
| Block one follower's network | Writes continue, with the bucket as proof. `durability.owner.reason` reports it |
| Block the object store | Nodes stop when they cannot renew their lease. After a restart, every acknowledged command is there |
| Give one node a wrong credential | Only that node stops |
| Fill a node's disk | Writes fail, or the node stops. No acknowledged command is missing |
| Lose the reply to a command | A lookup or a retry with the same ID finds the result |

**Compare the two lists afterwards.** Acknowledged commands must exist. Commands without an
answer may or may not exist, and your application must be able to tell.

## Decide

Use the [release checklist](templates/release-checklist.md) to record what you tested, with
the exact executable, and who accepts each open risk.

Repeat the affected checks when you change the executable, the toolchain, the object store,
the topology, a durability or shutdown option, or the load that you expect.

## Limits

- Cellule does not promise a latency, an uptime, an RPO or an RTO. You measure yours.
- A test on one machine says nothing about the loss of a host, a zone or a region.
- Cellule runs in one region. Plan for the loss of the region outside Cellule.
