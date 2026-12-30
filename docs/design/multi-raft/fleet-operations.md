<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Raft fleet operations

Purpose: Add, maintain and remove the nodes of a Raft fleet while every group keeps its quorum.

Status: **Experimental** · [Usage](../../23-cli-reference.md#manage-a-raft-fleet) · [Example](../../../tools/perf/raft_fleet.md) · [Code](../../../crates/cellule/durability/raft/fleet_catalog/README.md)

Each Raft group keeps three voters on three hosts. The **fleet catalog** is a record
in object storage of which nodes exist, where voters belong, and which node may be
down. It orders the work, but it never grants a vote and no client write waits for it.

![The fleet catalog holds conditional intent, reservations and receipts. Each Raft group authorizes its own membership and leadership. The node owner controls the exact process and disk. Work runs from prepare, through stop and return, to verify and resume. An unknown outcome keeps its receipt and its reservation.](../../diagrams/fleet-lifecycle.svg)

| Who | Decides | Cannot |
| --- | --- | --- |
| You | Which nodes join, how much they hold, and every stop | Skip a proof |
| Fleet catalog | What may move next, and which node may be down | Grant a vote |
| Raft group | Its own voters and leader | Change another group |
| Node | When its own process is closed | Declare another node dead |

## Node states

```mermaid
stateDiagram-v2
    [*] --> Registered: nodes add
    Registered --> Ready: qualify
    Ready --> Active: activate
    Active --> RestartPending: prepare-maintenance
    RestartPending --> Active: resume-maintenance
    Active --> Draining: evacuate
    Draining --> Finalizing: prepare-removal
    Finalizing --> Removed: stop, then remove
    RestartPending --> Ready: cancel
    Draining --> Ready: cancel
    Finalizing --> Ready: cancel
```

Only an `Active` node with approved capacity receives voters. The approval names one
run of the process, so a restart outside the maintenance steps voids it.

## Use it

The commands talk to the [management API](../../../crates/cellule-admin/README.md).
Set the address and token, then define a shortcut:

```sh
export CELLULE_ADMIN_URL=https://console.internal.example CELLULE_ADMIN_TOKEN=...
cellule raft fleet status --fleet production --json    # shows CATALOG and REV
fleet() { cellule raft fleet "$@" --fleet production --catalog-id "$CATALOG" --json; }
```

| Value | Where you get it |
| --- | --- |
| `--catalog-id` | `status`. It never changes |
| `--expected-revision` | `status`, again before each new request |
| `--operation-id`, `--request-id` | You create them: `openssl rand -hex 16` |
| `--expected-process` | `nodes status` |

**After a lost reply, repeat the same command with the same values.** Cellule finds the
first request. A new ID would create a second one.

### Add a node

```sh
fleet nodes add --descriptor node.json --operation-id "$ADD" --expected-revision "$REV"
# Start the node with this registration, then measure what its host can hold.
fleet nodes qualify "$NODE" --attestation capacity.json --operation-id "$QUALIFY" --expected-revision "$REV"
fleet nodes activate "$NODE" --attestation capacity.json --operation-id "$ACTIVATE" --expected-revision "$REV"
# Nothing has moved yet. Spread the voters over the larger set:
fleet rebalance --keep "$OLD_NODES,$NODE" --policy policy.json --operation-id "$MOVE" --expected-revision "$REV" --wait
```

`policy.json` holds the rules for every move:

```json
{"revision": 1, "distinct_zones": true, "distinct_regions": false, "max_work": 1000000}
```

[`RaftFleetNodeDescriptor`](../../../crates/cellule/fleet/management/raft/nodes.rs) and
[`FleetCapacityAttestation`](../../../crates/cellule/durability/raft/fleet_catalog/capacity.rs)
define the other two files. Cellule does not guess a host's limits: you state them, and
keep the evidence.

### Remove a node

```sh
fleet rebalance --keep "$OTHERS" --policy policy.json --operation-id "$MOVE" --expected-revision "$REV" --wait
fleet nodes evacuate "$NODE" --operation-id "$OP" --request-id "$R1" --expected-revision "$REV"
fleet nodes prepare-removal "$NODE" --operation-id "$OP" --request-id "$R2" --expected-revision "$REV" --wait
fleet nodes stop "$NODE" --operation-id "$OP" --request-id "$STOP" --expected-process "$PROCESS" --expected-revision "$REV"
fleet nodes remove "$NODE" --operation-id "$OP" --request-id "$R3" --stop-id "$STOP" --expected-revision "$REV" --wait
```

```mermaid
sequenceDiagram
    participant O as Operator
    participant C as Fleet catalog
    participant G as Raft groups
    participant N as Leaving node
    O->>C: rebalance without the node
    C->>G: Add and catch up a new voter, then drop the old one
    O->>C: evacuate
    Note over C: Takes the only disruption slot
    O->>C: prepare-removal
    G-->>C: For every group, three other voters and a readable archive
    Note over C: The node may not start again
    O->>N: stop
    N-->>C: Signed proof that the process closed
    O->>C: remove
    Note over C: The slot is free again
```

A removed node never comes back. To reuse its hardware, register it as a new node with
a new disk identity.

### Maintain a node

The node keeps its disk, its identity and its votes. Use the same operation ID at every
step, and a new request ID and revision each time.

```sh
fleet nodes prepare-maintenance "$NODE" --operation-id "$OP" --request-id "$R1" --expected-revision "$REV" \
  --expected-process "$PROCESS" --grace-seconds 120 --birth-resolution cancel --wait
fleet nodes stop-maintenance "$NODE" --operation-id "$OP" --request-id "$R2" --expected-revision "$REV" \
  --expected-process "$PROCESS" --stop-id "$STOP" --wait
# Do the work, then name the next run of the process:
fleet nodes return-maintenance "$NODE" --operation-id "$OP" --request-id "$R3" --expected-revision "$REV" \
  --next-process "$NEXT" --wait
# Start the node on the same disk as process $NEXT, then approve its capacity again:
fleet nodes resume-maintenance "$NODE" --operation-id "$OP" --request-id "$R4" --expected-revision "$REV" \
  --attestation capacity.json --resume-id "$RESUME" --wait
```

### Change your mind

| You have run | Cancel with | Afterwards |
| --- | --- | --- |
| `rebalance` | `operation cancel` | Started moves finish. The rest do not start |
| `evacuate` | `nodes cancel-evacuation` | The node is `Ready`. Qualify and activate it again |
| `prepare-removal` | The same, with `--expected-process` and `--fence-id` | The same |
| `prepare-maintenance` | `nodes cancel-maintenance` with `--fence-id` | The same |
| Any accepted stop | Nothing. Finish the removal, or the return | |
| `transition admit` or `prepare` | `transition cancel`, before `authorize-seal` | The groups serve as before. A new split or merge needs new IDs |

### Create, split or merge groups

A namespace starts with one group. Run the steps, or `first-group apply` for all of them:

```text
first-group   standby → reserve → publish → archive
```

The node can [split and merge groups](cell-groups.md) by itself. To do it by hand, take
the steps in this order:

```text
transition    basis → admit → prepare
              → authorize-seal                          no way back from here
              → seal-source → capture-source            each parent: writes pause
              → setup-child → verify-archive → publish
              → activate                                each child: writes resume
              → setup-child → verify-child-archives
              → retire-source → resume
```

An admitted split or merge holds the fleet's one operation slot: until it finishes or is
cancelled, no replica moves and no park or maintenance starts.

`transition status` shows how far an operation got. After a crash, continue with the same
request files.

## Guarantees

| Concern | Behavior |
| --- | --- |
| Quorum | A new voter catches up before the old one leaves. |
| One at a time | One node can be leaving or in maintenance. A second request is refused. |
| Stop | A stop needs its own approval and fresh proof. `stop_requested` proves nothing. Only the node's signed closure does. |
| Unknown outcome | Reservations stay in place until the result is known. No timeout releases them. |
| Controller crash | Another controller continues from the record. |
| Your data | No command deletes a volume, an archive or an object. |

## When it waits

`nodes evacuation-status` names what blocks a removal. `operation progress` lists the
moves of a rebalance.

| Blocker | Meaning | What to do |
| --- | --- | --- |
| `history_quorum`, `unavailable` or `unreachable` | A group has no majority, or no path to it | Bring a voter back. This interface never rebuilds a group |
| `overloaded`, `stale_peer` | Busy, or an old address | Wait |
| `archive_coverage`, `archive_behind` | The archive lacks recent writes | Check the object store |
| `terminal_quorum` | The final check of the survivors has not passed | Check the other nodes |

## Limits

- A `--keep` set has 4 to 1,024 nodes. Each group has three voters.
- Above 64 hosts the [planner](../../../crates/cellule-logic/raft_fleet/topology/large.rs)
  uses deterministic direct moves. It can refuse a feasible layout that
  needs swaps. The recovery preview lists changed target peaks per loss.
- The controller retains inspection metadata for the enrolled roster.
  Budget for eight probes plus full inventory. Replication pools retain `max_peers`. Managed hosts can opt into
  up to 1 GiB of control memory. The 16 MiB default is too small for 1,000
  hosts. Stale or over-budget plans fail.
- At 1,000 enrollments, allow at least 44 MiB for the isolated repair
  model and two root buffers, plus room for concurrent work. The
  [recovery controller](../../../crates/cellule/durability/raft/fleet_catalog/resources/execution/service/recovery.rs)
  checks this budget before creating an isolation intent. Planning checks again
  after platform confirmation.
- [Repair](../../../crates/cellule/durability/raft/fleet_catalog/resources/repair/planning.rs)
  keeps both survivors and rotates through 32 spares per unsuccessful pass
  above 64 inputs. Every selected target requires fresh guarded admission.
- Cellule starts and stops no machines. You do, at the marked steps.
- There is no force option. A group that lost two voters needs
  [disaster recovery](recovery.md).
- Automatic scale-in and repair are SDK services, off by default. Repair also needs your
  platform to prove that the failed node can never write again. More than
  64 enrolled records require a [cross-zone witness](fleet-control.md#decide-when-to-repair)
  before automatic isolation.
- Formats can change without a migration. Expect to create a new fleet after an upgrade.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Catalog outside the write path | A slow store delays changes, never client writes | Reading placement on every write |
| Separate approval for each stop | A stopped voter is the last step back from a lost quorum | One command that drains and stops |
| You state the capacity | A process cannot see every limit of its platform | Detecting it automatically |
| One node down at a time | Two would leave some groups with one voter | Parallel drains |
| No expiry, no force | Silence does not prove that work stopped | Releasing after a timeout |

## Code map

| Concern | Source |
| --- | --- |
| Catalog, node states and proofs | [fleet_catalog](../../../crates/cellule/durability/raft/fleet_catalog/README.md) |
| Commands and exit codes | [raft_cli](../../../crates/cellule/cli/raft_cli/options.rs) |
| Operations behind the API, and automatic scale-in | [management/raft](../../../crates/cellule/fleet/management/raft/mod.rs) |
| Placement decisions | [raft_fleet](../../../crates/cellule-logic/raft_fleet/topology/mod.rs) |
| Model of scale-in failures | [tools/multi-raft/models](../../../tools/multi-raft/models) |
