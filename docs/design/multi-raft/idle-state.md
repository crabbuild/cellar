<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Idle cells and groups

Purpose: See what unused cells and groups cost, and park a quiet group until its next request.

Status: **Experimental** · [Usage](../../23-cli-reference.md#manage-a-raft-fleet) · [Example](../../../crates/cellule/tests/native_cell_groups_hibernate.rs) · [Code](../../../crates/cellule/durability/raft/cell_groups/hibernate.rs)

An idle cell costs only disk space. An idle [group](cell-groups.md) also keeps its three
voters in touch, so that they notice a lost leader. You can **park** a quiet group: its
voters stop talking, keep all data on disk, and wake on the next request.

| | Idle cell | Idle group | Parked group |
| --- | --- | --- | --- |
| Starts | By itself | By itself | When you ask |
| Open SQLite files | Closed within about a minute | None | None |
| Network and timers | None of its own | A few heartbeats per second | None |
| Disk | One image on every voter | Images and log on every voter | The same |
| Next request | Opens the files | Opens the files | Elects a leader first |

Parking is the only step that needs you. Cellule does not look for idle groups, and it
does not park one by itself.

## How a group parks and wakes

```mermaid
stateDiagram-v2
    [*] --> Serving
    Serving --> Negotiating: you park the group
    Negotiating --> Parked: every voter stored the certificate
    Negotiating --> Serving: a voter is missing, or work arrives
    Parked --> Electing: a request, a due alarm, or a restarted voter
    Electing --> Serving: a majority accepts a new term
```

1. For managed groups the fleet catalog reserves its only disruption slot, so no node leaves meanwhile.
2. The leader commits a park entry and stops taking work.
3. Every voter, not only a majority, syncs its agreement to disk.
4. The leader turns the agreements into a certificate and sends it to each voter.
5. A voter that has stored the certificate stops its timers.

All voters must agree because one that missed the park would start an election and wake
the others.

| Event | Wakes the group? |
| --- | --- |
| A command or a query, through any node | Yes. It waits for the election, within its own timeout |
| An alarm or an outbox event that comes due | Yes. The voters watch the clock, so no client is needed |
| A voter that restarts | Yes. It starts an election |
| `group wake` | Yes. It returns after a majority answers |
| A status page or a route refresh | No |

## Use it

For an unmanaged three-voter group, call `RaftGroupHandle::park_unmanaged` on
the leader with a proposal ID, the observed applied position, membership revision
and timeout. The leader verifies the selected route and quorum before parking.
A timeout leaves the outcome unknown. Due work can wake either kind of group.

For the CLI, the group must belong to a [fleet catalog](fleet-operations.md). Write one request file
and keep it, because every later command needs the same values:

```json
{
  "catalog_id": "<64 hex digits, from fleet status>",
  "namespace_id": "<32 hex digits>",
  "group": {"group_id": "<32 hex digits>", "incarnation_id": "<32 hex digits>"},
  "operation_id": "<a new ID>",
  "request_id": "<a new ID>",
  "settlement_request_id": "<another new ID>",
  "expected_revision": 42
}
```

```sh
openssl rand -hex 16    # a new ID
export CELLULE_ADMIN_URL=https://console.internal.example CELLULE_ADMIN_TOKEN=...
group() { cellule raft fleet group "$1" "$NAMESPACE" --plan park.json --fleet production --catalog-id "$CATALOG"; }
group park
group park-status
group wake
```

Send `park` to the management API of the node that leads the group. The Raft page of the
[console](../management-console.md) lists groups and leaders, and fills in the request.

| `phase` | Meaning | What to do |
| --- | --- | --- |
| `negotiating` | Some voter has not confirmed, or the result is unknown | Repeat the same request, or wake the group |
| `delivered` | Every voter stored the certificate. The group may be awake again | Nothing |
| `superseded` | The park did not finish, and the group moved on | Try again with new IDs |

An unfinished park holds the disruption slot. Finish it or wake the group before you
take a node out of service.

## Guarantees

| Concern | Behavior |
| --- | --- |
| Data | Parking deletes nothing. Images, logs, receipts, version tokens and the archive stay. |
| Missing voter | The park fails. The group takes no work for up to five seconds, then serves again with a majority. |
| Old certificate | It parks the group once. A later vote or log entry cancels it for good. |
| Reads after a wake | A fresh read or a write needs a new term and a majority. One voter alone refuses both. |
| Alarms | They still fire. A parked group records its earliest deadline. |
| Lost response | The outcome is unknown. Repeat the same file, or ask for the status. |

## Limits

- The group needs three voters and no learner, split, merge or repair in progress.
- The park is refused while a command, callback or read is open, or an alarm is about to
  fire.
- Parking saves processor time and network traffic. It frees no disk and no place on a
  node. To use fewer machines, [move the voters](fleet-operations.md#remove-a-node).

A group is quiet only when all its cells are quiet. If activity is spread at random, few
groups qualify:

| Cells quiet in a given hour | Groups of 200 cells that are quiet |
| --- | --- |
| 95% | About 0% |
| 99% | About 13% |
| 99.9% | About 82% |

## Not built

These two ideas are proposals. No option turns them on.

| Idea | What it would save | Open question |
| --- | --- | --- |
| Find quiet groups and park them | The operator step | How long to wait, so that groups do not park and wake in a loop |
| Keep long-idle groups only in object storage | Disk on every voter | Whether a class may wait for a restore, and what its durability then means |

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Every voter agrees | One uninformed voter would wake the rest | A majority |
| Park groups, not cells | Heartbeats and elections belong to the group | Parking each cell |
| Keep every replica on disk | Waking needs an election, not a restore | Dropping replicas while parked |
| Wake through an election | A new term proves that no older leader is still writing | Resuming the old leader |

## Code map

| Concern | Source |
| --- | --- |
| Park entry, certificate and per-voter record | [hibernate.rs](../../../crates/cellule/durability/raft/cell_groups/hibernate.rs), [park_certificate.rs](../../../crates/cellule/durability/raft/cell_groups/park_certificate.rs) |
| Stopping timers, and what wakes a voter | [worker.rs](../../../crates/cellule/durability/raft/cell_groups/runtime/worker.rs), [deadlines.rs](../../../crates/cellule/durability/raft/cell_groups/runtime/deadlines.rs) |
| Disruption slot | [managed_park.rs](../../../crates/cellule/durability/raft/fleet_catalog/managed_park.rs) |
| Request, API route and command | [hibernation.rs](../../../crates/cellule/fleet/management/raft/hibernation.rs), [raft_park.rs](../../../crates/cellule-admin/raft_park.rs), [raft_cli](../../../crates/cellule/cli/raft_cli/options.rs) |
| Closing idle SQLite files | [warm_writers.rs](../../../crates/cellule/durability/raft/host_sql/cell_groups/warm_writers.rs) |
