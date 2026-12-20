<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Namespace admission inventory

Keep the authoritative list of the groups in a Raft namespace, so that importing
the namespace into a fleet can never miss one.

[Cell groups](../../../../../docs/design/multi-raft/cell-groups.md) · [Fleet imports](../fleet_catalog/imports/README.md) · [Range directory](../cell_groups/directory/mod.rs)

Each namespace has one inventory head in object storage. Every change replaces
that head with a conditional write, so births, imports and recovery have one
order. The head's mode decides which of them may proceed:

```mermaid
stateDiagram-v2
    state "Open, recovered" as Recovered
    [*] --> Open: standalone namespace
    [*] --> Owned: created by a fleet
    Open --> Open: admit a group
    Open --> Recovered: claim a zero-quorum recovery
    Open --> Freezing: begin an import
    Freezing --> Frozen: bind the range directory
    Frozen --> Importing: a fleet claims the exact set
    Importing --> Adopted: every group is accounted for
```

| Mode | A new group | A fleet import |
| --- | --- | --- |
| Open | Admitted | May begin |
| Open, recovered | Admitted | Refused for good |
| Freezing, frozen, importing | `BirthsFrozen` | Continues under the same operation ID |
| Owned, adopted | `ManagedAdmissionRequired`. The fleet catalog admits it | Already done |

## Invariants

| Rule | Reason |
| --- | --- |
| Admit a birth before publishing it | An index entry is the only proof of admission. An intent or a group ID claim without one grants nothing |
| Never delete a losing claim or intent | Its identity must not be used again |
| Never derive the set from an object listing | A listing can miss a pending birth and shows losing writers |
| Retry a freeze with the same operation ID | Another ID conflicts. There is no unfreeze |
| Keep import and zero-quorum recovery exclusive | One conditional write lets a single side win, for good |
| Treat a missing pin, head, intent or page as corruption | It must never read as an empty inventory |
| Refuse a store without version tags | The conditional write is the only fence |
| Return `Unconfirmed` when the outcome is unknown | The caller reconciles the same identity |

A frozen set proves which groups were admitted. It does not prove their current
members, and it does not permit starting, removing or releasing a replica.

## Module map

| File | Owns |
| --- | --- |
| [groups.rs](groups.rs) | Group admission, freeze, import and paging. The range directory and fleet imports call it |
| [mod.rs](mod.rs) | Head storage, the genesis pin, the recovery claim, and births of single-cell histories |
| [import.rs](import.rs) | The import of single-cell histories |
| [wire.rs](wire.rs) | The stored head, its modes and their validation |

Both kinds of birth share one head and the bounded index pages of
[coordination_index.rs](../coordination_index.rs). Running hosts admit only groups.

## Test a change

```sh
cargo nextest run --locked -p cellar-main --test native_cell_groups_catalog --test-threads=1
```
