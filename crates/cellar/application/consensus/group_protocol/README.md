<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cell-group entry encoding

Encode and decode the entries of a shared group's Raft log, where each entry names
the cell that it changes.

[Cell groups](../../../../../docs/design/multi-raft/cell-groups.md) · [Group owner](../../../durability/raft/cell_groups/owner.rs) · [Tests](../../../tests/native_cell_groups_contracts.rs)

```text
+----------+---------+-------------+--------------+--------+-----------+----------+
| CLRCGE01 | marker  | header size | payload size | header | LTX files | SHA-256  |
| 8 bytes  | u32 = 1 | u32         | u64          |        |           | 32 bytes |
+----------+---------+-------------+--------------+--------+-----------+----------+
                                                       |
  domain digest, group history, route epoch, birth and schema digests,
  proposal ID, command tag, command fields
```

Integers are big-endian. The digest covers everything before it.

## Decode an entry

The caller passes the route that it expects:

```rust
let entry = CellGroupEntry::decode(&encoded, &route, limits)?;
if let GroupCommand::Mutation(update) = &entry.command {
    update.check_base(&current)?;
}
```

Decoding borrows the payload and checks lengths, the digest, the domain and the
route before it reads any variable-length field. It proves no quorum, and it does
not verify the pages inside the LTX files.

## Commands

| Tag | Command | The log carries it to |
| --- | --- | --- |
| 1 | `Mutation` | Move one cell from its exact base image to the next sequence, and say which alarms and events it now has waiting |
| 2 | `Enroll` | Create a cell at sequence 1, with its complete initial LTX chain |
| 5 | `Seal` | Stop a parent group before a split or merge |
| 7 | `Activate` | Let a published child, or a recovered group, serve |
| 8 | `PreparePark` | Start hibernating an idle group |
| 9 | `Retire` | Leave a permanent tombstone for a parent group |
| 3, 4, 6 | `Membership`, `Checkpoint`, `Install` | Nothing. The codec accepts them, and the group owner refuses them |

Membership changes travel as Raft configuration entries. Checkpoints travel as
Raft snapshots.

## Invariants

| Rule | Reason |
| --- | --- |
| Call `check_base` before any image work | A valid frame does not prove that the mutation follows the cell's current version |
| Carry the full initial image in `Enroll` | A majority that stores only a reference could lose the bytes with the proposing node |
| Refuse unknown tags, domains and trailing bytes | Two replicas must never read one entry differently |
| Check every limit before allocating | Entries arrive from the network |
| Treat the digest as corruption detection | It authenticates nobody |
| Change the domain string when the meaning changes | The marker stays at 1, and nodes with another domain refuse the entry |

## Module map

| File | Owns |
| --- | --- |
| [types.rs](types.rs) | Commands, limits and the checks that need no bytes |
| [codec.rs](codec.rs) | The frame, the header fields and bounded decoding |

## Test a change

```sh
cargo nextest run --locked -p cellar-main --test native_cell_groups_contracts --test-threads=1
```
