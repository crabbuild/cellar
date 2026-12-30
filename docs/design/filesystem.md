<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cell filesystem

Purpose: Give each cell a durable, bounded filesystem whose changes commit with its business state.

Status: **Implemented** · [Usage](../../crates/cellule/application/filesystem/README.md) · [Example](../../examples/filesystem/README.md) · [Code](../../crates/cellule/application/filesystem/mod.rs)

An agent saves a report and records that the report is done. If the file and the
record live in two systems, a crash can leave one without the other. Cellule keeps
both in the cell's SQLite database, so they commit, replicate and recover together.

![An invocation opens files through context.fs or tx.fs. Files and receipts commit in one SQLite transaction, and a barrier or the output gate proves them durable.](../diagrams/filesystem-contract.svg)

## How a write becomes durable

```mermaid
sequenceDiagram
    participant H as Handler
    participant F as tx.fs()
    participant S as Cell SQLite
    participant P as Durability proof
    H->>F: Write /notes.txt
    Note over F: Check owner, transaction, path and quota
    F->>S: Store chunks and metadata
    H->>S: Store the receipt, then commit
    H->>P: sync().await
    P-->>H: Proven
```

A return value means a local commit. Only `sync`, `fsync` or the output gate that
holds your reply waits for proof. Closing a file proves nothing.

## How bytes are stored

```text
cell database
├── your tables and keys
└── Cellule's file tables
    ├── entry    directory + name   ──►  inode
    ├── inode    kind, mode, size, times, version
    └── chunk    inode + position   ──►  64 KiB of bytes
```

- An edit in place rewrites only the chunks that it touches. A hole in a sparse
  file takes no space.
- Removing or shortening a file returns its space later. A background task
  reclaims chunks in small steps, and they count against the quota until then.
- Files add no second database, upload path or recovery path.

## Use it

Enable the filesystem for a class that you already registered:

```rust
let registry = registry.filesystem("Notebook", filesystem::Policy::default())?;
```

Then change files and state in one transaction:

```rust
context.storage()?.tx(|tx| {
    tx.fs()?.write_file("/notes.txt", b"hello\n")?;
    tx.put_json("entries", &json!(1))?;
    Ok(())
})?;
context.fs()?.sync().await?;
```

Python and JavaScript hosts call `Source::filesystem` with the same arguments.
Guest code sends the changes as one batch, because it cannot run a closure inside
the transaction:

```python
from base64 import b64encode

await ctx.storage.apply(
    filesystem_mutations=[
        {"op": "write_file", "path": "/notes.txt", "data_base64": b64encode(b"hello\n").decode()}
    ],
    puts={"entries": 1},
)
text = await ctx.fs.read_file("/notes.txt")
await ctx.fs.sync()
```

```js
import { bytesToBase64, utf8 } from "@cellule/sdk";

await ctx.storage.apply({
  filesystem_mutations: [
    { op: "write_file", path: "/notes.txt", data_base64: bytesToBase64(utf8("hello\n")) },
  ],
  puts: { entries: 1 },
});
const bytes = await ctx.fs.readFile("/notes.txt");
await ctx.fs.sync();
```

## Guarantees

| Concern | Behavior |
| --- | --- |
| Atomicity | Changes made through `tx.fs()` commit or roll back with the transaction. Outside one, each call commits by itself. |
| Ownership | Every call checks the running invocation and the current owner. A handle expires with its invocation or transaction. |
| Concurrency | `edit_file` and batch checks name the version you read, and refuse a file that changed since. |
| Isolation | Each root cell has one filesystem. No path, including `..`, leaves it. |
| Recovery | Files return with the rest of the cell. Open handles do not. |
| Quotas | Cellule checks growth before it writes. A lowered quota still lets you delete. |

Every error carries an `errno`, an operation, and an outcome:

| `Outcome` | In Python and JavaScript | It means |
| --- | --- | --- |
| `NotApplied` | `not_committed` | This call changed nothing |
| `LocallyCommitted` | `locally_committed` | The first `completed_bytes` bytes committed |
| `Unknown` | `unknown` | The change may have committed |

After an unknown outcome, look for a receipt that you committed with the change. A
file version is not enough: recovery can drop an unproven write, and a later write
can then reuse its number.

## Limits

- `FilesystemLimits` bounds file size, total size, handles, paths and the work of
  one transaction. It sets ceilings, not a capacity promise, so
  [measure your workload](../../tools/perf/filesystem.md).
- A stored chunk takes 64 KiB even for a tiny file. Keep many small values as keys
  or rows.
- One call moves a bounded number of bytes. Step through a large file with `pread`
  and `pwrite`.
- There are no links, locks, extended attributes or ownership changes. Call
  `capabilities()` to see what a cell supports.
- Facets and stateless handlers have no filesystem.
- A program in a container cannot see these files. [Mounting](mounted-filesystem.md)
  them is a proposal.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Store files in the cell's SQLite database | One transaction, proof and recovery path covers files and state | A host directory, or a second database |
| Give each cell one filesystem | The cell is the unit of ownership and isolation. Share files through a cell that serves them over RPC. | Volumes that several cells mount |
| Return checked SDK handles | Each call can verify ownership, transaction and quota | Operating system descriptors, which outlive ownership |
| Implement it once, in Rust | Every language gets the same limits, errors and recovery | One port per language |
| Keep mounts out of the core | Cells need no kernel privileges | A FUSE mount for every cell |

## Code map

| Concern | Source |
| --- | --- |
| Operations, handles and helpers | [application/filesystem](../../crates/cellule/application/filesystem/mod.rs) |
| Quotas and errors | [limits.rs](../../crates/cellule/application/filesystem/limits.rs), [error.rs](../../crates/cellule/application/filesystem/error.rs) |
| Stored format and reclamation | [storage/sqlite/filesystem](../../crates/cellule/storage/sqlite/filesystem/mod.rs) |
| Python and JavaScript bridge | [cellule-guest](../../crates/cellule-guest/filesystem.rs) |
| Replay-safe file tools for agents | [JavaScript](../../packages/cellule-sdk/filesystem-tools.js), [Python](../../crates/cellule-python/python/cellule_filesystem_tools.py) |
| Operator inspection | [fleet/management](../../crates/cellule/fleet/management/filesystem.rs) |
| Conformance tests | [native_filesystem.rs](../../crates/cellule/tests/native_filesystem.rs) |
