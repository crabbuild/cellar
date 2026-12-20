<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cell filesystem API

Read and write files that belong to one cell. They live in its SQLite database, so
they commit with its state and follow it to a new owner.

This page shows how to use the API. The [design](../../../../docs/design/filesystem.md)
explains how a write becomes durable and what Cellar guarantees.

## Start here

Enable files for a class after you register it:

```rust
let registry = registry.filesystem("Notebook", filesystem::Policy::default())?;
```

Then open a file from any handler of that class:

```rust
use cellar::sdk::filesystem::{OpenOptions, Seek};

let fs = context.fs()?;
let file = fs.open("/notes.txt", OpenOptions::read_write().create(true))?;
file.write_all(b"hello\n")?;
file.lseek(Seek::Start(0))?;
let mut data = [0; 6];
file.read_exact(&mut data)?;
file.fsync().await?;
file.close()?;
```

| Host | Enable files with |
| --- | --- |
| Rust | `Registry::filesystem(class, policy)` |
| Python and JavaScript | `Source::filesystem(class, policy)` |
| A class hosted on Raft | `RaftClass::filesystem(policy)`. Queries can read files, and only commands can change them. |
| Your own `Application` | `Application::filesystem_policy`, which refuses by default |

## Choose a call

| You want to | Call |
| --- | --- |
| Read or write a small file in one step | `read_file`, `write_file` |
| Publish new content while readers keep the old file open | `replace_file` |
| Change bytes only if nobody else changed the file | `edit_file` with the `FileVersion` you read |
| Work through a large file | `open`, then `pread` and `pwrite` |
| Append to a log | `OpenOptions::write_only().append(true)`, then `write_all` |
| List a large directory | `read_dir`, with the cursor from the last page |
| Make, move and remove entries | `mkdir`, `rename`, `unlink`, `rmdir` |
| Inspect a file or the space left | `stat`, `statvfs` |
| Wait for the durability proof | `sync().await`, or `fsync().await` on a file |

Python uses the same names on `ctx.fs`, and JavaScript uses camel case, such as
`readFile`. There every call is awaited, and 64-bit numbers are `int` and `bigint`.

## Commit files with your state

A call on `context.fs()` commits by itself. To commit several changes together, take
the filesystem from the transaction:

```rust
context.storage()?.tx(|tx| {
    tx.fs()?.write_file("/result.json", result_bytes)?;
    tx.put_json("result", &receipt)?;
    Ok(())
})?;
```

Check the operation ID before you repeat a command, as in
[make a command safe to retry](../../../../docs/06-storage-transactions.md#make-a-command-safe-to-retry).
For agents, the [JavaScript](../../../../packages/cellar-sdk/filesystem-tools.js) and
[Python](../../../cellar-python/python/cellar_filesystem_tools.py) file tools do this
for you.

## Handles

A handle works only where you opened it:

```mermaid
stateDiagram-v2
    [*] --> Open: open or opendir
    Open --> Open: read, write, seek
    Open --> Closed: close
    Open --> Expired: the invocation or transaction ends
    Closed --> [*]
    Expired --> [*]
```

- Keep the path, not the handle, for later work.
- A handle from outside a transaction does not work inside it, or the reverse.
- `dup` shares one position. Two calls to `open` have separate positions.
- An open file stays readable after you rename or remove its path.
- `write` and `read` can move fewer bytes than you asked. `write_all` and
  `read_exact` loop for you.
- A failed `write_all` can leave its first `completed_bytes` in the file. Use a
  transaction to keep all or nothing.

## Errors

| `errno` | Cause |
| --- | --- |
| `EACCES` | The class has no filesystem, or the file mode denies the call |
| `EOPNOTSUPP` | The call came from a facet, or uses a mode that Cellar does not support |
| `EBADF` | The handle is closed, expired, from another transaction, or opened without that access |
| `ESTALE` | The handle belongs to another invocation, or the cell has moved |
| `EROFS` | The class has a read-only policy |
| `EBUSY` | `edit_file` found another version, with code `Conflict`, or the call would remove the root |
| `EFBIG` | The file, or the buffer of a whole-file call, is over its limit |
| `EDQUOT` | The cell's quota, or the work allowed in one transaction, is used up |
| `EMFILE`, `ENFILE` | Too many open handles in this cell, or on this host |
| `ENOSPC` | The host's disk is full |
| `EIO` | Storage failed. The outcome is unknown. |

The rest, such as `ENOENT`, mean what they mean in POSIX. Read `outcome` before you
retry: the [design](../../../../docs/design/filesystem.md#guarantees) lists its values.

## Paths and metadata

- Paths start at the cell's root, and `..` stops there.
- Names are bytes, case-sensitive and not normalized. Python and JavaScript accept
  `bytes` and `Uint8Array` for a name that is not UTF-8.
- Every cell has one logical user and group. Mode bits apply to that owner, and
  `Policy::creation_mask` works like a umask.
- Access times are not recorded.
- `read_dir` returns real entries only. `readdir` on an open directory also returns
  `.` and `..`.

## Limits

Set `CellLimits::filesystem` before the host starts. The
[definitions](limits.rs) hold the defaults.

| Option | Plan for it when |
| --- | --- |
| `max_allocated_bytes`, `max_inodes` | One cell stores many files. Space that waits for reclamation still counts. |
| `max_file_helper_bytes` | You use whole-file calls. Read larger files in steps. |
| `max_transaction_operations`, `max_transaction_bytes` | One transaction changes many files. A rollback does not give work back. |
| `max_handles`, `max_host_handles` | Handlers keep many files open |

Python and JavaScript also share their limits with the rest of a call. Ask
`capabilities()` for the values in effect.

- **Read-only classes.** `Policy { read_only: true, ..Policy::default() }` refuses
  every file change. The class can still change its keys and rows.
- **Erasing a cell.** `storage.delete_all()` refuses while files, open handles or
  unreclaimed space remain. Remove the files first.

## Inspect a cell's files

Operators can read usage and browse files, but not change them, through the
[console](../../../cellar-admin/README.md) or
[`FleetClient`](../../fleet/management/filesystem.rs). A cell's scope is its class and
ID:

```rust
let page = client.filesystem_cells("Notebook", None, 20).await?;
for scope in &page.scopes {
    println!("{scope}: {:?}", client.filesystem(scope).await?);
}
```

## Test a change

```sh
cargo test --locked -p cellar-main --lib filesystem -- --test-threads=1
cargo test --locked -p cellar-main --test native_filesystem -- --test-threads=1
cargo test --locked -p cellar-main --test native_node filesystem -- --test-threads=1
```

[Filesystem measurements](../../../../tools/perf/filesystem.md) cover large files and
recovery. The [notebook example](../../../../examples/filesystem/README.md) is the
smallest complete application.
