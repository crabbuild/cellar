<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-ltx

Copy a live SQLite database to a replica, and restore it from there.

The crate reads committed transactions from SQLite's write-ahead log (WAL) and writes
them as LTX files. It runs inside your process. The
[`cellule` host](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule/README.md) uses it to store and recover every cell.

![SQLite WAL capture produces L0 LTX segments; replica storage supports restoration or page-on-demand access.](https://raw.githubusercontent.com/crabbuild/cellule/v0.4.1/docs/diagrams/ltx-replication.svg)

## Replicate and restore a database

```rust
use cellule_ltx::{Db, FileReplicaClient, Replica};

// Open the managed database before any other connection writes to it.
let db = Db::open("app.sqlite")?;
let mut replica = Replica::new(db, FileReplicaClient::new("replica"));

let writer = rusqlite::Connection::open("app.sqlite")?;
writer.execute_batch("CREATE TABLE counter(value INTEGER); INSERT INTO counter VALUES (1)")?;

replica.db_mut().expect("attached database").sync()?; // WAL to local LTX files
replica.sync().await?;                                 // local LTX files to the replica
replica.restore("restored.sqlite").await?;             // replica to a new database
```

Your application keeps its own SQLite connections. `Db` takes over checkpoints, so
that no commit leaves the WAL before it is captured.

> [!IMPORTANT]
> A captured file is a local copy, not a durability proof. The Cellule host adds
> ownership, fencing and the [output gate](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/06-storage-transactions.md#durability-and-external-side-effects)
> that hold a reply until its write is proven. If you use this crate alone, a commit
> is safe only after `Replica::sync` returns.

## Find your way

| You want to | Start with | Source |
| --- | --- | --- |
| Capture commits | `Db` | [db](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/db/mod.rs), [wal.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/wal.rs) |
| Copy captured files to a replica | `Replica` | [replica.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/replica.rs) |
| Restore, up to a transaction if you like | `restore` | [replica.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/replica.rs) |
| Store replicas somewhere new | `ReplicaClient` | [client](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/client/mod.rs) |
| Use a directory or an object store | `FileReplicaClient`, `ObjectStoreClient` | [file.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/client/file.rs), [object_store.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/client/object_store.rs) |
| Merge a level into the next one | `ReplicaCompactor` | [replica_compactor.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/replica_compactor.rs) |
| Merge any files that follow each other, up to a whole database | `FileMerge` | [merge.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/merge.rs) |
| Open a database before it is fully downloaded | `paged`, `paged_vfs` | [paged.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/paged.rs), [paged_vfs.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/paged_vfs.rs) |
| Pack the files of many cells into one object | `bundle` | [bundle.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/bundle.rs) |
| Read or write the file format | `ltx` | [ltx.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/ltx.rs), [format reference](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/reference/ltx-format.md) |
| Build verified, immutable images for Raft | `GenerationStore` | [apply.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/apply.rs), [generation.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/generation.rs) |
| Encode a full image with bounded memory | `stream_snapshot` | [stream_snapshot](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/stream_snapshot/mod.rs) |
| Supply a clock, files and blocking work | `LtxHost`, `FileSystem` | [host.rs](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/host.rs) |

The `internal` module and the [extent store](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/src/extent/mod.rs) behind it serve the
Cellule host. They have no compatibility guarantee.

## How history is stored

Each LTX file covers a range of transaction IDs, and its name holds the first and the
last one in hexadecimal. Compaction merges neighbors into a higher level, so a restore
reads fewer files:

```text
replica/ltx/
├── 0/   captured commits              0000000000000001-0000000000000001.ltx
├── 1/   merged from level 0           0000000000000001-0000000000000040.ltx
├── …    merged again, up to level 8
└── 9/   snapshots, a whole database   0000000000000001-0000000000000100.ltx
```

A restore starts from the newest snapshot, if there is one, and applies the files that
follow it. It writes a temporary file, syncs it, and renames it into place. It refuses
to overwrite an existing database.

Compaction publishes a new file and never deletes its sources. The host decides when
old files may go.

## Choose a capture mode

| Call | Use it when | After a crash |
| --- | --- | --- |
| `Db::open`, then `sync` | You want one call for capture and checkpoints | Capture continues from the saved position |
| `Db::open`, then `capture` and `checkpoint_if_due` | You schedule checkpoints yourself | The same |
| `Db::open_replicated_with_host` | You prove every write elsewhere before you acknowledge it. Commits and passive checkpoints then wait for no sync | Recover from the replica. Reuse the local copy only after a final `sync_replication_cursor` and `close_and_sync` |
| `Db::open_disposable_with_host` | The database is a scratch copy of an image that is safe elsewhere | Discard the copy and its files |

`capture` still runs a checkpoint when the WAL has grown long enough. To send a cut on
its way first, call `capture_before_checkpoint`, and `checkpoint_if_due` after it.

A replicated writer still has to notice a page that the disk failed to write. After a
checkpoint, run the sync from `take_owed_sync` on a thread that no commit waits for. If
it fails, the writer refuses every later capture, so rebuild it from the replica. A
capture of the whole database syncs the files itself first.

## Rules for contributors

Break one of these and a cell can lose data:

- **Open `Db` first.** After a crash, a connection that writes before `Db::open` can
  make capture skip commits.
- **Capture is not proof.** Never acknowledge a write because an LTX file exists.
  Replicated and disposable capture skip local syncs, so their bytes need a separate
  proof.
- **Verify before use.** Check an image's digest, checksums and geometry before you
  read it. Reopening a file by name proves nothing about its content.
- **Never change a published image.** Build a new one beside it.
- **Holding an image grants no authority.** Only the host decides who owns a cell or
  leads a group.
- **Stop after a failed sync.** The written pages may already be gone. The store
  refuses more work until you close and recover it.
- **Teach readers first.** Every node must read a format before any node writes it.
- **Go through the host.** Use `LtxHost` and `FileSystem` for time, files and blocking
  work, so tests can inject failures.

## File compatibility

Two layouts of a page share LTX file version 3. This crate reads both:

| Layout | Written by | Litestream v0.5.11 | Litestream v0.5.16 |
| --- | --- | --- | --- |
| LZ4 frame | Cellule's level 0 capture | Reads it | Reads it |
| LZ4 block | Cellule's compaction, LTX v0.5.2 | Cannot read it | Reads it |

The Cellule host compacts by default. In a fleet that still has nodes without block
support, set `CELLULE_LTX_COMPACTION=0` until you have upgraded them all.

## Features

| Feature | Adds |
| --- | --- |
| `s3` (default) | `ObjectStoreClient` for S3 and compatible stores |
| `gcs` | Google Cloud Storage |
| `azure` | Azure Blob Storage |

A feature compiles a client. It does not supply credentials, or prove that a provider
honors the conditional writes that Cellule needs.

The linked SQLite must be 3.51.3 or newer, which contains the WAL-reset fix.

## Test a change

```sh
cargo check -p cellule-ltx --no-default-features --locked
cargo check -p cellule-ltx --all-features --locked
cargo test --locked -p cellule-ltx --test checkpoint_scheduling
```

The tests live in [`tests/`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/tests/checkpoint_scheduling.rs), because the library test
target is off. A change to capture or restore also needs the host's crash and recovery
tests:

```sh
cargo test -p cellule --test native_raft_ltx --locked -- --test-threads=1
```

Read [testing and qualification](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/19-testing-qualification.md) for the rest.

## Provenance and attribution

This crate began as a read-only snapshot of
[rustyriver](https://github.com/mikenomitch/rustyriver), a Rust reimplementation of
Litestream v0.5 and the LTX format. Cellule maintains it independently of the upstream
branch.

Attribution for the vendored and ported work:

- **rustyriver**: Copyright 2026 The rustyriver authors, licensed under the Apache
  License, Version 2.0.
- **[Litestream](https://github.com/benbjohnson/litestream)**: Copyright (c) Ben
  Johnson and the Litestream authors, licensed under the Apache License, Version 2.0.
  The original replication behavior comes from tag v0.5.11. The block format follows
  tag v0.5.16, because it includes LTX v0.5.2.
- **[LTX file format and reference implementation](https://github.com/superfly/ltx)**,
  tag v0.5.2: Copyright (c) Superfly, Inc., licensed under the Apache License, Version
  2.0.
- **[pierrec/lz4 block compressor](https://github.com/pierrec/lz4)**, tag v4.1.23:
  Copyright (c) 2015 Pierre Curto, licensed under the BSD 3-Clause License. The Rust
  port preserves the exact compressed bytes that the LTX v0.5.2 writer produces.

Cellule omits Litestream's object-storage leaser. Cellule's own conditional ownership
record carries an epoch, and the LTX prefix includes that epoch. A second lease for
replicas would compete with it.

[LICENSE](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/LICENSE) holds the Apache License, Version 2.0.
[LICENSE.pierrec-lz4](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-ltx/LICENSE.pierrec-lz4) holds the BSD 3-Clause License.
