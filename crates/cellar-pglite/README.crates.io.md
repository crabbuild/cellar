<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# cellar-pglite

Run a named SQL database on PostgreSQL 17.5 in a dedicated native process.
The optional helper links PGlite. The host exchanges bounded messages over
a private socket and publishes physical backups and WAL to Cellar storage.

[Database design](https://github.com/crabbuild/cellar/blob/v0.4.1/docs/design/pglite-wal.md) · [Rust binding](https://github.com/crabbuild/cellar/blob/v0.4.1/crates/cellar/application/sql/postgres.rs) · [Replication](https://github.com/crabbuild/cellar/blob/v0.4.1/crates/cellar/durability/postgres/mod.rs)

> Experimental. Use a fresh database identity and a compatible helper on every owner.

## Select the engine

Enable the `pglite` feature on `cellar-main` for the native Rust application
and deployment CLI. Build the helper for the same target and install it next
to the host executable. An embedded host can set an absolute path with
`Generation::with_pglite_helper`.

```sh
cargo build --locked -p cellar-pglite --features native --bin cellar-pglite
cargo build --locked -p cellar-main --features pglite --bin cellar
```

Declare SQL bindings in the native application's `project.json`.

```json
{
  "bindings": [
    {"type": "sql", "name": "DB", "database_id": "accounts"},
    {"type": "sql", "name": "REPORTS", "database_id": "reports-pg", "engine": "pglite"}
  ]
}
```

An omitted engine or `sqlite` retains SQLite and LTX. All names for a
database ID must agree on the engine. Use a new identity to change engines.
Apply transactional DDL with `cellar sql` from `migrations-postgres/`, or
specify a project-relative `migrations_dir` on each binding.

```rust
use cellar::sdk::sql::postgres::Value;

let reports = context.sql("REPORTS")?.postgres()?;
let row = reports.prepare_read_only("SELECT $1::bigint AS count")
    .bind([Value::Int64(42)])
    .first(&context).await?;
assert_eq!(row, Some(vec![Value::Int64(42)]));
```

Use `prepare` for writes, `RETURNING` for generated values and `batch` for
an atomic transaction. Parameters and rows support typed nulls, booleans,
signed integers, floats, text and bytes. A failed or lost response after
submission can mean a write committed. Reconcile it before retrying.

## Durability and limits

```mermaid
flowchart LR
    A["Rust client"] --> B["SQL cell owner"]
    B --> C["PGlite helper"]
    C --> D["Flushed WAL"]
    D --> E["Conditional archive head"]
    E --> F["Cellar output gate"]
```

- One active owner serializes transactions. A group can share a storage
  publication. Each transaction retains its own commit outcome.
- The durable path uses a full physical base and contiguous WAL with bucket
  proof. The fleet log fast path, Raft SQL, live standby reads and incremental
  snapshots are outside this implementation.
- A cold activation downloads and verifies the archive and takes a new base
  before serving. Plan for a full local copy, WAL space and archive retention.
  Superseded immutable objects need a separate retention policy.
- A bounded queue can reject work before execution. Checkpoints and remote
  storage latency can still stall a query. There is no hard latency guarantee.
- Treat the helper as trusted native code. Keep its executable and scratch
  directory private to the host. Keep cluster builds and architectures identical.

[Helper tests](https://github.com/crabbuild/cellar/blob/v0.4.1/crates/cellar-pglite/tests/native.rs) · [Owner recovery test](https://github.com/crabbuild/cellar/blob/v0.4.1/crates/cellar/tests/support/postgres_binding.rs)
