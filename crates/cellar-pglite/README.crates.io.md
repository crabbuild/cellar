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
signed integers, floats, text and bytes. Numeric, UUID, JSON, JSONB,
date, time, timestamp, interval, inet and cidr values use tagged strings
and PostgreSQL's text codecs. Timestamps with time zones render in UTC.

A failed or lost response after submission can mean a write committed. Reconcile it before retrying.

## Partition by tenant

Bind two independent PGlite database IDs as `EAST` and `WEST` and apply
the same schema to each. Route reads and writes by a stable numeric key.

```rust
use cellar::sdk::sql::postgres::{PostgresShards, Value};

let tenants = PostgresShards::new(&context, &["EAST", "WEST"])?;
let db = tenants.for_key(tenant_id);
db.prepare("UPDATE accounts SET visits = visits + 1 WHERE tenant_id = $1")
    .bind([Value::Int64(i64::try_from(tenant_id)?)])
    .all(&context).await?;
```

The index is the key modulo the number of bindings. Changing the count
or order requires migrating the affected data. Each shard has its own
owner, disk reservation and recovery history. Transactions stay on one shard.

## Durability and limits

```mermaid
flowchart LR
    A["Rust client"] --> B["SQL cell owner"]
    B --> C["PGlite helper"]
    C --> D["Flushed WAL"]
    D --> E["Conditional archive head"]
    D --> G["Eligible fleet peers"]
    E --> F["Cellar output gate"]
    G --> F
    E --> H["Optional standby"]
```

- One active owner serializes transactions. A group can share a storage
  publication. Each transaction retains its own commit outcome.
- A conditional archive head selects the base and contiguous WAL. An
  eligible fleet can prove a small WAL group earlier. One later group can
  execute privately during publication. Its replies wait for the earlier
  archive update and their own durability proof.
- The default database budget is 12 GiB including indexes and catalogs.
  A 10 GiB heap needs additional room for indexes, bloat and growth.
  [StorageLimits](https://github.com/crabbuild/cellar/blob/v0.4.1/crates/cellar-pglite/limits.rs) also bounds retained WAL and reserves scratch
  capacity. Use separate private directories for the source and standby.
- A helper fault fences admission while Cellar recovers the published
  history. Do not rely on the temporary data directory as a backup.
  Collection reclaims old objects after a new base is published.
- A bounded queue can reject work before execution. Checkpoints and remote
  storage latency can still stall a query. There is no hard latency guarantee.
- Treat the helper as trusted native code. Keep its executable and scratch
  directory private to the host. Keep cluster builds and architectures identical.

## Host options and operations

Native hosts can configure the [generation](https://github.com/crabbuild/cellar/blob/v0.4.1/crates/cellar/runtime/generation.rs)
before starting the runtime. The standby needs matching PostgreSQL 17.5
client tools on every recovery node. Supply a short absolute directory
for private Unix sockets and enough space for the standby and backups.

```rust
use cellar::sdk::sql::postgres::{StandbyOptions, StorageLimits};

let generation = generation
    .with_pglite_limits(StorageLimits::default())?
    .with_pglite_standby(StandbyOptions {
        directory: "/mnt/standby".into(),
        tools: "/opt/postgres-17.5/bin".into(),
    })?;
```

Alternatively, `with_pglite_lazy_restore(true)` can defer large relation
chunks on full restores without a standby. The first write hydrates all
remaining chunks and publishes a complete base. Both options are opt-in.

```sh
cellar sql postgres status reports-pg --bucket NAME
cellar sql postgres checkpoint reports-pg --bucket NAME
cellar sql postgres snapshot reports-pg --bucket NAME
```

Status includes activation counters and `stages` with sample counts, total
and maximum microseconds. Compare changes in totals and counts over the
same interval. SQL, quota and commit times are inside helper time. Socket
exchanges and WAL publications cover groups and can overlap.

A standby receives confirmed WAL asynchronously. A snapshot drains the
delivery queue, then creates a full parent on the first request and
independent deltas thereafter.

[Helper tests](https://github.com/crabbuild/cellar/blob/v0.4.1/crates/cellar-pglite/tests/native.rs) · [Owner recovery test](https://github.com/crabbuild/cellar/blob/v0.4.1/crates/cellar/tests/support/postgres_binding.rs)
