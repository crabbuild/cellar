<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Optional PGlite databases and WAL replication

Purpose: Let a Rust application select PostgreSQL for a named SQL database while keeping SQLite and LTX as the default.

Status: **Experimental** · [Build and usage](../../crates/cellar-pglite/README.md) · [Transaction boundaries](../06-storage-transactions.md) · [Fleet durability](fleet-durability.md)

## Decision

Use the [named SQL cell](../../crates/cellar/runtime/contracts.rs) as the
ownership and recovery boundary. Each active PostgreSQL database gets one
private native PGlite process and one physical cluster. PostgreSQL replays
its own physical changes, including schema and index changes. This avoids
repeating nondeterministic SQL during recovery.

```mermaid
flowchart LR
    A["Rust SDK or SQL operator"] --> B["Database cell owner"]
    B --> C{"Stored engine"}
    C --> D["SQLite and LTX"]
    C --> E["Native PGlite process"]
    E --> F["Physical base and WAL"]
    F --> G["Conditional bucket head"]
    G --> H["Cellar output gate"]
    F --> I["Eligible fleet log"]
    I --> H
    I --> G
    G --> J["Optional standby"]
    D --> H
```

## Application contract

Select the engine on the SQL binding in the primary or cohosted native
application. The CLI and host need the `pglite` feature. Build the helper
with its `native` feature and install it alongside each host.

```json
{
  "bindings": [
    {"type": "sql", "name": "DB", "database_id": "accounts"},
    {"type": "sql", "name": "REPORTS", "database_id": "reports-pg", "engine": "pglite"}
  ]
}
```

Omission or `sqlite` retains the existing SQLite contract. All aliases of an
identity must agree. Deployment metadata, the `pglite-v1` capability and
the stored engine must match. Use a fresh database ID to change engines.
Keep ordinary cell storage, facets, bookmarks and Raft SQL on SQLite.

```rust
use cellar::sdk::sql::postgres::Value;

let reports = context.sql("REPORTS")?.postgres()?;
let rows = reports.prepare_read_only("SELECT title FROM reports WHERE id = $1")
    .bind([Value::Int64(7)])
    .all(&context).await?;
```

[Prepared statements](../../crates/cellar/application/sql/postgres.rs) use
typed parameters and mixed text and binary results. A batch uses a single transaction.
Independent requests retain independent commit outcomes even when they share
a storage publication. PostgreSQL enforces read-only transactions. Application
SQL runs under a restricted role with a statement allowlist. Transaction
control, session changes, unlogged tables and extensions are unsupported.

For independent tenants, `PostgresShards` routes a numeric key to one of
several distinct binding identities by modulo. Keep the binding order and
count stable. Each shard has a separate owner and recovery history.
Transactions cannot span shards.

The [operator](../../crates/cellar/cli/sql_cli.rs) runs migrations through
the same owner. A migration and its protected history entry commit together.
Use separate migration directories for the two SQL dialects.

## Capture and prove a write

1. The [owner](../../crates/cellar/durability/postgres/mod.rs) admits eight
   queued, executing or unproven requests. Up to 32 more wait in order.
   Both queues share an 80 ms deadline, shortened by the caller's deadline.
   The owner completes or fences issued writes even after the caller disconnects.
2. The [helper](../../crates/cellar-pglite/helper/sql.rs) updates a protected
   ticket inside the write transaction, commits synchronously and samples
   the flushed WAL position. PostgreSQL compresses full-page images with
   PGLZ. A ticket identifies a commit. An LSN identifies a byte offset.
3. A physical slot protects the exact interval from the last proven end
   through the flushed end. [Capture](../../crates/cellar/durability/postgres/physical.rs)
   crosses segment boundaries and includes intervening PostgreSQL records.
4. The [journal](../../crates/cellar/durability/postgres/journal.rs)
   embeds up to 8 KiB per group. At 16 KiB it stages the window alongside
   external WAL before conditionally replacing the head. Each activation
   claims a new head version to fence stale publishers.
5. For groups up to 128 KiB, the [fleet path](../../crates/cellar/durability/postgres/fleet.rs)
   can prove writes through an eligible log epoch. The
   output gate rechecks that grant. A lost grant requires archive proof.
   The [pipeline](../../crates/cellar/durability/postgres/pipeline.rs)
   may execute one later group privately. Its results and subsequent
   publication wait for the preceding archive update.
6. [Log pins](../../crates/cellar/durability/log/postgres.rs) prevent
   truncation or reconfiguration across unarchived PostgreSQL rows. During
   takeover the existing follower gather folds the predecessor's contiguous
   suffix before a new generation claims the database. A gap, a mismatched
   boundary or an incompatible engine prevents recovery.

The owner estimates group size from SQL execution time and WAL volume.
Under pressure, the estimated SQL budget rises from 4 to 8 ms as publication
slows. A completed proof ends gathering. The fleet checks actual WAL bytes.

Slow proofs retain their slots without aging the unclaimed backlog. Each
transaction keeps its own ticket. Failed publication fences subsequent results,
including reads. The standby reuses captured bytes up to 128 KiB per group,
checks every digest and publishes the contiguous end of each queued batch.

Archive cleanup yields to SQL traffic and file synchronization between
objects. Shutdown waits for the current operation. A later sweep can
revisit uncollected objects using the new backup’s live set.

## Retain, restore and reopen

The [supervisor](../../crates/cellar/durability/postgres/supervision.rs)
fences pending work after a fault. It reconciles ambiguous publication
against the same generation and limits replacement attempts. Each backend
starts from a private reconstruction of the [base](../../crates/cellar-pglite/archive.rs)
and WAL. The cluster, build, timeline, recovered ticket and flushed end
must match the selected history before admission. No speculative local tail
participates in recovery.

The default path verifies a full base and takes a replacement with writes
quiesced. It reuses verified pieces. [Collection](../../crates/cellar/durability/postgres/collection.rs)
removes unreachable objects in older generations after publication.

An optional [lazy restore](../../crates/cellar-pglite/paging.rs) leaves
full 4 MiB chunks of large user relations sparse. The helper verifies
each fault before PostgreSQL accesses that range. A 64 MiB cache shares
verified bytes across activations of the same database. WAL, catalogs and
auxiliary forks remain eager. A mutation first completes hydration.

## Standby snapshots

An optional [standby](../../crates/cellar/durability/postgres/standby.rs)
replays on the source timeline over a private Unix socket. One bounded
[delivery worker](../../crates/cellar/durability/postgres/delivery.rs) copies
confirmed groups in order. The owner drains it before moving the physical
slot, taking a snapshot or closing. A snapshot checkpoints the source and
freezes the feed at a known cut.

The source can serve requests during staging until it must catch up. The
owner verifies any additional captured WAL before replacing the head.
Recovery combines the parent and selected delta before replay. The standby
never serves application reads or proves commits.

## Operating limits

- [Quotas](../../crates/cellar-pglite/limits.rs) default to 12 GiB of
  database storage, 256 MiB of retained WAL, a 2 GiB rebase threshold and
  a 512 MiB free-space floor. Statements can consume temporary space
  before rollback. Reservations account for capacity inside one host.
- [Quota accounting](../../crates/cellar-pglite/helper/budget.rs) charges
  file growth between exact size and relation counts. Schema changes,
  rollback, uncertain growth and proximity to the quota force a recount.
  A write still checks the retained WAL budget before commit.
- Use a matching pinned build and architecture on every owner. Incremental
  recovery also requires the 17.5 backup tools. Both native buffer flushing
  and lazy file access depend on that build's internals.
- Queue pressure reduces [buffer flushing](../../crates/cellar/durability/postgres/flushing.rs)
  and [file pre-sync](../../crates/cellar/durability/postgres/maintenance.rs).
  PostgreSQL retains fsync, synchronous commit and full-page writes.
  Neither optimization grants durability credit. Slow storage, checkpoints
  and snapshot catch-up can stall queries beyond 100 ms.
- [Operator status](../../crates/cellar/durability/postgres/operations.rs)
  reports sampled replay lag and [stage timings](../../crates/cellar/durability/postgres/latency.rs)
  for each activation. Standby tools require short paths without whitespace
  for private socket names.

[Native recovery tests](../../crates/cellar-pglite/tests/native.rs) · [Journal fencing tests](../../crates/cellar/durability/postgres/journal_tests.rs) · [Host qualification](../../crates/cellar/tests/support/postgres_qualification.rs)
