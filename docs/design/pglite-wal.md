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
typed binary parameters and results. A batch uses a single transaction.
Independent requests retain independent commit outcomes even when they share
a storage publication. PostgreSQL enforces read-only transactions. Application
SQL runs under a restricted role with a statement allowlist. Transaction
control, session changes, unlogged tables and extensions are unsupported.

The [operator](../../crates/cellar/cli/sql_cli.rs) runs migrations through
the same owner. A migration and its protected history entry commit together.
Use separate migration directories for the two SQL dialects.

## Capture and prove a write

1. The [owner](../../crates/cellar/durability/postgres/mod.rs) limits queued,
   executing and unproven work together. Only waiting work can expire. The
   owner completes or fences issued writes even after the caller disconnects.
2. The [helper](../../crates/cellar-pglite/helper/sql.rs) updates a protected
   ticket inside the write transaction, commits synchronously and samples
   the flushed WAL position. An LSN measures bytes. It cannot establish
   whether a particular transaction committed.
3. A physical slot protects the exact interval from the last proven end
   through the flushed end. [Capture](../../crates/cellar/durability/postgres/physical.rs)
   crosses segment boundaries and includes intervening PostgreSQL records.
4. The [journal](../../crates/cellar/durability/postgres/journal.rs) stores
   immutable pieces, then conditionally advances one head for the SQL scope.
   Small ranges travel in the head. Older windows link to hashed objects.
   Each new activation claims a new head version, fencing stale publishers.
   Standalone hosts use the local object store for the same protocol.
5. Release replies only after publication. The output gate still verifies
   current authority for bucket proofs. Reads carry the observed ticket.
   A lost reply can mean a committed write. Reconcile before retrying.
   A failed proof fences the worker. Recovery must establish the selected
   history before the database can serve again.

## Retain, restore and reopen

Each cold activation verifies a [physical base](../../crates/cellar-pglite/archive.rs),
its backup label and contiguous WAL. It reconstructs an empty private directory,
zero-extends the final segment and checks the build before starting redo.
Admission requires the expected cluster, timeline, ticket and WAL coverage.
No speculative local tail participates in recovery.

With writes quiesced, the owner uses PostgreSQL's
[backup protocol](https://www.postgresql.org/docs/17/continuous-archiving.html)
and independently captures through backup stop. It publishes a replacement
base before serving. It reuses verified identical pieces and advances the
physical slot only through proven coverage. PostgreSQL retains synchronous
commit, full-page writes and fsync. [File pre-sync](../../crates/cellar/durability/postgres/maintenance.rs)
yields to queue pressure and grants no durability credit.

## Operating limits

- This implementation uses bucket proofs. PostgreSQL peer-log proofs,
  continuous standby recovery and online incremental bases remain separate work.
- Cold activation reads the full database. Budget space for the working copy,
  WAL and retained archive objects. There is no automatic archive reclamation.
- Use a compatible pinned helper and a store with conditional creation and
  versioned updates. Physical histories are build and architecture specific.
- Bounded admission can reject a request. Slow storage and checkpoints can
  still stall admitted queries. There is no hard latency guarantee.

[Native recovery tests](../../crates/cellar-pglite/tests/native.rs) · [Journal fencing tests](../../crates/cellar/durability/postgres/journal_tests.rs) · [Host integration](../../crates/cellar/tests/support/postgres_binding.rs)
