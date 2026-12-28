<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Optional PGlite databases and WAL replication

Purpose: Let a Rust application select PostgreSQL for a named SQL database while keeping SQLite and LTX as the default.

Status: **Proposed** · [SQL binding today](../../examples/sql/README.md) · [Transaction boundaries](../06-storage-transactions.md) · [Fleet durability](fleet-durability.md)

## Decision

Select the engine once per database identity. A SQL binding already addresses
a separate, single-owner database cell. Use that boundary to isolate a native
PGlite cluster and replicate its physical write-ahead log (WAL). Keep Cellar
responsible for placement, ownership, durability proofs, output and recovery.

The Rust prototype recovered a base plus WAL from a peer journal. Grouping
independent writes reduced syncs. Larger pipelines helped some workloads and
hurt others under storage contention. The prototype shared a host and disk.
It did not exercise Cellar's production proof or takeover protocol.

Choose physical WAL so PostgreSQL replays its own changes, including schema
and index changes. Replaying application SQL would repeat nondeterministic
work. The tradeoff is a physical compatibility contract and a base image
for each independently recoverable database.

## Application contract

The [existing Rust example](../../examples/sql/main.rs) obtains its database
with `context.sql("DB")?`. The [project](../../examples/sql/project.json)
declares a native `sql` binding with a name and a stable `database_id`.
The proposal adds an optional `engine` field on that binding.

| Example binding | Engine selection | Effect |
| --- | --- | --- |
| `DB` for the existing guestbook | Omitted or `sqlite` | Existing SQLite statements, metadata, storage and LTX history |
| `REPORTS` for a new reporting database | `pglite` | Explicit PostgreSQL dialect, types and physical WAL history |
| Another name for `REPORTS`' database ID | Same engine required | Same owner and data across scripts and renames |

- Keep the SQL namespace, class and [scope derivation](../../crates/cellar/runtime/contracts.rs).
  Resolve the engine by database ID across the whole deployment. The first
  script's class configuration cannot decide it.
- Bind the engine to the authoritative cell history under conditional creation.
  Existing SQLite history stays SQLite. Require agreement on every open, including
  CLI operations, restore, deploy rollback and reactivation. Reject changing
  engines in place, conflicting aliases and unknown engines.
- Require the proposed Rust feature `pglite`, a compatible helper and a
  required manifest capability. Validate before publication and admission.
  Fence incompatible nodes and old deploy tools before enabling creation.
  Never open an empty SQLite database on a failed PostgreSQL open.
- Keep `storage.sql`, `cell_sql`, application cell primitives and Raft classes
  on SQLite. A binding call and its caller's transaction remain separate.
  Refuse PGlite with Raft or unsupported runtimes at deployment.

### SQL semantics

Keep the binding lookup. Add a proposed fallible `Database::postgres` view
through `cellar::sdk` with engine-specific parameters, results and errors.
Validate the engine at both ends of dispatch. Existing SQLite methods retain
their signatures and reject a PostgreSQL target before execution.

| Operation | PostgreSQL contract |
| --- | --- |
| Prepared statement | One statement with typed positional binds such as `$1`. Return columns, typed rows, command tag and affected count. Use `RETURNING` for generated keys. |
| Values | Start with null of a known type, boolean, signed integers, floats, UTF-8 text and bytes. Reject unsupported types before commit. Preserve 64-bit integers without a JSON number conversion. |
| Batch | Same database and engine, one explicit transaction. Roll back all statements on a known pre-commit failure. Replication grouping never merges application transactions. |
| Reads | Serve from the current owner. Enforce read-only mode in the engine. Drain the full command even if only the first row is requested. Gate visible results. |
| Migrations | Apply permitted transactional DDL and the protected migration record atomically. Use the authenticated operator route and a separate PostgreSQL migration set. |
| Unsupported operations | Refuse unbounded scripts, connection state changes, user transaction control, SQLite bookmarks, unlogged objects and unsupported extensions. Never rewrite SQL text between dialects. |

## Rust integration and isolation

```mermaid
flowchart LR
    App["Rust SDK or SQL operator"] --> Owner["Database cell owner"]
    Owner --> Choice{"Stored engine"}
    Choice --> SQLite["SQLite and LTX"]
    Choice --> PG["Supervised native PGlite process"]
    SQLite --> Proof["Bucket or fleet proof"]
    PG --> Proof
    Proof --> Gate["Cellar output gate"]
    Gate --> App
```

Use an optional Rust helper crate that alone links the pinned native library.
Give each active PGlite database one private cluster directory, process and
serialized backend. A physical backup covers that entire cluster. Sharing it
would couple independent owners, retention and failover.

The host manages bounded local IPC, cancellation, process exit and disk
reservations through its execution domain. The helper owns native pointers
and WAL file handles. Keep JavaScript, native PostgreSQL linkage and engine I/O
out of the decision core. Default builds require no PostgreSQL runtime.

- Dispatch the reserved SQL cell before opening SQLite or creating internal
  SQLite tables. Give the operator and application the same bounded execution
  path. No direct database listener or raw connection reaches application code.
- Separate the restricted SQL role from host-only backup and replication
  authority. Deny file and process access, unsafe functions, arbitrary role
  changes and changes to replication settings. Refuse activation if the native
  build cannot enforce isolation.
- Bound SQL time, statement size, rows, bytes, active helpers, disk usage and
  unproven work. Stop admission before exhausting resources. On cancellation
  after submission, reconcile the outcome before reusing the backend.

## Capture and prove a write

```mermaid
sequenceDiagram
    participant A as Owner
    participant P as PGlite helper
    participant F as Installed followers
    participant B as Bucket
    participant G as Output gate
    A->>P: Execute and commit
    P-->>A: Return the commit outcome and position
    A->>G: Hold dependent output at this position
    A->>P: Capture through a flushed boundary
    P-->>A: WAL range and covered tickets
    par Fleet path when eligible
        A->>F: Append bounded ordered records
    and Bucket path
        A->>B: Publish range and contiguous history
    end
    alt Fleet proof wins
        F-->>A: Every installed member confirms sync
    else Bucket proof wins
        B-->>A: Stored and ownership verified
    end
    A->>G: Report the first eligible complete proof
    G-->>A: Release only under current authority
```

1. Before exposing a mutation, associate a monotonic host ticket with its
   cell, epoch and activation. Serialize execution and register the barrier
   before any dependent result or effect can escape. A read trails outstanding
   barriers even when it generates no WAL.
2. Start with synchronous commits and full-page writes. For a completed
   modifying transaction, sample `pg_current_wal_flush_lsn()` after success.
   The log sequence number (LSN) is a byte position. It can cover unrelated
   records. Never infer individual transaction outcomes from LSN movement.
3. With WAL retention already reserved, copy the exact half-open interval
   from the last captured end to the flushed end across segment boundaries.
   Include intervening records. Validate history and continuity. A missing
   range or uncertain commit boundary stops the activation.
4. Associate covered tickets with a complete recoverable boundary. Split
   large ranges into bounded pieces. A final descriptor identifies all pieces,
   their lengths, digests and end. Partial groups confer no proof. Accept an
   identical retransmission once and reject conflicting overlap.
5. For `AwaitDurable`, map the activation's logical position through a capture
   ticket to a proven WAL end. Only then report coverage and proof source.
   Keep node log sequence, LTX transaction ID and LSN distinct. Apply credits
   in order. Ignore stale operation or activation completions.

### The durable record

| Record | Required information |
| --- | --- |
| History | Database scope, engine, owner epoch, stream generation, cluster system identifier, timeline and compatible PostgreSQL build, block size, WAL segment size and extension set |
| Base | History, immutable file manifest, sizes and digests, backup label, segment geometry, required WAL start, backup stop and proven recovery boundary |
| WAL group | History, predecessor, start and exclusive end LSN, piece order and digest, complete group boundary and ticket coverage |
| Proof | Matching history and complete contiguous coverage from a published base, tied to the current bucket authority or installed log session |

Use a distinct WAL namespace under the cell and epoch. Add a tagged payload
to the existing node log and its recovery readers. Preserve the SQLite
codec. Keep Cellar format markers at 1 and require a coordinated reader
cutover before emitting WAL records. Reject unknown kinds.

### Proof and failure rules

- **Bucket.** Store immutable data and conditionally advance the contiguous
  manifest head. Verify ownership again before release. Bucket-only deployments
  always take this path.
- **Fleet.** Require a bucket-proven base and confirmations from every
  installed follower for the whole prefix under the reserved log epoch.
  Keep uploading. Use the existing seal and reconfiguration rules. Missing
  membership or incomplete confirmation leaves the write waiting for bucket proof.
- **Release.** The first eligible proof settles the existing barrier. Preserve
  lease, ownership and activation checks for every channel. A peer receipt
  alone cannot release a response. Do not truncate the node log ahead of
  contiguous bucket coverage across all its cells.
- **Failure.** A known rollback and a refused admission are distinct from an
  unknown outcome. After an uncertain commit, proof failure or lost authority,
  stop serving and rebuild. Never replay a mutation automatically. Reconcile
  with a command ID and receipt written in the same database transaction.

## Retain, restore and reopen

Reserve a physical slot before taking a base. Start with writes quiesced.
Use the [backup protocol](https://www.postgresql.org/docs/17/continuous-archiving.html)
and verify required WAL through backup stop independently. Store the returned
label and any tablespace map only in the backup. Reject unsupported layouts.
Publish the manifest last. Retain the previous usable base until replacement
coverage is verified.

Track captured, sent, proven, bucket-covered and reclaimable ends separately.
Advance retention only through a contiguous independently recoverable prefix,
respecting active backup and restore pins. Check the [slot's actual advancement](https://www.postgresql.org/docs/17/functions-admin.html)
and reconcile after restart. Pause writes on lag or disk limits. A lost slot
requires verified continuity or a safe rebuild.

1. Fence the previous activation. On owner loss, seal and recover the previous
   node log into the bucket before claiming the next epoch. Resolve the
   authoritative history even if the originating application is offline.
2. Verify the base and every required range before restoring into an empty
   private directory. Reject unsafe paths, incompatible builds, gaps, divergent
   timelines and corrupted data. Never present an unverified local tail to redo.
3. Recover through the selected complete boundary and verify that the engine
   reached it before admission. An unacknowledged complete transaction may
   survive. Refuse admission if recovery cannot establish the required prefix.
4. Establish a fresh stream generation and proven base before accepting new
   writes across a history change. On eviction, drain or fence pending work,
   retain a recoverable chain, join the helper and release its directory.

## Performance and open questions

Start with one group in flight. Treat group commit and pipelining as independent
optimizations. A grouped flush must cover each successful writer even if the
last request rolls back or emits no WAL. Bound group age, bytes, pending
transactions and exposure. Preserve existing log backpressure.

- Can the pinned helper enforce the restricted SQL role, safe cancellation
  and an exact recoverable end across segment switches and recovery branches?
- What resource limits and snapshot frequency keep activation, disk growth
  and takeover within operator budgets at the intended database sizes?
- Does independent-host testing justify adaptive depth over a bounded fixed
  window? Live standby reads and incremental snapshots remain separate designs.

## Code map

| Existing boundary | Where to inspect |
| --- | --- |
| Project and aliases | [Native deployment](../../crates/cellar/cli/native_deploy/mod.rs), [loader](../../crates/cellar/deployment/fleet.rs), [generation](../../crates/cellar/runtime/generation.rs) |
| SQL calls | [Binding](../../crates/cellar/application/sql/mod.rs), [wire](../../crates/cellar-native/sql/binding.rs), [operator](../../crates/cellar/cli/sql_cli.rs) |
| Activation and replication | [Handle](../../crates/cellar/durability/replication/handle.rs), [backend](../../crates/cellar/durability/replication/backend.rs), [node log](../../crates/cellar/durability/log/mod.rs) |
| Authority and output | [Ownership](../../crates/cellar/fleet/ownership.rs), [gate](../../crates/cellar-logic/output_gate.rs), [execution domain](../../crates/cellar/execution/domain.rs) |
