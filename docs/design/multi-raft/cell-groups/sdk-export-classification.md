<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# SDK export classification

Purpose: Record how CG17-01 assigned compiled SDK exports to primitive inventory entries, and the options for those still unclassified.

Status: applied to `primitive-inventory.json` on main `282163de0`, after #247.
The inventory stays `partial`: four groups remain in its `unclassified` list
until their owners choose an option below. Exports added later outside those
groups are [classified under the same rules](#later-classifications).

## Result

The [compiled export audit](../../../../tools/multi-raft/README.md#compiled-export-audit)
derives the public surface of `cellar::sdk` and `cellar_container` from
rustdoc. It compiles 9,256 symbols in each feature mode. Of the 5,043 required
exports:

| | Before | After |
| --- | ---: | ---: |
| Classified by an entry | 462 | 2,248 |
| Unclassified | 4,581 | 2,795 |

The "before" figures include #247. It re-pinned `sdk.rs` after #237 and listed
the 19 exports added since the audit merged, all in the groups that remain
unclassified.

No entry or public path was added, so `check-catalog` still requires 4,872
cells. Every classified symbol is a ledger obligation in every cell of its
entry: the verifier requires each run's ledger to observe exactly the entry's
symbols. A complete report therefore needs 482,476 symbol rows instead of
130,724. The largest per-run ledger is the 556-symbol `codecs` entry, in 28
cells; `container` needs the most rows, 100,500.

| Entry | State, cells | Symbols added | Symbols |
| --- | --- | ---: | ---: |
| `codecs` | stateless, 28 | 549 | 556 |
| `auxiliary` | ephemeral, 204 | 241 | 269 |
| `http-rpc` | ephemeral, 204 | 137 | 163 |
| `public-ingress` | ephemeral, 332 | 130 | 135 |
| `container` | replicated, 300 | 115 | 335 |
| `workflow` | replicated, 300 | 102 | 113 |
| `event-stream` | replicated, 300 | 95 | 107 |
| `raft-sql-effects` | replicated, 300 | 83 | 99 |
| `filesystem` | replicated, 300 | 82 | 98 |
| `blob` | replicated, 300 | 57 | 72 |
| `outbox-inbox` | replicated, 300 | 47 | 54 |
| `sql-binding` | replicated, 300 | 30 | 49 |
| `named-cell-bindings` | replicated, 300 | 29 | 39 |
| `websocket` | ephemeral, 204 | 27 | 40 |
| `cell-storage` | replicated, 300 | 24 | 47 |
| `queue` | replicated, 300 | 19 | 29 |
| `kv-binding` | replicated, 300 | 12 | 25 |
| `alarms-cron` | replicated, 300 | 7 | 19 |

## Rules

A module's exports join the entry that owns its operations. Its value, option,
result, error and limit types go with those operations:

| Exports | Entry |
| --- | --- |
| `sql`, `SqlResult`, `SqlLimits`, `SqliteLimits` | `sql-binding` |
| `kv`, `KvLimits` | `kv-binding` |
| `queue`, `QueueLimits` | `queue` |
| `cron`, `RaftEffectOptions`, `RaftAlarmLimits`, `RaftClass::alarm(s)` | `alarms-cron` |
| `workflow`, `WorkflowLimits` | `workflow` |
| `event_stream`, `EventLimits`, `Context::stream` | `event-stream` |
| `filesystem`, `FilesystemLimits`, `Storage::fs` | `filesystem` |
| `blob`, `BlobLimits`, Raft immutable blobs | `blob` |
| `websocket`, `Context` and `Response` WebSocket upgrades, `http::sse` and `Context` SSE sessions | `websocket` |
| `cells`, Raft cell enrollment | `named-cell-bindings` |
| `rpc`, `service`, `Request`, outbound HTTP, abort and request signals | `http-rpc` |
| `storage`, `StoredClone`, `ListOptions` | `cell-storage` |
| Storage and Raft outbox/inbox, Raft effect delivery | `outbox-inbox` |
| `containers`, `cellar_container`, host container options | `container` |
| `html_rewriter`, `streams`, `sockets`, `loader`, `facets`, `cache`, `assets`, response bodies | `auxiliary` |
| `web`, `events`, `primitives`, `crypto`, `clone`, `encoding`, `compression`, `json` | `codecs` |

The finer splits follow existing precedent:

- Root methods follow their family, as `Context::*` already did. For example,
  `Registry::rpc_service` joins `http-rpc` and `RaftClass::inbox` joins
  `outbox-inbox`. `RaftClass::cell_sse` joins `websocket`, and
  `RaftClass::facet_class` joins `auxiliary` with `facets`.
- `http` re-exports the web value types (`Url`, `Headers`, `FormData`, `Blob`,
  `File`, `SearchParams`, `UrlPattern`). They join `codecs` with `web`, which
  exports the same types. `Response` and the body types stay in `auxiliary`,
  where `Response`'s body readers already were.
- `storage` splits by operation: `Inbox` and the outbox inspection types join
  `outbox-inbox`, and `AlarmDiagnostics` joins `alarms-cron`.
- `primitives` re-exports whole `cellar_native` modules (`sql`, `rpc`,
  `streams`, `cell_id` and others). Those paths stay in `codecs` with
  `primitives`, while the canonical paths, such as `sql::*`, stay with their
  families.
- The invocation core and host embedding join `public-ingress`, whose case
  names the public SDK, native and Axum ingress, CLI and admin. That covers
  `Application`, `Cell`, `Context`, `Invocation`, `Output` and `Registry`, plus
  `ExecutionDomain`, `HostServices`, the `Node` and `Host` methods, the node
  configuration types, ingress handles, deployment configuration, host metrics,
  `CellLimits` and `RuntimePolicy`. Per-family policies stay with their
  families: `HttpPolicy` with `http-rpc` and `LoaderPolicy` with `auxiliary`.
- In `consensus`, only the application contracts are classified:
  - the class and context aliases, `CommandTransaction`, and the cell client
    (`RaftCells::cell`, `RaftCellHandle`, and its options, receipts, identities
    and dispatch errors) join `raft-sql-effects`;
  - facet databases (`FacetDatabase` and the `CommandTransaction` and
    `QueryContext` methods that edit, delete and read them) join
    `raft-sql-effects`, because they are stored inside the parent cell's image;
  - Raft effect delivery joins `outbox-inbox`;
  - immutable in-SQL Raft Blob bytes join `blob`, because the payload case
    `primitives_payload_reference_publication_and_gc` covers them.

Each entry gained the defining files of its new symbols as owners. The
`container` entry names component roots instead, to stay within 64 owners. Only
these contract texts changed:

| Entry | Field | Added |
| --- | --- | --- |
| `codecs` | ordering | Web values, in-process event dispatch and abort signals, caller-local call order and event frames |
| `http-rpc` | ordering | Abort signals belong to their original invocation |
| `blob` | bindings | Raft class immutable blobs |
| `blob` | schemas | Immutable in-SQL Raft blob bytes in the cell image |
| `blob` | permission | Raft blobs use their command or query authority |
| `blob` | proof | Raft blob bytes are proven only by their command's commit |
| `outbox-inbox` | bindings | Signed Raft effect targets and receiver grants |
| `outbox-inbox` | schemas | Signed Raft effect deliveries and retained lane receipts |
| `raft-sql-effects` | bindings | Raft cell command and query handles |
| `public-ingress` | bindings | Embedded node, execution domain and host policies |
| `public-ingress` | bindings | Compiled application registry, invocation context and deployment configuration |

No newly classified operation is documented as always unsupported, so
`refusals` is unchanged. The documented refusals that do exist depend on the
provider or backend. E2B refuses monitors, signals, ports, PTYs and snapshots
before dispatch, and Vercel does not advertise them. Some backends also refuse
resumable parts. `refusals` cannot express these, because the verifier applies
an entry's refusals to every cell of that entry.

## Later classifications

After #247, 64 required exports outside the four groups below joined the
`unclassified` list instead of an entry. They follow the rules above:

| Exports | Entry | Contract |
| --- | --- | --- |
| 46 from the `cellar_container` `cloudflare`, `daytona`, `modal` and `runloop` provider modules | `container` | Hosted sandbox providers, like `e2b` and `vercel` |
| 9: `http::sse`, `SseSession` and its methods, the `Context` SSE methods and `RaftClass::cell_sse` | `websocket` | SSE sessions are shared session rows with the reserved `text/event-stream` protocol; their events use the same output proof |
| 8: `FacetDatabase` and its methods, `CommandTransaction::with_facet_database`, `CommandTransaction::delete_facet_subtree` and `QueryContext::read_facet_database` | `raft-sql-effects` | Facet databases are bounded SQLite images inside the parent cell's authenticated image, edited in its command transaction and read from the query's committed image |
| 1: `RaftClass::facet_class` | `auxiliary` | It admits `facets` factories into the parent's deployment schema |

The `websocket`, `raft-sql-effects` and `auxiliary` entries gained the defining
files of their new symbols as owners, and contract text for SSE rows and
recovery, facet database images and facet factories. The `container` entry
stays at its limit of 64 owners; its crate root owns the provider modules.

No entry, path or cell changed. The ledger obligations grow by 18,240 rows:
13,800 in the 300 `container` cells, 1,836 in the 204 `websocket` cells, 2,400
in the 300 `raft-sql-effects` cells and 204 in the 204 `auxiliary` cells.

## Unclassified exports and options

Every option keeps the inventory `partial` until the list is empty. Two
constraints narrow the options:

- A new entry must reuse a CG-17 case, because the plan pins the case list.
- Feature-gating a module does not remove it. The `mixed` mode audits
  `--all-features`, the modes must agree, and format 1 has no feature
  conditions.

A new entry with `p` public paths adds `96p + 12` cells if replicated, `64p + 12`
if ephemeral, or `16p + 12` if stateless. Its symbols times its cells gives the
added ledger rows.

| Group | Exports | Contents |
| --- | ---: | --- |
| `consensus::verification` | 1,526 | Unstable, `#[doc(hidden)]` host-storage interfaces for integration verification: images, archives, caches, catalogs, cell-group directory and checkpoint internals |
| `fleet_operations` | 315 | Rooted managed-Raft operator contracts: fleet control, maintenance, evacuation, first-group bootstrap, recovery, partition and restart services |
| Raft hosting and operator types in `consensus` | 790 | Fleet catalog 294; host, membership, catalog, version and archive types 199; cell-group internals 85; identities and placement policy 83; `RaftCells` and `RaftGroupHandle` operator calls and usage 69; resource, performance and protocol observations 33; fleet stop 17; other 10 |
| Fleet durability, actor and host filesystem | 164 | The LTX host filesystem 52; the node log 48; `Replication` and `ReplicaStorage` 27; `Actor` 15; actor policies 11; peer authentication and probes 11 |

### `consensus::verification`

- **A. Move it out of `cellar::sdk`.** For example, publish it as
  `cellar::raft::verification`. Its documentation already calls it unstable,
  every item is hidden, and the 18 files that use it are tests and
  `tools/perf`.
  This removes 1,526 required exports and changes no cells.
- **B. Add a `raft-verification` entry.** It would be replicated, because
  images, archives and catalogs are durable. Its provider would be `rustfs` and
  its path `sdk`, and it would reuse a storage case such as
  `primitives_activation_storage_backend_bridge`. It adds 108 cells and 164,808
  ledger rows. Each case driver would have to call host-storage internals in
  every fault scenario.

### `fleet_operations`

- **A. Move it to an operator path outside the SDK.** For example,
  `cellar::operations`. Managed-fleet tasks and the admin and CLI tests
  qualify it instead of primitive cells. Twenty-six files use it: test
  support (14), `cellar-admin` (7), tests (2), `tools/multi-raft` (2) and the
  CLI (1).
- **B. Add a `fleet-operations` entry.** It would be replicated, because the
  rooted catalog is replicated. Its provider would be `none`, its paths
  `sdk`, `cli` and `admin`, and its case
  `primitives_public_sdk_native_axum_cli_admin`. It adds 300 cells and 94,500
  rows. The drivers would run real maintenance, evacuation and recovery flows
  in every RF3 fault scenario.
- **C. Add it to `public-ingress`.** That entry already has `cli` and `admin`
  paths and operator grants. It adds 104,580 rows but no cells. Its ephemeral
  contract would then have to describe replicated operator transitions.

### Raft hosting and operator types in `consensus`

- **A. Split `consensus`.** The classified application contracts stay. The
  hosting and operator types move to a hosting module outside `cellar::sdk`,
  together with option A for `fleet_operations`. Forty-one files reference
  paths under `cellar::sdk::consensus::`, including the 18 that use
  `verification`.
- **B. Add a `raft-hosting` entry.** It would be replicated, with provider
  `rustfs`, paths `sdk`, `cli` and `admin`, and case
  `primitives_public_sdk_native_axum_cli_admin`. It adds 300 cells and 237,000
  rows. Its host options, identities and observations would need operation
  contracts they do not have today.

### Fleet durability, actor and host filesystem

- **A. Move them to an embedding path outside the SDK.** For example,
  `cellar::fleet::hosting`. They stay public for library hosts that assemble the
  Fleet backend.
- **B. Add them to `public-ingress`.** It adds 54,448 rows. That entry's proof
  would then have to describe node-log and LTX durability, but its RF3 cells
  run the cell-group Raft backend.
- **C. Add a Fleet-only entry.** This needs a format change. Every entry
  receives cell-group Raft cells, and a Fleet result cannot satisfy a Raft
  cell.

Whether operator, hosting and embedding interfaces belong in `cellar::sdk` is
an owner decision. Only `consensus::verification` is documented as an unstable
verification surface rather than an application contract.

## Continuing

New exports go into an entry. The exception is a new export in one of the four
groups above, which joins its group in `unclassified` until the owner decision.
To classify an export, add it to an entry and remove it from the list. Then run
`audit-exports --save-rustdoc DIR` once, and iterate with `audit-exports
--rustdoc DIR`.
