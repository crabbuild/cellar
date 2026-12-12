<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# SDK export classification

Purpose: Record how CG17-01 assigned compiled SDK exports to primitive inventory entries, and the owner decisions that moved the others out of `cellar::sdk`.

Status: applied to `primitive-inventory.json`. The rules were first applied on
main `282163de0`, after #247, and exports added later were
[classified under the same rules](#later-classifications). The
[owner decisions](#owner-decisions) empty the `unclassified` list. The
inventory stays `partial` until every CG-17 case has required cells.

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

After #247, 64 required exports outside the four groups that awaited an
[owner decision](#owner-decisions) joined the `unclassified` list instead of an
entry. They follow the rules above:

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

## Owner decisions

The owners kept `cellar::sdk` to application contracts and node configuration.
Each group that awaited a decision left it, and nothing is re-exported from its
old path:

| Group on main `dfd5f1528` | Exports | Moved to |
| --- | ---: | --- |
| `consensus::verification` | 1,538 | `cellar::raft::verification`, still hidden from the documentation and unstable |
| Raft hosting and operator types in `consensus` | 797 | `cellar::raft::hosting` |
| `fleet_operations` | 315 | `cellar::fleet::management`, which already defined and exported its contracts |
| Fleet durability, actor and host filesystem | 164 | `cellar::actor`, `cellar::ltx_replication` and `cellar::node_log`, which already defined and exported them; `DirectFileSystem` from `cellar_ltx` |

`SignedPeerTransport` from the Fleet group stays in `cellar::sdk` beside
`LogTransport`. Every Fleet host passes it as the `NodeFleet` log transport, so
it is node configuration, and it joins `public-ingress` with `NodeFleet`.

The hidden qualification probes `binding_settlement_probe` and
`sql_reply_loss_probe`, built only with the `qualification-sql-reply-loss`
feature, moved from the crate root to `cellar::raft::verification` as well.
They were never `cellar::sdk` exports, so the counts below leave them out.

The alternatives each needed new cells or a contract that does not hold. A
`raft-verification` entry would have added 108 cells and 164,808 ledger rows
over host-storage internals, and a `fleet-operations` or `raft-hosting` entry
300 cells each. Adding the operator contracts to `public-ingress` would have
made its ephemeral contract describe replicated operator transitions, and
Fleet durability there would have needed node-log and LTX proof from
cell-group Raft cells.

### Where the exports went

| Destination | Exports |
| --- | ---: |
| `cellar::raft::verification` | 1,538 |
| `cellar::raft::hosting` | 773 |
| `cellar::fleet::management` | 277 |
| `cellar::actor`, `cellar::ltx_replication`, `cellar::node_log` and `cellar_ltx` | 64 |
| Stay in `cellar::sdk` and join an entry | 160 |
| Stay in `cellar::sdk` as node configuration: `SignedPeerTransport` | 2 |
| Total | 2,814 |

`cellar::raft::hosting` holds 723 exports from `consensus`, the 44 Raft catalog
recovery and topology exports that `fleet_operations` re-exported, and the six
`CellGroupPartition*` and `CellGroupWorkload` exports from the SDK root.
`cellar::fleet::management` holds the other 271 `fleet_operations` exports and
the six `FleetRestartService` exports that `consensus` also re-exported. Of the
160 exports that stay, 62 come from `consensus` and 98 from the SDK root. All
1,538 `consensus::verification` paths moved with the module; seven of its types
also gain `cellar::sdk::consensus` paths ([below](#exports-that-stay)). Eight
of the hosting exports are error types that
[opaque errors](#opaque-dispatch-and-shutdown-errors) keep out of the SDK.

Methods that applications no longer call move to three views in
`cellar::raft::hosting`. They take 11 symbols out of `public-ingress`:

| View | Construction | Replaces |
| --- | --- | --- |
| `NodeRaft<'a>` | `NodeRaft::new(&node)` borrows the node | `Node::start_raft_cells`, `Node::request_fleet_stop` and the hidden `Node::start_raft_service` |
| `HostRaft` | `HostRaft::new(host)` owns the host; each step returns it | `Host::raft_cells`, `Host::raft_cells_with_startup` and `Host::managed_sql_namespace` |
| `RaftCellsOperator<'a>` | `RaftCellsOperator::new(&cells)` borrows the running cell host | The 36 host and operator methods of `RaftCells` |

`HostRaft` owns the host because the host's builder steps consume it and return
it. `NodeRaft` borrows because a node's methods take `&self`. `RaftCells` keeps
the application methods `cell`, `resolve_cell_history` and
`activate_event_generation`. `NodeRaftConfig`, `NodeRaftListeners`,
`NodeRaftService`, `NativeRaftNode` and `NativeRaftCells` move with the views;
no export that stays in `cellar::sdk` names them.

### Exports that stay

A type stays in `cellar::sdk` when a classified application contract names it:
in a function or method signature, a public field, an enum variant's payload,
or a trait's items or bounds, directly or through another type that stays. A
`dyn` or `impl` trait type names its trait. Its inherent members stay with it.
Each staying export joins the entry whose classified symbols name it first, so
it shares that entry's cells and contracts. 56 types and their members, 160
exports, stay at their paths:

| Entry | Exports | Types |
| --- | ---: | --- |
| `public-ingress` | 63 | Node and Fleet configuration that `NodeConfig`, `NodeFleet`, `Node`, `HostServices` and `ExternalNodeServices` name: `ActorIdentity`, `ActorOptions`, `ActorPolicy`, `CompactionConfig`, `HedgeMode`, `LogEvictionPolicy`, `LogOptions`, `LogStreamIo`, `LogTransport`, `LogWindowOptions`, `OwnershipOnEvict`, `PeerAuth`, `PeerProbeSigner`, `PressureConfig`, `ReplicaRangeReaderFactory`, `ReplicaStorage`, `ReplicaStorageOptions`, `ReplicaTimestampMetadataKey`, `ReplicationOptions` and `ShutdownMode`. The Raft shutdown report that `ShutdownReport::raft` names: `RaftNodeShutdownReport`, `RaftNodeShutdownError`, `RaftDrainReport`, `RaftCloseReport`, `RaftGroupCloseReport`, `EngineInstanceId` and `MutationOutcomes`. The namespace configuration that `Application` names: `NamespaceConfig`, `ManagedBirthOwner`, `RaftImageStorage` and `VoterPolicy` |
| `raft-sql-effects` | 42 | Identities, log positions and the version error that cell histories, commands, queries, `RegistrationError` and `CellDispatchError` name: `CellId`, `GroupId`, `IncarnationId`, `MemberId`, `NodeId`, `NodeIdentity`, `DiskLineage`, `ProcessGeneration`, `ProposalId`, `Term`, `LogIndex`, `LogPosition`, `GroupHistory`, `GroupScope`, `CellVersionObservation`, `NamespaceMode` and `VersionError` |
| `auxiliary` | 49 | `FileSystem`, which `AssetCache` names, and the host file types they name: `HostDirEntry`, `HostDirIterator`, `HostFile`, `HostFileIo` and `HostMetadata` |
| `outbox-inbox` | 6 | `ClusterId` and `NamespaceId`, which `RaftEffectSourceGrant` names |

Seven more types were only in the hidden `consensus::verification`:
`StoredReceipt`, `CellImage`, `CellImageCommitment`, `CellSqlEnrollment`,
`EnrollmentError`, `EnrollmentRecord` and `MutationSequence`. They gain visible
`consensus` paths, so no application signature names a hidden module, and
`cellar::raft::verification` still exports them for verification code. Of
their 24 symbols, 12 join `raft-sql-effects`, and the 12 of
`CellSqlEnrollment`, `EnrollmentError` and `EnrollmentRecord` join
`named-cell-bindings`.

`SignedPeerTransport` and `SignedPeerTransport::from_clients` join
`public-ingress` as node configuration. `HostFile::start_writeback` and
`HostFileIo::start_writeback`, which #348 added to the SDK without listing
them, join `auxiliary` with their types. `public-ingress` loses the 11 symbols
the hosting views replaced. `check-catalog` now also pins
`application/consensus/mod.rs`, which defines the `consensus` application
surface, among the SDK roots.

No entry, path or cell changed. The ledger obligations grow by 52,664 rows:
18,300 in the 300 `raft-sql-effects` cells, 18,260 in the 332 `public-ingress`
cells (66 symbols join it and 11 leave), 10,404 in the 204 `auxiliary` cells,
3,900 in the 300 `named-cell-bindings` cells and 1,800 in the 300
`outbox-inbox` cells.

### Opaque dispatch and shutdown errors

The owners chose opaque errors over exporting the internal errors that the
dispatch, shutdown and enrollment errors carried in their variants.
`CellDispatchError` keeps its `Invalid`, `Registration` and `Version`
variants. Its routing, runtime, execution, transport and archive failures
share `Failed`, which carries a `DispatchFailure`. Applications decide with
`refusal()`, `ambiguous_command()` and the `is_uncertain`,
`is_deadline_exceeded`, `is_not_ready`, `is_not_leader` and `is_overloaded`
predicates. `RaftNodeShutdownError::Closure` carries a `RaftCloseFailure`, and
`EnrollmentError::Protocol` a `ProtocolFailure`. Each wrapper's `Display`
names the condition, and its `source()` returns the internal cause.

Twenty-one error types leave `cellar::sdk`. `CatalogError`,
`CellGroupArchiveControlError`, `CellGroupControllerError`,
`FleetCatalogError`, `InspectionError`, `ProtocolError`, `RaftCloseError` and
`RuntimeError` move to `cellar::raft::hosting` with the other Raft hosting and
operator types. The other 13 keep only their paths in the hidden
`cellar::raft::verification`, where `dispatch_fault` and `dispatch_error` read
and build a dispatch failure's internal cause. The SDK
loses 223 exports: the 21 types, their 197 members and five
`CellDispatchError` variants. It gains 10: the three wrappers, the `Failed`
variant and six methods. The nine required ones join the entries that name
them: `DispatchFailure` and the methods join `raft-sql-effects`,
`RaftCloseFailure` joins `public-ingress` and `ProtocolFailure` joins
`named-cell-bindings`. Compared with exporting the 21 types, the ledger needs
3,632 fewer rows: 3,600 fewer in `raft-sql-effects` and 332 fewer in
`public-ingress`, against 300 more in `named-cell-bindings`.

### Host items that SDK signatures name

The second crate-root step exports from `cellar::sdk` the host types that its
own signatures already named, the types their public fields, variant payloads
and inherent methods name in turn, and the configuration items embedders use.
Methods that named internal storage left the SDK instead: `Bucket` no longer
names a multipart store, and the range-reader hook moved to
`cellar::replica_storage`. `ReplicaRangeReaderFactory`, its `create` and
`ReplicaStorage::with_range_readers` leave `public-ingress`.

The audit at main `7619016ba` compiles 5,018 symbols in each feature mode,
2,822 of them required. 142 of the 154 new required exports follow the
[staying-export rule](#exports-that-stay): each joins the first entry, in
inventory order, whose classified symbols name it. A type that only a new
type names joins that type's entry, and members join their type's entry. For
example, `HttpResponse` joins `blob` because `blob::ObjectBody::into_response`
returns it, and its WebSocket types follow it. `Refusal` joins `outbox-inbox`
through `ClusterId::new`, ahead of the `raft-sql-effects` symbols that also
name it.

| Entry | Exports | Types and items |
| --- | ---: | --- |
| `auxiliary` | 62 | The `bucket` module with `Bucket` and its 13 blob, listing and credential types; `AssetManifestRef`, `FallbackSource`, `RunWorkerFirst`, `Compat`, `WorkerInvocationLimits`, `HostFileLock`, `IoActivity` and `FileSystem::durable_root` |
| `public-ingress` | 60 | Deployment and project configuration: `LoadedDeployment`, `Manifest`, `ModuleRef`, `ModuleKind`, `ModuleSource`, `NativeArtifact`, `NativeDeployment`, `NodeEnvironmentRef`, `PythonEnvironmentRef`, `NodeProject`, `PythonProject`, `QueueConsumerConfig`, `QueueBinding`, `WorkflowBinding`, `WorkerConfigOptions`, `ContainerSpec` and `ContainerImageArchive`. Host metrics: the four RPC usage types, `LiveLoad`, `PressureLatches`, `PressureLoad`, `PressureMetric` and the `memory` module. Peer and storage configuration: `PeerVerifyError`, `PeerProbeResponse`, `PeerAuth::load_or_create`, `PEER_PROTOCOL_VERSION`, `LogStreamDuplex` and `ObjectStoreConfig`. Outputs: `WsBatch`, `queue::QueueDispatchResult`, `QueueOutcome`, `QueueRetryBatch` and `QueueRetryMessage` |
| `blob` | 11 | `HttpResponse` and its WebSocket types `HttpResponseWebSocket`, `SharedWebSocket`, `WorkerWebSocket`, `WsPullSender` and `WsTarget` |
| `http-rpc` | 8 | `RequestBody`, `RpcData`, `WorkerFetchEntrypoint` and `WorkerRpcOperation` |
| `queue` | 4 | `queue::QueueBatch`, `queue::QueueMessage`, `QueueConfigError` and `QUEUE_CLASS` |
| `kv-binding` | 2 | `HttpChunkStream` and `KV_CLASS` |
| `event-stream` | 2 | `EventFailure` and `EVENT_STREAM_CLASS` |
| `cell-storage`, `sql-binding`, `event-catalog`, `outbox-inbox`, `workflow` | 1 each | `storage::StoredValue`, `SQL_CLASS`, `EVENT_CATALOG_CLASS`, `consensus::Refusal` and `workflow_class` |

No signature names the other 12, so they follow the [rules](#rules). The
reserved class names are per-family configuration, so `KV_CLASS`, `SQL_CLASS`,
`QUEUE_CLASS`, `EVENT_STREAM_CLASS`, `EVENT_CATALOG_CLASS` and `workflow_class`
join their families' entries, as `HttpPolicy` joins `http-rpc`.
`PEER_PROTOCOL_VERSION` joins `public-ingress` with `PeerAuth`, and the
`memory` module, `AllocatorStats`, `allocator_stats` and `resident_bytes` join
it as host metrics. The `bucket` module joins `auxiliary` with `Bucket`.
`FileSystem::durable_root`, which #365 added to the trait without listing it,
joins `auxiliary` with its trait.

Each entry gained the defining files of its new symbols as owners;
`public-ingress` now names 42. No contract text, entry, path or cell changed.
The ledger obligations grow by 40,516 rows: 18,924 in the 332 `public-ingress`
cells (60 symbols join it and 3 leave), 12,648 in the 204 `auxiliary` cells,
3,300 in the 300 `blob` cells, 1,632 in the 204 `http-rpc` cells, 1,392 in the
348 `queue` cells, 696 in the 348 `kv-binding` cells, 600 in the 300
`event-stream` cells, 348 in the 348 `workflow` cells, 300 each in the
`cell-storage`, `sql-binding` and `outbox-inbox` cells, and 76 in the 76
`event-catalog` cells.

## Per-cell SDK exports after #283

The three-mode audit covers 2,889 required exports. The 68 previously
unclassified symbols now belong to `cell-event-log` (20), `cell-workflow`
(18) and `cell-kv-sql` (30). The last entry owns registration and the
shared transaction view, including the accessor for the existing filesystem.
Filesystem behavior remains in its own entry. All three use the cell's
SQLite image, receipt and durability proof. Global services cannot provide
the observations for these entries. The inventory has 42 entries and 3,087
symbols across all languages.

## Continuing

New exports go into an entry, and the `unclassified` list stays empty. An
interface that is neither an application contract nor node configuration stays
outside `cellar::sdk`, in `cellar::raft::hosting`, `cellar::fleet::management`,
the hidden `cellar::raft::verification` or the module that defines it. When an
application contract names one of its types, that type stays in the SDK and
joins the entry that names it. To classify an export, add it to its entry. Then
run `audit-exports --save-rustdoc DIR` once, and iterate with `audit-exports
--rustdoc DIR`.
