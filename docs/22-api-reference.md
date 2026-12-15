<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# SDK API map

Find SDK entry points by task, then follow the implementation links for their
signatures and behavior. Application imports use `cellar::sdk`. Rows for
hosting Raft cells, operating a fleet and owning Fleet durability name their
`cellar::raft::hosting`, `cellar::fleet::management`, `cellar::ltx_replication`
and `cellar::node_log` paths. For generated Rust documentation, run the command
below from the repository root.

![API responsibilities](diagrams/architecture.svg)

| Task | Public surface | Implementation |
| --- | --- | --- |
| Define handlers | `Application`, `Cell`, `Registry`, `Context`, `Invocation`, `Output`, `HandlerFuture` | [contracts](../crates/cellar/application/mod.rs) |
| Identify/call cells | `cells::Namespace`, `Id`, `Stub`; `Context::namespace`, `exported_namespace`; stub `fetch`, `rpc`, `call`, signal variants | [cells](../crates/cellar/application/cells.rs) |
| Current cell state | `Storage`, `ListOptions`; JSON/clone get/put/list, SQL, cursors, `sync`, alarms | [storage](../crates/cellar/application/storage/mod.rs) |
| Current cell files | `Context::fs`, `Storage::fs` / `tx.fs`; `filesystem::{Filesystem, File, Directory, OpenOptions}`; POSIX-compatible bounded operations and proof barriers | [filesystem guide](../crates/cellar/application/filesystem/README.md), [facade](../crates/cellar/application/filesystem/mod.rs) |
| Current cell KV and SQL | `Registry::cell_storage`, `RaftClass::cell_storage`, `Context::cell_kv`, `Context::cell_sql`, `tx.kv()`, `tx.sql()` | [storage guide](06-storage-transactions.md#opt-in-cell-storage-handles), [facade](../crates/cellar/application/cell_storage.rs) |
| Current cell workflows | `Context::cell_workflows`, `Storage::cell_workflows`, `tx.workflow()`; revision-checked checkpoints and deadline reads | [workflow guide](08-asynchronous-work.md#run-a-workflow-inside-a-business-cell), [facade](../crates/cellar/application/cell_workflow.rs) |
| Current cell event log | `Registry::event_log`, `RaftClass::event_log`, `Context::event_log`, `Storage::event_log`; append and bounded cursor reads | [storage guide](06-storage-transactions.md#per-cell-event-log), [facade](../crates/cellar/application/event_log.rs) |
| Atomic cell operations | `tx`, `transaction`, `transaction_sync`, `TransactionStorage`, `rollback`; activation/domain admission at access and commit | [transactions](../crates/cellar/application/storage/transaction.rs) |
| Outbox publication | `Context::stream::<E>`, `event_stream::Event`, `Stream<E>`, `tx.emit`; `Storage::outbox` | [event delivery guide](26-event-delivery.md), [handles](../crates/cellar/application/event_stream/mod.rs) |
| Durable history | `event_stream::Stream::read`, `ReadOptions`, `Cursor`, `Page`, `Record` | [stream client](../crates/cellar/application/event_stream/client.rs) |
| Resumable consumption | `Stream::subscription`, `Subscription::next`/`next_with_id`, `BatchOptions`, `Batch::ack`/`retry`/`extend_until`, `Receipt` | [subscriptions](../crates/cellar/application/event_stream/subscription.rs) |
| Local effect deduplication | `tx.inbox(...).accept(record)`, `Storage::sync` before remote acknowledgment | [storage guide](06-storage-transactions.md) |
| Event outcomes | `event_stream::DeliveryError`, `ErrorCode`, `ErrorCode::as_str` | [typed errors](../crates/cellar/application/event_stream/error.rs) |
| SQL binding | `sql::Database`, prepared statements, sessions, batch, migrate, migrations, dump | [SQL](../crates/cellar/application/sql/mod.rs) |
| Read-only SQL binding | `Database::prepare_read_only`, `ReadOnlyStatement`, `ReadResultSet`, `ReadMeta` | [read API](../crates/cellar/application/sql/read_only.rs), [read and proof contract](06-storage-transactions.md) |
| KV binding | `kv::Namespace`; reads/metadata, put text/bytes/stream, delete/list | [KV](../crates/cellar/application/kv/mod.rs) |
| Queue | `queue::Producer`, `SendOptions`, `Body`, `Event`, `Message`; send/batch, ack/retry | [Queue](../crates/cellar/application/queue/mod.rs) |
| Workflow | `workflow::Workflow`, `Instance`, `Event`, `Step`; `run`/`run_with`, `WaitOptions`, options/status types | [Workflow](../crates/cellar/application/workflow/mod.rs) |
| Workflow batches and defaults | `BatchCreateOptions`, `BatchCreateResult`, `BatchCreateError`, `BindingSettings`, `CronSchedule` | [batches](../crates/cellar/application/workflow/batch.rs), [configuration](../crates/cellar/application/workflow/configuration.rs) |
| Workflow compensation | `run_with_rollback`, `RollbackOptions`, `RollbackContext`, `TerminateOptions` | [rollback](../crates/cellar/application/workflow/rollback.rs) |
| Workflow byte outputs | `run_stream`, `run_stream_with`, `run_stream_with_rollback`, `StreamOutput`, `StepSelector`, `Instance::step_stream` | [streams](../crates/cellar/application/workflow/stream.rs) |
| Workflow observations | `Instance::subscribe`, `SubscribeOptions`, `Subscription`, `InstanceEvent`, `InstanceEventType` | [history](../crates/cellar/application/workflow/history.rs) |
| Cron | `cron::Scheduled`, `no_retry` | [cron](../crates/cellar/application/cron/mod.rs) |
| Services / egress | `service::Fetcher`, `Context::service`, outbound `fetch`, structured RPC and signals | [services](../crates/cellar/application/service/mod.rs) |
| HTTP values | `http::Response`, URL and outbound request/body helpers | [HTTP](../crates/cellar/application/http/mod.rs) |
| Host HTTP configuration | `HttpPolicy`, `HttpClientFactory`; `NodeConfig::http`, `NodeServices::http_client`, `HostServices::configure_http` | [HTTP policy](../crates/cellar/transport/http/policy.rs), [host services](../crates/cellar/execution/services.rs) |
| Host wall clock | `WallClock`, `ExecutionDomain::with_wall_clock`; `NodeServices::wall_clock`, `ExternalNodeServices::wall_clock` | [Execution domain](../crates/cellar/execution/domain.rs), [Node](../crates/cellar/node/embedded.rs) |
| Blob objects | `blob::Bucket`, `ObjectBody`, ranges, conditionals, multipart, metadata/checksums | [Blob](../crates/cellar/application/blob/mod.rs) |
| Host asset storage | `AssetCache`, `AssetCacheOptions`, `AssetResolver`, `FileSystem`; explicit cache passed to `DeploymentGraph::load` | [asset cache](../crates/cellar/runtime/assets/cache.rs), [filesystem](../crates/cellar-ltx/src/host.rs) |
| Assets / cache / rewrite | `assets`, `cache`, `html_rewriter` modules | [assets](../crates/cellar/application/assets/mod.rs), [cache](../crates/cellar/application/cache.rs), [rewriter](../crates/cellar/application/html_rewriter/mod.rs) |
| Byte streams | `streams` module and owned byte stream values | [byte streams](../crates/cellar/application/streams.rs) |
| WebSockets | `websocket::WebSocketPair`, `WebSocket`, upgrade, hibernation, tags/attachments | [WebSocket](../crates/cellar/application/websocket.rs) |
| TCP/TLS | `sockets::SocketAddress`, `SocketOptions`, `Socket`, reader/writer | [sockets](../crates/cellar/application/sockets/mod.rs) |
| Containers | `containers::Container`, `Port`, `Exec`; lifecycle, files and forwarding | [containers](../crates/cellar/application/containers/mod.rs) |
| Provider binding journal | `containers::BindingJournal`, `BindingRecord`, `BindingCheckpoint`; host-only durable resource intent | [journal contract](../crates/cellar-container/bindings.md) |
| Facets | `facets::Class`, `Facets`, `Facet`, `Startup`; create/get/upgrade/abort/delete | [facets](../crates/cellar/application/facets.rs) |
| Compiled workers | `loader::WorkerCode`, `Loader`, `Worker`, `Entrypoint` | [loader](../crates/cellar/application/loader/mod.rs) |
| Structured values | `encode_rpc`, `decode_rpc`, `decode_rpc_result`; `clone`, `rpc`, `primitives` | [contracts](../crates/cellar/application/mod.rs), [native primitives](../crates/cellar-native/lib.rs) |
| Start embedded host | `Node`, `NodeConfig`, `NodeServices`, `NodeFleet`, `DeploymentGraph`, `CompiledApplications` | [Node](../crates/cellar/node/embedded.rs), [SDK facade](../crates/cellar/sdk.rs) |
| Supervise / stop | `NodeOutcome`, `ShutdownMode`, `ShutdownPolicy`, `ShutdownReport`, `FenceReason` | [lifecycle](../crates/cellar/node/lifecycle.rs) |
| Host Raft cells | `cellar::raft::hosting::NodeRaft` starts an embedded `Node`'s Raft cell host and submits its fleet stop requests; `HostRaft` installs one in a compiled `Host`; `RaftCellsOperator` runs managed startup, recovery, origin grants, peer inspection, topology, partition and reclamation controls on the running host | [hosting contracts](../crates/cellar/durability/raft/hosting.rs), [operator](../crates/cellar/application/consensus/group_client/mod.rs) |
| Shared Raft invocation outcomes | `consensus::CommandFailure::Interrupted { command, checkpoints }` reports committed root checkpoints and a final transaction that cannot commit. A resend or receipt lookup reports it after proving the settled row at the required durability. | [unfinished invocation contract](design/multi-raft/cell-groups/unfinished-invocations.md#contract) |
| Managed Raft placement | `cellar::fleet::management::RaftFleetControl`, `RaftFleetConnection`, `RaftFleetBegin`, `RaftFleetCancel`; `cellar::raft::hosting::FleetTopologyPolicy`; status, progress, wait and typed failures | [management adapter](../crates/cellar/fleet/management/raft/mod.rs), [operator contract](design/multi-raft/fleet-operations/operator-workflows.md#delivered-keep-set-workflow) |
| Bound topology collection | `cellar::raft::hosting::FleetTopologyCollectionOptions`, `FleetCatalog::start_topology_service_with_collection` | [owned controller](../crates/cellar/durability/raft/fleet_catalog/resources/execution/service/mod.rs) |
| Repair an isolated node | `cellar::raft::hosting::FleetIsolatedRepairEvidence`, `FleetIsolatedRepairInputs`, `FleetIsolatedRepairServiceStatus`, `FleetCatalog::start_isolated_repair_service` | [repair contract](../crates/cellar/durability/raft/fleet_catalog/README.md#owned-repair-after-trusted-node-isolation) |
| Runtime / loader limits | `RuntimePolicy`, `LoaderPolicy`, `ActorOptions`, `ActorPolicy` | [runtime](../crates/cellar/runtime/policy.rs), [loader](../crates/cellar/runtime/workers/loader_policy.rs), [actor](../crates/cellar/actor/mod.rs) |
| Replication / logs | `ReplicaStorage`, `ReplicationOptions`, `LogOptions`, `LogTransport`, `SignedPeerTransport`; `cellar::ltx_replication::Replication`, `cellar::node_log::DurabilityOwner` | [replication](../crates/cellar/durability/replication/options.rs), [logs](../crates/cellar/durability/log/mod.rs) |
| Host observations | `HostMetricsSample`, `MetricsSampler`, `ApplicationWorkSnapshot` | [services](../crates/cellar/execution/services.rs) |
| Process runner / packaging | `Host`, `Project`, `ApplicationConfig`, `AssetProject`, `ContainerProject` | [native host](../crates/cellar/node/native.rs), [package](../crates/cellar/cli/native_deploy/mod.rs) |

Build the crate's Rust documentation under the
[repository build rules](../AGENTS.md#build-and-validation):

```sh
cargo doc -p cellar-main --no-deps --locked
```

Consult source and existing integration tests before adopting an unfamiliar
binding. API availability does not imply a global transaction, exactly-once
external effect, tenant sandbox or automatic production resource envelope.

In Quorum mode, keep the command ID and input after an ambiguous cell command
failure. A resend waits for the required durability before it can return
`CommandFailure::Interrupted { command, checkpoints }`. The checkpoint
transactions remain committed and the invocation has ended. A receipt lookup
can expose the same outcome through `CellReceiptResponse::interruption()`,
along with its selected version and achieved durability. See the
[invocation recovery contract](design/multi-raft/cell-groups/unfinished-invocations.md#contract).

A stateless Quorum KV handler can resolve an enrolled binding with
`Namespace::raft_history` and write inline text with
`Namespace::put_text_with_identity`. Keep the original history, client,
sequence, text, options and Unix-millisecond retry horizon for a resend.
Replaying the retained receipt keeps the original revision and expiry.
Different input at the same retained sequence returns `CommandConflict`.
A different target incarnation returns `WrongIncarnation`.

Next: [SDK lifetimes](05-sdk-and-lifetimes.md), [configuration](11-configuration.md),
[integrations](09-integrations.md).
