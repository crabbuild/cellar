<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# API map

Find the type for a task, then follow the link to its source. Applications import from
`cellule::sdk` unless a row names another path.

Generate the complete Rust reference for your checkout:

```sh
cargo doc -p cellule --no-deps --locked --open
```

## Handle events and call cells

Guides: [handlers and lifetimes](05-sdk-and-lifetimes.md),
[routing and RPC](07-routing-rpc.md).

| Task | API | Source |
| --- | --- | --- |
| Handle an event | `Cell`, `Application`, `Invocation`, `Output`, `HandlerFuture` | [application](../crates/cellule/application/mod.rs) |
| Register handlers, cells and features | `Registry` | [application](../crates/cellule/application/mod.rs) |
| Reach storage, bindings and calls | `Context` | [application](../crates/cellule/application/mod.rs) |
| Address and call a cell | `Context::namespace`, `cells::Namespace`, `cells::Stub`, `cells::Id` | [cells.rs](../crates/cellule/application/cells.rs) |
| Call another application | `Context::service`, `service::Fetcher` | [service](../crates/cellule/application/service/mod.rs) |
| Encode structured calls | `decode_rpc`, `encode_rpc`, `RpcData` | [application](../crates/cellule/application/mod.rs), [values](../crates/cellule-native/README.md) |
| Call through a Protobuf contract, experimental | `rpc::Contract`, `rpc::Router`, `rpc::CallOptions`, `rpc::Failure` | [rpc](../crates/cellule/application/rpc/mod.rs) |
| Keep work going after the reply | `Context::wait_until` | [application](../crates/cellule/application/mod.rs) |
| Cancel or time out a call | `Context::request_signal`, `Context::abort_timeout` | [events.rs](../crates/cellule/application/events.rs) |
| Hold back other calls to a cell | `Context::block_concurrency_while` | [concurrency.rs](../crates/cellule/application/concurrency.rs) |

## Store data

Guides: [storage and transactions](06-storage-transactions.md),
[cell filesystem](design/filesystem.md).

| Task | API | Source |
| --- | --- | --- |
| Keys, SQL and the alarm of this cell | `Context::storage`, `Storage` | [storage](../crates/cellule/application/storage/mod.rs) |
| Change several things at once | `Storage::tx`, `Storage::transaction`, `TransactionStorage` | [transaction.rs](../crates/cellule/application/storage/transaction.rs) |
| Files in this cell | `Context::fs`, `filesystem::Filesystem` | [filesystem](../crates/cellule/application/filesystem/mod.rs) |
| Recent activity of this cell | `Context::event_log`, `Registry::event_log` | [event_log.rs](../crates/cellule/application/event_log.rs) |
| Typed, scoped handles | `Registry::cell_storage`, `Context::cell_kv`, `Context::cell_sql` | [cell_storage.rs](../crates/cellule/application/cell_storage.rs) |
| Shared key-value data | `Context::kv`, `kv::Namespace` | [kv](../crates/cellule/application/kv/mod.rs) |
| A shared SQL database | `Context::sql`, `sql::Database` | [sql](../crates/cellule/application/sql/mod.rs) |
| Large objects | `Context::blob`, `blob::Bucket` | [blob](../crates/cellule/application/blob/mod.rs) |

## Run work later and deliver events

Guides: [asynchronous work](08-asynchronous-work.md),
[event delivery](26-event-delivery.md).

| Task | API | Source |
| --- | --- | --- |
| Wake one cell at a time you choose | `Storage::set_alarm` | [storage](../crates/cellule/application/storage/mod.rs) |
| Run on a calendar | `cron::Scheduled` | [cron](../crates/cellule/application/cron/mod.rs) |
| Send and settle messages | `Context::queue`, `queue::Producer`, `queue::dispatch` | [queue](../crates/cellule/application/queue/mod.rs) |
| Run durable steps | `Context::workflow`, `workflow::Step`, `workflow::Instance` | [workflow](../crates/cellule/application/workflow/mod.rs) |
| Keep checkpoints inside a cell | `Context::cell_workflows` | [cell_workflow.rs](../crates/cellule/application/cell_workflow.rs) |
| Publish an event with a commit | `event_stream::Event`, `Context::stream`, `TransactionStorage::emit` | [event_stream](../crates/cellule/application/event_stream/mod.rs) |
| Consume events and keep your place | `event_stream::Subscription`, `event_stream::Batch`, `TransactionStorage::inbox` | [subscription.rs](../crates/cellule/application/event_stream/subscription.rs) |

## Stream, connect and extend

Guides: [streaming and WebSockets](27-streaming-and-websockets.md),
[integrations](09-integrations.md), [containers](design/containers.md).

| Task | API | Source |
| --- | --- | --- |
| Build a response, or call HTTP services | `http::Response`, `Context::fetch` | [http](../crates/cellule/application/http/mod.rs), [service](../crates/cellule/application/service/mod.rs) |
| Stream bytes | `streams::IdentityTransformStream`, `http::Response::from_byte_stream` | [streams.rs](../crates/cellule/application/streams.rs) |
| Accept or open a WebSocket | `Context::websocket_pair`, `websocket::WebSocket` | [websocket.rs](../crates/cellule/application/websocket.rs) |
| Open a TCP or TLS connection | `Context::connect`, `sockets::Socket` | [sockets](../crates/cellule/application/sockets/mod.rs) |
| Run a container for a cell | `Context::container`, `containers::Container` | [containers](../crates/cellule/application/containers/mod.rs) |
| Serve static files, cache or rewrite HTML | `Context::assets`, `Context::caches`, `html_rewriter` | [assets](../crates/cellule/application/assets/mod.rs), [cache.rs](../crates/cellule/application/cache.rs), [html_rewriter](../crates/cellule/application/html_rewriter/mod.rs) |
| Give a cell child cells with their own storage | `Context::facets`, `facets::Class` | [facets.rs](../crates/cellule/application/facets.rs) |
| Load other compiled applications on demand | `Context::loader`, `loader::WorkerCode` | [loader](../crates/cellule/application/loader/mod.rs) |

## Host a node

Guides: [embedding](10-embedding.md), [configuration](11-configuration.md),
[packaging](12-packaging-deployment.md).

| Task | API | Source |
| --- | --- | --- |
| Run a server binary | `Host` | [native.rs](../crates/cellule/node/native.rs) |
| Run a node inside your process | `Node`, `NodeConfig`, `NodeServices`, `ExternalNodeServices` | [embedded.rs](../crates/cellule/node/embedded.rs) |
| Describe what to run | `DeploymentGraph`, `CompiledApplications` | [generation.rs](../crates/cellule/runtime/generation.rs), [native.rs](../crates/cellule/node/native.rs) |
| Stop it, and read the result | `ShutdownMode`, `NodeOutcome`, `ShutdownReport` | [lifecycle.rs](../crates/cellule/node/lifecycle.rs) |
| Set limits | `RuntimePolicy`, `ActorPolicy`, `CellLimits`, `LoaderPolicy` | [policy.rs](../crates/cellule/runtime/policy.rs), [limits.rs](../crates/cellule/application/limits.rs), [loader_policy.rs](../crates/cellule/runtime/workers/loader_policy.rs) |
| Join a fleet | `NodeFleet`, `ReplicaStorage`, `ReplicationOptions`, `LogTransport`, `PeerAuth` | [replication](../crates/cellule/durability/replication/options.rs), [logs](../crates/cellule/durability/log/mod.rs), [peers](../crates/cellule/fleet/peer/auth.rs) |
| Observe a node | `HostServices`, `HostMetricsSample`, `MetricsSampler` | [services.rs](../crates/cellule/execution/services.rs) |
| Build packages from code | `Project`, `ApplicationConfig` | [native_deploy](../crates/cellule/cli/native_deploy/mod.rs) |

## Use Raft cell groups

Raft cell groups are **experimental**: the interface and the stored format can change,
and they are not qualified for production. Start with
[multi-Raft](design/multi-raft/README.md).

| Task | API | Source |
| --- | --- | --- |
| Define a replicated class | `RaftClass`, `Registry::raft_cell` | [class.rs](../crates/cellule/application/consensus/class.rs) |
| Host groups on a node | `cellule::raft::hosting::HostRaft`, `cellule::raft::hosting::NodeRaft` | [hosting.rs](../crates/cellule/durability/raft/hosting.rs) |
| Operate groups and placement | `cellule::raft::hosting::RaftCellsOperator`, `cellule::fleet::management::RaftFleetControl` | [hosting.rs](../crates/cellule/durability/raft/hosting.rs), [management](../crates/cellule/fleet/management/raft/mod.rs) |

## Find the code

| To understand or change | Start at |
| --- | --- |
| A decision: routing, eviction, gates, queue leases | [cellule-logic](../crates/cellule-logic/README.md) |
| How effects run, and how the output gate holds a reply | [actor](../crates/cellule/actor/mod.rs) |
| How a handler runs, one step at a time | [runtime](../crates/cellule/runtime/mod.rs) |
| Startup, HTTP, peers and supervision | [node](../crates/cellule/node/mod.rs) |
| Ownership records and leases | [ownership.rs](../crates/cellule/fleet/ownership.rs) |
| Follower logs and durability proofs | [log](../crates/cellule/durability/log/mod.rs) |
| WAL capture, LTX files and restore | [cellule-ltx](../crates/cellule-ltx/README.md) |
| Raft cell groups | [raft](../crates/cellule/durability/raft/README.md) |
| Packages and the command line | [protocol.rs](../crates/cellule/deployment/protocol.rs), [main.rs](../crates/cellule/cli/main.rs) |
| Environment variables | [environment.rs](../crates/cellule/cli/environment.rs) |
| HTTP routes written with Axum | [cellule-axum](../crates/cellule-axum/README.md) |
| Python and JavaScript handlers | [cellule-guest](../crates/cellule-guest/README.md), [cellule-python](../crates/cellule-python/README.md), [cellule-javascript](../crates/cellule-javascript/README.md) |
| The management API and console | [cellule-admin](../crates/cellule-admin/README.md) |
| The toolchain and CI commands | [rust-toolchain.toml](../rust-toolchain.toml), [native-sdk.yml](../.github/workflows/native-sdk.yml) |

A public API is not a promise about your workload. Go through
[production readiness](21-production-readiness.md) before you depend on one.

Next: [command line reference](23-cli-reference.md).
