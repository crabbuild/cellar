<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# API map

Find the type for a task, then follow the link to its source. Applications import from
`cellar::sdk` unless a row names another path.

Generate the complete Rust reference for your checkout:

```sh
cargo doc -p cellar-main --no-deps --locked --open
```

## Handle events and call cells

Guides: [handlers and lifetimes](05-sdk-and-lifetimes.md),
[routing and RPC](07-routing-rpc.md).

| Task | API | Source |
| --- | --- | --- |
| Handle an event | `Cell`, `Application`, `Invocation`, `Output`, `HandlerFuture` | [application](../crates/cellar/application/mod.rs) |
| Register handlers, cells and features | `Registry` | [application](../crates/cellar/application/mod.rs) |
| Reach storage, bindings and calls | `Context` | [application](../crates/cellar/application/mod.rs) |
| Address and call a cell | `Context::namespace`, `cells::Namespace`, `cells::Stub`, `cells::Id` | [cells.rs](../crates/cellar/application/cells.rs) |
| Call another application | `Context::service`, `service::Fetcher` | [service](../crates/cellar/application/service/mod.rs) |
| Encode structured calls | `decode_rpc`, `encode_rpc`, `RpcData` | [application](../crates/cellar/application/mod.rs), [values](../crates/cellar-native/README.md) |
| Call through a Protobuf contract, experimental | `rpc::Contract`, `rpc::Router`, `rpc::CallOptions`, `rpc::Failure` | [rpc](../crates/cellar/application/rpc/mod.rs) |
| Keep work going after the reply | `Context::wait_until` | [application](../crates/cellar/application/mod.rs) |
| Cancel or time out a call | `Context::request_signal`, `Context::abort_timeout` | [events.rs](../crates/cellar/application/events.rs) |
| Hold back other calls to a cell | `Context::block_concurrency_while` | [concurrency.rs](../crates/cellar/application/concurrency.rs) |

## Store data

Guides: [storage and transactions](06-storage-transactions.md),
[cell filesystem](design/filesystem.md).

| Task | API | Source |
| --- | --- | --- |
| Keys, SQL and the alarm of this cell | `Context::storage`, `Storage` | [storage](../crates/cellar/application/storage/mod.rs) |
| Change several things at once | `Storage::tx`, `Storage::transaction`, `TransactionStorage` | [transaction.rs](../crates/cellar/application/storage/transaction.rs) |
| Files in this cell | `Context::fs`, `filesystem::Filesystem` | [filesystem](../crates/cellar/application/filesystem/mod.rs) |
| Recent activity of this cell | `Context::event_log`, `Registry::event_log` | [event_log.rs](../crates/cellar/application/event_log.rs) |
| Typed, scoped handles | `Registry::cell_storage`, `Context::cell_kv`, `Context::cell_sql` | [cell_storage.rs](../crates/cellar/application/cell_storage.rs) |
| Shared key-value data | `Context::kv`, `kv::Namespace` | [kv](../crates/cellar/application/kv/mod.rs) |
| A shared SQL database | `Context::sql`, `sql::Database` | [sql](../crates/cellar/application/sql/mod.rs) |
| Large objects | `Context::blob`, `blob::Bucket` | [blob](../crates/cellar/application/blob/mod.rs) |

## Run work later and deliver events

Guides: [asynchronous work](08-asynchronous-work.md),
[event delivery](26-event-delivery.md).

| Task | API | Source |
| --- | --- | --- |
| Wake one cell at a time you choose | `Storage::set_alarm` | [storage](../crates/cellar/application/storage/mod.rs) |
| Run on a calendar | `cron::Scheduled` | [cron](../crates/cellar/application/cron/mod.rs) |
| Send and settle messages | `Context::queue`, `queue::Producer`, `queue::dispatch` | [queue](../crates/cellar/application/queue/mod.rs) |
| Run durable steps | `Context::workflow`, `workflow::Step`, `workflow::Instance` | [workflow](../crates/cellar/application/workflow/mod.rs) |
| Keep checkpoints inside a cell | `Context::cell_workflows` | [cell_workflow.rs](../crates/cellar/application/cell_workflow.rs) |
| Publish an event with a commit | `event_stream::Event`, `Context::stream`, `TransactionStorage::emit` | [event_stream](../crates/cellar/application/event_stream/mod.rs) |
| Consume events and keep your place | `event_stream::Subscription`, `event_stream::Batch`, `TransactionStorage::inbox` | [subscription.rs](../crates/cellar/application/event_stream/subscription.rs) |

## Stream, connect and extend

Guides: [streaming and WebSockets](27-streaming-and-websockets.md),
[integrations](09-integrations.md), [containers](design/containers.md).

| Task | API | Source |
| --- | --- | --- |
| Build a response, or call HTTP services | `http::Response`, `Context::fetch` | [http](../crates/cellar/application/http/mod.rs), [service](../crates/cellar/application/service/mod.rs) |
| Stream bytes | `streams::IdentityTransformStream`, `http::Response::from_byte_stream` | [streams.rs](../crates/cellar/application/streams.rs) |
| Accept or open a WebSocket | `Context::websocket_pair`, `websocket::WebSocket` | [websocket.rs](../crates/cellar/application/websocket.rs) |
| Open a TCP or TLS connection | `Context::connect`, `sockets::Socket` | [sockets](../crates/cellar/application/sockets/mod.rs) |
| Run a container for a cell | `Context::container`, `containers::Container` | [containers](../crates/cellar/application/containers/mod.rs) |
| Serve static files, cache or rewrite HTML | `Context::assets`, `Context::caches`, `html_rewriter` | [assets](../crates/cellar/application/assets/mod.rs), [cache.rs](../crates/cellar/application/cache.rs), [html_rewriter](../crates/cellar/application/html_rewriter/mod.rs) |
| Give a cell child cells with their own storage | `Context::facets`, `facets::Class` | [facets.rs](../crates/cellar/application/facets.rs) |
| Load other compiled applications on demand | `Context::loader`, `loader::WorkerCode` | [loader](../crates/cellar/application/loader/mod.rs) |

## Host a node

Guides: [embedding](10-embedding.md), [configuration](11-configuration.md),
[packaging](12-packaging-deployment.md).

| Task | API | Source |
| --- | --- | --- |
| Run a server binary | `Host` | [native.rs](../crates/cellar/node/native.rs) |
| Run a node inside your process | `Node`, `NodeConfig`, `NodeServices`, `ExternalNodeServices` | [embedded.rs](../crates/cellar/node/embedded.rs) |
| Describe what to run | `DeploymentGraph`, `CompiledApplications` | [generation.rs](../crates/cellar/runtime/generation.rs), [native.rs](../crates/cellar/node/native.rs) |
| Stop it, and read the result | `ShutdownMode`, `NodeOutcome`, `ShutdownReport` | [lifecycle.rs](../crates/cellar/node/lifecycle.rs) |
| Set limits | `RuntimePolicy`, `ActorPolicy`, `CellLimits`, `LoaderPolicy` | [policy.rs](../crates/cellar/runtime/policy.rs), [limits.rs](../crates/cellar/application/limits.rs), [loader_policy.rs](../crates/cellar/runtime/workers/loader_policy.rs) |
| Join a fleet | `NodeFleet`, `ReplicaStorage`, `ReplicationOptions`, `LogTransport`, `PeerAuth` | [replication](../crates/cellar/durability/replication/options.rs), [logs](../crates/cellar/durability/log/mod.rs), [peers](../crates/cellar/fleet/peer/auth.rs) |
| Observe a node | `HostServices`, `HostMetricsSample`, `MetricsSampler` | [services.rs](../crates/cellar/execution/services.rs) |
| Build packages from code | `Project`, `ApplicationConfig` | [native_deploy](../crates/cellar/cli/native_deploy/mod.rs) |

## Use Raft cell groups

Raft cell groups are **experimental**: the interface and the stored format can change,
and they are not qualified for production. Start with
[multi-Raft](design/multi-raft/README.md).

| Task | API | Source |
| --- | --- | --- |
| Define a replicated class | `RaftClass`, `Registry::raft_cell` | [class.rs](../crates/cellar/application/consensus/class.rs) |
| Host groups on a node | `cellar::raft::hosting::HostRaft`, `cellar::raft::hosting::NodeRaft` | [hosting.rs](../crates/cellar/durability/raft/hosting.rs) |
| Operate groups and placement | `cellar::raft::hosting::RaftCellsOperator`, `cellar::fleet::management::RaftFleetControl` | [hosting.rs](../crates/cellar/durability/raft/hosting.rs), [management](../crates/cellar/fleet/management/raft/mod.rs) |

## Find the code

| To understand or change | Start at |
| --- | --- |
| A decision: routing, eviction, gates, queue leases | [cellar-logic](../crates/cellar-logic/README.md) |
| How effects run, and how the output gate holds a reply | [actor](../crates/cellar/actor/mod.rs) |
| How a handler runs, one step at a time | [runtime](../crates/cellar/runtime/mod.rs) |
| Startup, HTTP, peers and supervision | [node](../crates/cellar/node/mod.rs) |
| Ownership records and leases | [ownership.rs](../crates/cellar/fleet/ownership.rs) |
| Follower logs and durability proofs | [log](../crates/cellar/durability/log/mod.rs) |
| WAL capture, LTX files and restore | [cellar-ltx](../crates/cellar-ltx/README.md) |
| Raft cell groups | [raft](../crates/cellar/durability/raft/README.md) |
| Packages and the command line | [protocol.rs](../crates/cellar/deployment/protocol.rs), [main.rs](../crates/cellar/cli/main.rs) |
| Environment variables | [environment.rs](../crates/cellar/cli/environment.rs) |
| HTTP routes written with Axum | [cellar-axum](../crates/cellar-axum/README.md) |
| Python and JavaScript handlers | [cellar-guest](../crates/cellar-guest/README.md), [cellar-python](../crates/cellar-python/README.md), [cellar-javascript](../crates/cellar-javascript/README.md) |
| The management API and console | [cellar-admin](../crates/cellar-admin/README.md) |
| The toolchain and CI commands | [rust-toolchain.toml](../rust-toolchain.toml), [native-sdk.yml](../.github/workflows/native-sdk.yml) |

A public API is not a promise about your workload. Go through
[production readiness](21-production-readiness.md) before you depend on one.

Next: [command line reference](23-cli-reference.md).
