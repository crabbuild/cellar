<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Configuration

Set a node's identity, limits and policies explicitly: with flags and variables on
the command line, or with Rust values in your own process.

[CLI reference](23-cli-reference.md) · [Choose a topology](13-fleet-topology.md) · [Code](../crates/cellar/node/embedded.rs)

```mermaid
flowchart LR
    F["Flags"] --> C["Command-line boundary"]
    E["CELLAR_* variables"] --> C
    C --> P["NodeConfig and NodeServices"]
    R["Your Rust code"] --> P
    P --> V{"Valid?"}
    V -->|Yes| N["The node starts"]
    V -->|No| X["Startup is refused"]
```

Only the command-line boundary reads settings from the environment. `NodeConfig` and
its defaults read no variables, bind no ports and install no logging or TLS provider.

## Know the rules

| When | The node |
| --- | --- |
| A flag and its variable are both set | Uses the flag |
| A variable is unset | Uses the default |
| A value is malformed or out of range | Refuses to start, and names the variable |
| A variable was removed from Cellar | Refuses to start, and names the replacement |
| A `CELLAR_` variable is not one that Cellar reads | Starts, and logs a warning that names it |

- **Read the warning at startup.** A misspelled name selects the default. The warning
  also lists names that only your application reads.
- Switches accept `0` or `1`, and nothing else.
- Restart the node to change a setting.

[environment.rs](../crates/cellar/cli/environment.rs) holds the parser and the list of
removed names.

## Set these first

| Decide | Setting | If you leave it out |
| --- | --- | --- |
| Where durable data lives | `--bucket` | The node runs alone, and its disk holds the only copy |
| Who this node is | `CELLAR_NODE` | Each start gets a new random name |
| Where its local files live | `--data-dir` | A temporary directory, which a replacement cannot find |
| How much memory it may use | `CELLAR_MAX_RSS_MB` | 80% of the container or machine memory |
| How many requests it accepts | `CELLAR_MAX_REQUESTS` | No limit |
| How long a stop may take | `CELLAR_SHUTDOWN_TOTAL_MS` | 40 seconds |

## Start a node from the command line

`my-app` is your own executable, [built with Cellar](12-packaging-deployment.md):

```sh
CELLAR_NODE=node-a \
CELLAR_MAX_RSS_MB=6144 \
CELLAR_MAX_REQUESTS=512 \
CELLAR_SHUTDOWN_TOTAL_MS=60000 \
./my-app \
  --bucket s3://cells/production --region us-west-2 \
  --data-dir /var/lib/cellar \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.1.11:8081 --advertise 10.0.1.11:8081
```

## Start a node from Rust

`NodeConfig` carries the policies and `NodeServices` carries the infrastructure that
your process owns. This is the configuration of the
[embedded node example](../examples/embedded-node/main.rs), a local node without a
bucket:

```rust
use cellar::sdk::{
    ActorIdentity, ActorOptions, ActorPolicy, Node, NodeConfig, NodeServices,
    OwnershipOnEvict, PeerAuth, PeerProbeSigner,
};

let signer = Arc::new(PeerProbeSigner::generate());
let mut config = NodeConfig::new(
    ActorIdentity {
        node: "embedded-example".into(),
        advertise: internal_listener.local_addr()?.to_string(),
        region: "local".into(),
    },
    ActorOptions {
        core: ActorPolicy {
            max_resident: 128,
            max_cached_routes: 256,
            max_activations: 16,
            max_evictions: 4,
            max_releases: 8,
            max_outbound_websockets: 16,
            ownership_on_evict: OwnershipOnEvict::Sticky, // required without a bucket
            require_node_lease: true,
            peer_protocol: cellar::peer_auth::PROTOCOL_VERSION,
            operation_deadline_ms: Some(10000),
            owner_log_recovery_backoff_ms: 1000,
            owner_log_recovery_attempts: 10,
            alarm_resident_ms: 1000,
            idle_evict_ms: None,
            pressure: Default::default(),
        },
        lease_ttl_ms: 10000,
        placement_weight: 1,
        generation: signer.public_key_hex(),
        resume_generation: None,
    },
    data, // the node locks this directory
);
config.runtime.max_stateless_requests = Some(128);
config.runtime.max_cell_requests = 16;
config.runtime.handler_budget = Duration::from_secs(10);
config.maintenance.rebalance = false;

let services = NodeServices {
    wall_clock: None,
    http_client: None,
    host_executor: host.handle().clone(),
    core_executor: core.handle().clone(),
    listener,          // public, already bound
    internal_listener, // private, already bound
    peer_http: reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .build()?,
    peer_auth: Arc::new(PeerAuth::new(key, "embedded-example")?),
    probe_signer: signer,
    fleet: None, // Some(NodeFleet { .. }) joins a fleet
    containers: None,
    metrics: None,
};
let node = Node::start(config, services, graph(), applications).await?;
```

[Embedding](10-embedding.md) explains executors, external HTTP servers and shutdown.
The sections below name the Rust field and the variable for each setting.

## Network

Flags and variables are defined in [daemon.rs](../crates/cellar/cli/daemon.rs). An
embedded node takes listeners that you already bound.

| Flag | Variable | Controls |
| --- | --- | --- |
| `--listen IP:PORT` | `CELLAR_ADDR` | Public application listener. The default is `127.0.0.1:8080` |
| `--internal-listen IP:PORT` | `CELLAR_INTERNAL_ADDR` | Peer and operator listener. Required when `--listen` is not loopback, or with `--advertise` |
| `--advertise HOST:PORT` | `CELLAR_ADVERTISE` | The internal address that other nodes use. Required when `--internal-listen` is a wildcard, such as `0.0.0.0` |
| `--trust-forwarded-headers` | `CELLAR_TRUST_FORWARDED_HEADERS` | Accept `X-Forwarded-Host` and `X-Forwarded-Proto` from your proxy |
| `--unsafe-public-advertise` | `CELLAR_UNSAFE_PUBLIC_ADVERTISE` | Allow a public IP address in `--advertise` |
| `--expose-errors` | `CELLAR_EXPOSE_ERRORS` | Put a failed handler's error text in its 500 reply. `cellar dev` sets it |
| `--control-plane`, `--no-control-plane` | `CELLAR_CLOUD` | Take the fleet configuration from an enrolled control plane |
| | `CELLAR_NODE` | The stable name of this node |

Read [security and tenancy](14-security-tenancy.md#keep-the-internal-listener-private)
before you expose the internal listener or trust forwarded headers.

Outbound HTTP calls from your handlers have one deadline, `http.request_timeout` or
`CELLAR_FETCH_TIMEOUT_S`, which includes reading the body. Nodes started from the
command line follow the system proxy settings. An embedded node ignores them unless you
supply an [`HttpClientFactory`](../crates/cellar/transport/http/policy.rs).

## Storage

Operator commands such as `cellar diagnose` accept the first three flags too.

| Flag | Variable | Controls |
| --- | --- | --- |
| `--bucket SPEC` | `CELLAR_BUCKET` | Object store and prefix: `s3://NAME/PREFIX`, `gs://NAME/PREFIX` or `az://CONTAINER/PREFIX` |
| `--endpoint URL` | `S3_ENDPOINT` | An S3-compatible service. Refused for `gs` and `az` |
| `--region REGION` | `AWS_REGION`, `AWS_DEFAULT_REGION` | S3 region, `us-east-1` when unset. Ignored for `gs` and `az` |
| `--data-dir PATH` | | Absolute path to a persistent, private directory |

Credentials have no flags. Cellar takes them from the environment of the process:

| Store | Accepted | Not accepted |
| --- | --- | --- |
| `s3` | `AWS_*` access keys, web identity, container credentials, or the role of the machine | `~/.aws` profiles and SSO logins |
| `gs` | Google Application Default Credentials | HMAC keys |
| `az` | `AZURE_STORAGE_ACCOUNT_NAME` with one of: an account key, a managed identity, a workload identity | Any other Azure setting, or two kinds at once |

These limits bound what a node keeps on its own disk:

| Variable | Rust | Controls |
| --- | --- | --- |
| `CELLAR_LOCAL_CACHE_MAX_BYTES` | `maintenance.local_cache_max_bytes` | Databases of idle cells. `0` keeps none |
| `CELLAR_ASSET_CACHE_DIR` | [`AssetCacheOptions`](../crates/cellar/runtime/assets/cache.rs)`.directory` | Where downloaded static files live |
| `CELLAR_ASSET_CACHE_BYTES` | `AssetCacheOptions.max_bytes` | Size of that cache |
| `CELLAR_MAX_ASSET_FILE_BYTES` | `AssetCacheOptions.max_file_bytes` | Largest static file. Use one value for `cellar deploy` and every node |

Limits on keys, values, rows, files and messages belong to your application, not to the
environment. Set them in Rust with
[`CellLimits`](../crates/cellar/application/limits.rs).

## Durability

[Fleet durability](design/fleet-durability.md) explains these choices. The definitions
are [`NodeFleet`](../crates/cellar/node/embedded.rs),
[`ReplicationOptions`](../crates/cellar/durability/replication/options.rs) and
[`LogOptions`](../crates/cellar/durability/log/options.rs).

| Variable | Rust | Controls |
| --- | --- | --- |
| `CELLAR_DURABILITY` | `fleet_durability` | `fleet` accepts proofs from followers, and is the default. `bucket` waits for every upload |
| `CELLAR_TTL_MS` | `actor.lease_ttl_ms` | Node lease length, 10 seconds by default. After a crash, cells wait for it to expire |
| `CELLAR_LTX_DURABILITY_TIMEOUT_SECS` | `durability_timeout` | How long a reply waits for proof before it fails |
| `CELLAR_LTX_DELETE_REPLACED` | `delete_replaced` | Delete [replaced history files](18-recovery-backup.md#what-the-bucket-keeps). On by default, `0` keeps them |
| `CELLAR_LTX_RETENTION_SECS` | `epoch_gc_grace` | Seconds to keep data from earlier owners. Unset or `0` keeps it forever |
| `CELLAR_LOG_FLUSH_MS` | `flush_interval` | How often data that followers already hold is uploaded |
| `CELLAR_LOG_TRANSPORT` | `ordered_streams` | `http` sends one request for each append, `stream` keeps a connection open |
| `CELLAR_FLEET_POLICY` | `Node::start_with_fleet_policy` | JSON for the experimental [protected profile](design/fleet-durability.md#protected-profile) |
| `CELLAR_FLEET_RECOVERY_ONLY` | | `1` serves follower logs of a protected fleet for recovery, without taking a lease |

Change these only when a measurement points at them:

| Area | Variables |
| --- | --- |
| Restore large cells page by page | `CELLAR_LTX_PAGED`, `CELLAR_LTX_PAGED_MIN_MB`, `CELLAR_LTX_HYDRATE_MBPS` |
| Compact cell history | `CELLAR_LTX_COMPACTION`, `CELLAR_LTX_COMPACTIONS`, `CELLAR_LTX_COMPACTION_MIN_TXIDS`, `CELLAR_LTX_COMPACTION_MIN_MB` |
| WAL size and coverage cache | `CELLAR_LTX_TRUNCATE_PAGES`, `CELLAR_LTX_COVERAGE_CACHE_ENTRIES` |
| Appends in flight to followers | `CELLAR_LOG_PIPELINE`, `CELLAR_LOG_WINDOW`, `CELLAR_LOG_WINDOW_BYTES`, `CELLAR_LOG_HEDGE_MS` |
| Removal of a slow follower | `CELLAR_LOG_EVICT_BUDGET_MS`, `CELLAR_LOG_EVICT_SUSTAIN_MS`, `CELLAR_LOG_EVICT_BACKSTOP_MS`, `CELLAR_LOG_EVICT_QUARANTINE_MS` |

## Actor

The actor decides which cells a node owns and keeps in memory. The Rust fields are in
[`ActorPolicy`](../crates/cellar-logic/types.rs), under `actor.core`.

| Variable | Rust | Controls |
| --- | --- | --- |
| `CELLAR_MAX_RSS_MB` | `pressure` | Memory above which the node takes no new cells. `0` turns the check off |
| `CELLAR_MAX_RESIDENT_CELLS` | `max_resident` | Most cells in memory. Unset means no limit |
| `CELLAR_ACTIVATIONS` | `max_activations` | Cold starts at once |
| `CELLAR_RELEASES` | `max_releases` | Cells handed over at once while the node stops |
| `CELLAR_IDLE_EVICT_S` | `idle_evict_ms` | Give up a cell after this much idle time. Off when unset |
| `CELLAR_ALARM_RESIDENT_MS` | `alarm_resident_ms` | Keep a cell in memory when its alarm is this close |
| `CELLAR_PRESSURE_OWNERSHIP` | `ownership_on_evict` | `release` lets any node take an evicted cell. `sticky` keeps it here |
| `CELLAR_PLACEMENT_WEIGHT` | `actor.placement_weight` | This node's share of cells, its CPU count when unset |
| `CELLAR_OPERATION_DEADLINE_MS` | `operation_deadline_ms` | How long the node waits for one storage or peer step of an activation |
| `CELLAR_RECOVERY_RETRY_MS`, `CELLAR_RECOVERY_RETRIES` | `owner_log_recovery_backoff_ms`, `owner_log_recovery_attempts` | How long a request waits while a dead owner's log is recovered |
| `CELLAR_MAX_OUTBOUND_WEBSOCKETS` | `max_outbound_websockets` | Outbound sockets for each cell |
| `CELLAR_MAX_CACHED_ROUTES` | `max_cached_routes` | Remembered owners of cells on other nodes |

Install jemalloc as your executable's global allocator. The memory check then counts
what your cells use, not pages that the allocator keeps for later.

## Runtime

The runtime admits requests and runs handlers. The Rust fields are in
[`RuntimePolicy`](../crates/cellar/runtime/policy.rs), under `runtime`.

| Variable | Rust | Controls |
| --- | --- | --- |
| `CELLAR_MAX_REQUESTS` | `max_stateless_requests` | Requests to one application at once. No limit when the variable is unset. The Rust default is 64 |
| `CELLAR_MAX_CELL_REQUESTS` | `max_cell_requests` | Requests inside one cell at once |
| `CELLAR_ADMISSION_WAIT_MS` | `admission_wait` | How long a request waits for an application slot. `0` refuses at once |
| `CELLAR_HANDLER_BUDGET_S` | `handler_budget` | Time for a handler to answer, 300 seconds by default |
| `CELLAR_MAX_REQUEST_BODY_BYTES` | `max_request_body_bytes` on `NodeConfig` | Largest request body. At most 1 GiB |
| `CELLAR_MAX_STATELESS_ISOLATES` | `max_stateless_workers` | Worker instances for one application |
| `CELLAR_TOKIO_THREADS` | Your executor | Threads of the runtime that executes handlers |

A background task keeps its application slot after the reply leaves.

A node sends and receives up to 4,096 RPC calls at once, in 256 MiB for each
direction. Every call reserves at least 64 KiB, so raise both limits together.

| Budget | Variables |
| --- | --- |
| RPC calls that this node sends | `CELLAR_MAX_OUTBOUND_RPC_REQUESTS`, `CELLAR_MAX_OUTBOUND_RPC_BYTES` |
| RPC calls that this node receives | `CELLAR_MAX_INBOUND_RPC_REQUESTS`, `CELLAR_MAX_INBOUND_RPC_BYTES`, `CELLAR_MAX_INBOUND_RPC_TUNNELS`, `CELLAR_MAX_RPC_TUNNELS_PER_PEER`, `CELLAR_RPC_TUNNEL_IDLE_MS` |
| RPC values in memory | `CELLAR_MAX_RPC_RESPONSE_BYTES`, `CELLAR_MAX_NATIVE_RPC_DECODE_BYTES`, `CELLAR_MAX_NATIVE_RPC_STACK_BYTES` |
| [Loaded workers](../crates/cellar/runtime/workers/loader_policy.rs) | `CELLAR_LOADER_MAX_WORKERS`, `CELLAR_LOADER_MAX_WORKERS_PER_PRINCIPAL`, `CELLAR_LOADER_MAX_ENV_BYTES`, `CELLAR_LOADER_MAX_PROPS_BYTES` |
| [Containers](design/containers.md) | `CELLAR_CONTAINER_RUNTIME`, `CELLAR_CONTAINER_DNS`, or [`EngineOptions`](../crates/cellar/containers/mod.rs) in Rust |

## Deployment and maintenance

| Variable | Rust | Controls |
| --- | --- | --- |
| `CELLAR_DEPLOY_POLL_S` | | How often a node looks for a new deployment, 30 seconds by default |
| `CELLAR_DEPLOY_MAX_AGE_S` | `generation_max_age` | How long a busy cell may stay on the previous deployment |
| `CELLAR_NATIVE_FLEET` | | `1` makes an executable with an embedded deployment follow the published one |
| `CELLAR_READY_FLEET_GATE_MS` | `maintenance.readiness_observation_deadline` | When to report a node that is not ready yet. `0` skips the fleet check |
| `CELLAR_REBALANCE_INTERVAL_MS` | `maintenance.rebalance` | How often cells may move between nodes. `0` turns balancing off |
| `CELLAR_WAKER_TICK_MS` | `maintenance.wake_period` | How often the fleet looks for overdue alarms of cells that nobody owns |

Startup limits for an embedded node are in
[`NodeStartupPolicy`](../crates/cellar/node/embedded.rs). Its `recovery_retry_backoff`
must cover the lease length.

## Shutdown

| Variable | Rust | Controls |
| --- | --- | --- |
| `CELLAR_SHUTDOWN_TOTAL_MS` | [`shutdown`](../crates/cellar/node/lifecycle.rs)`.total_ms` | The whole stop, from signal to exit |
| | `shutdown.token_wait_ms` | How long to wait for another node that is already handing over |
| | `shutdown.no_progress_ms` | How long a drain may make no progress |
| `CELLAR_SHUTDOWN_REPORT_JSON` | `NodeOutcome` | `1` prints the result of the stop as JSON |

The command line derives the two shorter waits from the total. Set your supervisor's
grace period longer than the total, or it kills the node in the middle of a drain.
[Operations](17-operations.md#stop-a-node) describes a stop step by step.

## Telemetry

| Variable | Controls |
| --- | --- |
| `RUST_LOG` | Log filter, `info` when unset |
| `CELLAR_OTEL` | `1` writes traces to the bucket. A URL sends them to an OTLP collector. Off when unset |
| `CELLAR_OTEL_BUCKET`, `CELLAR_OTEL_RETENTION` | Another bucket for traces, and how long to keep them |
| `CELLAR_OTEL_FLUSH_MS`, `CELLAR_OTEL_FLUSH_BYTES` | How long, or how much, traces collect in memory before they are sent |
| `OTEL_SERVICE_NAME`, `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Service name and sampling |
| `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TIMEOUT` | Collector credentials and deadline |

An embedded `Node` sets up no exporter of its own.
[Observability](15-observability.md) shows what each signal contains.

## Raft cell groups

[Raft cell groups](design/multi-raft/README.md) are `Experimental`. You configure them
in Rust only, with [`RaftCellsConfig`](../crates/cellar/durability/raft/group_host/mod.rs),
and no variable changes them.

## Configurations that Cellar refuses

| Configuration | Reason |
| --- | --- |
| One address for both listeners | Peers and the public need separate access rules |
| A second process on the same data directory | Two writers would corrupt local state |
| A local node that releases evicted cells | It holds the only copy of their data |
| Peer credentials that name another node | Peers reject signatures from the wrong source |
| Different buckets or prefixes for leases, ownership and data | One fleet must have one authority |
| A zero where a positive value is required | `0` would stop the work that the setting limits |
