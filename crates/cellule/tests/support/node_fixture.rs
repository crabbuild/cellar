// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared bootstrap for ordinary node tests and language compatibility fixtures.
use super::*;

pub(super) struct Executor(Option<tokio::runtime::Runtime>);

impl Executor {
    pub(super) fn new(label: &str) -> Result<Self> {
        // Keep renewal and readback timing in failed fleet tests. CAS timing
        // alone cannot show whether ambiguity reconciliation reached the store
        // before the authority deadline.
        static TRACE: std::sync::Once = std::sync::Once::new();
        TRACE.call_once(|| {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(
                    "cellule::actor::effects=info,cellule::actor=warn,cellule::daemon::driver=info,store=debug",
                )
                .with_ansi(false)
                .with_test_writer()
                .try_init();
        });
        Ok(Self(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name(label)
                .enable_all()
                .build()?,
        )))
    }

    pub(super) fn handle(&self) -> tokio::runtime::Handle {
        self.0.as_ref().unwrap().handle().clone()
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        self.0.take().unwrap().shutdown_background();
    }
}

pub(super) fn graph() -> DeploymentGraph {
    let mut graph = fixture::graph("embedded-node", "", vec!["Account".into()]);
    graph.primary.options.bindings = vec![("ACCOUNTS".into(), "Account".into())];
    graph
}

pub(super) fn actor(generation: String) -> ActorOptions {
    ActorOptions {
        core: ActorPolicy {
            max_resident: 16,
            max_cached_routes: 0,
            max_activations: 8,
            max_evictions: 4,
            max_releases: 4,
            max_outbound_websockets: 8,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: true,
            peer_protocol: cellule::peer_auth::PROTOCOL_VERSION,
            operation_deadline_ms: Some(3_000),
            owner_log_recovery_backoff_ms: 50,
            owner_log_recovery_attempts: 3,
            alarm_resident_ms: 100,
            idle_evict_ms: None,
            pressure: Default::default(),
        },
        lease_ttl_ms: 1_000,
        placement_weight: 1,
        generation,
        resume_generation: None,
    }
}

/// The one-second lease in `actor` accelerates local expiry tests. RustFS
/// fixtures use the Fleet default and the backoff derived by NodeConfig::new.
pub(super) fn use_remote_store_lease(config: &mut NodeConfig) {
    config.actor.lease_ttl_ms = 10_000;
    config.startup.recovery_retry_backoff = Duration::from_millis(config.actor.lease_ttl_ms);
}

pub(super) async fn inputs(
    name: &str,
    directory: &Path,
    core: &Executor,
    bucket: Option<Bucket>,
    metrics: u64,
) -> Result<(NodeConfig, NodeServices)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let internal_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let probe_signer = Arc::new(PeerProbeSigner::generate());
    let peer_auth = Arc::new(PeerAuth::new([11; 32], name)?);
    let peer_http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .tcp_nodelay(true)
        .build()?;
    let fleet = bucket
        .map(|bucket| -> Result<NodeFleet> {
            let storage = ReplicaStorage::new(
                bucket.store.clone(),
                ReplicaStorageOptions {
                    prefix: bucket.prefix.clone(),
                    ..Default::default()
                },
            )?;
            Ok(NodeFleet {
                lease_bucket: bucket.clone(),
                bucket,
                replica_storage: storage,
                replication: ReplicationOptions {
                    flush_interval: Duration::ZERO,
                    compaction: None,
                    ..Default::default()
                },
                log_transport: Arc::new(SignedPeerTransport::from_clients(
                    peer_http.clone(),
                    peer_http.clone(),
                    peer_auth.clone(),
                )),
                log: LogOptions {
                    record_publish_timeout: Duration::from_secs(3),
                    ..Default::default()
                },
                fleet_durability: true,
            })
        })
        .transpose()?;
    let mut config = NodeConfig::new(
        ActorIdentity {
            node: name.into(),
            advertise: internal_listener.local_addr()?.to_string(),
            region: "test".into(),
        },
        actor(probe_signer.public_key_hex()),
        directory.to_path_buf(),
    );
    config.shutdown = ShutdownPolicy {
        total_ms: 8_000,
        token_wait_ms: 0,
        no_progress_ms: 5_000,
    };
    config.startup.bootstrap_timeout = Duration::from_secs(20);
    config.startup.recovery_attempt_timeout = Duration::from_secs(4);
    config.startup.authority_timeout = Duration::from_secs(4);
    config.maintenance.rebalance = false;
    config.maintenance.fleet_sample_period = Duration::from_millis(50);
    config.maintenance.load_sample_period = Duration::from_millis(50);
    config.generation_max_age = Duration::ZERO;
    let services = NodeServices {
        wall_clock: None,
        http_client: None,
        host_executor: tokio::runtime::Handle::current(),
        core_executor: core.handle(),
        listener,
        internal_listener,
        peer_http,
        peer_auth,
        probe_signer,
        fleet,
        containers: None,
        metrics: Some(Arc::new(move || HostMetricsSample {
            rss_bytes: metrics,
            in_use_bytes: metrics,
            fd_limit: 1024,
            ..Default::default()
        })),
    };
    Ok((config, services))
}

pub(super) fn client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?)
}

pub(super) async fn call(
    client: &reqwest::Client,
    node: &Node,
    method: reqwest::Method,
    path: &str,
) -> Result<String> {
    let response = client
        .request(
            method,
            format!("http://{}{path}", node.info().public_address),
        )
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status == 200, "public node {path} status {status}: {body}");
    Ok(body)
}

pub(super) async fn ready(node: &Node) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !node.is_ready().await? {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}
