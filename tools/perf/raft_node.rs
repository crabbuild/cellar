// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Isolated one-process-per-container native multi-Raft measurement node.
#![allow(clippy::disallowed_methods)]
#[path = "../../examples/raft-counter/counter.rs"]
pub mod counter;
#[path = "../../examples/ec2-counter/host.rs"]
mod ec2;
mod object_clients;
mod primitive_app;
mod primitive_raft;
#[cfg(test)]
#[path = "../../crates/cellar/tests/support/cell_group_disaster_public_node.rs"]
pub mod public_node;
mod raft_disaster;
mod raft_fleet;
mod raft_groups;
mod raft_limits;
mod raft_probe;
mod raft_setup;
mod raft_workload;
mod reference_workload;
use anyhow::{ensure, Context, Result};
use cellar::bucket::{Bucket, StorageBackend};
use cellar::engine_api::{Compat, WorkerConfigOptions};
use cellar::fleet::LoadedDeployment;
use cellar::raft::hosting::{
    LeadershipTransfer, LogOpenMode, NodeRaft, NodeRaftConfig, NodeRaftListeners,
    RaftArchiveOptions, RaftCellsConfig, RaftCellsOperator, RaftCellsServices, RaftGroupAssignment,
    RaftGroupPlacement, RaftHostOptions, RaftNodeProfile, RaftPeerNode, RaftReplicaRole,
    RaftRuntimeOptions, RaftTls, ReplicaLogOptions, TransportOptions, VersionKeys,
    VersionSigningKey,
};
use cellar::sdk::{consensus::*, *};
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use std::{path::PathBuf, sync::Arc, time::Duration};

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn graph(script: &str) -> DeploymentGraph {
    DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        script_name: script.into(),
        version: "example".into(),
        prefix: "raft-counter".into(),
        options: WorkerConfigOptions {
            src: String::new(),
            script_name: script.into(),
            do_classes: vec![],
            bindings: vec![],
            blob_bindings: vec![],
            sql_bindings: vec![],
            kv_bindings: vec![],
            queue_bindings: vec![],
            stream_bindings: vec![],
            queue_consumers: vec![],
            workflow_bindings: vec![],
            vars: vec![],
            node: script.into(),
            modules: vec![],
            compat: Compat::default(),
        },
        asset_binding: None,
        loader_bindings: vec![],
        assets: None,
        services: vec![],
        crons: vec![],
        cron_revision: None,
        containers: vec![],
        fence_image: None,
        container_images: vec![],
    })
}

#[derive(Clone, Copy)]
struct Placement {
    nodes: u8,
}

impl Placement {
    fn new(nodes: u8) -> Result<Self> {
        ensure!(
            (3..=6).contains(&nodes),
            "local topology requires three to six nodes"
        );
        Ok(Self { nodes })
    }

    fn voters(self, group: usize) -> [u8; 3] {
        let first = group % usize::from(self.nodes);
        std::array::from_fn(|offset| ((first + offset) % usize::from(self.nodes) + 1) as u8)
    }

    fn local_count(self, total: usize, node: u8) -> Result<usize> {
        ensure!((1..=self.nodes).contains(&node), "invalid local node");
        let nodes = usize::from(self.nodes);
        Ok((0..3)
            .map(|offset| {
                let leader = (usize::from(node) - 1 + nodes - offset) % nodes;
                total / nodes + usize::from(leader < total % nodes)
            })
            .sum())
    }
}

fn peer_directory(
    placement: Placement,
    network: &str,
    generation: u8,
) -> Result<Vec<RaftPeerNode>> {
    (1..=placement.nodes)
        .map(|n| {
            let address = |port| format!("{network}.{}:{port}", n + 10).parse();
            Ok(RaftPeerNode {
                node: raft_disaster::node_id(n, generation)?,
                disk: DiskLineage::new([n + 10 + generation * 32; 16])?,
                process: ProcessGeneration::new(
                    std::fs::read(format!("/config/process{n}"))?
                        .try_into()
                        .map_err(|_| anyhow::anyhow!("process identity length"))?,
                )?,
                label: format!("raft-node{n}"),
                server_name: "localhost".into(),
                control_address: address(9100)?,
                data_address: address(9101)?,
                query_address: address(9102)?,
            })
        })
        .collect()
}

async fn resource_snapshot(service: &RaftCells) -> Result<serde_json::Value> {
    let observation = RaftCellsOperator::new(service)
        .observe_node(Duration::from_secs(5))
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let mut resources = serde_json::json!(RaftCellsOperator::new(service).resource_usage());
    resources["physical_counts"] = serde_json::json!({
        "durable_groups":observation.node.groups,
        "attached_groups":observation.registered_histories,
        "unattached_groups":observation.unattached_engine_histories,
        "dormant_groups":observation.dormant_histories,
        "pending_groups":observation.pending_history_registrations,
    });
    Ok(resources)
}

async fn bind_raft_listeners(peer: &RaftPeerNode) -> Result<NodeRaftListeners> {
    // Shared transport registers the exact bound endpoint as physical identity.
    Ok(NodeRaftListeners {
        control: tokio::net::TcpListener::bind(peer.control_address).await?,
        data: tokio::net::TcpListener::bind(peer.data_address).await?,
        query: tokio::net::TcpListener::bind(peer.query_address).await?,
    })
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let filter = match std::env::var("RUST_LOG") {
        Ok(value) => tracing_subscriber::EnvFilter::try_new(value).context("invalid RUST_LOG")?,
        Err(std::env::VarError::NotPresent) => tracing_subscriber::EnvFilter::new("warn"),
        Err(error) => return Err(error.into()),
    };
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .init();
    if std::env::var_os("CELLAR_PERF_PRIMITIVE").is_some() {
        return primitive_raft::run().await;
    }
    let i: u8 = std::env::var("RAFT_NODE")?.parse()?;
    let total: usize = std::env::var("RAFT_CELLS")?.parse()?;
    let tick_ms: u64 = std::env::var("RAFT_TICK_MS")
        .unwrap_or_else(|_| "100".into())
        .parse()?;
    let fleet = if let Some(path) = std::env::var_os("RAFT_FLEET_CONFIG") {
        use std::io::Read;
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(16 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() <= 16 * 1024,
            "fleet configuration exceeds limit"
        );
        let fleet_config: raft_fleet::Config = serde_json::from_slice(&bytes)?;
        fleet_config.validate()?;
        Some(fleet_config)
    } else {
        None
    };
    let ec2 = fleet.as_ref().and_then(|config| config.ec2.as_ref());
    let nodes: u8 = std::env::var("RAFT_NODES")
        .unwrap_or_else(|_| "3".into())
        .parse()?;
    let placement = match &fleet {
        Some(config) if ec2.is_some() => config.placement()?,
        _ => Placement::new(nodes)?,
    };
    ensure!((1..=1_000_000).contains(&total), "invalid cell count");
    let occupancy: usize = std::env::var("RAFT_CELLS_PER_GROUP")
        .unwrap_or_else(|_| raft_groups::DEFAULT_OCCUPANCY.to_string())
        .parse()?;
    ensure!(
        (1..=raft_groups::MAX_OCCUPANCY).contains(&occupancy),
        "invalid group occupancy"
    );
    let startup_ms: u64 = std::env::var("RAFT_STARTUP_TIMEOUT_MS")
        .unwrap_or_else(|_| "900000".into())
        .parse()?;
    ensure!((1..=900000).contains(&startup_ms), "invalid setup deadline");
    let group_count = total.div_ceil(occupancy);
    let local_count = if ec2.is_some() && i > placement.nodes {
        0
    } else {
        placement.local_count(group_count, i)?
    };
    ensure!(local_count <= 4096, "invalid local replica count");
    let queue_items: usize = std::env::var("RAFT_QUEUE_ITEMS")
        .unwrap_or_else(|_| "256".into())
        .parse()?;
    let archive_producers: usize = std::env::var("RAFT_ARCHIVE_PRODUCERS")
        .unwrap_or_else(|_| RaftArchiveOptions::default().max_producers.to_string())
        .parse()?;
    ensure!(
        (1..=4).contains(&archive_producers),
        "invalid archive producer limit"
    );
    let archive_blocking_jobs: usize = std::env::var("RAFT_ARCHIVE_BLOCKING_JOBS")
        .unwrap_or_else(|_| RaftArchiveOptions::default().max_blocking_jobs.to_string())
        .parse()?;
    ensure!(
        (1..=4).contains(&archive_blocking_jobs),
        "invalid archive physical job limit"
    );
    let archive_batch_groups: usize = std::env::var("RAFT_ARCHIVE_BATCH_GROUPS")
        .unwrap_or_else(|_| RaftArchiveOptions::default().max_batch_groups.to_string())
        .parse()?;
    ensure!(
        (1..=2).contains(&archive_batch_groups),
        "invalid archive batch size"
    );
    let archive_max_unarchived_mib: u64 = std::env::var("RAFT_ARCHIVE_MAX_UNARCHIVED_MIB")
        .unwrap_or_else(|_| {
            (RaftArchiveOptions::default().max_unarchived_bytes / (1024 * 1024)).to_string()
        })
        .parse()?;
    ensure!(
        (1..=16_384).contains(&archive_max_unarchived_mib),
        "invalid archive byte budget"
    );
    let archive_max_unarchived_bytes = archive_max_unarchived_mib * 1024 * 1024;
    let default_sql_workers = std::thread::available_parallelism()
        .map_or(RaftHostOptions::default().blocking_workers, |n| {
            n.get().clamp(2, 16)
        });
    let sql_workers: usize = std::env::var("RAFT_SQL_WORKERS")
        .unwrap_or_else(|_| default_sql_workers.to_string())
        .parse()?;
    let sql_worker_queue: usize = std::env::var("RAFT_SQL_WORKER_QUEUE")
        .unwrap_or_else(|_| RaftHostOptions::default().worker_queue.to_string())
        .parse()?;
    let warm_writers: usize = std::env::var("RAFT_WARM_WRITERS")
        .unwrap_or_else(|_| "512".into())
        .parse()?;
    ensure!(
        (1..=16).contains(&sql_workers)
            && (1..=256).contains(&sql_worker_queue)
            && warm_writers <= 1024,
        "invalid SQL worker configuration"
    );
    // Quorum roadmap mechanisms stay off unless a run enables them.
    let lease_reads = match std::env::var("RAFT_LEASE_READS").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(_) => false,
        _ => anyhow::bail!("invalid lease read setting"),
    };
    let group_commit_linger_us: u64 = std::env::var("RAFT_GROUP_COMMIT_LINGER_US")
        .unwrap_or_else(|_| "0".into())
        .parse()?;
    let group_commit_min_writers: usize = std::env::var("RAFT_GROUP_COMMIT_MIN_WRITERS")
        .unwrap_or_else(|_| "3".into())
        .parse()?;
    ensure!(
        group_commit_linger_us <= 100_000 && (2..=32_768).contains(&group_commit_min_writers),
        "invalid group commit configuration"
    );
    let warm_readers: usize = std::env::var("RAFT_WARM_READERS")
        .unwrap_or_else(|_| "0".into())
        .parse()?;
    ensure!(warm_readers <= 1024, "invalid warm reader configuration");
    let root_seal_interval_ms: Option<u64> = match std::env::var("RAFT_ROOT_SEAL_INTERVAL_MS") {
        Ok(raw) => {
            let value: u64 = raw.parse()?;
            ensure!(
                (1..=60_000).contains(&value),
                "invalid root seal interval configuration"
            );
            Some(value)
        }
        Err(_) => None,
    };
    let consensus_lanes: usize = std::env::var("RAFT_CONSENSUS_LANES")
        .unwrap_or_else(|_| "1".into())
        .parse()?;
    ensure!(
        (1..=16).contains(&consensus_lanes),
        "invalid consensus lane configuration"
    );
    let workload = match std::env::var("RAFT_WORKLOAD").as_deref() {
        Ok("reference") => true,
        Ok("counter") | Err(_) => false,
        _ => anyhow::bail!("invalid workload"),
    };
    let durability = match std::env::var("RAFT_DURABILITY").as_deref() {
        Ok("s3") => Durability::S3,
        Ok("quorum") | Err(_) => Durability::Quorum,
        _ => anyhow::bail!("invalid durability"),
    };
    ensure!(
        workload || durability == Durability::Quorum,
        "counter fixture requires quorum durability"
    );
    let network = std::env::var("RAFT_NETWORK_PREFIX").unwrap_or_else(|_| "172.29.81".into());
    let address: std::net::Ipv4Addr = format!("{network}.1").parse()?;
    ensure!(address.is_private(), "private workload network required");
    let primary_only = std::env::var("RAFT_PRIMARY_ONLY").as_deref() == Ok("1");
    ensure!(
        !primary_only || placement.nodes == 3,
        "primary-only fixture requires three nodes"
    );
    let root = PathBuf::from("/data");
    let secret = std::fs::read_to_string("/config/token")?.trim().to_owned();
    let tls = RaftTls::new(
        vec![std::fs::read("/config/ca.der")?.into()],
        vec![std::fs::read("/config/server.der")?.into()],
        rustls::pki_types::PrivateKeyDer::try_from(std::fs::read("/config/key.der")?)
            .map_err(|e| anyhow::anyhow!(e))?,
    )?;
    let builder = if let Some(host) = ec2 {
        ensure!(
            !workload && !primary_only && nodes <= 10,
            "invalid EC2 counter mode"
        );
        host.store()?
    } else {
        AmazonS3Builder::new()
            .with_bucket_name("raft-perf")
            .with_region("us-east-1")
            .with_endpoint("http://rustfs:9000")
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_access_key_id(std::env::var("AWS_ACCESS_KEY_ID")?)
            .with_secret_access_key(std::env::var("AWS_SECRET_ACCESS_KEY")?)
    }
    .with_conditional_put(S3ConditionalPut::ETagMatch);
    let ordinary = Arc::new(builder.clone().build()?);
    let conditional = Arc::new(
        builder
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()?,
    );
    let bucket = Bucket::from_clients(
        ordinary.clone(),
        conditional,
        ordinary,
        StorageBackend::S3,
        ec2.map_or("raft-perf", |host| host.bucket.as_str()).into(),
        String::new(),
    )?;
    let store = bucket.raft_store();
    let image_storage = match std::env::var("RAFT_IMAGE_STORAGE")
        .unwrap_or_else(|_| "extents".into())
        .as_str()
    {
        "extents" => RaftImageStorage::Extents,
        "materialized" => RaftImageStorage::Materialized,
        _ => anyhow::bail!("invalid RAFT_IMAGE_STORAGE"),
    };
    let namespace = NamespaceId::new([2; 16])?;
    let cluster = ClusterId::new([1; 16])?;
    let label = format!("raft-node{i}");
    let class = if workload {
        raft_workload::definition()?
    } else {
        counter::definition()?
    };
    let schema = class.schema_digest();
    let generation: u8 = std::env::var("RAFT_DISASTER_GENERATION")
        .unwrap_or_else(|_| "0".into())
        .parse()?;
    ensure!(generation <= 1, "invalid disaster generation");
    ensure!(
        std::env::var_os("RAFT_FLEET_CONFIG").is_none()
            || (generation == 0 && std::env::var_os("RAFT_DISASTER_ACTION").is_none()),
        "managed fleet and disaster fixture modes cannot be combined"
    );
    let class_name = if workload { "Workload" } else { "Counter" };
    let layout = Arc::new(raft_groups::Layout::new(
        total, occupancy, class_name, generation,
    )?);
    let advertise = ec2.map_or_else(
        || format!("{network}.{}:8081", i + 10),
        |host| format!("{}:8081", host.ip),
    );
    let peers = if let Some(host) = ec2 {
        vec![host.peer(i, nodes)?]
    } else {
        peer_directory(placement, &network, generation)?
    };
    let peer_index = if ec2.is_some() { 0 } else { usize::from(i) - 1 };
    let (peer_key, version_key) = if ec2.is_some() {
        (ec2::key("peer")?, ec2::key("version")?)
    } else {
        ([19; 32], [29; 32])
    };
    let mut host = RaftHostOptions {
        max_groups: local_count.max(1),
        max_requests: 256,
        blocking_workers: sql_workers,
        worker_queue: sql_worker_queue,
        warm_writers,
        warm_readers,
        ..Default::default()
    };
    if let Some(value) = std::env::var_os("RAFT_SMALL_DELTA") {
        ensure!(
            value == "1" && workload && fleet.is_none(),
            "small delta requires the local reference workload"
        );
        raft_limits::small_delta(&mut host)?;
    }
    let mut extents = raft_limits::extents(&host)?;
    let workspace_slots: usize = std::env::var("RAFT_WORKSPACE_SLOTS")
        .unwrap_or_else(|_| "1".into())
        .parse()?;
    if let Some(limit) = std::env::var_os("RAFT_WORKSPACE_LIMIT") {
        let limit = limit
            .to_str()
            .context("invalid workspace limit")?
            .parse::<usize>()?;
        ensure!(
            workload && fleet.is_none() && (1..=extents.inventory.max_workspaces).contains(&limit),
            "unsupported local workspace limit"
        );
        extents.inventory.max_workspaces = limit;
    }
    let reuse = match std::env::var("RAFT_REUSE_CELL_WRITERS").as_deref() {
        Ok("1") => true,
        Err(std::env::VarError::NotPresent) => false,
        _ => anyhow::bail!("invalid workspace reuse"),
    };
    if workspace_slots != 1 || reuse {
        ensure!(
            workload
                && fleet.is_none()
                && (1..=16).contains(&workspace_slots)
                && (!reuse || workspace_slots >= 2 * sql_workers),
            "unsupported local workspace budget"
        );
        let charge =
            cellar::raft::verification::RootPrivateOptions::workspace_bounds(host.execution)?
                .reservation()?;
        extents.inventory.max_bytes = charge
            .checked_mul((workspace_slots - 1) as u64)
            .and_then(|extra| extra.checked_add(extents.inventory.max_bytes))
            .context("workspace inventory overflow")?;
        extents.reuse_cell_writers = reuse;
    }
    host.extents = Some(extents);
    host.close_report.max_groups = host.max_groups;
    host.archive.max_producers = archive_producers;
    host.archive.max_blocking_jobs = archive_blocking_jobs;
    host.archive.max_batch_groups = archive_batch_groups;
    host.archive.max_unarchived_bytes = archive_max_unarchived_bytes;
    host.node_profile = Some(RaftNodeProfile {
        pool: "static-perf".into(),
        region: "local".into(),
        zone: "shared-colima".into(),
        group_capacity: u32::try_from(host.max_groups)?,
        byte_capacity: host.images.max_bytes,
        bytes_per_group: host.images.max_bytes,
        leader_capacity: u32::try_from(host.max_groups)?,
        draining: false,
    });
    let initialize = std::env::var("RAFT_INITIALIZE").as_deref() == Ok("1");
    if initialize {
        ensure!(
            i == 1
                && generation == 0
                && std::env::var_os("RAFT_FLEET_CONFIG").is_none()
                && std::env::var_os("RAFT_DISASTER_ACTION").is_none(),
            "invalid shared setup owner"
        );
        raft_setup::prepare(
            &root,
            store.clone(),
            raft_setup::namespace_with_storage(&layout, schema, image_storage)?,
            &layout,
            &peers,
            true,
            raft_limits::shared(&host, group_count, occupancy)?,
        )
        .await?;
        cellar::cli_output::Output::new(cellar::cli_output::Format::Json)
            .line(format_args!("{}", serde_json::json!({"initialized_groups":group_count,"cells":total,"cells_per_group":occupancy})))?;
        return Ok(());
    }
    if let Ok(action) = std::env::var("RAFT_DISASTER_ACTION") {
        ensure!(
            workload && placement.nodes == 3 && generation == 0,
            "disaster operator fixture requires three reference voters"
        );
        return raft_disaster::run(&action, store, schema, total).await;
    }
    let managed = if let Some(fleet_config) = fleet {
        ensure!(fleet_config.nodes == nodes, "fleet node count mismatch");
        ensure!(
            fleet_config.group_capacity as usize >= local_count,
            "fleet capacity is below the planned local replica count"
        );
        ensure!(
            !primary_only,
            "managed fleet does not use static leadership controls"
        );
        ensure!(
            fleet_config.cells as usize == total
                && fleet_config.cells_per_group as usize == occupancy,
            "fleet population differs from the frozen layout"
        );
        let initialize = std::env::var("RAFT_FLEET_INIT").as_deref() == Ok("1");
        let managed = raft_fleet::Managed::open(
            bucket,
            fleet_config,
            NamespaceConfig::new(cluster, namespace, NamespaceMode::Raft, schema),
            class_name,
            initialize,
        )
        .await?;
        if initialize {
            let result = managed
                .bootstrap(std::path::Path::new("/config/initialization"))
                .await;
            managed.domain.shutdown().await;
            cellar::cli_output::Output::new(cellar::cli_output::Format::Text)
                .line(format_args!("{}", result?))?;
            return Ok(());
        }
        Some(Arc::new(managed))
    } else {
        ensure!(
            std::env::var_os("RAFT_FLEET_INIT").is_none(),
            "fleet initialization requires a configuration"
        );
        None
    };

    if managed.is_none() {
        raft_setup::prepare(
            &root,
            store.clone(),
            raft_setup::namespace_with_storage(&layout, schema, image_storage)?,
            &layout,
            &peers,
            false,
            raft_limits::shared(&host, group_count, occupancy)?,
        )
        .await?;
    }

    let reference = if workload {
        Some(raft_workload::Api::new(
            secret.clone(),
            layout.clone(),
            &class,
            durability,
        )?)
    } else {
        None
    };
    let api = if workload {
        None
    } else {
        let selected = layout.clone();
        Some(counter::CounterApi::with_history_resolver(
            secret.clone(),
            &class,
            move |name| selected.named_history(name),
        )?)
    };
    let application = match &api {
        Some(api) => counter::application(api.clone(), class)?,
        None => raft_workload::application(class)?,
    };
    let public = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
    let internal = tokio::net::TcpListener::bind("0.0.0.0:8081").await?;
    let signer = Arc::new(PeerProbeSigner::generate());
    let config = NodeConfig::new(
        ActorIdentity {
            node: label.clone(),
            advertise,
            region: "local-demo".into(),
        },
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
                peer_protocol: cellar::peer_auth::PROTOCOL_VERSION,
                operation_deadline_ms: Some(5000),
                owner_log_recovery_backoff_ms: 100,
                owner_log_recovery_attempts: 3,
                alarm_resident_ms: 100,
                idle_evict_ms: None,
                pressure: Default::default(),
            },
            lease_ttl_ms: 5000,
            placement_weight: 1,
            generation: signer.public_key_hex(),
            resume_generation: None,
        },
        root.join("node"),
    );
    let app = application.clone();
    let node = Node::start(
        config,
        NodeServices {
            wall_clock: None,
            http_client: None,
            host_executor: tokio::runtime::Handle::current(),
            core_executor: tokio::runtime::Handle::current(),
            listener: public,
            internal_listener: internal,
            peer_http: reqwest::Client::builder().no_proxy().build()?,
            peer_auth: Arc::new(PeerAuth::new(peer_key, &label)?),
            probe_signer: signer,
            fleet: None,
            containers: None,
            metrics: None,
        },
        graph(&label),
        CompiledApplications::default().register(&label, "example", move || Ok(app.clone()))?,
    )
    .await?;
    let result = async {
    let groups = layout.groups.iter().enumerate()
        .filter(|(ordinal,_)| placement.voters(*ordinal).contains(&i))
        .map(|(_,group)| RaftGroupAssignment { history: group.history, placement: RaftGroupPlacement::Replica })
        .collect::<Vec<_>>();
    let log_dir = node.info().data_dir.join("raft");
    // A fresh mounted filesystem already has a directory. Create validates its
    // contents and refuses retained state; managed startup never resumes it.
    let mode = if managed.is_some() || !log_dir.exists() {
        LogOpenMode::Create
    } else {
        LogOpenMode::Resume
    };
    let peer = peers[peer_index].clone();
    let mut raft_config = RaftCellsConfig {
        query_origins: vec![],
        command_origins: if workload && managed.is_none() && generation == 0
            && std::env::var_os("RAFT_DISASTER_ACTION").is_none()
        {
            raft_setup::workload_command_origins(&layout, &peers, &peer)?
        } else {
            vec![]
        },
        shared: raft_limits::shared(&host, group_count, occupancy)?,
        infrastructure: NodeRaftConfig {
            log: ReplicaLogOptions {
                group_commit_linger_us,
                group_commit_min_writers,
                ..ReplicaLogOptions::new(log_dir, peer.node, peer.disk, peer.process, mode)
            },
            consensus: RaftRuntimeOptions {
                tick_interval_ms: Some(tick_ms),
                max_requests: queue_items,
                max_events: queue_items,
                lease_reads,
                root_seal_interval_ms,
                consensus_lanes,
                ..Default::default()
            },
            transport: TransportOptions {
                queue_items,
                peer_control_bytes: 16 * 1024 * 1024,
                node_control_bytes: 32 * 1024 * 1024,
                ..Default::default()
            },
        },
        catalog: raft_setup::catalog_options(),
        namespaces: vec![raft_setup::namespace_with_storage(&layout, schema, image_storage)?],
        groups,
        peers,
        host,
    };
    if let Some(managed) = &managed {
        managed
            .configure(&mut raft_config, NodeId::new([i; 16])?)
            .await?;
        raft_config = raft_config
            .with_extent_image_limit(managed.config.image_bytes, managed.config.extent_options())?;
        ensure!(
            mode == LogOpenMode::Create,
            "managed lab startup requires a fresh volume"
        );
    }
    raft_config.infrastructure.log.max_groups = raft_config.host.max_groups;
    raft_config.infrastructure.consensus.max_groups = raft_config.host.max_groups;
    raft_limits::retention(&mut raft_config.infrastructure.log, archive_max_unarchived_bytes)?;
    let max_payload_bytes = raft_config.host.execution.envelope.max_payload_bytes;
    let effective_log_bytes = raft_config.infrastructure.log.cell_group_retention.node.bytes;
    let service = NodeRaft::new(&node)
        .start_raft_cells(
            raft_config,
            RaftCellsServices {
                recovery: None,
                listeners: bind_raft_listeners(&peer).await?,
                tls,
                store,
                application,
                versions: VersionKeys::new(
                    VersionSigningKey::new(version_key, u64::MAX)?,
                    vec![],
                    Duration::from_secs(86400),
                )?,
            },
        )
        .await?;
    if managed.is_none() {
        raft_setup::enroll(&service, &layout, placement, i, Duration::from_millis(startup_ms)).await?;
    }
    let router = if let Some(api) = api {
        *api.cells
            .lock()
            .map_err(|_| anyhow::anyhow!("poisoned binding"))? = Some(service.clone());
        counter::router(api)
    } else {
        let api = reference.ok_or_else(|| anyhow::anyhow!("missing workload API"))?;
        *api.cells
            .lock()
            .map_err(|_| anyhow::anyhow!("poisoned binding"))? = Some(service.clone());
        raft_workload::router(api)
    };
    let router = if let Some(managed) = &managed {

        router.merge(raft_fleet::router(
            managed.clone(),
            service.clone(),
            NodeId::new([i; 16])?,
            secret.clone(),
        )?)
    } else {
        router
    };
    let is_managed = managed.is_some();
    let metrics = service.clone();
    let metrics_secret = secret.clone();
    let router = router.route("/metrics", axum::routing::get(move |headers: axum::http::HeaderMap| {
        let metrics = metrics.clone();
        let secret = metrics_secret.clone();
        async move {
            if headers.get("authorization").and_then(|value| value.to_str().ok()) != Some(format!("Bearer {secret}").as_str()) {
                return (axum::http::StatusCode::UNAUTHORIZED, axum::Json(serde_json::json!({"error":"unauthorized"})));
            }
            match resource_snapshot(&metrics).await {
                Ok(mut resources) => {
                    resources["execution_max_payload_bytes"] = max_payload_bytes.into();
                    resources["workspace_slots"] = workspace_slots.into();
                    resources["reuse_cell_writers"] = reuse.into();
                    resources["warm_writers"] = warm_writers.into();
                    resources["sql_workers"] = sql_workers.into();
                    (axum::http::StatusCode::OK,axum::Json(serde_json::json!({"resources":resources,"performance":RaftCellsOperator::new(&metrics).performance()})))
                }
                Err(error) => (axum::http::StatusCode::SERVICE_UNAVAILABLE,axum::Json(serde_json::json!({"error":format!("{error:?}")}))),
            }
        }
    }));
    let admin = service.clone();
    let resources = service.clone();
    let resource_secret = secret.clone();
    let router = router.route(
        "/resources",
        axum::routing::get(move |request: axum::extract::Request| {
            let service = resources.clone();
            let secret = resource_secret.clone();
            async move {
                let authorized = request
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    == Some(format!("Bearer {secret}").as_str());
                if !authorized {
                    return (axum::http::StatusCode::FORBIDDEN, "unauthorized".to_owned());
                }
                let mut usage = match resource_snapshot(&service).await {
                    Ok(usage) => usage,
                    Err(error) => return (axum::http::StatusCode::SERVICE_UNAVAILABLE,format!("{error:?}")),
                };
                usage["archive_max_unarchived_bytes"] = archive_max_unarchived_bytes.into();
                usage["effective_log_retained_bytes"] = effective_log_bytes.into();
                usage["effective_archive_parallel_groups"] = 1.into();
                usage["archive_batch_groups"] = archive_batch_groups.into();
                usage["archive_blocking_jobs"] = archive_blocking_jobs.into();
                (axum::http::StatusCode::OK, usage.to_string())
            }
        }),
    );
    let probe_domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let admin_domain = probe_domain.clone();
    let probes = raft_probe::Probes::new(RaftCellsOperator::new(&service).performance().source);
    let probe_reader = probes.clone();
    let probe_secret = secret.clone();
    let router = router.route(
        "/probe-timings",
        axum::routing::get(move |headers: axum::http::HeaderMap| {
            let probes = probe_reader.clone();
            let secret = probe_secret.clone();
            async move {
                if headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    != Some(format!("Bearer {secret}").as_str())
                {
                    return (
                        axum::http::StatusCode::UNAUTHORIZED,
                        axum::Json(serde_json::json!({"error":"unauthorized"})),
                    );
                }
                match probes.snapshot() {
                    Ok(value) => (axum::http::StatusCode::OK, axum::Json(value)),
                    Err(_) => (
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(serde_json::json!({"error":"probe diagnostics unavailable"})),
                    ),
                }
            }
        }),
    );
    let router = router.route("/admin/{id}", axum::routing::any(
        move |axum::extract::Path(id): axum::extract::Path<usize>, request: axum::extract::Request| {
            let service = admin.clone(); let secret = secret.clone();
            let probes = probes.clone(); let domain = admin_domain.clone(); let layout = layout.clone();
            async move {
              domain.run(async move {
                let authorized = request.headers().get("authorization").and_then(|v| v.to_str().ok()) == Some(format!("Bearer {secret}").as_str());
                let transfer = request.method() == axum::http::Method::POST;
                let probe_id = request.headers().get("x-cellar-probe").map(|value| {
                    ensure!(value.len() <= 41, "invalid probe identity");
                    Ok::<_,anyhow::Error>(value.to_str()?.to_owned())
                }).transpose();
                drop(request);
                let mut probe = None;
                let result = async {
                    ensure!(authorized, "unauthorized");
                    ensure!(id < total, "invalid cell");
                    ensure!(!transfer || !is_managed, "managed leadership requires the fleet operator protocol");
                    if let Some(probe_id) = probe_id? {
                        ensure!(!transfer, "only read probes may be timed");
                        probe = Some(probes.start(&probe_id, id)?);
                    }
                    let selected = layout.group(id)?;
                    let group = match RaftCellsOperator::new(&service).group(selected.history) {
                        Ok(group) => group,
                        Err(error) => {
                            ensure!(!transfer && !RaftCellsOperator::new(&service).is_closed(), "unavailable registration: {error:?}");
                            return Ok(serde_json::json!({"cell":id,"node":i,"registered":false,
                                "group_ordinal":layout.group_ordinal(id)?, "group_cells":selected.cells,
                                "group":hex::encode(selected.history.group.bytes()),
                                "group_incarnation":hex::encode(selected.history.incarnation.bytes())}));
                        }
                    };
                    let observed = group.observe(Duration::from_secs(5)).await;
                    if let Some(probe) = &probe { probe.status_finished(); }
                    let observed = observed?;
                    let status = &observed.status;
                    if transfer && status.ready {
                        let target = MemberId::new(if primary_only { 1 } else {
                            u64::from(placement.voters(layout.group_ordinal(id)?)[0]) })?;
                        if status.leader != Some(target.get()) {
                            group.transfer_leadership(LeadershipTransfer { target,
                                expected_term: status.term, expected_revision: observed.membership_revision },
                                Duration::from_secs(5)).await?;
                        }
                    }
                    let replication = if observed.role == RaftReplicaRole::Leader && !transfer {
                        if let Some(probe) = &probe { probe.replication_started(); }
                        let progress = group.replication_status(Duration::from_secs(5)).await;
                        if let Some(probe) = &probe { probe.replication_finished(); }
                        let progress = progress?;
                        ensure!(progress.term == status.term && progress.membership_revision == observed.membership_revision
                            && (is_managed || progress.replica.member.get() == u64::from(i)), "changed replication observation");
                        ensure!(is_managed || progress.members.iter().all(|member| member.voter), "unexpected learner");
                        Some(progress)
                    } else { None };
                    let archive = group.archive_status()?;
                    let archived = archive.as_ref().and_then(|a|a.published.as_ref()).map(|root|root.position().index.get());
                    let archive = archive.map(|archive|serde_json::json!({"attempts":archive.attempts,
                        "stopped":archive.stopped,"error":archive.error.as_ref().map(|e|format!("{e:?}")),
                        "published":archive.published.map(|root|serde_json::json!({
                            "index":root.position().index.get(),"term":root.position().term.get()}))}));
                    let voters = replication.as_ref().map(|progress| {
                        let mut voters: Vec<_> = progress.members.iter().filter(|member| member.voter).map(|member| member.member.get()).collect();
                        voters.sort_unstable();
                        voters
                    });
                    let replication = replication.map(|progress| serde_json::json!({
                        "group":hex::encode(progress.replica.scope.group.bytes()),
                        "incarnation":hex::encode(progress.replica.scope.incarnation.bytes()),
                        "term":progress.term.get(), "committed":progress.committed.get(),
                        "members":progress.members.iter().map(|member| serde_json::json!({
                            "member":member.member.get(), "matched":member.matched.get(), "voter":member.voter
                        })).collect::<Vec<_>>()
                    }));
                    Ok::<_,anyhow::Error>(serde_json::json!({"cell":id, "node":i, "registered":true, "voters":voters, "leader":status.leader,
                        "group_ordinal":layout.group_ordinal(id)?, "group_cells":selected.cells,
                        "observed_cells":observed.cells,"group":hex::encode(selected.history.group.bytes()),
                        "group_incarnation":hex::encode(selected.history.incarnation.bytes()),
                        "replication":replication,
                        "ready": status.ready, "role":format!("{:?}",observed.role),
                        "term":status.term.get(), "persisted":observed.persisted.get(),
                        "checkpoint":observed.checkpoint.index.get(), "committed":status.committed.get(),
                        "applied":status.applied.index.get(), "archived":archived, "archive":archive}))
                }.await;
                if let Some(probe) = &probe { probe.finish(result.is_ok()); }
                match result { Ok(v) => (axum::http::StatusCode::OK, v.to_string()),
                    Err(e) => (axum::http::StatusCode::SERVICE_UNAVAILABLE, e.to_string()) }
              }).await.unwrap_or((axum::http::StatusCode::SERVICE_UNAVAILABLE, "probe domain closed".into()))
            }
        }));
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8082").await?;
    cellar::note!(
        "raft_perf_ready node={} groups={} tick_ms={} queue_items={} archive_producers={} archive_blocking_jobs={} sql_workers={} sql_worker_queue={} lease_reads={} group_commit_linger_us={} group_commit_min_writers={} warm_readers={} root_seal_interval_ms={:?} durability={:?} archive={}",
        i,
        if is_managed { 0 } else { local_count },
        tick_ms,
        queue_items,
        archive_producers,
        archive_blocking_jobs,
        sql_workers,
        sql_worker_queue,
        lease_reads,
        group_commit_linger_us,
        group_commit_min_writers,
        warm_readers,
        root_seal_interval_ms,
        durability,
        if managed.as_ref().is_some_and(|m| m.config.ec2.is_some()) { "s3" } else { "rustfs" }
    );
    let closing_service = service.clone();
    let closing_domain = probe_domain.clone();
    let served = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("signal");
            // A managed peer stop closes Raft admission. Join the HTTP owner
            // and native services too so the container cannot keep serving.
            let closing = closing_domain.run(async {
                while !RaftCellsOperator::new(&closing_service).is_closed() {
                    cellar::asyncrt::sleep(Duration::from_millis(100)).await;
                }
            });
            cellar::asyncrt::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = term.recv() => {},
                _ = closing, if is_managed => {}
            }
        })
        .await;
    probe_domain.shutdown().await;
    served?;
    Ok::<_, anyhow::Error>(service)
    }.await;
    // Join native owners on setup errors as well as normal serving shutdown.
    let shutdown = node.shutdown(ShutdownMode::Preserve).await;
    if let Err(error) = &shutdown {
        tracing::error!("node shutdown failed: {error:#}");
    }
    if let Some(managed) = managed {
        managed.domain.shutdown().await;
    }
    let service = result?;
    shutdown.context("node shutdown")?;
    let report = RaftCellsOperator::new(&service)
        .close()
        .await
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    cellar::cli_output::Output::new(cellar::cli_output::Format::Text).line(format_args!(
        "CELLAR_CG14_CLOSE {}",
        serde_json::json!({
            "node": i, "groups_total": report.groups_total, "reported_groups": report.groups.len(), "omitted_groups": report.omitted_groups,
            "failed_groups": report.groups.iter().filter(|group| group.failed).count(),
            "groups_with_archive_lag": report.groups_with_archive_lag,
            "groups_with_unknown_archive": report.groups_with_unknown_archive,
            "retained_calls_at_shutdown": report.retained_calls_at_shutdown,
            "mutation_outcomes": report.mutation_outcomes,
        })
    ))?;
    cellar::note!("raft_perf_closed {:?}", report);
    Ok(())
}

#[cfg(test)]
mod placement_tests {
    use super::*;

    #[test]
    fn three_voters_are_balanced_without_registering_other_nodes() -> Result<()> {
        for nodes in 3..=6 {
            let placement = Placement::new(nodes)?;
            for total in [1, 3, 5, 17, 4096, 6825] {
                let mut actual = vec![0; usize::from(nodes)];
                for cell in 0..total {
                    let voters = placement.voters(cell);
                    assert_eq!(voters[0], (cell % usize::from(nodes) + 1) as u8);
                    assert_ne!(voters[0], voters[1]);
                    assert_ne!(voters[0], voters[2]);
                    assert_ne!(voters[1], voters[2]);
                    for voter in voters {
                        actual[usize::from(voter) - 1] += 1;
                    }
                }
                for node in 1..=nodes {
                    assert_eq!(
                        placement.local_count(total, node)?,
                        actual[usize::from(node) - 1]
                    );
                }
                assert_eq!(actual.iter().sum::<usize>(), total * 3);
            }
        }
        let five = Placement::new(5)?;
        assert_eq!(five.voters(4), [5, 1, 2]);
        assert_eq!(five.local_count(15, 5)?, 9);
        assert!(five.local_count(15, 0).is_err());
        assert!(five.local_count(15, 6).is_err());
        assert!(Placement::new(2).is_err());
        assert!(Placement::new(7).is_err());
        assert_eq!(raft_disaster::node_id(6, 0)?.bytes(), [6; 16]);
        assert!(raft_disaster::node_id(7, 0).is_err());
        Ok(())
    }
}
