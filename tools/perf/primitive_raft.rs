// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Three independent RF3 voters serving the ordinary primitive bindings.
#![allow(clippy::disallowed_methods)]
use super::*;
use cellule::raft::hosting::{
    CellGroupNodeLimits, CellGroupPayloadLimits, NamespaceCommandOrigin, NamespaceQueryOrigin,
    NodeRaft, RaftCellsOperator, RaftExtentOptions, RaftNamespaceConfig,
};
use cellule::raft::verification::RootPrivateOptions;

/// Workspaces for commands in flight, beside those of parked writers.
const WRITER_WORKSPACES: usize = 8;

/// A bounded setting that matched experiments may vary on one executable.
fn setting(name: &str, range: std::ops::RangeInclusive<u64>, default: u64) -> Result<u64> {
    let value = match std::env::var(name) {
        Ok(value) => value.parse().with_context(|| name.to_owned())?,
        Err(std::env::VarError::NotPresent) => return Ok(default),
        Err(error) => return Err(error).with_context(|| name.to_owned()),
    };
    ensure!(
        range.contains(&value),
        "{name} must be {}-{}",
        range.start(),
        range.end()
    );
    Ok(value)
}

fn extents(host: &RaftHostOptions) -> Result<RaftExtentOptions> {
    let mut options = raft_limits::extents(host)?;
    let workspace = RootPrivateOptions::workspace_bounds(host.execution)?.reservation()?;
    // A prepared command or parked callback can retain a physical workspace
    // while another cell enters SQL. Reserve bounded overlap on disk; the
    // shared image bank and container RAM ceiling remain separate limits.
    let additional = workspace
        .checked_mul((WRITER_WORKSPACES - 1) as u64)
        .context("overlapping private workspaces")?;
    options.inventory.max_bytes = options
        .inventory
        .max_bytes
        .checked_add(additional)
        .context("primitive extent disk bank")?;
    options.inventory.max_workspaces = WRITER_WORKSPACES + host.warm_writers;
    Ok(options)
}

fn namespace(layout: &raft_groups::Layout, schema: [u8; 32]) -> Result<RaftNamespaceConfig> {
    let mut result = raft_setup::namespace_with_storage(layout, schema, RaftImageStorage::Extents)?;
    result.namespace.minimum_durability = match std::env::var("CELLULE_PERF_DURABILITY")?.as_str() {
        "raft-quorum" => Durability::Quorum,
        "raft-s3" => Durability::S3,
        _ => anyhow::bail!("invalid primitive Raft durability"),
    };
    Ok(result)
}

/// The dispatcher's route cache admits at most this many entries.
const MAX_CACHED_ROUTES: usize = 4096;

/// Route hints for twice the frozen cells and planned creations, never fewer
/// than configured and never more than the route cache admits.
fn route_hints(configured: usize, cells: usize, created: usize) -> usize {
    configured.max(2 * (cells + created)).min(MAX_CACHED_ROUTES)
}

/// Extent image roots for twice the frozen cells and planned creations, never
/// fewer than configured. Every voter holds every group, so each node keeps one
/// current root per cell beside replaced roots awaiting collection and the
/// roots of images being written, received or snapshotted. A full inventory
/// refuses new images as overloaded.
fn extent_roots(configured: usize, cells: usize, created: usize) -> Result<usize> {
    let planned = cells
        .checked_add(created)
        .and_then(|cells| cells.checked_mul(2))
        .context("extent root capacity")?;
    Ok(configured.max(planned))
}

/// Workflow instances a run creates beyond its frozen seeds. Unset is none.
fn planned_creations(family: &str) -> Result<usize> {
    let created = match std::env::var("CELLULE_PERF_WORKFLOW_INSTANCES") {
        Ok(value) => value.parse().context("CELLULE_PERF_WORKFLOW_INSTANCES")?,
        Err(std::env::VarError::NotPresent) => 0,
        Err(error) => return Err(error).context("CELLULE_PERF_WORKFLOW_INSTANCES"),
    };
    ensure!(
        created == 0 || family == "workflow",
        "only the workflow family creates cells during a run"
    );
    ensure!(created <= 64 * 1024, "planned Workflow creations bound");
    Ok(created)
}

/// Cells one group may hold: its frozen cells plus room for creations that
/// route to it by key. Seed keys set uneven range widths, so allow four times
/// the mean share plus a constant, but never more than every creation.
fn group_capacity(occupancy: usize, groups: usize, created: usize) -> Result<usize> {
    ensure!(groups > 0, "group capacity needs a group");
    let headroom = created
        .div_ceil(groups)
        .checked_mul(4)
        .and_then(|share| share.checked_add(64))
        .context("group capacity headroom")?
        .min(created);
    occupancy.checked_add(headroom).context("group capacity")
}

/// Explicit group width. Unset keeps the historical three-group layout.
fn cells_per_group(cells: usize) -> Result<usize> {
    let occupancy = match std::env::var("CELLULE_PERF_CELLS_PER_GROUP") {
        Ok(value) => value.parse().context("CELLULE_PERF_CELLS_PER_GROUP")?,
        Err(std::env::VarError::NotPresent) => cells.div_ceil(3),
        Err(error) => return Err(error).context("CELLULE_PERF_CELLS_PER_GROUP"),
    };
    ensure!(
        (1..=raft_groups::MAX_OCCUPANCY).contains(&occupancy),
        "cells per group must be 1-{}",
        raft_groups::MAX_OCCUPANCY
    );
    Ok(occupancy)
}

/// SQL worker threads per node. Unset keeps the historical single worker;
/// matched experiments may overlap blocking I/O on the same one-CPU limit.
fn sql_workers() -> Result<usize> {
    let workers = match std::env::var("CELLULE_PERF_SQL_WORKERS") {
        Ok(value) => value.parse().context("CELLULE_PERF_SQL_WORKERS")?,
        Err(std::env::VarError::NotPresent) => 1,
        Err(error) => return Err(error).context("CELLULE_PERF_SQL_WORKERS"),
    };
    ensure!((1..=4).contains(&workers), "SQL workers must be 1-4");
    Ok(workers)
}

pub async fn run() -> Result<()> {
    let family = primitive_app::family()?;
    let entities = primitive_app::entities()?;
    let application = primitive_app::application(true)?;
    let class = primitive_app::class(&family);
    let schema = application.resolve_raft_class(class)?.schema_digest();
    // Keep the actual binding scopes; Queue includes its declared dead-letter
    // cells. The group width is explicit, and every group has three voters.
    let mut identities = Vec::new();
    for (ordinal, dead) in
        (0..entities).flat_map(|ordinal| [false, true].map(|dead| (ordinal, dead)))
    {
        if dead && family != "queue" {
            continue;
        }
        let id = primitive_app::identity(&family, ordinal, dead);
        let scope = match family.as_str() {
            "sql" => cellule::engine_api::sql_cell_scope(&id),
            "kv" => cellule::engine_api::kv_cell_scope(&id, 0),
            "queue" => cellule::engine_api::queue_cell_scope(&id),
            // Ordinary cells are already addressed by their exported scope.
            _ => id,
        };
        identities.push(CellId::new(scope)?);
    }
    let occupancy = cells_per_group(identities.len())?;
    let layout = Arc::new(raft_groups::Layout::from_cells(
        identities, occupancy, class, 0,
    )?);
    let groups = layout.groups.len();
    let placement = Placement::new(3)?;
    let i: u8 = std::env::var("RAFT_NODE")?.parse()?;
    ensure!((1..=3).contains(&i), "invalid voter");
    let network = std::env::var("RAFT_NETWORK_PREFIX")?;
    let peers = peer_directory(placement, &network, 0)?;
    let tls = RaftTls::new(
        vec![std::fs::read("/config/ca.der")?.into()],
        vec![std::fs::read("/config/server.der")?.into()],
        rustls::pki_types::PrivateKeyDer::try_from(std::fs::read("/config/key.der")?)
            .map_err(|e| anyhow::anyhow!(e))?,
    )?;
    let root = PathBuf::from("/data");
    let bucket_name = std::env::var("CELLULE_PERF_BUCKET")?;
    let builder = AmazonS3Builder::new()
        .with_bucket_name(&bucket_name)
        .with_region("us-east-1")
        .with_endpoint("http://rustfs:9000")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_access_key_id(std::env::var("AWS_ACCESS_KEY_ID")?)
        .with_secret_access_key(std::env::var("AWS_SECRET_ACCESS_KEY")?)
        .with_conditional_put(S3ConditionalPut::ETagMatch);
    let object_clients::Clients {
        data: bucket,
        lease: lease_bucket,
    } = object_clients::connect(
        builder,
        object_store::RetryConfig {
            max_retries: 0,
            ..Default::default()
        },
        bucket_name,
    )?;
    let store = bucket.raft_store();
    let mut host = RaftHostOptions {
        max_groups: groups,
        blocking_workers: sql_workers()?,
        worker_queue: 32,
        // As many open cells as the Fleet comparison keeps resident.
        warm_writers: setting("CELLULE_PERF_WARM_WRITERS", 0..=1000, 256)? as usize,
        warm_readers: setting("CELLULE_PERF_WARM_READERS", 0..=1024, 0)? as usize,
        checkpoint_entries: setting(
            "CELLULE_PERF_CHECKPOINT_ENTRIES",
            1..=65_536,
            RaftHostOptions::default().checkpoint_entries,
        )?,
        archive_checkpoint_ms: setting(
            "CELLULE_PERF_ARCHIVE_CHECKPOINT_MS",
            0..=60_000,
            RaftHostOptions::default().archive_checkpoint_ms,
        )?,
        max_requests: setting("CELLULE_PERF_MAX_REQUESTS", 1..=4096, 128)? as usize,
        max_input_bytes: 16 * 1024,
        effects: Some(RaftEffectOptions {
            callback_timeout_ms: 5_000,
            ..Default::default()
        }),
        ..Default::default()
    };
    host.images.max_bytes = 128 * 1024 * 1024;
    // Current, private, apply, incoming and snapshot owners can retain eight
    // copies. Keep every admitted image inside the unchanged shared bank.
    host.execution.max_image_bytes = host.images.max_bytes / 8;
    host.extents = Some(extents(&host)?);
    // The public local inventory API requires an explicit inspection profile.
    // This fixed cohort does not advertise managed fleet capacity qualification.
    let group_count = u64::try_from(groups)?;
    host.node_profile = Some(RaftNodeProfile {
        pool: "primitive-static".into(),
        region: "us-east-1".into(),
        zone: "shared-colima".into(),
        group_capacity: u32::try_from(groups)?,
        byte_capacity: group_count
            .checked_mul(host.images.max_bytes)
            .context("declared byte capacity")?,
        bytes_per_group: host.images.max_bytes,
        leader_capacity: u32::try_from(groups)?,
        draining: false,
    });
    host.close_report.max_groups = groups;
    host.archive.max_producers = 1;
    host.archive.max_blocking_jobs = 1;
    host.archive.max_batch_groups = 1;
    // Workflow batches create fresh instances that route to these frozen
    // groups by key, so each group admits them beside its frozen cells.
    let created = planned_creations(&family)?;
    let capacity = group_capacity(occupancy, groups, created)?;
    let inventory = &mut host
        .extents
        .as_mut()
        .context("primitive extent options")?
        .inventory;
    inventory.max_roots = extent_roots(inventory.max_roots, layout.total, created)?;
    let mut shared = raft_limits::shared(&host, groups, capacity)?;
    // Route hints cover the complete frozen population, including Queue's
    // dead-letter cells, and every planned creation, rather than evicting
    // during the measured window, up to the route cache's own maximum.
    shared.dispatch.max_cached_routes =
        route_hints(shared.dispatch.max_cached_routes, layout.total, created);
    if family == "kv" {
        shared.payloads = Some(CellGroupPayloadLimits {
            max_operations: 2,
            max_retained_bytes: 600 * 1024 * 1024,
            max_payload_bytes: 64 * 1024 * 1024 + 4096,
            io_timeout: Duration::from_secs(10),
        });
    }
    // Matched experiments may raise native-callback concurrency on the same
    // executable. Unset keeps the controller's historical two slots.
    if let Ok(value) = std::env::var("CELLULE_PERF_MAX_CALLBACKS") {
        let slots: usize = value.parse().context("CELLULE_PERF_MAX_CALLBACKS")?;
        ensure!(
            (1..WRITER_WORKSPACES).contains(&slots),
            "callback slots must leave a private workspace for foreground writers"
        );
        shared.controller.max_callbacks = slots;
    }
    // The shared limits let every group apply in parallel. Matched experiments
    // may limit this on the same executable.
    if let Ok(value) = std::env::var("CELLULE_PERF_MAX_PARALLEL_APPLY") {
        let parallel: usize = value.parse().context("CELLULE_PERF_MAX_PARALLEL_APPLY")?;
        ensure!(
            (1..=shared.controller.max_groups).contains(&parallel),
            "parallel apply must stay within the node's group capacity"
        );
        shared.controller.max_parallel_apply = parallel;
    }
    // Matched experiments may size or disable archive verification's reuse
    // of objects a node already verified, on the same executable. Zero makes
    // every verification download its whole closure, as before reuse existed.
    let archive = &mut shared
        .archive
        .as_mut()
        .context("primitive archive options")?
        .io;
    if let Ok(value) = std::env::var("CELLULE_PERF_ARCHIVE_REUSE_BYTES") {
        let bytes: usize = value.parse().context("CELLULE_PERF_ARCHIVE_REUSE_BYTES")?;
        ensure!(bytes <= 1 << 30, "archive reuse bank must be at most 1 GiB");
        archive.max_reused_bytes = bytes;
    }
    let (reuse_bytes, object_reuses) = (archive.max_reused_bytes, archive.max_object_reuses);
    match std::env::var("CELLULE_PERF_ARCHIVE_BACKGROUND_INTERVAL_MS") {
        Ok(value) => {
            let interval = value
                .parse()
                .context("CELLULE_PERF_ARCHIVE_BACKGROUND_INTERVAL_MS")?;
            ensure!(
                (10..=60_000).contains(&interval),
                "archive background interval must be 10-60000 ms"
            );
            archive.background_interval_ms = interval;
        }
        Err(std::env::VarError::NotPresent) => {}
        Err(error) => return Err(error).context("CELLULE_PERF_ARCHIVE_BACKGROUND_INTERVAL_MS"),
    }
    let archive_background_interval = archive.background_interval_ms;
    // Matched overload experiments may shorten the actor operation deadline,
    // which bounds each public request and its binding calls.
    let operation_ms = match std::env::var("CELLULE_PERF_OPERATION_DEADLINE_MS") {
        Ok(value) => {
            let deadline: u64 = value
                .parse()
                .context("CELLULE_PERF_OPERATION_DEADLINE_MS")?;
            ensure!(
                (250..=5000).contains(&deadline),
                "operation deadline must be 250-5000 ms"
            );
            deadline
        }
        Err(_) => 5000,
    };
    // Record the pre-existing production harness page budget. This is a new
    // resource profile, not a repair of the separate 1,024-page fixture failure.
    let inventory = host.extents.context("primitive extent options")?.inventory;
    let profile = serde_json::json!({"family":family,"entities":entities,"logicalCells":layout.total,"groups":groups,"votersPerGroup":3,
        "cellsPerGroup":occupancy,"groupCellCapacity":capacity,"plannedCreations":created,"manifestPages":shared.manifest_pages,"manifestBytes":shared.manifest_bytes,
        "manifestRetainedRoots":shared.retained_roots,"sqlWorkers":host.blocking_workers,"actorOperationMs":operation_ms,"actorLeaseMs":5000,
        "callbackMs":5000,"imageBytes":host.images.max_bytes,"perCellImageBytes":host.execution.max_image_bytes,
        "imageOwnershipCopies":8,"manifestBudgetScope":"per physical group page store","images":"extents",
        "privateWorkspaceBytes":RootPrivateOptions::workspace_bounds(host.execution)?.reservation()?,
        "extentInventoryBytes":inventory.max_bytes,"extentInventoryRoots":inventory.max_roots,
        "extentWriterWorkspaces":inventory.max_workspaces,
        "warmWriters":host.warm_writers,"warmReaders":host.warm_readers,
        "checkpointEntries":host.checkpoint_entries,"archiveCheckpointMs":host.archive_checkpoint_ms,
        "maxRequests":host.max_requests,
        "maxCallbacks":shared.controller.max_callbacks,
        "maxParallelApply":shared.controller.max_parallel_apply,
        "archiveReuseBytes":reuse_bytes,"archiveObjectReuses":object_reuses,
        "archiveBackgroundIntervalMs":archive_background_interval,"layout":layout.json(placement)});
    let initialize = std::env::var("RAFT_INITIALIZE").as_deref() == Ok("1");
    ensure!(!initialize || i == 1, "initialization owner");
    raft_setup::prepare(
        &root,
        store.clone(),
        namespace(&layout, schema)?,
        &layout,
        &peers,
        initialize,
        shared,
    )
    .await?;
    if initialize {
        return cellule::cli_output::Output::new(cellule::cli_output::Format::Json)
            .line(format_args!("{profile}"));
    }
    let core = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(setting("CELLULE_PERF_THREADS", 1..=16, 1)? as usize)
        .thread_name("primitive-core")
        .enable_all()
        .build()?;
    let result = serve(
        i,
        network,
        root,
        application,
        bucket,
        lease_bucket,
        store,
        layout,
        peers,
        tls,
        host,
        shared,
        schema,
        core.handle().clone(),
        profile,
        operation_ms,
    )
    .await;
    tokio::task::spawn_blocking(move || core.shutdown_timeout(Duration::from_secs(30))).await?;
    result
}

/// This replica's selected applied manifest for every group, beside its log
/// positions. The load client compares these across all three voters after a
/// window quiesces; each voter verified its replayed images against the root
/// when it applied them. Not a quorum observation or a re-read of image bytes.
async fn convergence(
    service: &RaftCells,
    layout: &raft_groups::Layout,
    node: u8,
) -> Result<serde_json::Value> {
    let position = |position: LogPosition| serde_json::json!({"index": position.index.get(), "term": position.term.get()});
    let mut groups = Vec::with_capacity(layout.groups.len());
    for group in &layout.groups {
        let observed = RaftCellsOperator::new(service)
            .group(group.history)?
            .observe(Duration::from_secs(5))
            .await?;
        groups.push(serde_json::json!({
            "term": observed.status.term.get(),
            "leader": observed.status.leader,
            "role": format!("{:?}", observed.role),
            "membership_revision": observed.membership_revision.get(),
            "applied": position(observed.status.applied),
            "committed": observed.status.committed.get(),
            "persisted": observed.persisted.get(),
            "manifest_position": position(observed.manifest_position),
            "manifest_root": observed.manifest_root.map(hex::encode),
            "cells": observed.cells,
        }));
    }
    Ok(serde_json::json!({"node": node, "groups": groups}))
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    i: u8,
    network: String,
    root: PathBuf,
    application: Arc<dyn Application>,
    bucket: Bucket,
    lease_bucket: Bucket,
    store: Arc<dyn object_store::ObjectStore>,
    layout: Arc<raft_groups::Layout>,
    peers: Vec<RaftPeerNode>,
    tls: RaftTls,
    host: RaftHostOptions,
    shared: CellGroupNodeLimits,
    schema: [u8; 32],
    core: tokio::runtime::Handle,
    profile: serde_json::Value,
    operation_ms: u64,
) -> Result<()> {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let signer = Arc::new(PeerProbeSigner::generate());
    let label = format!("raft-node{i}");
    let peer_http = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .build()?;
    let peer_auth = Arc::new(PeerAuth::new([19; 32], &label)?);
    let fleet = NodeFleet {
        replica_storage: ReplicaStorage::new(
            bucket.store.clone(),
            ReplicaStorageOptions::default(),
        )?,
        lease_bucket,
        bucket,
        replication: ReplicationOptions::default(),
        log: LogOptions::default(),
        fleet_durability: false,
        log_transport: Arc::new(SignedPeerTransport::from_clients(
            peer_http.clone(),
            reqwest::Client::builder().no_proxy().build()?,
            peer_auth.clone(),
        )),
    };
    let mut config = NodeConfig::new(
        ActorIdentity {
            node: label.clone(),
            advertise: format!("{network}.{}:8081", i + 10),
            region: "us-east-1".into(),
        },
        ActorOptions {
            core: ActorPolicy {
                max_resident: 128,
                max_cached_routes: 256,
                max_activations: 64,
                max_evictions: 4,
                max_releases: 32,
                max_outbound_websockets: 32,
                ownership_on_evict: OwnershipOnEvict::Release,
                require_node_lease: true,
                peer_protocol: cellule::peer_auth::PROTOCOL_VERSION,
                operation_deadline_ms: Some(operation_ms),
                owner_log_recovery_backoff_ms: 1000,
                owner_log_recovery_attempts: 240,
                alarm_resident_ms: 3_600_000,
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
    config.maintenance.rebalance = false;
    config.runtime.max_stateless_requests = Some(128);
    let app = application.clone();
    let node = Node::start(
        config,
        NodeServices {
            wall_clock: None,
            http_client: None,
            host_executor: tokio::runtime::Handle::current(),
            core_executor: core,
            listener: tokio::net::TcpListener::bind("0.0.0.0:8080").await?,
            internal_listener: tokio::net::TcpListener::bind("0.0.0.0:8081").await?,
            peer_http,
            peer_auth,
            probe_signer: signer,
            fleet: Some(fleet),
            containers: None,
            metrics: None,
        },
        primitive_app::graph()?,
        CompiledApplications::default().register(
            primitive_app::SCRIPT,
            primitive_app::VERSION,
            move || Ok(app.clone()),
        )?,
    )
    .await?;
    let result = async {
        let peer = peers[usize::from(i)-1].clone();
        // These declared frontends may invoke this fixture's one namespace.
        // RF3 membership itself deliberately grants no command permission.
        let cluster = ClusterId::new([1; 16])?;
        let namespace_id = NamespaceId::new([2; 16])?;
        let query_origins = peers.iter().filter(|origin| origin.node != peer.node)
            .map(|origin| NamespaceQueryOrigin { cluster, namespace: namespace_id,
                revision: 1, peer: origin.clone() }).collect();
        let command_origins = peers.iter().filter(|origin| origin.node != peer.node)
            .map(|origin| NamespaceCommandOrigin { cluster, namespace: namespace_id,
                revision: 1, peer: origin.clone() }).collect();
        let log = ReplicaLogOptions {
            group_commit_linger_us: setting("CELLULE_PERF_GROUP_COMMIT_LINGER_US", 0..=100_000, 0)?,
            group_commit_min_writers: setting("CELLULE_PERF_GROUP_COMMIT_MIN_WRITERS", 2..=32_768, 3)? as usize,
            ..ReplicaLogOptions::new(node.info().data_dir.join("raft"), peer.node, peer.disk, peer.process, LogOpenMode::Create)
        };
        let consensus = RaftRuntimeOptions {
            tick_interval_ms: Some(100),
            // Fleet serves its reads from a node lease of the same trust.
            lease_reads: setting("CELLULE_PERF_LEASE_READS", 0..=1, 1)? == 1,
            root_seal_interval_ms: match setting("CELLULE_PERF_ROOT_SEAL_INTERVAL_MS", 0..=60_000, 0)? {
                0 => None,
                interval => Some(interval),
            },
            ..Default::default()
        };
        let mut raft = RaftCellsConfig { query_origins, command_origins, shared,
            infrastructure:NodeRaftConfig { log, consensus, transport:TransportOptions::default() },
            catalog:raft_setup::catalog_options(),namespaces:vec![namespace(&layout,schema)?],
            groups:layout.groups.iter().map(|group|RaftGroupAssignment{history:group.history,placement:RaftGroupPlacement::Replica}).collect(), peers,host };
        raft.infrastructure.log.max_groups=layout.groups.len();raft.infrastructure.consensus.max_groups=layout.groups.len();
        let service = NodeRaft::new(&node).start_raft_cells(raft,RaftCellsServices {recovery:None,listeners:bind_raft_listeners(&peer).await?,tls,store,application,
            versions:VersionKeys::new(VersionSigningKey::new([29;32],u64::MAX)?,vec![],Duration::from_secs(86400))? }).await?;
        // Wider populations get one additional second per frozen cell.
        let setup = Duration::from_secs(180 + u64::try_from(layout.total)?);
        raft_setup::enroll(&service,&layout,Placement::new(3)?,i,setup).await?;
        let balancing = service.clone(); let balancing_layout = layout.clone();
        let observed = service.clone(); let observed_layout = layout.clone();
        let converged = service.clone(); let converged_layout = layout.clone();
        let token = std::env::var("CELLULE_PERF_TOKEN")?;
        let balance_token = token.clone();
        let convergence_token = token.clone();
        let router = axum::Router::new().route("/balance/{group}", axum::routing::post(move |axum::extract::Path(ordinal):axum::extract::Path<usize>, headers:axum::http::HeaderMap| {
            let service=balancing.clone();let layout=balancing_layout.clone();let token=balance_token.clone();
            async move {
                if headers.get("authorization").and_then(|v|v.to_str().ok())!=Some(format!("Bearer {token}").as_str()) {
                    return (axum::http::StatusCode::UNAUTHORIZED,axum::Json(serde_json::json!({"error":"unauthorized"})));
                }
                let result:Result<()> = async {
                    let selected=layout.groups.get(ordinal).context("group outside population")?;
                    let group=RaftCellsOperator::new(&service).group(selected.history)?;
                    let observed=group.observe(Duration::from_secs(5)).await?;
                    let target=MemberId::new((ordinal % 3 + 1) as u64)?;
                    ensure!(observed.status.ready && observed.status.leader==Some(u64::from(i)),"only ready local leader can balance");
                    if observed.status.leader!=Some(target.get()) {
                        group.transfer_leadership(LeadershipTransfer{target,expected_term:observed.status.term,expected_revision:observed.membership_revision},Duration::from_secs(5)).await?;
                    }
                    Ok(())
                }.await;
                match result {Ok(())=>(axum::http::StatusCode::OK,axum::Json(serde_json::json!(true))),Err(error)=>(axum::http::StatusCode::SERVICE_UNAVAILABLE,axum::Json(serde_json::json!({"error":format!("{error:#}")})))}
            }
        })).route("/state",axum::routing::get(move |headers:axum::http::HeaderMap| {
            let service=observed.clone();let layout=observed_layout.clone();let token=token.clone();let profile=profile.clone();
            async move {
                if headers.get("authorization").and_then(|v|v.to_str().ok())!=Some(format!("Bearer {token}").as_str()) {
                    return (axum::http::StatusCode::UNAUTHORIZED,axum::Json(serde_json::json!({"error":"unauthorized"})));
                }
                let result:Result<_> = async {
                    let mut groups=Vec::new();
                    for group in &layout.groups {
                        let status=RaftCellsOperator::new(&service).group(group.history)?.observe(Duration::from_secs(5)).await?;
                        groups.push(serde_json::json!({"leader":status.status.leader,"ready":status.status.ready,"cells":status.cells,
                            "term":status.status.term.get(),"retained_entries":status.retained_entries}));
                    }
                    Ok(serde_json::json!({"node":i,"profile":profile,"groups":groups,"resources":resource_snapshot(&service).await?,"performance":RaftCellsOperator::new(&service).performance()}))
                }.await;
                match result {Ok(value)=>(axum::http::StatusCode::OK,axum::Json(value)),Err(error)=>(axum::http::StatusCode::SERVICE_UNAVAILABLE,axum::Json(serde_json::json!({"error":format!("{error:#}")})))}
            }
        })).route("/convergence",axum::routing::get(move |headers:axum::http::HeaderMap| {
            let service=converged.clone();let layout=converged_layout.clone();let token=convergence_token.clone();
            async move {
                if headers.get("authorization").and_then(|v|v.to_str().ok())!=Some(format!("Bearer {token}").as_str()) {
                    return (axum::http::StatusCode::UNAUTHORIZED,axum::Json(serde_json::json!({"error":"unauthorized"})));
                }
                match convergence(&service,&layout,i).await {Ok(value)=>(axum::http::StatusCode::OK,axum::Json(value)),Err(error)=>(axum::http::StatusCode::SERVICE_UNAVAILABLE,axum::Json(serde_json::json!({"error":format!("{error:#}")})))}
            }
        }));
        let listener=tokio::net::TcpListener::bind("0.0.0.0:8082").await?;
        let admin=tokio::spawn(async move {axum::serve(listener,router).await});
        cellule::cli_output::Output::new(cellule::cli_output::Format::Json).line(format_args!("{}",serde_json::json!({"event":"primitive_raft_ready","node":i})))?;
        Ok::<_, anyhow::Error>((service, admin))
    }.await;
    let (service, admin) = match result {
        Ok(owners) => owners,
        Err(error) => {
            node.shutdown(ShutdownMode::Preserve).await?;
            return Err(error);
        }
    };
    let outcome = node
        .run_until(async {
            cellule::asyncrt::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
            ShutdownMode::Preserve
        })
        .await;
    admin.abort();
    let _ = admin.await;
    let report = RaftCellsOperator::new(&service)
        .close()
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    let outcome = outcome?;
    ensure!(
        matches!(outcome, NodeOutcome::Stopped(_)),
        "primitive node stopped: {outcome:?}"
    );
    ensure!(
        report.groups.iter().all(|g| !g.failed),
        "failed group at close"
    );
    Ok(())
}

#[cfg(test)]
#[path = "primitive_raft_tests.rs"]
mod tests;
