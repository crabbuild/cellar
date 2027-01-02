// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Managed RF3 bootstrap, capacity and selected group fixture.

use super::*;
use cellule::raft::hosting::{
    fleet_capacity_profile_digest, Catalog, CatalogOptions, CellGroupBirthSpec,
    CellGroupCheckpointLimits, CellGroupControllerError, CellGroupStartupError, CellRange,
    DirectoryLimits, FleetCapacityAction, FleetCapacityAttestation, FleetCapacityRequest,
    FleetCatalog, FleetCatalogError, FleetNodeState, FleetRequestIdentity, InitialMember,
    LeadershipTransfer, LogOpenMode, NodeRaft, RaftCellsOperator, RaftManagedFirstGroup,
    RaftManagedFirstGroupRequest, RaftPeerNode, RouteEpoch, RuntimeError,
};

pub fn counter_class() -> Result<RaftClass> {
    counter_class_with_callback(|| {})
}

pub fn counter_class_with_callback(
    on_command: impl Fn() + Send + Sync + 'static,
) -> Result<RaftClass> {
    Ok(RaftClass::new("Counter", 1, [81; 32])?
        .initializer([82; 32], |_, sql| {
            sql.execute_batch(
                "CREATE TABLE counter(value INTEGER NOT NULL); INSERT INTO counter VALUES(0)",
            )?;
            Ok(())
        })?
        .command("Add", [83; 32], move |context, input| {
            on_command();
            let delta = i64::from_be_bytes(input.try_into()?);
            let current: i64 = context
                .sql()
                .query_row("SELECT value FROM counter", [], |r| r.get(0))?;
            let value = current.checked_add(delta).context("counter overflow")?;
            context
                .sql()
                .execute("UPDATE counter SET value=?1", [value])?;
            Ok(value.to_be_bytes().to_vec())
        })?
        .query("Get", [84; 32], |context, _| {
            let value: i64 = context.query_row("SELECT value FROM counter", [], |r| r.get(0))?;
            Ok(value.to_be_bytes().to_vec())
        })?)
}

pub fn peer_spec(f: &Fixture, id: u8) -> Result<cellule::raft::hosting::FleetNodeSpec> {
    let mut spec = f.spec.clone();
    spec.node = NodeId::new([id; 16])?;
    spec.disk = DiskLineage::new([id + 10; 16])?;
    spec.physical_host = IncarnationId::new([id + 90; 16])?;
    spec.label = format!("shared-managed-{id}");
    Ok(spec)
}

pub async fn peer_fixture(f: &Fixture, id: u8) -> Result<Fixture> {
    let spec = peer_spec(f, id)?;
    let cut = f.catalog.read(TIMEOUT).await?;
    f.catalog
        .register_node(&cut, &request(id, cut.revision()), &spec, TIMEOUT)
        .await?;
    Ok(Fixture {
        discovery: f.discovery.clone(),
        rotation: Default::default(),
        peer_ports: f.peer_ports.clone(),
        domain: f.domain.clone(),
        store: Arc::new(fault::Store::around(f.store.clone())),
        host_store: None,
        catalog: f.catalog.clone(),
        declaration: f.declaration.clone(),
        additional_namespaces: f.additional_namespaces.clone(),
        application: f.application.clone(),
        configuration: f.configuration.clone(),
        services: f.services.clone(),
        loaders: f.loaders.clone(),
        assets: f.assets.clone(),
        crons: f.crons.clone(),
        event_streams: f.event_streams.clone(),
        cohosted: f.cohosted.clone(),
        external_http: f.external_http.clone(),
        // A newly registered peer owns independent physical I/O.
        filesystem: Arc::new(cellule_ltx::DirectFileSystem),
        wall_clocks: f.wall_clocks.clone(),
        wall_clock: f.wall_clock.clone(),
        node_lease_ttl_ms: f.node_lease_ttl_ms,
        fleet_buckets: f.fleet_buckets.clone(),
        effects: f.effects,
        cell_limits: f.cell_limits,
        sql_workers: f.sql_workers,
        warm_writers: f.warm_writers,
        written_applies: f.written_applies,
        ordinary_admission: f.ordinary_admission,
        max_dispatch_invocations: f.max_dispatch_invocations,
        max_pending_transactions: f.max_pending_transactions,
        max_client_identities: f.max_client_identities,
        max_retained_receipts: f.max_retained_receipts,
        max_input_bytes: f.max_input_bytes,
        stale_source_timeout_ms: f.stale_source_timeout_ms,
        small_segments: f.small_segments,
        settle_periodic_purges: false,
        directory_cache_bytes: f.directory_cache_bytes,
        payloads: f.payloads,
        blob_bucket: f.blob_bucket.clone(),
        image_bytes: f.image_bytes,
        max_cell_image_bytes: f.max_cell_image_bytes,
        max_capture_pages: f.max_capture_pages,
        logical_byte_capacity: f.logical_byte_capacity,
        placement_domains: f.placement_domains.clone(),
        spec,
    })
}

pub async fn inspect_current(host: &RaftCells, node: NodeId, revision: u64) -> Result<()> {
    // The directory's actual timer must install the new rooted trust/process
    // view. Retrying this read does not mint capacity or alter the fleet cut.
    let mut last = None;
    let observed = tokio::time::timeout(TIMEOUT, async {
        loop {
            match RaftCellsOperator::new(host)
                .inspect_peer_node(node, revision, TIMEOUT)
                .await
            {
                Ok(view) => {
                    ensure!(view
                        .view
                        .fleet_trust_revision
                        .is_some_and(|r| r >= revision));
                    return Ok::<_, anyhow::Error>(());
                }
                Err(error) => {
                    last = Some(error);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await;
    observed.with_context(|| {
        format!(
        "trust refresh origin={:?}, target={node:?}, floor={revision}, closed={}, last={last:?}",
        RaftCellsOperator::new(host).identity().node,
        RaftCellsOperator::new(host).is_closed(),
    )
    })??;
    Ok(())
}

pub async fn admit_capacity(
    f: &Fixture,
    host: &RaftCells,
    directory: &RangeDirectory,
    id: u8,
) -> Result<()> {
    let local = RaftCellsOperator::new(host).observe_node(TIMEOUT).await?;
    let evidence = FleetCapacityAttestation {
        boot: local.fleet_boot.context("capacity boot")?,
        profile_revision: 1,
        profile_digest: fleet_capacity_profile_digest(&local.node.profile)?,
        cpu_millis: 1000,
        memory_bytes: 3 * 1024 * 1024 * 1024,
        durable_bytes: local.node.profile.byte_capacity.max(1024 * 1024 * 1024),
        engine_slots: local.node.profile.group_capacity,
        memory_swap_disabled: true,
        used_memory_bytes: 64 * 1024 * 1024,
        used_durable_bytes: 1024 * 1024,
        evidence_digest: [71; 32],
        evidence_reference: "fixture-only/deployment-attestation".into(),
    };
    let mut directories = vec![directory.clone()];
    for declaration in &f.additional_namespaces {
        let adapter = Catalog::new(
            f.store.clone(),
            CatalogOptions {
                prefix: "managed/".into(),
                ..Default::default()
            },
        )?;
        directories.push(RangeDirectory::new(
            adapter
                .existing_namespace(declaration.namespace.clone())
                .await?,
            DirectoryLimits::default(),
        )?);
    }
    for (offset, action, state) in [
        (0, FleetCapacityAction::Qualify, FleetNodeState::Ready),
        (1, FleetCapacityAction::Activate, FleetNodeState::Active),
    ] {
        let cut = f.catalog.read(TIMEOUT).await?;
        inspect_current(host, f.spec.node, cut.revision()).await?;
        // Capacity actions have their own request-ID domain. A larger fleet's
        // sequence must not collide with first-group bootstrap requests 60/61.
        let mut identity = request(id + offset, cut.revision());
        identity.id = (1_000_000 + u128::from(id + offset)).to_be_bytes();
        let accepted = f
            .catalog
            .admit_node_capacity(
                &cut,
                &FleetCapacityRequest {
                    identity,
                    attestation: evidence.clone(),
                    action,
                },
                host,
                &directories,
                TIMEOUT,
            )
            .await?;
        ensure!(accepted.state() == state);
        let current = f.catalog.read(TIMEOUT).await?;
        let capacity = f
            .catalog
            .authorize_capacity(&current, f.spec.node, TIMEOUT)
            .await?;
        ensure!(capacity.receive_replicas() == (state == FleetNodeState::Active));
    }
    Ok(())
}

pub async fn leader(hosts: &[RaftCells], history: GroupHistory) -> Result<usize> {
    let mut latest = vec![None; hosts.len()];
    let observed = tokio::time::timeout(LEADER_TIMEOUT, async {
        loop {
            for (i, host) in hosts.iter().enumerate() {
                let group = match RaftCellsOperator::new(host).group(history) {
                    Ok(group) => group,
                    Err(RuntimeError::NotFound) => continue, // Unassigned standby or retired voter.
                    Err(error) => return Err(error.into()),
                };
                let status = match group.status().await {
                    Ok(status) => status,
                    // Retirement can detach after the handle lookup above.
                    Err(RuntimeError::NotFound) => continue,
                    Err(error) => return Err(error.into()),
                };
                latest[i] = Some(status.clone());
                if status.ready && status.leader == Some(i as u64 + 1) {
                    return Ok::<_, anyhow::Error>(i);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    observed.with_context(|| {
        format!("managed group leader deadline history={history:?} latest={latest:?}")
    })?
}

/// Hands the group to `node`, unless it leads already, and waits until it does.
pub async fn move_leader(hosts: &[RaftCells], history: GroupHistory, node: usize) -> Result<()> {
    let current = leader(hosts, history).await?;
    if current != node {
        let group = RaftCellsOperator::new(&hosts[current]).group(history)?;
        let progress = group.replication_status(TIMEOUT).await?;
        group
            .transfer_leadership(
                LeadershipTransfer {
                    target: MemberId::new(node as u64 + 1)?,
                    expected_term: progress.term,
                    expected_revision: progress.membership_revision,
                },
                TIMEOUT,
            )
            .await?;
    }
    tokio::time::timeout(TIMEOUT, async {
        while leader(hosts, history).await? != node {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    })
    .await?
}

pub async fn close_group_nodes(nodes: Vec<Node>, hosts: &[RaftCells]) -> Result<()> {
    close_group_nodes_with_groups(nodes, hosts, 1).await
}

pub async fn close_group_nodes_with_groups(
    nodes: Vec<Node>,
    hosts: &[RaftCells],
    expected: usize,
) -> Result<()> {
    let mut failure = None;
    for (node, host) in nodes.into_iter().zip(hosts) {
        // A failed assertion must not leave the remaining voters/controllers
        // running while the next fault configuration starts. Attempt both
        // owners even after a stop failure, then report every failed check.
        let outcome = node.shutdown(ShutdownMode::Preserve).await;
        let report = RaftCellsOperator::new(host).close().await;
        let joined: Result<()> = (|| {
            let outcome = outcome?;
            ensure!(
                matches!(outcome, NodeOutcome::Stopped(_)),
                "managed node stop: {outcome:?}"
            );
            let report = report?;
            ensure!(
                report.groups_total == expected,
                "managed close group count: actual={} expected={expected}",
                report.groups_total
            );
            ensure!(
                report.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers,
                "managed close unresolved local producers: {:?}",
                report.mutation_outcomes
            );
            Ok(())
        })();
        if let Err(error) = joined {
            if failure.is_none() {
                failure = Some(error);
            } else {
                eprintln!("additional managed voter close failure: {error:#}");
            }
        }
    }
    failure.map_or(Ok(()), Err)
}

pub fn checkpoint_limits() -> CellGroupCheckpointLimits {
    CellGroupCheckpointLimits {
        max_sources: 2,
        max_retained_bytes: 32 * 1024 * 1024,
        max_cells: 32,
        max_transfer_bytes: 32 * 1024 * 1024,
        max_chunk_bytes: 4093,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ArchiveSetup {
    Disabled,
    Initialized,
    Production,
    Missing,
}

pub enum FirstGroupSetup {
    Normal,
    ColdSpare,
    ExerciseReplay,
    Operator,
}

#[derive(Default)]
struct StartOptions {
    partitions: Option<cellule::fleet::management::RaftFleetAutomaticPartitionOptions>,
    roots: Option<Vec<tempfile::TempDir>>,
    filesystems: Option<Vec<Arc<dyn cellule_ltx::FileSystem>>>,
}

pub struct ManagedCluster {
    pub fixtures: Vec<Fixture>,
    pub roots: Vec<tempfile::TempDir>,
    pub nodes: Vec<Node>,
    pub hosts: Vec<RaftCells>,
    pub peers: Vec<RaftPeerNode>,
    pub directory: RangeDirectory,
    pub history: GroupHistory,
}

#[derive(Debug)]
pub struct ManagedStartupFailure {
    pub roots: Vec<std::path::PathBuf>,
    pub cleanup: Vec<String>,
}

impl std::fmt::Display for ManagedStartupFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "managed startup cleanup: {}; retained {} disks",
            self.cleanup.join("; "),
            self.roots.len()
        )
    }
}

pub fn verify_failed_startup_joined(error: &anyhow::Error) -> Result<()> {
    let evidence = error
        .downcast_ref::<ManagedStartupFailure>()
        .context("missing failed-startup evidence")?;
    ensure!(
        evidence.cleanup.is_empty(),
        "startup owners failed to join: {evidence}"
    );
    ensure!(evidence.roots.len() == 3 && evidence.roots.iter().all(|root| root.is_dir()));
    let mut locked_owners = 0;
    for root in &evidence.roots {
        let path = root.join("__sys_node.lock");
        if path.exists() {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)?;
            file.try_lock()
                .context("failed startup retained its node directory lock")?;
            file.unlock()?;
            locked_owners += 1;
        }
    }
    ensure!(
        locked_owners > 0,
        "startup refusal never owned a node directory"
    );
    Ok(())
}

impl ManagedCluster {
    pub async fn start(rooted: bool, spares: &[u8]) -> Result<Self> {
        Box::pin(Self::start_with_archives(
            rooted,
            spares,
            ArchiveSetup::Initialized,
        ))
        .await
    }

    pub async fn start_with_archives(
        rooted: bool,
        spares: &[u8],
        archives: ArchiveSetup,
    ) -> Result<Self> {
        Box::pin(Self::start_with_store(
            rooted,
            spares,
            archives,
            Arc::new(fault::Store::default()),
        ))
        .await
    }

    pub async fn start_with_store(
        rooted: bool,
        spares: &[u8],
        archives: ArchiveSetup,
        store: Arc<fault::Store>,
    ) -> Result<Self> {
        Box::pin(Self::start_with_catalog_clients(
            rooted, spares, archives, store, false,
        ))
        .await
    }

    pub async fn start_with_catalog_clients(
        rooted: bool,
        spares: &[u8],
        archives: ArchiveSetup,
        store: Arc<fault::Store>,
        independent: bool,
    ) -> Result<Self> {
        let first = Fixture::with_store(rooted, counter_class()?, store).await?;
        Box::pin(Self::start_with_applications(
            first,
            spares,
            archives,
            independent,
            None,
            FirstGroupSetup::Normal,
        ))
        .await
    }

    pub async fn start_with_applications(
        first: Fixture,
        spares: &[u8],
        archives: ArchiveSetup,
        independent: bool,
        applications: Option<Vec<Arc<dyn Application>>>,
        first_group: FirstGroupSetup,
    ) -> Result<Self> {
        Box::pin(Self::start_configured(
            first,
            spares,
            archives,
            independent,
            applications,
            first_group,
            StartOptions::default(),
        ))
        .await
    }

    /// Capture each node's physical provider before its execution domain starts.
    pub async fn start_with_filesystems(
        first: Fixture,
        filesystems: Vec<Arc<dyn cellule_ltx::FileSystem>>,
    ) -> Result<Self> {
        Box::pin(Self::start_configured(
            first,
            &[],
            ArchiveSetup::Initialized,
            false,
            None,
            FirstGroupSetup::Normal,
            StartOptions {
                filesystems: Some(filesystems),
                ..Default::default()
            },
        ))
        .await
    }

    /// Retain caller-created disks so physical I/O faults can target their
    /// exact paths before any node owner starts.
    pub async fn start_with_roots(first: Fixture, roots: Vec<tempfile::TempDir>) -> Result<Self> {
        Box::pin(Self::start_configured(
            first,
            &[],
            ArchiveSetup::Initialized,
            false,
            None,
            FirstGroupSetup::Normal,
            StartOptions {
                roots: Some(roots),
                ..Default::default()
            },
        ))
        .await
    }

    pub async fn start_with_partitions(
        rooted: bool,
        spares: &[u8],
        store: Arc<fault::Store>,
        partitions: cellule::fleet::management::RaftFleetAutomaticPartitionOptions,
    ) -> Result<Self> {
        let first = Fixture::with_store(rooted, counter_class()?, store).await?;
        Box::pin(Self::start_configured(
            first,
            spares,
            ArchiveSetup::Initialized,
            true,
            None,
            FirstGroupSetup::Normal,
            StartOptions {
                partitions: Some(partitions),
                ..Default::default()
            },
        ))
        .await
    }

    async fn start_configured(
        first: Fixture,
        spares: &[u8],
        archives: ArchiveSetup,
        independent: bool,
        applications: Option<Vec<Arc<dyn Application>>>,
        first_group: FirstGroupSetup,
        options: StartOptions,
    ) -> Result<Self> {
        let second = peer_fixture(&first, 5).await?;
        let third = peer_fixture(&first, 6).await?;
        let mut fixtures = vec![first, second, third];
        for id in spares {
            fixtures.push(peer_fixture(&fixtures[0], *id).await?);
        }
        if let Some(filesystems) = options.filesystems {
            ensure!(filesystems.len() == fixtures.len());
            for (fixture, filesystem) in fixtures.iter_mut().zip(filesystems) {
                fixture.filesystem = filesystem;
            }
        }
        if let Some(applications) = applications {
            ensure!(applications.len() == fixtures.len());
            for (fixture, application) in fixtures.iter_mut().zip(applications) {
                fixture.application = application;
            }
        }
        if independent {
            for fixture in fixtures.iter_mut().skip(1) {
                let bucket = Bucket::from_clients(
                    fixture.store.clone(),
                    fixture.store.clone(),
                    Arc::new(NoListing),
                    StorageBackend::S3,
                    "managed-component".into(),
                    "tenant/".into(),
                )?;
                fixture.catalog = FleetCatalog::new(
                    &fixture.domain,
                    bucket,
                    fixture.declaration.namespace.cluster,
                    IncarnationId::new([80; 16])?,
                    "hosts/",
                )?;
            }
        }
        let f = &fixtures[0];
        let adapter = Catalog::new(
            f.store.clone(),
            CatalogOptions {
                prefix: "managed/".into(),
                ..Default::default()
            },
        )?;
        let namespace = f
            .domain
            .run(adapter.existing_namespace(f.declaration.namespace.clone()))
            .await??;
        let directory = RangeDirectory::new(namespace, DirectoryLimits::default())?;
        let mut inventory_directories = vec![directory.clone()];
        for declaration in &f.additional_namespaces {
            inventory_directories.push(RangeDirectory::new(
                adapter
                    .existing_namespace(declaration.namespace.clone())
                    .await?,
                DirectoryLimits::default(),
            )?);
        }
        let standby = f
            .catalog
            .observe_managed_standby(
                &adapter,
                &f.declaration,
                DirectoryLimits::default(),
                TIMEOUT,
            )
            .await?;
        let observed = f.domain.run(directory.observe()).await??;
        ensure!(observed.revision() == 1 && observed.groups() == 0 && observed.digest() == standby);
        let history = GroupHistory {
            cluster: f.declaration.namespace.cluster,
            namespace: f.declaration.namespace.namespace,
            group: GroupId::new([3; 16])?,
            incarnation: IncarnationId::new([7; 16])?,
        };
        let proposal = || -> Result<CellGroupBirthSpec> {
            Ok(CellGroupBirthSpec {
                history,
                range: CellRange::all(),
                epoch: RouteEpoch::new(1)?,
                creation: ProposalId::new([150; 16])?,
                voters: fixtures
                    .iter()
                    .take(3)
                    .enumerate()
                    .map(|(i, f)| {
                        Ok(InitialMember {
                            member: MemberId::new(i as u64 + 1)?,
                            node: f.spec.node,
                        })
                    })
                    .collect::<Result<_>>()?,
                learners: vec![],
            })
        };
        let roots = match options.roots {
            Some(roots) => roots,
            None => (0..fixtures.len())
                .map(|_| tempfile::tempdir())
                .collect::<std::io::Result<Vec<_>>>()?,
        };
        ensure!(roots.len() == fixtures.len(), "one disk per voter");
        let mut nodes = Vec::new();
        let mut hosts = Vec::new();
        let mut peers = Vec::new();
        // Each step names its node, so a bare storage or runtime refusal in a
        // failed startup still identifies the owner that reported it.
        let startup = async {
            for (i, fixture) in fixtures.iter().enumerate() {
                let (node, mut config, services) = fixture
                    .start_voter(roots[i].path(), LogOpenMode::Create, 24 + i as u8)
                    .await
                    .with_context(|| format!("start node {i}"))?;
                nodes.push(node);
                let node = nodes
                    .last()
                    .expect("started node retained before Raft setup");
                // A full-roster repair needs more than the discovery-only
                // allowance. Keep the spare small to test admission refusal.
                if i < 3 && config.host.foca.is_some() {
                    config.host.max_control_bytes = 64 * 1024 * 1024;
                }
                if !spares.is_empty() || archives != ArchiveSetup::Disabled {
                    config.shared.checkpoints = Some(checkpoint_limits());
                }
                if archives != ArchiveSetup::Disabled {
                    archives::configure(&mut config);
                    if archives == ArchiveSetup::Production {
                        config
                            .shared
                            .archive
                            .as_mut()
                            .expect("configured archive")
                            .io = Default::default();
                    }
                }
                config.host.automatic_partitions = options.partitions.clone().map(|mut options| {
                    options.service.transition.coordinate = i == 3;
                    options.service.execution = if i == 3 {
                        cellule::fleet::management::RaftFleetPartitionExecutionPolicy::Complete
                    } else {
                        cellule::fleet::management::RaftFleetPartitionExecutionPolicy::AdmissionOnly
                    };
                    options
                });
                peers.push(config.peers[0].clone());
                hosts.push(
                    NodeRaft::new(node)
                        .start_raft_cells(config, services)
                        .await
                        .with_context(|| format!("start Raft cells on node {i}"))?,
                );
                ensure!(
                    RaftCellsOperator::new(
                        hosts
                            .last()
                            .expect("started host retained before inspection")
                    )
                    .observe_node(TIMEOUT)
                    .await
                    .with_context(|| format!("observe empty node {i}"))?
                    .node
                    .groups
                        == 0
                );
            }
            let reserve = |reservation| -> Result<RaftManagedFirstGroupRequest> {
                Ok(RaftManagedFirstGroupRequest {
                    reservation,
                    standby,
                    publication: ProposalId::new([121; 16])?,
                    group: proposal()?,
                })
            };
            let cut = f.catalog.read(TIMEOUT).await?;
            ensure!(matches!(
                f.catalog
                    .reserve_managed_first_group(
                        &adapter,
                        &f.declaration,
                        reserve(request(59, cut.revision()))?,
                        DirectoryLimits::default(),
                        TIMEOUT,
                    )
                    .await,
                Err(FleetCatalogError::Refused(reason)) if reason.contains("not an active node")
            ));
            ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision());
            for (i, fixture) in fixtures.iter().enumerate() {
                admit_capacity(fixture, &hosts[i], &directory, 40 + 2 * i as u8)
                    .await
                    .with_context(|| format!("admit capacity for node {i}"))?;
            }
            let cut = f.catalog.read(TIMEOUT).await?;
            let reserve_identity = request(60, cut.revision());
            let public_operator = matches!(first_group, FirstGroupSetup::Operator);
            let authorization = if public_operator {
                Box::pin(operator::provision(
                    f,
                    &directory,
                    &hosts[0],
                    reserve(reserve_identity)?,
                ))
                .await?
            } else {
                let reserved = f
                    .catalog
                    .reserve_managed_first_group(
                        &adapter,
                        &f.declaration,
                        reserve(reserve_identity.clone())?,
                        DirectoryLimits::default(),
                        TIMEOUT,
                    )
                    .await?;
                let cut = f.catalog.read(TIMEOUT).await?;
                ensure!(
                    f.catalog
                        .check_inventory(&cut, &inventory_directories, TIMEOUT)
                        .await?
                        .histories()
                        == 1,
                    "unselected reservation must retain its physical references"
                );
                let confirmation = request(61, cut.revision());
                let reserved = if matches!(first_group, FirstGroupSetup::ExerciseReplay) {
                    verify_first_group_replay(
                        f,
                        &adapter,
                        &directory,
                        &reserved,
                        &confirmation,
                        reserve(reserve_identity)?,
                        history,
                    )
                    .await?
                } else {
                    reserved
                };
                f.catalog
                    .publish_managed_first_group(&reserved, &confirmation, TIMEOUT)
                    .await
                    .context("publish the first group")?
            };
            if matches!(
                archives,
                ArchiveSetup::Initialized | ArchiveSetup::Production
            ) && !public_operator
            {
                archives::initialize(f, &adapter, history, roots[0].path())
                    .await
                    .context("initialize the first group's archive")?;
            }
            let cut = f.catalog.read(TIMEOUT).await?;
            for (index, host) in hosts.iter().take(3).enumerate() {
                let peers = if matches!(first_group, FirstGroupSetup::ColdSpare) {
                    &fixtures[..3]
                } else {
                    &fixtures[..]
                };
                for fixture in peers {
                    inspect_current(host, fixture.spec.node, cut.revision()).await?;
                }
                if public_operator {
                    continue;
                }
                let result = RaftCellsOperator::new(host)
                    .activate_managed_initial_group(authorization.clone(), TIMEOUT)
                    .await;
                if archives == ArchiveSetup::Missing {
                    ensure!(
                        matches!(
                            result,
                            Err(CellGroupStartupError::Unconfirmed(
                                CellGroupControllerError::Archive(_)
                            ))
                        ),
                        "missing archive must refuse before bootstrap: {result:?}"
                    );
                    ensure!(
                        RaftCellsOperator::new(host)
                            .observe_node(TIMEOUT)
                            .await?
                            .node
                            .groups
                            == 0
                    );
                    ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision());
                } else {
                    result.with_context(|| format!("activate the first group on node {index}"))?;
                }
            }
            if public_operator {
                let selected =
                    futures_util::future::try_join_all(hosts.iter().take(3).map(|voter| {
                        RaftCellsOperator::new(voter).start_managed_namespace_first_group(
                            history.cluster,
                            history.namespace,
                            TIMEOUT,
                        )
                    }))
                    .await?;
                ensure!(
                    selected.iter().all(|selected| *selected == history),
                    "unexpected managed namespace group"
                );
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(error) = startup {
            // Configuration, trust refresh and capacity failures can precede
            // activation. Retain every begun owner until it has joined, then
            // keep all owned disks for the failing source's evidence.
            let mut cleanup = Vec::new();
            for node in nodes {
                if let Err(error) = node.cancel().await {
                    cleanup.push(format!("node join: {error:#}"));
                }
            }
            for host in &hosts {
                if let Err(error) = RaftCellsOperator::new(host).close().await {
                    cleanup.push(format!("Raft close: {error:#}"));
                }
            }
            let retained = roots
                .into_iter()
                .map(|root| {
                    let path = root.keep();
                    eprintln!("retained managed startup disk: {}", path.display());
                    path
                })
                .collect();
            return Err(error.context(ManagedStartupFailure {
                roots: retained,
                cleanup,
            }));
        }
        Ok(Self {
            fixtures,
            roots,
            nodes,
            hosts,
            peers,
            directory,
            history,
        })
    }
}

/// Reserve, publish, archive and activate one more namespace on the first
/// voters in the fixture. Any remaining hosts are repair spares.
pub async fn activate_additional_group(
    cluster: &ManagedCluster,
    archive_name: &str,
    index: usize,
    voters: usize,
) -> Result<GroupHistory> {
    ensure!((1..=cluster.hosts.len()).contains(&voters));
    let fixture = &cluster.fixtures[0];
    let declaration = &fixture.additional_namespaces[index];
    let adapter = Catalog::new(
        fixture.store.clone(),
        CatalogOptions {
            prefix: "managed/".into(),
            ..Default::default()
        },
    )?;
    let standby = fixture
        .catalog
        .observe_managed_standby(&adapter, declaration, DirectoryLimits::default(), TIMEOUT)
        .await?;
    let history = GroupHistory {
        cluster: declaration.namespace.cluster,
        namespace: declaration.namespace.namespace,
        group: GroupId::new([u8::try_from(181 + 2 * index)?; 16])?,
        incarnation: IncarnationId::new([u8::try_from(182 + 2 * index)?; 16])?,
    };
    let cut = fixture.catalog.read(TIMEOUT).await?;
    let reserved = fixture
        .catalog
        .reserve_managed_first_group(
            &adapter,
            declaration,
            RaftManagedFirstGroupRequest {
                reservation: request(u8::try_from(210 + 2 * index)?, cut.revision()),
                standby,
                publication: ProposalId::new([u8::try_from(183 + index)?; 16])?,
                group: CellGroupBirthSpec {
                    history,
                    range: CellRange::all(),
                    epoch: RouteEpoch::new(1)?,
                    creation: ProposalId::new([u8::try_from(184 + index)?; 16])?,
                    voters: cluster
                        .fixtures
                        .iter()
                        .take(voters)
                        .enumerate()
                        .map(|(index, fixture)| {
                            Ok(InitialMember {
                                member: MemberId::new(index as u64 + 1)?,
                                node: fixture.spec.node,
                            })
                        })
                        .collect::<Result<_>>()?,
                    learners: vec![],
                },
            },
            DirectoryLimits::default(),
            TIMEOUT,
        )
        .await
        .with_context(|| format!("reserve named service group {index}"))?;
    let cut = fixture.catalog.read(TIMEOUT).await?;
    let authorization = fixture
        .catalog
        .publish_managed_first_group(
            &reserved,
            &request(u8::try_from(211 + 2 * index)?, cut.revision()),
            TIMEOUT,
        )
        .await
        .with_context(|| format!("publish named service group {index}"))?;
    let mut database_fixture = fixture.clone();
    database_fixture.declaration = declaration.clone();
    let intent_root = cluster.roots[0].path().join(archive_name);
    let filesystem = fixture.filesystem.clone();
    let directory = intent_root.clone();
    fixture
        .domain
        .blocking(move || {
            cellule_ltx::host::create_dir_all_durable(filesystem.as_ref(), &directory)
        })?
        .await??;
    archives::initialize(&database_fixture, &adapter, history, &intent_root).await?;
    for host in &cluster.hosts[..voters] {
        RaftCellsOperator::new(host)
            .activate_managed_initial_group(authorization.clone(), TIMEOUT)
            .await?;
    }
    Ok(history)
}

pub struct SeededCells {
    pub cells: Vec<CellHistory>,
    pub receipts: Vec<CommandReceipt>,
    pub retry: u64,
}

async fn verify_first_group_replay(
    f: &Fixture,
    adapter: &Catalog,
    directory: &RangeDirectory,
    prepared: &RaftManagedFirstGroup,
    confirmation: &FleetRequestIdentity,
    request_plan: RaftManagedFirstGroupRequest,
    history: GroupHistory,
) -> Result<RaftManagedFirstGroup> {
    let cut = f.catalog.read(TIMEOUT).await?;
    let reservation = f
        .catalog
        .recover_birth_reservation(&cut, directory, &history, TIMEOUT)
        .await?;
    let mut changed = request_plan.clone();
    changed.publication = ProposalId::new([125; 16])?;
    ensure!(matches!(
        f.catalog
            .reopen_managed_first_group(
                adapter,
                &f.declaration,
                changed.clone(),
                DirectoryLimits::default(),
                TIMEOUT
            )
            .await,
        Err(FleetCatalogError::PayloadConflict)
    ));
    ensure!(matches!(
        f.catalog
            .reserve_managed_first_group(
                adapter,
                &f.declaration,
                changed,
                DirectoryLimits::default(),
                TIMEOUT
            )
            .await,
        Err(FleetCatalogError::PayloadConflict)
    ));
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision());
    let gate = &f.store.first_group_birth_after;
    gate.armed.store(true, Ordering::Release);
    let conflicting = request(62, cut.revision() + 1);
    let (publication, cancellation) = tokio::time::timeout(TIMEOUT, async {
        tokio::join!(
            f.catalog.publish_managed_first_group(prepared, &conflicting, TIMEOUT),
            async {
                gate.entered.notified().await;
                let result = async {
                    let view = f.domain.run(directory.observe()).await??;
                    ensure!(view.groups() == 0 && view.digest() == request_plan.standby);
                    let winner = f.domain.run(directory.cancel_fleet_group_birth(
                        &reservation, ProposalId::new([124; 16])?,
                    )).await??;
                    ensure!(matches!(winner, cellule::raft::verification::cell_groups::CellGroupBirthDisposition::Live(birth) if birth.route() == reservation.route()));
                    Ok::<_, anyhow::Error>(())
                }.await;
                gate.resume.notify_one();
                result
            }
        )
    }).await?;
    cancellation?;
    ensure!(matches!(publication, Err(FleetCatalogError::Conflict)));
    ensure!(f.domain.run(directory.observe()).await??.groups() == 1);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision());
    ensure!(matches!(
        f.catalog.authorize_group(&cut, &history, TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    f.store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    ensure!(matches!(
        f.catalog
            .publish_managed_first_group(prepared, confirmation, TIMEOUT)
            .await,
        Err(FleetCatalogError::Storage(_))
    ));
    ensure!(!f.store.fail_fleet_confirmation.load(Ordering::Acquire));
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision() + 1);
    // A confirmed range with a lost immutable birth must refuse rather than
    // reconstructing it from the operator's retained setup.
    use object_store::{path::Path as ObjectPath, ObjectStore};
    let key = ObjectPath::from(format!(
        "managed/namespaces/{}/cell-groups/births/{}/{}",
        hex::encode(history.namespace.bytes()),
        hex::encode(history.group.bytes()),
        hex::encode(history.incarnation.bytes()),
    ));
    let saved = f.store.inner.get(&key).await?.bytes().await?;
    f.store.inner.delete(&key).await?;
    let replay = f
        .catalog
        .publish_managed_first_group(prepared, confirmation, TIMEOUT)
        .await;
    let missing = matches!(
        f.store.inner.get(&key).await,
        Err(object_store::Error::NotFound { .. })
    );
    f.store.inner.put(&key, saved.into()).await?;
    ensure!(matches!(replay, Err(FleetCatalogError::Corrupt(_))) && missing);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == cut.revision() + 1);
    Ok(f.catalog
        .reopen_managed_first_group(
            adapter,
            &f.declaration,
            request_plan,
            DirectoryLimits::default(),
            TIMEOUT,
        )
        .await?)
}

pub async fn seed_cells(hosts: &[RaftCells], history: GroupHistory) -> Result<SeededCells> {
    seed_group(hosts, history, 1, 2).await
}

pub async fn seed_group(
    hosts: &[RaftCells],
    history: GroupHistory,
    expected_groups: usize,
    expected_cells: u64,
) -> Result<SeededCells> {
    let index = leader(&hosts[..3], history).await?;
    let seeded = seed_on(&hosts[index], history).await?;
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if hosts.iter().take(3).all(|host| {
                RaftCellsOperator::new(host)
                    .resource_usage()
                    .host
                    .controller
                    .groups
                    == expected_groups
                    && RaftCellsOperator::new(host)
                        .resource_usage()
                        .retained_manifest_cells
                        == Some(expected_cells)
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(seeded)
}

pub async fn seed_on(host: &RaftCells, history: GroupHistory) -> Result<SeededCells> {
    let retry = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?
    .checked_add(60_000)
    .context("retry deadline")?;
    let mut cells = Vec::new();
    let mut receipts = Vec::new();
    for (i, delta) in [7i64, 11].into_iter().enumerate() {
        let cell = CellHistory {
            cluster: history.cluster,
            namespace: history.namespace,
            cell: CellId::new(format!("Counter:cold-{i}"))?,
            incarnation: IncarnationId::new([91; 16])?,
        };
        let handle = host.cell(cell.clone())?;
        handle
            .enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([180 + i as u8; 16])?,
                    durability: Durability::Quorum,
                },
                TIMEOUT,
            )
            .await?;
        let id = CommandId::new(ClientId::new([200; 16])?, 1)?;
        let receipt = handle
            .command(
                &handle.contract("Add")?,
                delta.to_be_bytes().to_vec(),
                CommandOptions::new(id, retry),
            )
            .await?;
        ensure!(receipt.result == delta.to_be_bytes());
        cells.push(cell);
        receipts.push(receipt);
    }
    Ok(SeededCells {
        cells,
        receipts,
        retry,
    })
}
