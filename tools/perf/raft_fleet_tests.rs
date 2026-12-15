// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use cellar::raft::hosting::{
    FleetDockerResourcePolicy, FleetNodeState, FleetResourceBounds, FleetTopologyPolicy,
};
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};

#[path = "raft_fleet_capacity_tests.rs"]
mod capacity;

struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "managed bootstrap never lists".into(),
        })
    }
}

fn config() -> Config {
    Config {
        ec2: None,
        incarnation: [80; 16],
        physical_host: [90; 16],
        owner: "managed-lab-test".into(),
        nodes: 5,
        initial_active: None,
        cells: 4,
        cells_per_group: 2,
        group_capacity: 4,
        image_bytes: 4 * 1024 * 1024,
        extent_bytes: 1024 * 1024 * 1024,
        replay_extent_bytes: 128 * 1024 * 1024,
        durable_bytes: 2752 * 1024 * 1024,
        storage: config::StorageBounds {
            metadata_bytes: 128 << 20,
            raft_bytes: 512 << 20,
            images_bytes: 2048 << 20,
            replay_bytes: 384 << 20,
            object_store_bytes: 4 << 30,
            snapshot_scratch_bytes: 128 << 20,
            extent_cache_bytes: 64 << 20,
        },
        resources: FleetDockerResourcePolicy {
            placement: FleetTopologyPolicy {
                revision: 1,
                distinct_zones: false,
                distinct_regions: false,
                max_work: 1_000_000,
            },
            durable_overhead_bytes: 2176 * 1024 * 1024,
            resident: FleetResourceBounds {
                engine_slots: 1,
                durable_bytes: 64 * 1024 * 1024,
                memory_bytes: 8 * 1024 * 1024,
            },
            peak: FleetResourceBounds {
                engine_slots: 1,
                durable_bytes: 64 * 1024 * 1024,
                memory_bytes: 16 * 1024 * 1024,
            },
            reserve: FleetResourceBounds::default(),
        },
    }
}

fn bucket() -> Result<Bucket> {
    let store = Arc::new(object_store::memory::InMemory::new());
    Bucket::from_clients(
        store.clone(),
        store.clone(),
        Arc::new(NoListing),
        StorageBackend::S3,
        "managed-lab".into(),
        String::new(),
    )
}

fn namespace() -> Result<NamespaceConfig> {
    Ok(NamespaceConfig::new(
        ClusterId::new([1; 16])?,
        NamespaceId::new([2; 16])?,
        NamespaceMode::Raft,
        [3; 32],
    ))
}

#[tokio::test]
async fn pending_status_read_does_not_block_host_authorization() -> Result<()> {
    use cellar::raft::hosting::FleetCatalogError;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    let store = Arc::new(ThrottledStore::new(
        object_store::memory::InMemory::new(),
        ThrottleConfig::default(),
    ));
    let bucket = Bucket::from_clients(
        store.clone(),
        store.clone(),
        Arc::new(NoListing),
        StorageBackend::S3,
        "managed-lab".into(),
        String::new(),
    )?;
    let fleet = Managed::open(bucket, config(), namespace()?, "Counter", true).await?;
    let journal = tempfile::tempdir()?;
    fleet.bootstrap(journal.path()).await?;
    let cut = fleet.catalog.read(TIMEOUT).await?;
    // Suspend one status read inside object I/O. Keep its future alive so
    // that the observation turn stays occupied throughout authorization.
    store.config_mut(|config| config.wait_get_per_call = TIMEOUT);
    let mut slow = Box::pin(fleet.status_catalog.read(TIMEOUT));
    ensure!(futures_util::poll!(slow.as_mut()).is_pending());
    store.config_mut(|config| config.wait_get_per_call = Duration::ZERO);
    ensure!(matches!(
        fleet.status_catalog.read(TIMEOUT).await,
        Err(FleetCatalogError::Overloaded)
    ));
    let node = NodeId::new([1; 16])?;
    fleet.catalog.authorize_host(&cut, node, TIMEOUT).await?;
    drop(slow);
    ensure!(fleet.status_catalog.read(TIMEOUT).await?.revision() == cut.revision());
    fleet.domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn managed_bootstrap_reopens_exact_requests_without_activating_capacity() -> Result<()> {
    let bucket = bucket()?;
    let mut staged = config();
    staged.nodes = 6;
    ensure!(staged.initial_nodes() == 5);
    let first = Managed::open(
        bucket.clone(),
        staged.clone(),
        namespace()?,
        "Counter",
        true,
    )
    .await?;
    let journal = tempfile::tempdir()?;
    let before = first.bootstrap(journal.path()).await?;
    ensure!(before["revision"] == 8 && before["nodes"] == 6);
    first.domain.shutdown().await;
    let second = Managed::open(bucket, staged, namespace()?, "Counter", true).await?;
    ensure!(second.bootstrap(journal.path()).await? == before);
    let cut = second.catalog.read(TIMEOUT).await?;
    for index in 1..=6 {
        let auth = second
            .catalog
            .authorize_host(&cut, NodeId::new([index; 16])?, TIMEOUT)
            .await?;
        ensure!(
            auth.state() == FleetNodeState::Registered
                && !auth.eligibility().receive_replicas
                && auth.physical_host().bytes() == config().physical_host
        );
    }
    ensure!(second.namespace.config().image_storage == RaftImageStorage::Extents);
    ensure!(
        second
            .catalog
            .check_inventory(&cut, std::slice::from_ref(&second.directory), TIMEOUT)
            .await?
            .histories()
            == 0
    );
    second.domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn managed_bootstrap_refuses_missing_fleet_and_changed_physical_identity() -> Result<()> {
    let bucket = bucket()?;
    ensure!(
        Managed::open(bucket.clone(), config(), namespace()?, "Counter", false)
            .await
            .is_err()
    );
    let first = Managed::open(bucket.clone(), config(), namespace()?, "Counter", true).await?;
    let journal = tempfile::tempdir()?;
    first.bootstrap(journal.path()).await?;
    first.domain.shutdown().await;
    let mut changed = config();
    changed.physical_host = [91; 16];
    let second = Managed::open(bucket, changed, namespace()?, "Counter", true).await?;
    ensure!(second.bootstrap(journal.path()).await.is_err());
    ensure!(second.catalog.read(TIMEOUT).await?.revision() == 7);
    second.domain.shutdown().await;
    Ok(())
}

#[test]
fn managed_config_refuses_unbacked_image_reservations_and_unknown_commands() -> Result<()> {
    let mut input = config();
    input.validate()?;
    input.cells_per_group = 128;
    ensure!(input.validate().is_err());
    input = config();
    input.cells = 0;
    ensure!(input.validate().is_err());
    input = config();
    input.cells = 1000;
    ensure!(input.validate().is_err());
    input = config();
    input.durable_bytes = input.image_bytes * 8;
    ensure!(input.validate().is_err());
    input = config();
    input.resources.resident.durable_bytes = 1;
    ensure!(input.validate().is_err());
    input = config();
    input.resources.durable_overhead_bytes = input.replay_extent_bytes;
    ensure!(input.validate().is_err());
    input = config();
    input.extent_bytes = 512 << 20;
    ensure!(input.validate().is_err());
    input = config();
    input.storage.images_bytes = 64 << 20;
    ensure!(input.validate().is_err());
    input = config();
    input.storage.snapshot_scratch_bytes = input.storage.raft_bytes;
    ensure!(input.validate().is_err());
    input = config();
    input.replay_extent_bytes = u64::MAX;
    ensure!(input.validate().is_err());
    ensure!(serde_json::from_value::<Config>(json!({"unexpected":true})).is_err());
    ensure!(serde_json::from_value::<Command>(json!({"action":"RestartContainer"})).is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_configuration_opens_the_native_runtime_with_its_installed_bounds() -> Result<()> {
    use cellar::raft::verification::{RaftRuntime, ReplicaLog};
    let m = Managed::open(bucket()?, config(), namespace()?, "Counter", true).await?;
    let journal = tempfile::tempdir()?;
    m.bootstrap(journal.path()).await?;
    let root = tempfile::tempdir()?;
    let node = NodeId::new([1; 16])?;
    let disk = DiskLineage::new([11; 16])?;
    let process = ProcessGeneration::new([21; 16])?;
    let mut options = RaftCellsConfig {
        query_origins: vec![],
        command_origins: vec![],
        namespaces: vec![],
        groups: vec![],
        shared: crate::raft_limits::shared(&RaftHostOptions::default(), 2, 2)?,
        host: RaftHostOptions::default(),
        catalog: Managed::catalog_options(),
        peers: vec![RaftPeerNode {
            node,
            disk,
            process,
            label: "raft-node1".into(),
            server_name: "localhost".into(),
            control_address: "127.0.0.1:9100".parse()?,
            data_address: "127.0.0.1:9101".parse()?,
            query_address: "127.0.0.1:9102".parse()?,
        }],
        infrastructure: NodeRaftConfig {
            log: ReplicaLogOptions::new(
                root.path().join("log"),
                node,
                disk,
                process,
                LogOpenMode::Create,
            ),
            consensus: RaftRuntimeOptions::default(),
            transport: TransportOptions::default(),
        },
    };
    m.configure(&mut options, node).await?;
    ensure!(
        options.infrastructure.log.snapshot_scratch.max_bytes
            == config().storage.snapshot_scratch_bytes
    );
    // Mounted fresh filesystems exist before startup. Their empty directory is
    // valid for Create; retained contents must still refuse a fresh admission.
    std::fs::create_dir(&options.infrastructure.log.directory)?;
    let retained_options = options.infrastructure.log.clone();
    let log = m
        .domain
        .run(ReplicaLog::open(
            options.infrastructure.log,
            Arc::new(cellar_ltx::DirectFileSystem),
        ))
        .await??;
    let opened = m
        .domain
        .run(RaftRuntime::start_parked(
            log.clone(),
            options.infrastructure.consensus,
        ))
        .await?;
    if let Ok((runtime, _events)) = &opened {
        runtime.close().await?;
    }
    log.close().await?;
    ensure!(m
        .domain
        .run(ReplicaLog::open(
            retained_options,
            Arc::new(cellar_ltx::DirectFileSystem)
        ))
        .await?
        .is_err());
    m.domain.shutdown().await;
    opened?;
    Ok(())
}

#[test]
fn ec2_extension_keeps_the_original_five_node_placement() -> Result<()> {
    let mut input = config();
    input.nodes = 10;
    ensure!(input.validate().is_err());
    input.ec2 = Some(crate::ec2::Host {
        node: 10,
        start_balanced: false,
        ip: "10.0.1.10".parse()?,
        bucket: "cellar-scale-fixture".into(),
        zone: "us-west-2a".into(),
        cpu_millis: 1000,
        memory_bytes: 4 << 30,
        available_bytes: 8 << 30,
        used_memory_bytes: 512 << 20,
        evidence: [5; 32],
    });
    input.validate()?;
    ensure!(input.initial_nodes() == 5);
    let host = input.ec2.as_ref().unwrap();
    ensure!(host.region()? == "us-west-2");
    let mut east = host.clone();
    east.zone = "us-east-1a".into();
    ensure!(east.region()? == "us-east-1");
    east.zone = "us-east-1-invalid".into();
    ensure!(east.store().is_err());
    ensure!(host.peer(1, 10).is_err());
    ensure!(host.peer(10, 5).is_err());
    input.ec2.as_mut().unwrap().start_balanced = true;
    input.validate()?;
    let placement = input.placement()?;
    ensure!(placement.voters(9) == [10, 1, 2]);
    for node in 1..=10 {
        ensure!(placement.local_count(10, node)? == 3);
    }
    input.nodes = 11;
    ensure!(input.validate().is_err());
    Ok(())
}

#[test]
fn ec2_dense_counter_requires_backing_for_all_replica_images() -> Result<()> {
    let mut input = config();
    input.ec2 = Some(crate::ec2::Host {
        node: 1,
        start_balanced: false,
        ip: "10.0.0.1".parse()?,
        bucket: "cellar-scale-fixture".into(),
        zone: "us-west-2a".into(),
        cpu_millis: 1000,
        memory_bytes: 8 << 30,
        available_bytes: 210 << 30,
        used_memory_bytes: 512 << 20,
        evidence: [5; 32],
    });
    input.cells = 50_000;
    input.cells_per_group = 1_000;
    input.group_capacity = 41;
    input.image_bytes = 256 << 10;
    input.storage.metadata_bytes = 1 << 30;
    input.storage.raft_bytes = 4 << 30;
    input.storage.images_bytes = 190 << 30;
    input.storage.extent_cache_bytes = 512 << 20;
    input.storage.replay_bytes = 4 << 30;
    input.extent_bytes = 84 << 30;
    input.replay_extent_bytes = 3 << 30;
    input.durable_bytes = 178 << 30;
    input.resources.durable_overhead_bytes = 94 << 30;
    input.resources.resident.durable_bytes = 2 << 30;
    input.resources.peak.durable_bytes = 2 << 30;
    input.validate()?;
    let mut log = ReplicaLogOptions::new(
        "dense-log".into(),
        NodeId::new([1; 16])?,
        DiskLineage::new([11; 16])?,
        ProcessGeneration::new([21; 16])?,
        LogOpenMode::Create,
    );
    let original = log.cell_group_retention;
    config().configure_log(&mut log)?;
    ensure!(log.cell_group_retention.node == original.node);
    input.configure_log(&mut log)?;
    crate::raft_limits::retention(&mut log, 1024 << 20)?;
    let limits = log.cell_group_retention;
    ensure!(limits.progress_node == original.progress_node);
    ensure!(limits.group == original.group && limits.progress_group == original.progress_group);
    ensure!(limits.node.entries - limits.progress_node.entries >= 41 * 1000 * 3);
    ensure!(limits.node.bytes == 512 << 20 && log.max_cache_bytes > limits.node.bytes);
    crate::raft_limits::retention(&mut log, 128 << 20)?;
    ensure!(log.cell_group_retention.node.bytes == 128 << 20);
    let inventory = input.extent_options().inventory;
    ensure!(inventory.max_roots >= 41 * 1000 * 4 && inventory.max_objects >= 41 * 1000 * 4);
    // The collector reserves a manifest, root and object marks, file
    // lists and I/O buffers. Leave room for existing service leases.
    let marks =
        inventory.max_roots * 64 + inventory.max_objects.min(inventory.max_root_extents) * 128;
    ensure!(marks + (2 << 20) + (8 << 20) <= 64 << 20);
    for node in 1..=5 {
        ensure!(input.placement()?.local_count(50, node)? == 30);
    }
    let mut short = input.clone();
    short.ec2.as_mut().unwrap().available_bytes = 198 << 30;
    ensure!(short.validate().is_err());
    let mut short = input.clone();
    short.group_capacity = 29;
    ensure!(short.validate().is_err());
    let mut short = input.clone();
    short.extent_bytes = 79 << 30;
    ensure!(short.validate().is_err());
    input.ec2 = None;
    ensure!(input.validate().is_err());
    Ok(())
}

#[test]
fn managed_policy_stages_one_node_after_four_active() -> Result<()> {
    let mut input = config();
    ensure!(input.initial_nodes() == 5 && !input.staged());
    input.initial_active = Some(4);
    input.validate()?;
    ensure!(input.initial_nodes() == 4 && input.staged());
    ensure!(input.placement()?.voters(0) == [1, 2, 3]);
    let mut six = config();
    six.nodes = 6;
    ensure!(six.initial_nodes() == 5 && six.staged());
    six.initial_active = Some(5);
    six.validate()?;
    for (nodes, active) in [(5, 3), (5, 5), (6, 4), (4, 3)] {
        let mut invalid = config();
        invalid.nodes = nodes;
        invalid.initial_active = Some(active);
        ensure!(
            invalid.validate().is_err(),
            "accepted {nodes} nodes with {active} active"
        );
    }
    Ok(())
}
