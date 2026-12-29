// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Statically configured namespaces. `provision` publishes each namespace's
//! single all-range group and initializes its archive once. Every voter then
//! opens the same retained layout, with its peers and their namespace origins
//! listed explicitly in its configuration.
use crate::configuration::{limits, Config, Namespace};
use anyhow::{ensure, Result};
use cellule::raft::hosting::{
    CellGroupArchiveLimits, NamespaceCommandOrigin, NamespaceQueryOrigin, NativeRaftCells,
    NativeRaftNode, NodeRaftConfig, NodeRaftListeners, RaftCellsConfig, RaftGroupAssignment,
    RaftGroupPlacement, RaftHostOptions, RaftNamespaceConfig, RaftNamespaceInitialization,
    RaftNamespaceProvisioning, RaftRuntimeOptions, ReplicaLogOptions, TransportOptions,
};
use cellule::sdk::{consensus::*, Application, ExecutionDomain};
use std::{io::Write as _, path::Path, sync::Arc};

fn namespace(
    config: &Config,
    application: &dyn Application,
    namespace: Namespace,
    class_name: &str,
    initialize: bool,
) -> Result<RaftNamespaceConfig> {
    let class = if class_name == namespace.class() {
        namespace.definition(application)?
    } else {
        application.resolve_raft_class(class_name)?
    };
    Ok(RaftNamespaceConfig {
        namespace: config.namespace(namespace.id()?, class.schema_digest())?,
        class: class_name.into(),
        initialize: initialize
            .then(|| -> Result<_> {
                Ok(RaftNamespaceInitialization {
                    operation: ProposalId::new(match namespace {
                        Namespace::Probe => [10; 16],
                        Namespace::Sql | Namespace::Kv => [11; 16],
                        Namespace::Queue | Namespace::GuestQueue => [12; 16],
                        Namespace::DeadLetter => [13; 16],
                        Namespace::Events => [14; 16],
                        Namespace::EventCatalog => [15; 16],
                    })?,
                    groups: vec![namespace.birth(config)?],
                })
            })
            .transpose()?,
    })
}

/// Publish both namespaces and initialize each group's archive. The one-use
/// archive intents are synced under `directory` before they commit.
pub async fn provision(
    config: &Config,
    application: Arc<dyn Application>,
    directory: &Path,
) -> Result<()> {
    let declarations = config
        .target
        .namespaces()
        .iter()
        .copied()
        .map(|namespace| (namespace, namespace.class()))
        .collect::<Vec<_>>();
    provision_namespaces(config, application, directory, &declarations).await
}

/// Publish the explicit namespace and class declarations of an unmanaged voter.
pub async fn provision_namespaces(
    config: &Config,
    application: Arc<dyn Application>,
    directory: &Path,
    declarations: &[(Namespace, &str)],
) -> Result<()> {
    ensure!(
        directory.is_absolute(),
        "provisioning needs an absolute private directory"
    );
    std::fs::create_dir_all(directory)?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = async {
        for &(selected, class) in declarations {
            let setup = RaftNamespaceProvisioning::open(
                &domain,
                config.store()?,
                config.catalog(),
                namespace(config, application.as_ref(), selected, class, true)?,
                limits(config.target).directory,
                CellGroupArchiveLimits::default(),
            )
            .await?;
            let initialization = setup.prepare_archive(&domain, selected.group()?).await?;
            let intent = directory.join(format!("{}-archive.intent", selected.name()));
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&intent)?;
            file.write_all(initialization.encoded_intent())?;
            file.sync_all()?;
            std::fs::File::open(directory)?.sync_all()?;
            initialization.commit(&domain).await?;
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    domain.shutdown().await;
    result
}

/// Host resources for one statically configured voter.
pub async fn prepare(config: Arc<Config>, native: NativeRaftNode) -> Result<NativeRaftCells> {
    let declarations = config
        .target
        .namespaces()
        .iter()
        .copied()
        .map(|namespace| (namespace, namespace.class()))
        .collect::<Vec<_>>();
    prepare_namespaces(config, native, &declarations).await
}

/// Open the provisioned namespaces with the same class manifest used at birth.
pub async fn prepare_namespaces(
    config: Arc<Config>,
    native: NativeRaftNode,
    declarations: &[(Namespace, &str)],
) -> Result<NativeRaftCells> {
    let mut peers = (0..config.voters.len())
        .map(|index| config.peer(index))
        .collect::<Result<Vec<_>>>()?;
    let replacing = config.voters.len() == 4;
    // The replacement fixture opts into the node directory. Every retained
    // boot must fence the previous process while keeping node and disk IDs.
    if replacing && native.data_dir.join("raft").exists() {
        let generation = cellule::machine::random_process_generation();
        let bytes = generation
            .get(..32)
            .ok_or_else(|| anyhow::anyhow!("invalid process generation"))?;
        peers[config.slot].process = ProcessGeneration::new(crate::configuration::id(bytes)?)?;
    }
    peers[config.slot].label = native.node;
    let local = peers[config.slot].clone();
    let listeners = NodeRaftListeners {
        control: tokio::net::TcpListener::bind(local.control_address).await?,
        data: tokio::net::TcpListener::bind(local.data_address).await?,
        query: tokio::net::TcpListener::bind(local.query_address).await?,
    };
    let shared = crate::managed::node_limits(&config);
    let mut log = ReplicaLogOptions::new(
        native.data_dir.join("raft"),
        local.node,
        local.disk,
        local.process,
        crate::configuration::log_mode(&native.data_dir),
    );
    log.max_groups = shared.controller.max_groups;
    if config.queue_archive {
        // Make physical segment rotation observable on a three-job workload.
        log.target_file_bytes = 4096;
        log.purge_threshold_bytes = 8192;
    }
    let mut host = RaftHostOptions {
        max_groups: shared.controller.max_groups,
        max_input_bytes: shared.dispatch.max_input_bytes,
        effects: crate::configuration::effects(config.target),
        ..Default::default()
    };
    if config.image_storage()? == RaftImageStorage::Extents {
        host.extents = Some(Default::default());
    }
    if replacing {
        use cellule::raft::hosting::{RaftNodeDirectoryOptions, RaftNodeProfile};
        let capacity = u32::try_from(host.max_groups)?;
        let bytes = host.images.max_bytes;
        host.node_profile = Some(RaftNodeProfile {
            pool: "primitive-coverage".into(),
            region: "local".into(),
            zone: format!("slot-{}", config.slot),
            group_capacity: capacity,
            leader_capacity: capacity,
            bytes_per_group: bytes,
            draining: false,
            byte_capacity: bytes
                .checked_mul(u64::from(capacity))
                .ok_or_else(|| anyhow::anyhow!("placement capacity overflow"))?,
        });
        host.node_directory = Some(RaftNodeDirectoryOptions {
            poll_ms: 100,
            timeout_ms: 5000,
            batch_nodes: 4,
        });
    }
    let cluster = crate::configuration::cluster()?;
    let remote: Vec<_> = peers
        .iter()
        .filter(|peer| peer.node != local.node)
        .cloned()
        .collect();
    let mut namespaces = Vec::new();
    let mut groups = Vec::new();
    let mut query_origins = Vec::new();
    let mut command_origins = Vec::new();
    for &(selected, class) in declarations {
        namespaces.push(namespace(
            &config,
            native.application.as_ref(),
            selected,
            class,
            false,
        )?);
        groups.push(RaftGroupAssignment {
            history: config.history(selected)?,
            placement: if config.is_standby() && !native.data_dir.join("raft").exists() {
                RaftGroupPlacement::QueryRouter
            } else {
                RaftGroupPlacement::Replica
            },
        });
        for peer in &remote {
            query_origins.push(NamespaceQueryOrigin {
                cluster,
                namespace: selected.id()?,
                revision: 1,
                peer: peer.clone(),
            });
            command_origins.push(NamespaceCommandOrigin {
                cluster,
                namespace: selected.id()?,
                revision: 1,
                peer: peer.clone(),
            });
        }
    }
    Ok(NativeRaftCells {
        config: RaftCellsConfig {
            infrastructure: NodeRaftConfig {
                log,
                consensus: RaftRuntimeOptions {
                    tick_interval_ms: Some(25),
                    max_groups: shared.controller.max_groups,
                    ..Default::default()
                },
                transport: TransportOptions::default(),
            },
            catalog: config.catalog(),
            namespaces,
            groups,
            peers,
            query_origins,
            command_origins,
            host,
            shared,
        },
        listeners,
        tls: config.tls()?,
        store: config.store()?,
        versions: config.versions()?,
    })
}
