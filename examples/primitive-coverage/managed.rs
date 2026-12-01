// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Fleet-managed namespaces. `provision` declares both namespaces and the three
//! nodes. The first voter then admits each node's capacity and creates each
//! namespace's first group through the fleet control API, which is the API the
//! operator CLI reaches through the management server. Every voter then starts
//! both first groups and grants its peers their namespace origins.
use crate::configuration::{id, limits, Config, Namespace, STARTUP, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{
    consensus::{verification::cell_groups::RangeDirectory, *},
    fleet_operations::*,
    Application, ExecutionDomain, NativeRaftCells, NativeRaftNode, NodeRaftConfig,
    NodeRaftListeners,
};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Instant};

const GIB: u64 = 1024 * 1024 * 1024;

fn request(id: u8, operation: u8, revision: u64) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: [id; 16],
        operation: [operation; 16],
        principal: "primitive-coverage-operator".into(),
        expected_revision: revision,
    }
}

fn hex16(byte: u8) -> String {
    hex::encode([byte; 16])
}

/// Each namespace at the runner's image form and durability minimum, bound to
/// this fleet and to the application's compiled class.
fn namespaces(
    config: &Config,
    fleet: &FleetCatalog,
    application: &dyn Application,
) -> Result<Vec<RaftNamespaceRegistration>> {
    Namespace::ALL
        .into_iter()
        .map(|namespace| {
            let class = application.resolve_raft_class(namespace.class())?;
            Ok(RaftNamespaceRegistration {
                namespace: fleet
                    .bind_namespace(config.namespace(namespace.id()?, class.schema_digest())?)?,
                class: namespace.class().into(),
            })
        })
        .collect()
}

/// The voters share one machine on the development platform and one Docker
/// engine on the lab, so replicas are separated by node, not physical host.
fn physical_host() -> Result<IncarnationId> {
    let digest = Sha256::digest(b"cellar-primitive-coverage/shared-host");
    Ok(IncarnationId::new(digest[..16].try_into()?)?)
}

/// Declare the fleet, both namespaces and the three nodes. Runs once, before
/// any voter starts.
pub async fn provision(config: &Config, application: Arc<dyn Application>) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let fleet = config.fleet(&domain)?;
            fleet
                .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, STARTUP)
                .await?;
            let adapter = Catalog::new(config.store()?, config.catalog())?;
            let mut declarations = Vec::new();
            for (index, namespace) in (0u8..).zip(Namespace::ALL) {
                let class = application.resolve_raft_class(namespace.class())?;
                let revision = fleet.read(TIMEOUT).await?.revision();
                declarations.push(
                    fleet
                        .provision_managed_namespace(
                            &request(10 + index, 70 + index, revision),
                            &adapter,
                            config.namespace(namespace.id()?, class.schema_digest())?,
                            &class,
                            DirectoryLimits::default(),
                            STARTUP,
                        )
                        .await?,
                );
            }
            let capability = RaftManagedHostOptions::capability_digest(&declarations)?;
            for (index, voter) in (0u8..).zip(&config.voters) {
                let snapshot = fleet.read(TIMEOUT).await?;
                fleet
                    .register_node(
                        &snapshot,
                        &request(20 + index, 80 + index, snapshot.revision()),
                        &FleetNodeSpec {
                            node: NodeId::new(id(&voter.node)?)?,
                            disk: DiskLineage::new(id(&voter.disk)?)?,
                            physical_host: physical_host()?,
                            label: voter.label.clone(),
                            server_name: "localhost".into(),
                            capability_digest: capability,
                            storage_instance: None,
                        },
                        STARTUP,
                    )
                    .await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

/// Host resources for one managed voter. Groups are discovered, not listed.
/// The bound declarations are returned for the startup that follows.
pub async fn prepare(
    config: Arc<Config>,
    domain: Arc<ExecutionDomain>,
    native: NativeRaftNode,
) -> Result<(NativeRaftCells, Vec<RaftNamespaceRegistration>)> {
    let fleet = config.fleet(&domain)?;
    let declarations = namespaces(&config, &fleet, native.application.as_ref())?;
    let mut peer = config.peer(config.slot)?;
    peer.label = native.node;
    let snapshot = fleet.read(TIMEOUT).await?;
    let authorization = fleet
        .authorize_host(&snapshot, peer.node, TIMEOUT)
        .await
        .context("authorize this registered node")?;
    let listeners = NodeRaftListeners {
        control: tokio::net::TcpListener::bind(peer.control_address).await?,
        data: tokio::net::TcpListener::bind(peer.data_address).await?,
        query: tokio::net::TcpListener::bind(peer.query_address).await?,
    };
    let shared = limits();
    let mut log = ReplicaLogOptions::new(
        native.data_dir.join("raft"),
        peer.node,
        peer.disk,
        peer.process,
        LogOpenMode::Create,
    );
    log.max_groups = shared.controller.max_groups;
    let mut host = RaftHostOptions {
        max_groups: shared.controller.max_groups,
        max_input_bytes: shared.dispatch.max_input_bytes,
        node_directory: Some(RaftNodeDirectoryOptions::default()),
        managed: Some(RaftManagedHostOptions {
            authorization,
            namespaces: declarations.clone(),
        }),
        ..Default::default()
    };
    if config.image_storage()? == RaftImageStorage::Extents {
        host.extents = Some(Default::default());
    }
    let bytes_per_group = host.images.max_bytes;
    host.node_profile = Some(RaftNodeProfile {
        pool: "primitive-coverage".into(),
        region: "local".into(),
        zone: format!("slot-{}", config.slot),
        group_capacity: u32::try_from(host.max_groups)?,
        byte_capacity: bytes_per_group
            .checked_mul(u64::try_from(declarations.len())?)
            .context("placement capacity overflow")?,
        bytes_per_group,
        leader_capacity: u32::try_from(host.max_groups)?,
        draining: false,
    });
    let cells = NativeRaftCells {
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
            namespaces: declarations
                .iter()
                .map(|declaration| RaftNamespaceConfig {
                    namespace: declaration.namespace.clone(),
                    class: declaration.class.clone(),
                    initialize: None,
                })
                .collect(),
            groups: vec![],
            peers: vec![peer],
            query_origins: vec![],
            command_origins: vec![],
            host,
            shared,
        },
        listeners,
        tls: config.tls()?,
        store: config.store()?,
        versions: config.versions()?,
    };
    Ok((cells, declarations))
}

async fn inspect(service: &RaftCells, node: NodeId, revision: u64) -> Result<RaftHostObservation> {
    let deadline = Instant::now() + STARTUP;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        ensure!(
            !remaining.is_zero(),
            "node {node:?} was not observable at fleet revision {revision}"
        );
        if let Ok(observed) = service
            .inspect_peer_node(node, revision, remaining.min(TIMEOUT))
            .await
        {
            return Ok(observed.view);
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// An operator's capacity assertion. On the development platform nothing
/// enforces these budgets, so its runs are never primitive evidence.
fn attestation(observed: &RaftHostObservation) -> Result<FleetCapacityAttestation> {
    Ok(FleetCapacityAttestation {
        boot: observed.fleet_boot.clone().context("capacity boot")?,
        profile_revision: 1,
        profile_digest: fleet_capacity_profile_digest(&observed.node.profile)?,
        cpu_millis: 1000,
        memory_bytes: 3 * GIB,
        durable_bytes: observed.node.profile.byte_capacity.max(GIB),
        engine_slots: observed.node.profile.group_capacity.max(2),
        memory_swap_disabled: true,
        used_memory_bytes: 64 * 1024 * 1024,
        used_durable_bytes: 1024 * 1024,
        evidence_digest: Sha256::digest(b"cellar-primitive-coverage/declared-capacity").into(),
        evidence_reference: "declared-only/primitive-coverage-voter".into(),
    })
}

/// Admit every node's capacity, then reserve, publish and archive each
/// namespace's first group on all three voters.
async fn first_groups(
    config: &Config,
    domain: &ExecutionDomain,
    service: &RaftCells,
    declarations: &[RaftNamespaceRegistration],
) -> Result<()> {
    let fleet = config.fleet(domain)?;
    // `RaftFleetConnection` cannot name a namespace's durability minimum, so
    // `RaftFleetControl::connect` refuses an S3-minimum namespace. Open the
    // declared namespaces, which carry their minimum, as the operator fixture
    // does.
    let adapter = Catalog::new(config.store()?, config.catalog())?;
    let mut directories = Vec::new();
    for declaration in declarations {
        let selected = domain
            .run(adapter.existing_namespace(declaration.namespace.clone()))
            .await??;
        directories.push(RangeDirectory::new(selected, DirectoryLimits::default())?);
    }
    let control = RaftFleetControl::new(domain, fleet.clone(), directories)
        .context("open the fleet control")?
        .with_node_observer(service.clone());
    let catalog = control.catalog_id().to_owned();
    let principal = config.principal();
    // Each cold boot roots itself and advances the fleet revision. Observe
    // every voter before the first capacity CAS, as the operator does.
    let cut = fleet.read(TIMEOUT).await?.revision();
    for index in 0..config.voters.len() {
        inspect(service, config.node(index)?, cut).await?;
    }
    for (index, _) in (0u8..).zip(&config.voters) {
        let node = config.node(usize::from(index))?;
        for (offset, activate) in [(0, false), (1, true)] {
            let revision = fleet.read(TIMEOUT).await?.revision();
            let observed = inspect(service, node, revision).await?;
            ensure!(
                observed.node.groups == 0,
                "capacity must observe an empty voter"
            );
            let request = RaftFleetNodeCapacity {
                catalog_id: catalog.clone(),
                request_id: hex16(30 + 2 * index + offset),
                expected_revision: revision,
                attestation: attestation(&observed)?,
            };
            let node = hex::encode(node.bytes());
            if activate {
                control
                    .activate_node(principal, &node, request, STARTUP)
                    .await
                    .with_context(|| format!("activate node {index} at revision {revision}"))?;
            } else {
                control
                    .qualify_node(principal, &node, request, STARTUP)
                    .await
                    .with_context(|| format!("qualify node {index} at revision {revision}"))?;
            }
        }
    }
    for (index, namespace) in (0u8..).zip(Namespace::ALL) {
        let namespace_id = hex::encode(namespace.id()?.bytes());
        let standby = control.first_group_standby(&namespace_id, STARTUP).await?;
        let group = namespace.group()?;
        let tag = 40 + 10 * index;
        let plan = RaftFleetFirstGroupPlan {
            catalog_id: catalog.clone(),
            namespace_id: namespace_id.clone(),
            standby: standby.standby,
            request_id: hex16(tag),
            operation_id: hex16(tag + 1),
            expected_revision: fleet.read(TIMEOUT).await?.revision(),
            publication_id: hex16(tag + 2),
            group_id: hex::encode(group.group.bytes()),
            incarnation_id: hex::encode(group.incarnation.bytes()),
            creation_id: hex16(tag + 3),
            voters: [0u8, 1, 2].map(|member| RaftFleetFirstGroupVoter {
                node_id: config.voters[usize::from(member)].node.clone(),
                member_id: u64::from(member) + 1,
            }),
        };
        control
            .reserve_first_group(principal, &namespace_id, &plan, STARTUP)
            .await
            .with_context(|| format!("reserve the {} first group", namespace.name()))?;
        let publication = RaftFleetFirstGroupMutation {
            plan: plan.clone(),
            request_id: hex16(tag + 4),
            expected_revision: plan.expected_revision + 1,
        };
        control
            .publish_first_group(principal, &namespace_id, &publication, STARTUP)
            .await
            .with_context(|| format!("publish the {} first group", namespace.name()))?;
        let archive = RaftFleetFirstGroupMutation {
            plan: plan.clone(),
            request_id: hex16(tag + 5),
            expected_revision: plan.expected_revision + 2,
        };
        control
            .initialize_first_group_archive(principal, &namespace_id, &archive, STARTUP)
            .await
            .with_context(|| format!("archive the {} first group", namespace.name()))?;
    }
    Ok(())
}

/// Start both first groups on this voter, then grant each peer its explicit
/// namespace origins after observing that peer's current boot.
pub async fn start(
    config: &Config,
    domain: &ExecutionDomain,
    service: &RaftCells,
    declarations: &[RaftNamespaceRegistration],
) -> Result<()> {
    if config.slot == 0 {
        first_groups(config, domain, service, declarations).await?;
    }
    let cluster = crate::configuration::cluster()?;
    for namespace in Namespace::ALL {
        let started = service
            .start_managed_namespace_first_group(cluster, namespace.id()?, STARTUP)
            .await
            .with_context(|| format!("start the {} first group", namespace.name()))?;
        ensure!(
            started == namespace.group()?,
            "managed namespace {} started another group",
            namespace.name()
        );
    }
    let revision = config.fleet(domain)?.read(TIMEOUT).await?.revision();
    for peer in (0..3).filter(|peer| *peer != config.slot) {
        let node = config.node(peer)?;
        inspect(service, node, revision).await?;
        for namespace in Namespace::ALL {
            service.grant_managed_query_origin(cluster, namespace.id()?, node, 1)?;
            service.grant_managed_command_origin(cluster, namespace.id()?, node, 1)?;
        }
    }
    Ok(())
}
