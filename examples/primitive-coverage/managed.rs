// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fleet-managed namespaces. `provision` declares both namespaces and the
//! configured nodes. One voter serves the fleet operator API, through which the runner's
//! compiled CLI admits each node's capacity and creates each namespace's first
//! group. Every voter then starts both first groups and grants its peers their
//! namespace origins.
use crate::configuration::{
    id, limits, Admin, Config, Namespace, FLEET, FORWARDED_CAPACITY_CLASS, INITIAL_VOTERS,
    PROVISIONING, STARTUP, TIMEOUT,
};
use anyhow::{ensure, Context as _, Result};
use cellule::fleet::management::RaftFleetControl;
use cellule::raft::hosting::{
    fleet_capacity_profile_digest, Catalog, CatalogError, CellGroupControllerError,
    CellGroupStartupError, DirectoryLimits, FleetCapacityAttestation, FleetCatalog,
    FleetCatalogError, FleetNodeSpec, FleetReplicaSeparation, FleetRequestIdentity,
    NativeRaftCells, NativeRaftNode, NodeRaftConfig, NodeRaftListeners, RaftCellsConfig,
    RaftCellsOperator, RaftHostObservation, RaftHostOptions, RaftManagedHostOptions,
    RaftNamespaceConfig, RaftNamespaceRegistration, RaftNodeDirectoryOptions, RaftNodeProfile,
    RaftRuntimeOptions, ReplicaLogOptions, RuntimeError, TransportOptions,
};
use cellule::sdk::{consensus::*, Application, ExecutionDomain};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Instant};

const GIB: u64 = 1024 * 1024 * 1024;

fn request(id: u8, operation: u8, revision: u64) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: [id; 16],
        operation: [operation; 16],
        principal: "primitive-coverage-operator".into(),
        expected_revision: revision,
    }
}

/// Each namespace at the runner's image form and durability minimum, bound to
/// this fleet and to the application's compiled class.
fn namespaces(
    config: &Config,
    fleet: &FleetCatalog,
    application: &dyn Application,
    declarations: &[(Namespace, &str)],
) -> Result<Vec<RaftNamespaceRegistration>> {
    declarations
        .iter()
        .map(|&(namespace, class_name)| {
            let class = namespace_definition(application, namespace, class_name)?;
            Ok(RaftNamespaceRegistration {
                namespace: fleet
                    .bind_namespace(config.namespace(namespace.id()?, class.schema_digest())?)?,
                class: class_name.into(),
            })
        })
        .collect()
}

fn namespace_definition(
    application: &dyn Application,
    namespace: Namespace,
    class: &str,
) -> Result<Arc<RaftClass>> {
    if class == namespace.class() {
        namespace.definition(application)
    } else {
        Ok(application.resolve_raft_class(class)?)
    }
}

fn default_declarations(config: &Config) -> Vec<(Namespace, &'static str)> {
    config
        .target
        .namespaces()
        .iter()
        .map(|&namespace| {
            let class = if config.binding_capacity_forwarded && namespace == Namespace::Sql {
                FORWARDED_CAPACITY_CLASS
            } else {
                namespace.class()
            };
            (namespace, class)
        })
        .collect()
}

/// The voters share one machine on the development platform and one Docker
/// engine on the lab, so replicas are separated by node, not physical host.
fn physical_host() -> Result<IncarnationId> {
    let digest = Sha256::digest(b"cellule-primitive-coverage/shared-host");
    Ok(IncarnationId::new(digest[..16].try_into()?)?)
}

/// Declare the fleet, both namespaces and the configured nodes. Runs once, before
/// any voter starts.
pub async fn provision(config: &Config, application: Arc<dyn Application>) -> Result<()> {
    provision_namespaces(config, application, &default_declarations(config)).await
}

/// Declare the explicit classes used by this application.
pub async fn provision_namespaces(
    config: &Config,
    application: Arc<dyn Application>,
    declarations: &[(Namespace, &str)],
) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let fleet = config.fleet(&domain)?;
            fleet
                .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, STARTUP)
                .await?;
            let adapter = Catalog::new(config.store()?, config.catalog())?;
            let mut registered = Vec::new();
            for (index, &(namespace, class_name)) in (0u8..).zip(declarations) {
                let class = namespace_definition(application.as_ref(), namespace, class_name)?;
                let revision = fleet.read(TIMEOUT).await?.revision();
                registered.push(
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
            let capability = RaftManagedHostOptions::capability_digest(&registered)?;
            let additional = config
                .queue_disaster
                .as_ref()
                .map(|d| d.additional.as_slice())
                .unwrap_or_default();
            for (index, voter) in (0u8..).zip(config.voters.iter().chain(additional)) {
                let snapshot = fleet.read(TIMEOUT).await?;
                fleet
                    .register_node(
                        &snapshot,
                        &request(20 + index, 80 + index, snapshot.revision()),
                        &FleetNodeSpec {
                            node: NodeId::new(id(&voter.node)?)?,
                            disk: DiskLineage::new(id(&voter.disk)?)?,
                            physical_host: match &config.queue_disaster {
                                Some(setup) => {
                                    let hosts = setup
                                        .hosts
                                        .as_ref()
                                        .context("missing recovery engine identities")?;
                                    ensure!(hosts[0] != hosts[1], "recovery engine reused");
                                    IncarnationId::new(id(
                                        &hosts[usize::from(index >= INITIAL_VOTERS as u8)]
                                    )?)?
                                }
                                None => physical_host()?,
                            },
                            label: voter.label.clone(),
                            server_name: "localhost".into(),
                            capability_digest: capability,
                            storage_instance: None,
                        },
                        STARTUP,
                    )
                    .await?;
            }
            if config.queue_disaster.is_some() {
                let inventory =
                    crate::managed_disaster::describe(config, &domain, &registered).await?;
                let file = config
                    .token
                    .parent()
                    .context("deployment")?
                    .join("inventory.json");
                domain
                    .blocking(move || std::fs::write(file, inventory.to_string()))?
                    .await??;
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
    let declarations = default_declarations(&config);
    prepare_namespaces(config, domain, native, &declarations).await
}

/// Open the managed host with the same class declarations used by provisioning.
pub async fn prepare_namespaces(
    config: Arc<Config>,
    domain: Arc<ExecutionDomain>,
    native: NativeRaftNode,
    declarations: &[(Namespace, &str)],
) -> Result<(NativeRaftCells, Vec<RaftNamespaceRegistration>)> {
    let fleet = config.fleet(&domain)?;
    let declarations = namespaces(&config, &fleet, native.application.as_ref(), declarations)?;
    let mut peer = config.peer(config.slot)?;
    peer.label = native.node;
    // A retained restart keeps its registered node and disk, and publishes a
    // fresh process generation. Discovery fences the previous boot.
    let generation = cellule::machine::random_process_generation();
    let generation = generation
        .get(..32)
        .context("16-byte Raft process generation")?;
    peer.process = ProcessGeneration::new(id(generation)?)?;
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
    let shared = node_limits(&config);
    let mut log = ReplicaLogOptions::new(
        native.data_dir.join("raft"),
        peer.node,
        peer.disk,
        peer.process,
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
        node_directory: Some(RaftNodeDirectoryOptions::default()),
        managed: Some(RaftManagedHostOptions {
            authorization,
            namespaces: declarations.clone(),
        }),
        effects: crate::configuration::effects(config.target),
        ..Default::default()
    };
    if config.binding_capacity {
        host.execution.max_image_bytes = crate::configuration::BINDING_IMAGE_BYTES;
        host.execution.max_retained_receipts = crate::configuration::BINDING_RECEIPTS;
        host.execution.max_client_identities = crate::configuration::BINDING_CLIENTS;
    }
    if config.image_storage()? == RaftImageStorage::Extents {
        host.extents = Some(Default::default());
    }
    let bytes_per_group = host.images.max_bytes;
    host.node_profile = Some(RaftNodeProfile {
        pool: "primitive-coverage".into(),
        region: "local".into(),
        zone: format!("slot-{}", config.slot),
        group_capacity: u32::try_from(host.max_groups)?,
        // Sealing reserves the children while their parents still occupy disk.
        byte_capacity: bytes_per_group
            .checked_mul(u64::try_from(host.max_groups)?)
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

pub fn node_limits(config: &Config) -> cellule::raft::hosting::CellGroupNodeLimits {
    let mut shared = limits(config.target);
    if config.queue_movement {
        // Two children can coexist with their sealed parents until retirement.
        shared.controller.max_groups += 3;
        shared.directory.max_groups = 4;
        if let Some(checkpoints) = &mut shared.checkpoints {
            checkpoints.max_sources += 3;
        }
    }
    shared
}

async fn inspect(service: &RaftCells, node: NodeId, revision: u64) -> Result<RaftHostObservation> {
    let deadline = Instant::now() + STARTUP;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        ensure!(
            !remaining.is_zero(),
            "node {node:?} was not observable at fleet revision {revision}"
        );
        if let Ok(observed) = RaftCellsOperator::new(service)
            .inspect_peer_node(node, revision, remaining.min(TIMEOUT))
            .await
        {
            return Ok(observed.view);
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// The deployment authority's limits for one voter, and the evidence that
/// names how it verified them. The runner supplies these.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityRequest {
    revision: u64,
    cpu_millis: u32,
    memory_bytes: u64,
    memory_swap_disabled: bool,
    used_memory_bytes: u64,
    used_durable_bytes: u64,
    evidence_sha256: String,
    evidence_reference: String,
}

/// This voter's capacity attestation. The voter supplies only its observed
/// boot and placement profile; the limits and evidence are the runner's.
pub async fn attestation(
    service: &RaftCells,
    node: NodeId,
    request: CapacityRequest,
) -> Result<FleetCapacityAttestation> {
    let observed = inspect(service, node, request.revision).await?;
    let profile = &observed.node.profile;
    let mut evidence_digest = [0; 32];
    hex::decode_to_slice(&request.evidence_sha256, &mut evidence_digest)
        .context("capacity evidence digest")?;
    Ok(FleetCapacityAttestation {
        boot: observed.fleet_boot.clone().context("capacity boot")?,
        profile_revision: 1,
        profile_digest: fleet_capacity_profile_digest(profile)?,
        cpu_millis: request.cpu_millis,
        memory_bytes: request.memory_bytes,
        durable_bytes: profile.byte_capacity.max(GIB),
        engine_slots: profile.group_capacity.max(2),
        memory_swap_disabled: request.memory_swap_disabled,
        used_memory_bytes: request.used_memory_bytes,
        used_durable_bytes: request.used_durable_bytes,
        evidence_digest,
        evidence_reference: request.evidence_reference,
    })
}

/// The fleet operator API on this voter. The management server's
/// existing-root connection names each namespace's durability minimum, and
/// this running node is the observer that capacity admission needs. The
/// compiled CLI admits each node's capacity and creates the first groups.
pub async fn operator(
    config: &Config,
    admin: &Admin,
    domain: &Arc<ExecutionDomain>,
    service: &RaftCells,
    declarations: &[RaftNamespaceRegistration],
) -> Result<axum::Router> {
    use cellule_admin::{AuditStore, Console, Fleet, FleetInfo, Permission, Principal};
    let bucket = config.bucket()?;
    let control = RaftFleetControl::connect(
        domain,
        bucket.clone(),
        config.connection(declarations)?,
        STARTUP,
    )
    .await
    .context("connect the operator API to the fleet")?
    .with_node_observer(service.clone());
    std::fs::create_dir_all(&admin.state)?;
    let grants = vec![
        Permission::MetadataRead,
        Permission::FleetRegister,
        Permission::FleetCapacity,
        Permission::FleetTopology,
    ];
    let token = config.token()?;
    let router = cellule_admin::router(Console {
        domain: domain.clone(),
        fleets: BTreeMap::from([(
            FLEET.to_owned(),
            Fleet {
                info: FleetInfo {
                    id: FLEET.into(),
                    name: FLEET.into(),
                    environment: "primitive-coverage".into(),
                },
                client: cellule::fleet::management::FleetClient::new(bucket, false)
                    .with_raft_fleet(control),
            },
        )]),
        principals: vec![Principal::new(
            config.principal().into(),
            &token,
            BTreeMap::from([(FLEET.to_owned(), grants)]),
        )?],
        audit: AuditStore::open(&admin.state.join("audit.sqlite"))?,
        assets: admin.state.join("assets"),
        origins: vec![],
    })?;
    Ok(router)
}

/// Start the first groups on the initial voters. Every host grants its
/// configured peers explicit namespace origins after observing their boots.
pub async fn start(config: &Config, domain: &ExecutionDomain, service: &RaftCells) -> Result<()> {
    // The standby roots a host boot without starting an initial replica.
    // Joining either group requires its own fleet membership authorization.
    if !config.is_standby() && !config.restored() {
        start_first_groups(config, service).await?;
    }
    // Origin grants are host policy, independent of group membership. The
    // standby must install them on each boot so the surviving voters can
    // forward ordinary binding calls if it becomes their new leader.
    let revision = config.fleet(domain)?.read(TIMEOUT).await?.revision();
    for peer in (0..INITIAL_VOTERS).filter(|peer| *peer != config.slot) {
        grant_origins(
            service,
            config.node(peer)?,
            revision,
            config.target.namespaces(),
        )
        .await?;
    }
    Ok(())
}

pub async fn grant_origins(
    service: &RaftCells,
    node: NodeId,
    revision: u64,
    namespaces: &[Namespace],
) -> Result<()> {
    inspect(service, node, revision).await?;
    let cluster = crate::configuration::cluster()?;
    for &namespace in namespaces {
        RaftCellsOperator::new(service).grant_managed_query_origin(
            cluster,
            namespace.id()?,
            node,
            1,
        )?;
        RaftCellsOperator::new(service).grant_managed_command_origin(
            cluster,
            namespace.id()?,
            node,
            1,
        )?;
    }
    Ok(())
}

async fn start_first_groups(config: &Config, service: &RaftCells) -> Result<()> {
    let deadline = Instant::now() + PROVISIONING;
    for &namespace in config.target.namespaces() {
        let history = namespace.group()?;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                !remaining.is_zero(),
                "startup expired before {} first group",
                namespace.name()
            );
            match RaftCellsOperator::new(service)
                .start_managed_first_group(history, remaining.min(STARTUP))
                .await
            {
                Ok(()) => break,
                Err(error) if retry_group_start(&error) && Instant::now() < deadline => {
                    // Reattach only the same catalog-authorized history after
                    // an unconfirmed result. The API revalidates its birth,
                    // local attachment and fresh quorum on every attempt.
                    let pause = std::time::Duration::from_millis(25);
                    tokio::time::sleep(
                        pause.min(deadline.saturating_duration_since(Instant::now())),
                    )
                    .await;
                }
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("start the {} first group", namespace.name()))
                }
            }
        }
    }
    Ok(())
}

fn retry_group_start(error: &CellGroupStartupError) -> bool {
    match error {
        CellGroupStartupError::Refused(cause) | CellGroupStartupError::Unconfirmed(cause) => {
            match cause {
                CellGroupControllerError::Runtime(
                    RuntimeError::DeadlineExceeded | RuntimeError::Overloaded,
                ) => true,
                CellGroupControllerError::Catalog(cause) => match cause.as_ref() {
                    CatalogError::Unconfirmed => true,
                    CatalogError::FleetAuthority(cause) => matches!(
                        cause.as_ref(),
                        FleetCatalogError::Unconfirmed | FleetCatalogError::Overloaded
                    ),
                    _ => false,
                },
                _ => false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_history_retry_is_limited_to_transient_startup_outcomes() {
        let catalog = |error| CellGroupControllerError::Catalog(Arc::new(error));
        let fleet = |error| catalog(CatalogError::FleetAuthority(Box::new(error)));
        assert!(retry_group_start(&CellGroupStartupError::Refused(
            RuntimeError::DeadlineExceeded.into()
        )));
        assert!(retry_group_start(&CellGroupStartupError::Unconfirmed(
            fleet(FleetCatalogError::Unconfirmed)
        )));
        assert!(!retry_group_start(&CellGroupStartupError::Unconfirmed(
            catalog(CatalogError::Fenced)
        )));
        assert!(!retry_group_start(&CellGroupStartupError::Unconfirmed(
            fleet(FleetCatalogError::Conflict)
        )));
        assert!(!retry_group_start(&CellGroupStartupError::Unconfirmed(
            RuntimeError::GroupQuarantined.into()
        )));
    }
}
