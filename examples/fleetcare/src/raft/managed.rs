// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fleet-managed namespaces: provisioning, per-boot host preparation,
//! capacity attestation, first-group startup and the operator console.
use super::configuration::{
    id, limits, Config, FLEET, INITIAL_VOTERS, PROVISIONING, STARTUP, TIMEOUT,
};
use super::Namespace;
use anyhow::{ensure, Context as _, Result};
use cellule::fleet::management::*;
use cellule::raft::hosting::*;
use cellule::sdk::{consensus::*, Application, ExecutionDomain};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Instant};

const GIB: u64 = 1024 * 1024 * 1024;
const PRINCIPAL: &str = "fleetcare-operator";

fn request(id: u8, operation: u8, revision: u64) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: [id; 16],
        operation: [operation; 16],
        principal: PRINCIPAL.into(),
        expected_revision: revision,
    }
}

/// The voters share one Docker engine, so replicas are separated by node.
fn physical_host() -> Result<IncarnationId> {
    let digest = Sha256::digest(b"fleetcare/raft/v1/shared-host");
    Ok(IncarnationId::new(digest[..16].try_into()?)?)
}

/// Every namespace bound to this fleet and to the application's class.
fn namespaces(
    config: &Config,
    fleet: &FleetCatalog,
    application: &dyn Application,
) -> Result<Vec<RaftNamespaceRegistration>> {
    Namespace::ALL
        .into_iter()
        .map(|namespace| {
            let class = application.resolve_raft_class(&namespace.class())?;
            Ok(RaftNamespaceRegistration {
                namespace: fleet
                    .bind_namespace(config.namespace(namespace.id()?, class.schema_digest())?)?,
                class: namespace.class(),
            })
        })
        .collect()
}

/// Declare the fleet, every namespace and the three voters. Runs once,
/// before any voter starts; `application` has admitted the deployment.
pub async fn provision(config: &Config, application: Arc<dyn Application>) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let fleet = config.fleet(&domain)?;
            fleet
                .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, STARTUP)
                .await?;
            let adapter = Catalog::new(config.store()?, config.catalog())?;
            let mut registered = Vec::new();
            for (index, namespace) in (0u8..).zip(Namespace::ALL) {
                let class = application.resolve_raft_class(&namespace.class())?;
                let revision = fleet.read(TIMEOUT).await?.revision();
                registered.push(
                    fleet
                        .provision_managed_namespace(
                            &request(10 + index, 70 + index, revision),
                            &adapter,
                            config.namespace(namespace.id()?, class.schema_digest())?,
                            &class,
                            super::configuration::directory(),
                            STARTUP,
                        )
                        .await
                        .with_context(|| format!("provision the {} namespace", namespace.name()))?,
                );
            }
            let capability = RaftManagedHostOptions::capability_digest(&registered)?;
            for (index, voter) in (0u8..).zip(&config.voters) {
                let snapshot = fleet.read(TIMEOUT).await?;
                fleet
                    .register_node(
                        &snapshot,
                        &request(30 + index, 90 + index, snapshot.revision()),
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
pub async fn prepare(
    config: Arc<Config>,
    domain: Arc<ExecutionDomain>,
    native: NativeRaftNode,
) -> Result<(NativeRaftCells, Vec<RaftNamespaceRegistration>)> {
    // Blob bindings and the console's object browser read the same bucket.
    domain
        .services()
        .configure_blob_store(config.node_bucket()?)
        .await
        .context("install the Blob provider")?;
    let fleet = config.fleet(&domain)?;
    let declarations = namespaces(&config, &fleet, native.application.as_ref())?;
    // A retained restart keeps its registered node and disk and publishes a
    // fresh process generation. Discovery fences the previous boot.
    let generation = cellule::machine::random_process_generation();
    let generation = generation
        .get(..32)
        .context("16-byte Raft process generation")?;
    let mut peer = config.peer(config.slot, ProcessGeneration::new(id(generation)?)?)?;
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
    let mut shared = limits()?;
    if let Some(pages) = config.manifest_pages {
        shared.manifest_pages = pages;
    }
    let mut log = ReplicaLogOptions::new(
        native.data_dir.join("raft"),
        peer.node,
        peer.disk,
        peer.process,
        super::configuration::log_mode(&native.data_dir),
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
        // Work-order events leave their books through the durable work scheduler.
        effects: Some(RaftEffectOptions::default()),
        ..Default::default()
    };
    // Every live cell pins its current image generation on each replica, and
    // each in-flight command stages another; the default 64 cannot hold even
    // the smoke manifest.
    host.images.max_generations = 4096;
    let bytes_per_group = host.images.max_bytes;
    host.node_profile = Some(RaftNodeProfile {
        pool: "fleetcare".into(),
        region: "local".into(),
        zone: format!("slot-{}", config.slot),
        group_capacity: u32::try_from(host.max_groups)?,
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
        cellule::asyncrt::sleep(std::time::Duration::from_millis(25)).await;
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

/// The fleet operator API and bundled console on this voter. This running
/// node is the observer that capacity admission and replica views need;
/// `application` is the manifest declared for the compiled application.
pub async fn console(
    config: &Config,
    console: &super::configuration::Console,
    domain: &Arc<ExecutionDomain>,
    service: &RaftCells,
    declarations: &[RaftNamespaceRegistration],
    application: cellule::protocol::Manifest,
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
    std::fs::create_dir_all(&console.state)?;
    let grants = vec![
        Permission::MetadataRead,
        Permission::DataRead,
        Permission::DataWrite,
        Permission::Operate,
        Permission::Configure,
        Permission::FleetTopology,
        Permission::FleetCancel,
        Permission::FleetRegister,
        Permission::FleetCapacity,
        Permission::FleetEvacuate,
        Permission::FleetRemove,
        Permission::FleetStop,
        Permission::FleetMaintenance,
    ];
    cellule_admin::router(Console {
        domain: domain.clone(),
        fleets: BTreeMap::from([(
            FLEET.to_owned(),
            Fleet {
                info: FleetInfo {
                    id: FLEET.into(),
                    name: "FleetCare (quorum)".into(),
                    environment: "fleetcare-quorum".into(),
                },
                client: FleetClient::new(config.node_bucket()?, false)
                    .with_raft_fleet(control)
                    .with_declared_applications(vec![application])?,
            },
        )]),
        principals: vec![Principal::new(
            PRINCIPAL.into(),
            &config.token()?,
            BTreeMap::from([(FLEET.to_owned(), grants)]),
        )?],
        audit: AuditStore::open(&console.state.join("audit.sqlite"))?,
        assets: console.assets.clone(),
        origins: console.origins.clone(),
    })
}

/// Start every first group, then grant each peer its namespace origins after
/// observing its boot, so peers forward binding calls to the leader.
pub async fn start(config: &Config, domain: &ExecutionDomain, service: &RaftCells) -> Result<()> {
    let deadline = Instant::now() + PROVISIONING;
    for namespace in Namespace::ALL {
        let history = namespace.group()?;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                !remaining.is_zero(),
                "startup expired before the {} first group",
                namespace.name()
            );
            match RaftCellsOperator::new(service)
                .start_managed_first_group(history, remaining.min(STARTUP))
                .await
            {
                Ok(()) => break,
                Err(error) if retry_group_start(&error) => {
                    // Reattach only the same catalog-authorized history after
                    // an unconfirmed result; each attempt revalidates it.
                    cellule::asyncrt::sleep(std::time::Duration::from_millis(250)).await;
                }
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("start the {} first group", namespace.name()))
                }
            }
        }
    }
    let revision = config.fleet(domain)?.read(TIMEOUT).await?.revision();
    let cluster = super::configuration::cluster()?;
    for peer in (0..INITIAL_VOTERS).filter(|peer| *peer != config.slot) {
        let node = config.node(peer)?;
        inspect(service, node, revision).await?;
        for namespace in Namespace::ALL {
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
    }
    Ok(())
}

/// The first group may not exist yet: the operator creates it after every
/// voter has started. Other refusals are permanent.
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
