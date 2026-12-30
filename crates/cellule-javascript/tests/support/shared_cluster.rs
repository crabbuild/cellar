// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A three-voter shared group for language cells, built on the public node
//! and Raft startup APIs as `examples/raft-counter` is. One process hosts the
//! three nodes by default, behind native ingress or an application-owned Axum
//! router. A process supervisor may instead start one voter on a retained
//! directory with an explicit peer list.
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::{
    CatalogOptions, CellGroupArchiveLimits, CellGroupArchiveTailLimits,
    CellGroupArchiveUploadLimits, CellGroupBirthSpec, CellGroupCheckpointLimits,
    CellGroupControllerLimits, CellGroupHostLimits, CellGroupNodeArchiveOptions,
    CellGroupNodeLimits, CellGroupPayloadLimits, CellGroupProvisionLimits, CellRange,
    CellSqlLimits, DirectoryLimits, InitialMember, LogOpenMode, ManifestLimits,
    NamespaceCommandOrigin, NamespaceQueryOrigin, NodeRaft, NodeRaftConfig, NodeRaftListeners,
    RaftCellsConfig, RaftCellsOperator, RaftCellsServices, RaftGroupAssignment, RaftGroupPlacement,
    RaftHostOptions, RaftNamespaceConfig, RaftNamespaceInitialization, RaftNamespaceProvisioning,
    RaftPeerNode, RaftRuntimeOptions, RaftTls, ReplicaLogOptions, RouteEpoch, TransportOptions,
    VersionKeys, VersionSigningKey,
};
use cellule::sdk::{consensus::*, *};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, task::JoinHandle};

pub const TIMEOUT: Duration = Duration::from_secs(20);

/// Every image form and durability minimum, in qualification order.
#[allow(dead_code)] // Each test target uses a subset of this harness.
pub const CONFIGURATIONS: [(RaftImageStorage, Durability); 4] = [
    (RaftImageStorage::Materialized, Durability::Quorum),
    (RaftImageStorage::Materialized, Durability::S3),
    (RaftImageStorage::Extents, Durability::Quorum),
    (RaftImageStorage::Extents, Durability::S3),
];

/// Run `name` in every configuration, reporting each on stderr, and fail with
/// the first failure once all have run.
#[allow(dead_code)]
pub fn qualify(
    name: &str,
    mut run: impl FnMut(RaftImageStorage, Durability) -> Result<()>,
) -> Result<()> {
    let mut failures = Vec::new();
    for (image, minimum) in CONFIGURATIONS {
        let label = format!("{name} image={image:?} minimum={minimum:?}");
        match run(image, minimum) {
            Ok(()) => eprintln!("{label}: PASS"),
            Err(error) => {
                eprintln!("{label}: FAILED: {error:?}");
                failures.push(error);
            }
        }
    }
    let count = failures.len();
    match failures.into_iter().next() {
        None => Ok(()),
        Some(error) => Err(error.context(format!("{count} of four {name} configurations failed"))),
    }
}

/// Public ingress: each node's native listener, or the same embedded ingress
/// mounted in an application-owned Axum router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)] // Each test target uses a subset of this harness.
pub enum Ingress {
    Native,
    Axum,
}

/// The shared class a scenario serves and how its voters host it.
pub struct Deployment {
    pub class: &'static str,
    pub binding: &'static str,
    /// Every voter admits one configuration, so they share these variables.
    pub vars: Vec<(String, String)>,
    pub image: RaftImageStorage,
    pub minimum: Durability,
    pub ingress: Ingress,
    /// An isolated object store, or `None` for a local development bucket.
    pub store: Option<Arc<dyn object_store::ObjectStore>>,
}

pub struct Cluster {
    pub nodes: Vec<Node>,
    pub urls: Vec<String>,
    pub cells: Vec<RaftCells>,
    /// Each remaining voter's member id; a stopped voter leaves every list.
    pub members: Vec<u64>,
    servers: Vec<Option<JoinHandle<std::io::Result<()>>>>,
    _root: Option<tempfile::TempDir>,
}

fn history() -> Result<GroupHistory> {
    history_at(0)
}

pub(super) fn history_at(slot: usize) -> Result<GroupHistory> {
    let slot = u8::try_from(slot)?;
    ensure!(slot <= 32, "too many fixture namespaces");
    Ok(GroupHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2 + slot; 16])?,
        group: GroupId::new([5 + slot; 16])?,
        incarnation: IncarnationId::new([4 + slot; 16])?,
    })
}

fn label(index: usize) -> String {
    format!("shared-{index}")
}

fn catalog() -> CatalogOptions {
    CatalogOptions {
        prefix: "shared-cells".into(),
        ..Default::default()
    }
}

fn namespace(
    deployment: &Deployment,
    class: &str,
    history: GroupHistory,
    schema: [u8; 32],
    peers: &[RaftPeerNode],
    initialize: bool,
) -> Result<RaftNamespaceConfig> {
    let mut config = NamespaceConfig::new(
        history.cluster,
        history.namespace,
        NamespaceMode::Raft,
        schema,
    );
    config.voters = VoterPolicy::ThreeVoters;
    config.minimum_durability = deployment.minimum;
    config.image_storage = deployment.image;
    let initialize = if initialize {
        let slot = history.namespace.bytes()[0] - 2;
        Some(RaftNamespaceInitialization {
            operation: ProposalId::new([11 + 2 * slot; 16])?,
            groups: vec![CellGroupBirthSpec {
                history,
                range: CellRange::all(),
                epoch: RouteEpoch::new(1)?,
                creation: ProposalId::new([12 + 2 * slot; 16])?,
                voters: peers
                    .iter()
                    .enumerate()
                    .map(|(i, peer)| {
                        Ok(InitialMember {
                            node: peer.node,
                            member: MemberId::new(i as u64 + 1)?,
                        })
                    })
                    .collect::<Result<_>>()?,
                learners: vec![],
            }],
        })
    } else {
        None
    };
    Ok(RaftNamespaceConfig {
        namespace: config,
        class: class.into(),
        initialize,
    })
}

fn tls() -> Result<RaftTls> {
    Ok(RaftTls::new(
        vec![
            include_bytes!("../../../cellule/transport/tcp/fixtures/ca.der")
                .to_vec()
                .into(),
        ],
        vec![
            include_bytes!("../../../cellule/transport/tcp/fixtures/server.der")
                .to_vec()
                .into(),
        ],
        rustls::pki_types::PrivatePkcs8KeyDer::from(
            include_bytes!("../../../cellule/transport/tcp/fixtures/key.der").to_vec(),
        )
        .into(),
    )?)
}

fn limits(groups: usize, kv: bool) -> CellGroupNodeLimits {
    CellGroupNodeLimits {
        // Match the native KV fixture's wire and decode-copy admission profile.
        payloads: kv.then_some(CellGroupPayloadLimits {
            max_retained_bytes: 600 * 1024 * 1024,
            max_payload_bytes: 64 * 1024 * 1024 + 4096,
            ..Default::default()
        }),
        namespaces: CellGroupHostLimits {
            max_namespaces: groups,
            // Each registration reserves its dispatcher and directory capacity.
            namespace_bytes: groups * 32 * 1024 * 1024,
        },
        controller: CellGroupControllerLimits {
            max_groups: groups,
            max_parallel_apply: 1,
            retry_interval_ms: 5,
            max_commands: 8,
            max_command_bytes: 1024 * 1024,
            max_callbacks: 2,
            checkpoints: None,
        },
        sql: CellSqlLimits {
            workers: 2,
            queue_per_worker: 4,
            max_pending_cells: 8,
            group_pending_cells: 8,
            node_bytes: 512 * 1024 * 1024,
            group_bytes: 256 * 1024 * 1024,
        },
        provisioning: CellGroupProvisionLimits {
            max_preparations: 1,
            max_preparation_bytes: 512 * 1024 * 1024,
            max_parallel_preparations: 1,
            max_waiters: 2,
            peer_revision: 1,
        },
        directory: DirectoryLimits {
            max_groups: 1,
            ..Default::default()
        },
        dispatch: CellDispatchLimits {
            max_cached_routes: 32,
            route_cache_bytes: 256 * 1024,
            max_invocations: 8,
            retained_bytes: 4 * 1024 * 1024,
            max_input_bytes: 64 * 1024,
        },
        manifest: ManifestLimits {
            max_cells: 64,
            max_depth: 16,
        },
        entries: Default::default(),
        manifest_pages: 1024,
        manifest_bytes: 16 * 1024 * 1024,
        retained_roots: 16,
        max_effect_rows: 100,
        checkpoints: Some(CellGroupCheckpointLimits {
            max_sources: groups,
            max_retained_bytes: 32 * 1024 * 1024,
            max_cells: 64,
            max_transfer_bytes: 256 * 1024 * 1024,
            max_chunk_bytes: 64 * 1024,
        }),
        archive: Some(CellGroupNodeArchiveOptions {
            io: CellGroupArchiveLimits {
                background_interval_ms: 100,
                ..Default::default()
            },
            uploads: CellGroupArchiveUploadLimits::default(),
            tails: CellGroupArchiveTailLimits::default(),
        }),
    }
}

async fn provision(
    store: Arc<dyn object_store::ObjectStore>,
    config: RaftNamespaceConfig,
    history: GroupHistory,
    directory: DirectoryLimits,
) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = async {
        let setup = RaftNamespaceProvisioning::open(
            &domain,
            store,
            catalog(),
            config,
            directory,
            CellGroupArchiveLimits::default(),
        )
        .await?;
        setup
            .prepare_archive(&domain, history)
            .await?
            .commit(&domain)
            .await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    domain.shutdown().await;
    result
}

/// Serve `prepared` through an Axum router that mounts its embedded ingress.
async fn start_axum(
    prepared: super::native::Prepared,
) -> Result<(Node, JoinHandle<std::io::Result<()>>)> {
    let services = prepared.services;
    let listener = services.listener;
    let (node, ingress) = Node::start_external(
        prepared.config,
        ExternalNodeServices {
            wall_clock: services.wall_clock,
            http_client: services.http_client,
            host_executor: services.host_executor,
            core_executor: services.core_executor,
            public_address: listener.local_addr()?,
            ingress_capacity: 16,
            internal_listener: services.internal_listener,
            peer_http: services.peer_http,
            peer_auth: services.peer_auth,
            probe_signer: services.probe_signer,
            fleet: services.fleet,
            containers: services.containers,
            metrics: services.metrics,
        },
        prepared.graph,
        prepared.applications,
    )
    .await?;
    let router =
        axum::Router::new().fallback_service(cellule_axum::CelluleService::new(ingress.clone()));
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                while !ingress.is_closed() {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
    });
    Ok((node, server))
}

/// Start three nodes serving `application`, provision the namespace with the
/// class's admitted schema digest and start one shared group across them.
#[allow(dead_code)] // Binding scenarios call start_with_bindings directly.
pub async fn start(application: Arc<dyn Application>, deployment: Deployment) -> Result<Cluster> {
    start_with_bindings(application, deployment, &[], |_| {}).await
}

/// Provision each configured binding service in its own shared RF3 group.
/// `configure` declares the services in the deployment, including any schedule.
pub async fn start_with_bindings(
    application: Arc<dyn Application>,
    deployment: Deployment,
    binding_classes: &[&str],
    configure: impl Fn(&mut cellule::fleet::LoadedDeployment),
) -> Result<Cluster> {
    start_configured(application, deployment, binding_classes, |prepared| {
        configure(&mut prepared.graph.primary);
        Ok(())
    })
    .await
}

/// Start the shared cluster with additional cohosted applications.
pub async fn start_configured(
    application: Arc<dyn Application>,
    deployment: Deployment,
    binding_classes: &[&str],
    configure: impl Fn(&mut super::native::Prepared) -> Result<()>,
) -> Result<Cluster> {
    start_selected(application, deployment, binding_classes, configure, None).await
}

/// A single process in the independent voter drill. All three voters change
/// process generations together on restart, keeping their original disks.
pub(super) struct Voter {
    pub slot: usize,
    pub ports: [[u16; 3]; 3],
    pub root: std::path::PathBuf,
    pub resume: bool,
    pub operation_ms: u64,
    pub background_ms: Option<u64>,
}

#[allow(dead_code)]
pub(super) async fn start_voter(
    application: Arc<dyn Application>,
    deployment: Deployment,
    voter: Voter,
) -> Result<Cluster> {
    ensure!(voter.slot < 3 && voter.ports.iter().flatten().all(|port| *port != 0));
    ensure!(
        deployment.store.is_some(),
        "independent voters require shared storage"
    );
    let operation_ms = voter.operation_ms;
    ensure!((super::native::OPERATION_DEADLINE_MS..=20_000).contains(&operation_ms));
    start_selected(
        application,
        deployment,
        &[],
        |prepared| {
            prepared.config.actor.core.operation_deadline_ms = Some(operation_ms);
            Ok(())
        },
        Some(voter),
    )
    .await
}

async fn start_selected(
    application: Arc<dyn Application>,
    deployment: Deployment,
    binding_classes: &[&str],
    configure: impl Fn(&mut super::native::Prepared) -> Result<()>,
    voter: Option<Voter>,
) -> Result<Cluster> {
    let classes: Vec<_> = std::iter::once(deployment.class)
        .chain(binding_classes.iter().copied())
        .collect();
    let groups = classes.len();
    let mut shared = limits(groups, classes.contains(&cellule::deploy::KV_CLASS));
    if let Some(voter) = &voter {
        // This process serves exactly one group. As in the native managed
        // fixture, it may reserve the full node budget. Two foreground RPCs
        // and two callbacks can each charge four 16 MiB buffers plus metadata.
        ensure!(groups == 1);
        shared.sql.group_bytes = shared.sql.node_bytes;
        if let Some(interval) = voter.background_ms {
            // Only quiet turns use this cadence. New S3 waiters still wake
            // immediately and retain their original command deadlines.
            shared
                .archive
                .as_mut()
                .context("archive limits")?
                .io
                .background_interval_ms = interval;
        }
    }
    let temporary = voter.is_none().then(tempfile::tempdir).transpose()?;
    let root = voter
        .as_ref()
        .map(|v| v.root.as_path())
        .or_else(|| temporary.as_ref().map(|dir| dir.path()))
        .context("voter directory")?;
    let slots = voter.as_ref().map_or(0..3, |v| v.slot..v.slot + 1);
    let resume = voter.as_ref().is_some_and(|v| v.resume);
    let mut nodes = Vec::new();
    let mut urls = Vec::new();
    let mut servers = Vec::new();
    for index in slots.clone() {
        let mut prepared = super::native::prepare_named(
            &root.join(label(index)),
            application.clone(),
            &label(index),
            vec![deployment.class.into()],
            vec![(deployment.binding.into(), deployment.class.into())],
        )
        .await?;
        // Shared commands answer after their durability proof.
        prepared.config.runtime.handler_budget = TIMEOUT;
        prepared.graph.primary.options.vars = deployment.vars.clone();
        configure(&mut prepared)?;
        urls.push(prepared.url.clone());
        let (node, server) = match deployment.ingress {
            Ingress::Native => (
                Node::start(
                    prepared.config,
                    prepared.services,
                    prepared.graph,
                    prepared.applications,
                )
                .await?,
                None,
            ),
            Ingress::Axum => {
                let (node, server) = start_axum(prepared).await?;
                (node, Some(server))
            }
        };
        nodes.push(node);
        servers.push(server);
    }
    let mut peers = Vec::new();
    let mut listeners = Vec::new();
    for index in 0..3u8 {
        let ports = voter
            .as_ref()
            .map_or([0; 3], |v| v.ports[usize::from(index)]);
        let mut addresses = ports.map(|port| std::net::SocketAddr::from(([127, 0, 0, 1], port)));
        if slots.contains(&usize::from(index)) {
            let control = TcpListener::bind(addresses[0]).await?;
            let data = TcpListener::bind(addresses[1]).await?;
            let query = TcpListener::bind(addresses[2]).await?;
            addresses = [
                control.local_addr()?,
                data.local_addr()?,
                query.local_addr()?,
            ];
            listeners.push(NodeRaftListeners {
                control,
                data,
                query,
            });
        }
        peers.push(RaftPeerNode {
            node: NodeId::new([index + 1; 16])?,
            disk: DiskLineage::new([index + 10; 16])?,
            process: ProcessGeneration::new([index + if resume { 30 } else { 20 }; 16])?,
            label: label(usize::from(index)),
            server_name: "localhost".into(),
            control_address: addresses[0],
            data_address: addresses[1],
            query_address: addresses[2],
        });
    }
    let store = match &deployment.store {
        Some(store) => store.clone(),
        None => cellule::bucket::Bucket::open_dev(&root.join("catalog.sqlite"))?.raft_store(),
    };
    let mut bindings = Vec::with_capacity(groups);
    for (slot, class) in classes.into_iter().enumerate() {
        let history = history_at(slot)?;
        // Node startup admitted the deployment and bound its class digest.
        let schema = application.resolve_raft_class(class)?.schema_digest();
        // The supervisor starts slot zero first and waits for provisioning
        // before admitting any peers. Resume must never create a fresh group.
        if !resume && slots.contains(&0) {
            let config = namespace(&deployment, class, history, schema, &peers, true)?;
            provision(store.clone(), config, history, shared.directory).await?;
        }
        bindings.push((class, history, schema));
    }
    let mut cells = Vec::new();
    for (local, (index, listeners)) in slots.clone().zip(listeners).enumerate() {
        let peer = &peers[index];
        let mut log = ReplicaLogOptions::new(
            nodes[local].info().data_dir.join("raft"),
            peer.node,
            peer.disk,
            peer.process,
            if resume {
                LogOpenMode::Resume
            } else {
                LogOpenMode::Create
            },
        );
        log.max_groups = groups;
        let mut host = RaftHostOptions {
            max_groups: groups,
            max_input_bytes: 64 * 1024,
            ..Default::default()
        };
        if deployment.image == RaftImageStorage::Extents {
            host.extents = Some(Default::default());
        }
        let command_origins: Vec<_> = bindings
            .iter()
            .flat_map(|(_, history, _)| {
                peers
                    .iter()
                    .filter(|other| other.node != peer.node)
                    .map(move |other| NamespaceCommandOrigin {
                        cluster: history.cluster,
                        namespace: history.namespace,
                        revision: 1,
                        peer: other.clone(),
                    })
            })
            .collect();
        // Binding reads may reach a different group's leader. Give the test's
        // exact voter processes independent read grants for those namespaces.
        let query_origins = if binding_classes.is_empty() {
            vec![]
        } else {
            command_origins
                .iter()
                .map(|origin| NamespaceQueryOrigin {
                    cluster: origin.cluster,
                    namespace: origin.namespace,
                    revision: origin.revision,
                    peer: origin.peer.clone(),
                })
                .collect()
        };
        let config = RaftCellsConfig {
            infrastructure: NodeRaftConfig {
                log,
                consensus: RaftRuntimeOptions {
                    tick_interval_ms: Some(50),
                    max_groups: groups,
                    ..Default::default()
                },
                transport: TransportOptions::default(),
            },
            catalog: catalog(),
            namespaces: bindings
                .iter()
                .map(|(class, history, schema)| {
                    namespace(&deployment, class, *history, *schema, &peers, false)
                })
                .collect::<Result<_>>()?,
            groups: bindings
                .iter()
                .map(|(_, history, _)| RaftGroupAssignment {
                    history: *history,
                    placement: RaftGroupPlacement::Replica,
                })
                .collect(),
            // Native ingress on any node submits commands to the leader.
            command_origins,
            peers: peers.clone(),
            query_origins,
            host,
            shared,
        };
        let services = RaftCellsServices {
            recovery: None,
            listeners,
            tls: tls()?,
            store: store.clone(),
            application: application.clone(),
            versions: VersionKeys::new(
                VersionSigningKey::new([29; 32], u64::MAX)?,
                vec![],
                Duration::from_secs(86_400),
            )?,
        };
        cells.push(
            NodeRaft::new(&nodes[local])
                .start_raft_cells(config, services)
                .await
                .with_context(|| format!("start shared group on {}", label(index)))?,
        );
    }
    Ok(Cluster {
        nodes,
        urls,
        cells,
        members: slots.map(|index| index as u64 + 1).collect(),
        servers,
        _root: temporary,
    })
}

impl Cluster {
    /// The index of the voter that leads the ready group.
    pub async fn leader(&self) -> Result<usize> {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            for (index, cells) in self.cells.iter().enumerate() {
                let status = RaftCellsOperator::new(cells)
                    .group(history()?)?
                    .status()
                    .await?;
                if status.ready && status.leader == Some(self.members[index]) {
                    return Ok(index);
                }
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "the shared group elected no ready leader"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The current index of the voter with member id `member`.
    #[allow(dead_code)]
    pub fn index(&self, member: u64) -> Result<usize> {
        self.members
            .iter()
            .position(|candidate| *candidate == member)
            .context("the voter was stopped")
    }

    /// Hand leadership to the voter at `target` and wait until it leads.
    pub async fn transfer(&self, target: usize) -> Result<()> {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            let from = self.leader().await?;
            if from == target {
                return Ok(());
            }
            // Admission is not election; observe the group afterwards.
            let _ = RaftCellsOperator::new(&self.cells[from])
                .group(history()?)?
                .transfer_leader(MemberId::new(self.members[target])?)
                .await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            ensure!(
                tokio::time::Instant::now() < deadline,
                "leadership did not move to member {}",
                self.members[target]
            );
        }
    }

    /// Hand leadership to the next voter; returns its index.
    #[allow(dead_code)]
    pub async fn move_leader(&self) -> Result<usize> {
        let target = (self.leader().await? + 1) % self.nodes.len();
        self.transfer(target).await?;
        Ok(target)
    }

    /// Stop the voter at `index`. Its node, its ingress and every transport it
    /// owns end; the remaining two voters keep the group's quorum.
    #[allow(dead_code)]
    pub async fn stop(&mut self, index: usize) -> Result<()> {
        let node = self.nodes.remove(index);
        let cells = self.cells.remove(index);
        let server = self.servers.remove(index);
        self.urls.remove(index);
        self.members.remove(index);
        let outcome = node.shutdown(ShutdownMode::Preserve).await?;
        ensure!(
            matches!(outcome, NodeOutcome::Stopped(_)),
            "voter shutdown: {outcome:?}"
        );
        closed(RaftCellsOperator::new(&cells).close().await?)?;
        join(server).await
    }

    /// Join every node, ingress and group owner, reporting any incomplete closure.
    pub async fn close(self) -> Result<()> {
        let mut failures = Vec::new();
        for node in self.nodes {
            match node.shutdown(ShutdownMode::Preserve).await {
                Ok(NodeOutcome::Stopped(_)) => (),
                Ok(other) => failures.push(format!("node shutdown outcome: {other:?}")),
                Err(error) => failures.push(format!("node shutdown: {error:#}")),
            }
        }
        for cells in self.cells {
            let result = match RaftCellsOperator::new(&cells).close().await {
                Ok(report) => closed(report),
                Err(error) => Err(error.into()),
            };
            if let Err(error) = result {
                failures.push(format!("shared group close: {error:#}"));
            }
        }
        for server in self.servers {
            if let Err(error) = join(server).await {
                failures.push(format!("Axum ingress: {error:#}"));
            }
        }
        ensure!(failures.is_empty(), "incomplete shutdown: {failures:?}");
        Ok(())
    }
}

fn closed(report: RaftCloseReport) -> Result<()> {
    ensure!(
        report.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers
            && report.groups.iter().all(|group| !group.failed),
        "shared group closed with unresolved producers or failed groups"
    );
    Ok(())
}

/// An Axum ingress stops once its node closes the embedded ingress.
async fn join(server: Option<JoinHandle<std::io::Result<()>>>) -> Result<()> {
    let Some(server) = server else {
        return Ok(());
    };
    Ok(tokio::time::timeout(TIMEOUT, server)
        .await
        .context("Axum ingress did not stop with its node")???)
}
