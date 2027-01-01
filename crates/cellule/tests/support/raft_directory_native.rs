// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared advertised endpoints and process fences across two physical groups.
use super::{public_node, store};
use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::{
    CatalogOptions, CellGroupBirthSpec, CellGroupCheckpointLimits, CellGroupControlError,
    CellGroupControllerError, CellGroupNodeLimits, CellGroupStartupError, CellRange, InitialMember,
    InspectionError, JoiningMember, LearnerActivation, LogOpenMode, NamespaceQueryOrigin, NodeRaft,
    NodeRaftConfig, NodeRaftListeners, RaftCellsConfig, RaftCellsOperator, RaftCellsServices,
    RaftGroupAssignment, RaftGroupPlacement, RaftHostOptions, RaftInspectionScanOptions,
    RaftManagedHostOptions, RaftNamespaceConfig, RaftNamespaceInitialization,
    RaftNodeDirectoryOptions, RaftNodeProfile, RaftPeerNode, RaftPeerNodeObservation,
    RaftRuntimeOptions, RaftTls, RepairPhase, RepairPlan, ReplicaLogOptions, RouteEpoch,
    RuntimeError, TransportOptions, UnmanagedReplacementPreflight, VersionKeys, VersionSigningKey,
};
use cellule::raft::verification::{cell_groups::CellGroupCheckpointError, TransportError};
use cellule::sdk::{consensus::*, *};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

#[path = "raft_directory_managed.rs"]
mod managed;
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use managed::Managed;
#[path = "raft_peer_inspection_native.rs"]
mod inspection;

const TIMEOUT: Duration = Duration::from_secs(5);
const PREFIX: &str = "directory/native";
const GROUPS: usize = 2;
const VOTERS: usize = 3;

struct Cluster {
    managed: Option<Managed>,
    targeted: bool,
    roots: Vec<tempfile::TempDir>,
    nodes: Vec<Option<Node>>,
    services: Vec<Option<RaftCells>>,
    peers: Vec<RaftPeerNode>,
    applications: Vec<Arc<dyn Application>>,
    namespaces: Vec<NamespaceConfig>,
    births: Vec<CellGroupBirthSpec>,
    store: Arc<store::Store>,
    calls: Vec<Arc<AtomicUsize>>,
}

fn catalog_options() -> CatalogOptions {
    CatalogOptions {
        prefix: PREFIX.into(),
        ..Default::default()
    }
}

fn limits() -> CellGroupNodeLimits {
    let mut limits = public_node::limits();
    limits.namespaces.max_namespaces = GROUPS;
    limits
}

fn counter(calls: Arc<AtomicUsize>) -> Result<RaftClass> {
    Ok(RaftClass::new("Counter", 1, [21; 32])?
        .initializer([24; 32], |_, sql| {
            sql.execute_batch(
                "CREATE TABLE counter(value INTEGER NOT NULL); INSERT INTO counter VALUES(0)",
            )?;
            Ok(())
        })?
        .command("Increment", [22; 32], move |context, input| {
            calls.fetch_add(1, Ordering::SeqCst);
            let delta = i64::from_be_bytes(input.try_into()?);
            context
                .sql()
                .execute("UPDATE counter SET value=value+?1", [delta])?;
            let value: i64 = context
                .sql()
                .query_row("SELECT value FROM counter", [], |row| row.get(0))?;
            Ok(value.to_be_bytes().to_vec())
        })?
        .query("Get", [23; 32], |context, _| {
            let value: i64 =
                context.query_row("SELECT value FROM counter", [], |row| row.get(0))?;
            Ok(value.to_be_bytes().to_vec())
        })?)
}

async fn listeners() -> Result<NodeRaftListeners> {
    Ok(NodeRaftListeners {
        control: tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        data: tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        query: tokio::net::TcpListener::bind("127.0.0.1:0").await?,
    })
}

fn tls() -> Result<RaftTls> {
    Ok(RaftTls::new(
        vec![include_bytes!("../../transport/tcp/fixtures/ca.der")
            .to_vec()
            .into()],
        vec![include_bytes!("../../transport/tcp/fixtures/server.der")
            .to_vec()
            .into()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(
            include_bytes!("../../transport/tcp/fixtures/key.der").to_vec(),
        )
        .into(),
    )?)
}

impl Cluster {
    async fn start() -> Result<Self> {
        Self::open(false).await
    }

    async fn open(managed: bool) -> Result<Self> {
        Self::open_with_standby(managed, managed).await
    }

    async fn open_with_standby(managed: bool, standby: bool) -> Result<Self> {
        Self::open_with_directory(managed, standby, false).await
    }

    async fn open_with_directory(managed: bool, standby: bool, targeted: bool) -> Result<Self> {
        let count = VOTERS + usize::from(standby);
        let calls: Vec<_> = (0..count).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        let definitions = calls
            .iter()
            .map(|calls| counter(calls.clone()))
            .collect::<Result<Vec<_>>>()?;
        let cluster_id = ClusterId::new([1; 16])?;
        let namespaces = (0..GROUPS)
            .map(|index| {
                Ok(NamespaceConfig::new(
                    cluster_id,
                    NamespaceId::new([2 + index as u8; 16])?,
                    NamespaceMode::Raft,
                    definitions[0].schema_digest(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let births = namespaces
            .iter()
            .enumerate()
            .map(|(index, namespace)| {
                Ok(CellGroupBirthSpec {
                    history: GroupHistory {
                        cluster: namespace.cluster,
                        namespace: namespace.namespace,
                        group: GroupId::new([50 + index as u8; 16])?,
                        incarnation: IncarnationId::new([3; 16])?,
                    },
                    range: CellRange::all(),
                    epoch: RouteEpoch::new(1)?,
                    creation: ProposalId::new([70 + index as u8; 16])?,
                    voters: (1..=VOTERS)
                        .map(|id| {
                            Ok(InitialMember {
                                member: MemberId::new(id as u64)?,
                                node: NodeId::new([id as u8; 16])?,
                            })
                        })
                        .collect::<Result<_>>()?,
                    learners: vec![],
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let store = Arc::new(store::Store::default());
        let managed = if managed {
            Some(Managed::open(store.clone(), &namespaces, &definitions[0]).await?)
        } else {
            None
        };
        let applications = definitions
            .into_iter()
            .map(|class| {
                Ok(Arc::new(
                    Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_class(class)?,
                ) as Arc<dyn Application>)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut cluster = Self {
            managed,
            targeted,
            roots: vec![],
            nodes: vec![],
            services: (0..count).map(|_| None).collect(),
            peers: vec![],
            applications,
            namespaces,
            births,
            store,
            calls,
        };
        let mut bound = Vec::new();
        for index in 0..count {
            let root = tempfile::tempdir()?;
            let label = format!("directory-native-{}", index + 1);
            let node =
                public_node::node_named(root.path(), cluster.applications[index].clone(), &label)
                    .await?;
            let listeners = listeners().await?;
            cluster.peers.push(RaftPeerNode {
                node: NodeId::new([index as u8 + 1; 16])?,
                disk: DiskLineage::new([index as u8 + 20; 16])?,
                process: ProcessGeneration::new([index as u8 + 30; 16])?,
                label,
                server_name: "localhost".into(),
                control_address: listeners.control.local_addr()?,
                data_address: listeners.data.local_addr()?,
                query_address: listeners.query.local_addr()?,
            });
            cluster.roots.push(root);
            cluster.nodes.push(Some(node));
            bound.push(listeners);
        }
        if let Some(managed) = &cluster.managed {
            managed.enroll(&cluster.peers).await?;
        }
        for (index, bound) in bound.into_iter().enumerate() {
            cluster.start_service(index, bound, false, None).await?;
        }
        if let Some(managed) = &cluster.managed {
            Box::pin(managed.attach(&cluster)).await?;
        }
        for index in 0..GROUPS {
            let leader = cluster.leader(index).await?;
            cluster
                .cell(leader, index)?
                .enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([80 + index as u8; 16])?,
                        durability: Durability::Quorum,
                    },
                    TIMEOUT,
                )
                .await?;
        }
        Ok(cluster)
    }

    async fn start_service(
        &mut self,
        index: usize,
        listeners: NodeRaftListeners,
        resume: bool,
        retained_learner: Option<GroupHistory>,
    ) -> Result<()> {
        let node = self.nodes[index].as_ref().context("missing node")?;
        let peer = &self.peers[index];
        let managed = if let Some(fleet) = &self.managed {
            Some(
                fleet
                    .domain
                    .run(async {
                        let cut = fleet.fleet.read(TIMEOUT).await?;
                        let authorization =
                            fleet.fleet.authorize_host(&cut, peer.node, TIMEOUT).await?;
                        Ok::<_, anyhow::Error>(RaftManagedHostOptions {
                            authorization,
                            namespaces: fleet.namespaces.clone(),
                        })
                    })
                    .await??,
            )
        } else {
            None
        };
        let namespaces = self
            .namespaces
            .iter()
            .enumerate()
            .map(|(position, namespace)| {
                let namespace = managed
                    .as_ref()
                    .map(|mode| mode.namespaces[position].namespace.clone())
                    .unwrap_or_else(|| namespace.clone());
                let initialize = if managed.is_none() && index == 0 && !resume {
                    Some(RaftNamespaceInitialization {
                        operation: ProposalId::new([60 + position as u8; 16])?,
                        groups: vec![self.births[position].clone()],
                    })
                } else {
                    None
                };
                Ok(RaftNamespaceConfig {
                    namespace,
                    class: "Counter".into(),
                    initialize,
                })
            })
            .collect::<Result<_>>()?;
        let mut groups = if index < VOTERS && (managed.is_none() || resume) {
            self.births
                .iter()
                .map(|birth| RaftGroupAssignment {
                    history: birth.history,
                    placement: RaftGroupPlacement::Replica,
                })
                .collect()
        } else {
            vec![]
        };
        if let Some(history) = retained_learner {
            ensure!(resume && index >= VOTERS && managed.is_none());
            groups.push(RaftGroupAssignment {
                history,
                placement: RaftGroupPlacement::Replica,
            });
        }
        let mut log = ReplicaLogOptions::new(
            node.info().data_dir.join("raft"),
            peer.node,
            peer.disk,
            peer.process,
            if resume {
                LogOpenMode::Resume
            } else {
                LogOpenMode::Create
            },
        );
        log.max_groups = GROUPS;
        let storage = RaftHostOptions::default().images.max_bytes;
        let mut shared = limits();
        if managed.is_none() && self.peers.len() > VOTERS {
            shared.checkpoints = Some(CellGroupCheckpointLimits {
                max_sources: 2,
                max_retained_bytes: 32 * 1024 * 1024,
                max_cells: 32,
                max_transfer_bytes: 32 * 1024 * 1024,
                max_chunk_bytes: 4093,
            });
        }
        self.services[index] = Some(
            NodeRaft::new(node)
                .start_raft_cells(
                    RaftCellsConfig {
                        infrastructure: NodeRaftConfig {
                            log,
                            consensus: RaftRuntimeOptions {
                                tick_interval_ms: Some(20),
                                max_groups: GROUPS,
                                ..Default::default()
                            },
                            transport: TransportOptions::default(),
                        },
                        catalog: catalog_options(),
                        namespaces,
                        groups,
                        peers: if managed.is_some() {
                            vec![peer.clone()]
                        } else {
                            self.peers.clone()
                        },
                        query_origins: if managed.is_none() && index == 0 {
                            vec![NamespaceQueryOrigin {
                                cluster: self.namespaces[0].cluster,
                                namespace: self.namespaces[0].namespace,
                                revision: 1,
                                peer: self.peers[2].clone(),
                            }]
                        } else {
                            vec![]
                        },
                        command_origins: vec![],
                        host: RaftHostOptions {
                            managed,
                            targeted_directory: self.targeted,
                            max_groups: GROUPS,
                            max_input_bytes: shared.dispatch.max_input_bytes,
                            inspection_scan: RaftInspectionScanOptions {
                                interval_ms: 20,
                                groups_per_batch: 1,
                                ..Default::default()
                            },
                            node_profile: Some(RaftNodeProfile {
                                pool: "native".into(),
                                region: "local".into(),
                                zone: format!("zone-{index}"),
                                group_capacity: GROUPS as u32,
                                byte_capacity: storage * GROUPS as u64,
                                bytes_per_group: storage,
                                leader_capacity: GROUPS as u32,
                                draining: false,
                            }),
                            node_directory: Some(RaftNodeDirectoryOptions {
                                poll_ms: 20,
                                timeout_ms: 5000,
                                batch_nodes: 3,
                            }),
                            ..Default::default()
                        },
                        shared,
                    },
                    RaftCellsServices {
                        recovery: None,
                        listeners,
                        tls: tls()?,
                        store: self.store.clone(),
                        application: self.applications[index].clone(),
                        versions: VersionKeys::new(
                            VersionSigningKey::new([31; 32], u64::MAX)?,
                            vec![],
                            Duration::from_secs(86400),
                        )?,
                    },
                )
                .await?,
        );
        Ok(())
    }

    fn service(&self, index: usize) -> Result<&RaftCells> {
        self.services[index].as_ref().context("missing service")
    }

    fn cell(&self, index: usize, group: usize) -> Result<RaftCellHandle> {
        let history = self.births[group].history;
        Ok(self.service(index)?.cell(CellHistory {
            cluster: history.cluster,
            namespace: history.namespace,
            cell: CellId::new(format!("Counter:directory-{group}"))?,
            incarnation: IncarnationId::new([4; 16])?,
        })?)
    }

    async fn inspect(
        &self,
        source: usize,
        target: usize,
        revision: u64,
    ) -> Result<RaftPeerNodeObservation> {
        let service = self.service(source)?;
        let peer = &self.peers[target];
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let result = RaftCellsOperator::new(service)
                .inspect_peer_physical_inventory(
                    peer.node,
                    revision,
                    remaining.min(Duration::from_millis(500)),
                )
                .await;
            match result {
                Ok(proof) if proof.view.node.identity.process == peer.process => return Ok(proof),
                _ if Instant::now() >= deadline => anyhow::bail!(
                    "physical inspection {source} -> {target} at {revision}: {result:?}"
                ),
                _ => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    }

    async fn leader(&self, group: usize) -> Result<usize> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                for index in 0..VOTERS {
                    if let Ok(service) = self.service(index) {
                        if !RaftCellsOperator::new(service).is_closed()
                            && RaftCellsOperator::new(service)
                                .group(self.births[group].history)?
                                .status()
                                .await
                                .is_ok_and(|status| {
                                    status.ready && status.leader == Some(index as u64 + 1)
                                })
                        {
                            return Ok::<_, anyhow::Error>(index);
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?
    }

    async fn write(&self, group: usize, sequence: u8, value: i64) -> Result<CommandReceipt> {
        let retry = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as u64
            + 60_000;
        let mut options = CommandOptions::new(
            CommandId::new(ClientId::new([7; 16])?, u64::from(sequence))?,
            retry,
        );
        let deadline = Instant::now() + options.timeout;
        loop {
            let primary = self.leader(group).await?;
            options.timeout = deadline.saturating_duration_since(Instant::now());
            ensure!(
                !options.timeout.is_zero(),
                "directory fixture command deadline"
            );
            let cell = self.cell(primary, group)?;
            match cell
                .command(
                    &cell.contract("Increment")?,
                    value.to_be_bytes().to_vec(),
                    options.clone(),
                )
                .await
            {
                Err(error)
                    if !error.ambiguous
                        && matches!(
                            dispatch_fault(&error.cause),
                            Some(DispatchFault::Runtime(
                                RuntimeError::Overloaded | RuntimeError::NotLeader
                            ))
                        ) =>
                {
                    tokio::time::sleep(Duration::from_millis(5)).await
                }
                result => return Ok(result?),
            }
        }
    }

    async fn read(
        &self,
        index: usize,
        group: usize,
        receipt: &CommandReceipt,
    ) -> Result<QueryResult> {
        let cell = self.cell(index, group)?;
        Ok(cell
            .query(
                ProposalId::new([180 + (index * GROUPS + group) as u8; 16])?,
                &cell.contract("Get")?,
                vec![],
                QueryOptions {
                    consistency: QueryConsistency::AtLeast(receipt.version_token.clone()),
                    ..Default::default()
                },
            )
            .await?)
    }

    async fn stop_node(&mut self, index: usize) -> Result<()> {
        let service = self.services[index].take().context("missing service")?;
        let node = self.nodes[index].take().context("missing node")?;
        ensure!(matches!(
            node.shutdown(ShutdownMode::Preserve).await?,
            NodeOutcome::Stopped(_)
        ));
        ensure!(
            RaftCellsOperator::new(&service)
                .close()
                .await?
                .mutation_outcomes
                == MutationOutcomes::NoUnresolvedLocalProducers
        );
        Ok(())
    }

    async fn restart(&mut self, index: usize) -> Result<()> {
        self.restart_with_assignment(index, None).await
    }

    async fn restart_with_assignment(
        &mut self,
        index: usize,
        retained_learner: Option<GroupHistory>,
    ) -> Result<()> {
        let bound = listeners().await?;
        self.stop_node(index).await?;
        let peer = &mut self.peers[index];
        peer.process = ProcessGeneration::new([index as u8 + 70; 16])?;
        peer.control_address = bound.control.local_addr()?;
        peer.data_address = bound.data.local_addr()?;
        peer.query_address = bound.query.local_addr()?;
        self.nodes[index] = Some(
            public_node::node_named(
                self.roots[index].path(),
                self.applications[index].clone(),
                &peer.label,
            )
            .await?,
        );
        self.start_service(index, bound, true, retained_learner)
            .await
    }

    async fn close(mut self) -> Result<()> {
        for index in 0..self.services.len() {
            self.stop_node(index).await?;
        }
        if let Some(managed) = &self.managed {
            managed.domain.shutdown().await;
        }
        Ok(())
    }
}

async fn activate_static_learner(
    standby: &RaftCells,
    preflight: &UnmanagedReplacementPreflight,
    started_at: LogIndex,
    mut activation: LearnerActivation,
) -> Result<(), CellGroupStartupError> {
    let deadline = Instant::now() + activation.timeout;
    loop {
        let result = RaftCellsOperator::new(standby)
            .activate_unmanaged_learner_group(preflight.clone(), started_at, activation.clone())
            .await;
        if !matches!(
            result,
            Err(CellGroupStartupError::Unconfirmed(
                CellGroupControllerError::Transport(
                    TransportError::Io(_)
                        | TransportError::StalePeer
                        | TransportError::Refused
                        | TransportError::Runtime(RuntimeError::NotReady | RuntimeError::NotLeader)
                )
            ))
        ) {
            return result;
        }
        // The fresh admission can reach the caller before the physical advice
        // has been used by a sender. Retry the same repair while it propagates.
        tokio::time::sleep(Duration::from_millis(10)).await;
        activation.timeout = deadline.saturating_duration_since(Instant::now());
        if activation.timeout.as_millis() == 0 {
            return result;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn native_unmanaged_replacement_seeds_and_catches_up_the_exact_learner() -> Result<()> {
    let cluster = Cluster::open_with_standby(false, true).await?;
    let result = async {
        let receipt = cluster.write(0, 1, 7).await?;
        let leader = cluster.leader(0).await?;
        let group = RaftCellsOperator::new(cluster.service(leader)?).group(cluster.births[0].history)?;
        let before = group.quorum_membership(TIMEOUT).await?;
        let route = before.root().route().clone();
        let position = before.barrier();
        let revision = before.membership().revision();
        drop(before);
        let standby = &cluster.peers[VOTERS];
        let plan = RepairPlan {
            id: ProposalId::new([94; 16])?,
            policy_revision: 1,
            expected_revision: revision,
            obsolete: MemberId::new(3)?,
            replacement: JoiningMember {
                member: MemberId::new(4)?,
                node: standby.node,
                disk: standby.disk,
            },
        };
        let deadline = Instant::now() + TIMEOUT;
        let observed = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(!remaining.is_zero(), "standby publication was not observed");
            match group
                .preflight_unmanaged_replacement(plan.clone(), remaining)
                .await
            {
                Err(RuntimeError::NotReady) => tokio::time::sleep(Duration::from_millis(10)).await,
                result => break result?,
            }
        };
        let voters = cluster.peers[..VOTERS]
            .iter()
            .enumerate()
            .map(|(index, peer)| {
                Ok((
                    MemberId::new(index as u64 + 1)?,
                    NodeIdentity {
                        node: peer.node,
                        disk: peer.disk,
                        process: peer.process,
                    },
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let actual_standby = RaftCellsOperator::new(cluster.service(VOTERS)?).observe_node(TIMEOUT).await?;
        ensure!(observed.route == route && observed.plan == plan);
        ensure!(observed.barrier.index >= position.index);
        ensure!(observed.voters == voters && observed.learners.is_empty());
        ensure!(observed.standby == actual_standby.node.identity);
        ensure!(observed.standby_engine == actual_standby.node.storage_instance);
        ensure!(observed.standby_revision > 0);
        ensure!(actual_standby.registered_histories == 0 && actual_standby.node.groups == 0);

        let stale = RepairPlan {
            expected_revision: LogIndex::new(revision.get() + 1),
            ..plan.clone()
        };
        ensure!(matches!(
            group.preflight_unmanaged_replacement(stale, TIMEOUT).await,
            Err(RuntimeError::StaleCompletion)
        ));
        let alias = RepairPlan {
            replacement: JoiningMember {
                node: cluster.peers[0].node,
                disk: cluster.peers[0].disk,
                ..plan.replacement.clone()
            },
            ..plan.clone()
        };
        ensure!(matches!(
            group.preflight_unmanaged_replacement(alias, TIMEOUT).await,
            Err(RuntimeError::Invalid(_))
        ));
        let wrong_disk = RepairPlan {
            replacement: JoiningMember {
                disk: DiskLineage::new([97; 16])?,
                ..plan.replacement.clone()
            },
            ..plan.clone()
        };
        ensure!(matches!(
            group
                .preflight_unmanaged_replacement(wrong_disk, TIMEOUT)
                .await,
            Err(RuntimeError::Invalid(_))
        ));
        let after = group.quorum_membership(TIMEOUT).await?;
        ensure!(
            after.membership().revision() == revision
                && after.membership().repair_status()?.is_none()
        );
        ensure!(
            after.configuration().voters == vec![1, 2, 3]
                && after.configuration().learners.is_empty()
        );
        drop(after);

        let mut old_term = observed.clone();
        old_term.barrier.term = Term::new(observed.barrier.term.get() - 1);
        ensure!(matches!(
            group.begin_unmanaged_repair(old_term, TIMEOUT).await,
            Err(CellGroupControlError::Refused(
                RuntimeError::StaleCompletion
            ))
        ));
        let mut old_process = observed.clone();
        old_process.standby.process = cluster.peers[0].process;
        ensure!(matches!(
            group.begin_unmanaged_repair(old_process, TIMEOUT).await,
            Err(CellGroupControlError::Refused(
                RuntimeError::StaleCompletion
            ))
        ));
        let competing_plan = RepairPlan {
            id: ProposalId::new([95; 16])?,
            ..plan.clone()
        };
        let competing = group
            .preflight_unmanaged_replacement(competing_plan.clone(), TIMEOUT)
            .await?;
        ensure!(competing.plan.expected_revision == observed.plan.expected_revision);
        let admitted = group
            .begin_unmanaged_repair(observed.clone(), TIMEOUT)
            .await?;
        let repair = admitted
            .membership()
            .repair_status()?
            .context("learner repair")?;
        ensure!(repair.plan == plan && repair.phase == RepairPhase::Seeding);
        let started_at = repair.started_at;
        ensure!(started_at == admitted.membership().revision());
        ensure!(admitted.barrier().index >= started_at && started_at > revision);
        ensure!(admitted.configuration().voters == vec![1, 2, 3]);
        ensure!(admitted.configuration().learners == vec![4]);
        drop(admitted);
        ensure!(matches!(
            group.begin_unmanaged_repair(competing, TIMEOUT).await,
            Err(CellGroupControlError::Refused(
                RuntimeError::StaleCompletion
            ))
        ));
        let replayed = group
            .begin_unmanaged_repair(observed.clone(), TIMEOUT)
            .await?;
        ensure!(replayed.membership().repair_status()? == Some(repair.clone()));
        drop(replayed);

        let standby = cluster.service(VOTERS)?;
        let activation = LearnerActivation {
            member: plan.replacement.member,
            source: MemberId::new(leader as u64 + 1)?,
            source_node: cluster.peers[leader].node,
            from_s3: false,
            timeout: TIMEOUT,
        };
        let wrong_owner = cluster.service((leader + 1) % VOTERS)?;
        ensure!(matches!(
            RaftCellsOperator::new(wrong_owner)
                .activate_unmanaged_learner_group(observed.clone(), started_at, activation.clone())
                .await,
            Err(CellGroupStartupError::Refused(
                CellGroupControllerError::Invalid("unmanaged learner owner")
            ))
        ));
        let mut wrong_receipt = observed.clone();
        wrong_receipt.plan = competing_plan.clone();
        let rejected = activate_static_learner(standby, &wrong_receipt, started_at, activation.clone()).await;
        ensure!(matches!(
            &rejected,
            Err(CellGroupStartupError::Unconfirmed(CellGroupControllerError::Checkpoint(error)))
                if matches!(error.as_ref(), CellGroupCheckpointError::Invalid("seed unmanaged repair"))
        ), "seed admitted an unrelated repair: {rejected:?}");
        ensure!(RaftCellsOperator::new(standby).observe_node(TIMEOUT).await?.registered_histories == 0);
        activate_static_learner(standby, &observed, started_at, activation.clone()).await?;
        activate_static_learner(standby, &observed, started_at, activation).await?;
        let learner = RaftCellsOperator::new(standby).group(route.history)?;
        let seeded = learner.quorum_membership_after(started_at, TIMEOUT).await?;
        ensure!(seeded.replica().member == plan.replacement.member);
        ensure!(seeded.replica().node_identity() == observed.standby);
        ensure!(seeded.engine() == observed.standby_engine && seeded.root().route() == &route);
        ensure!(seeded.membership().repair_status()? == Some(repair.clone()));
        ensure!(seeded.configuration().voters == vec![1, 2, 3]);
        ensure!(seeded.configuration().learners == vec![4]);
        drop(seeded);

        // This command is admitted only after the seed was installed. Matching
        // its physical index requires actual suffix replication to this learner.
        let after_seed = cluster.write(0, 2, 5).await?;
        let through = after_seed.witness.position.index;
        ensure!(after_seed.witness.group == route.history && through > started_at);
        let caught_up = learner.quorum_membership_after(through, TIMEOUT).await?;
        ensure!(caught_up.replica().node_identity() == observed.standby);
        ensure!(caught_up.replica().member == plan.replacement.member);
        ensure!(caught_up.membership().repair_status()? == Some(repair));
        ensure!(caught_up.status().applied.index >= through);
        let term = caught_up.barrier().term;
        drop(caught_up);
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(remaining.as_millis() > 0, "leader did not match the learner through {through:?}");
            let progress = group.replication_status(remaining).await?;
            ensure!(progress.term == term && progress.membership_revision == started_at);
            ensure!(progress.committed >= through);
            let learner = progress.members.iter().find(|member| member.member == plan.replacement.member)
                .context("admitted nonvoting learner progress")?;
            ensure!(!learner.voter);
            if learner.matched >= through {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let local = cluster.cell(VOTERS, 0)?;
        let value = local
            .query(
                ProposalId::new([99; 16])?,
                &local.contract("Get")?,
                vec![],
                QueryOptions {
                    consistency: QueryConsistency::AtLeast(after_seed.version_token.clone()),
                    routing: QueryRouting::Local,
                    ..Default::default()
                },
            )
            .await?;
        ensure!(
            value.served_by == plan.replacement.member && value.served_by_node == observed.standby
        );
        ensure!(value.result == 12i64.to_be_bytes());

        ensure!(matches!(
            group
                .abort_unmanaged_repair(competing_plan, started_at, TIMEOUT)
                .await,
            Err(CellGroupControlError::Refused(_))
        ));
        let aborted = group
            .abort_unmanaged_repair(plan.clone(), started_at, TIMEOUT)
            .await?;
        let proof = aborted
            .membership()
            .repair_status()?
            .context("aborted repair")?;
        ensure!(proof.plan == plan && proof.phase == RepairPhase::Aborted);
        ensure!(proof.started_at == started_at && proof.changed_at > started_at);
        ensure!(aborted.barrier().index >= proof.changed_at);
        ensure!(aborted.configuration().voters == vec![1, 2, 3]);
        ensure!(aborted.configuration().learners.is_empty());
        drop(aborted);
        let replayed = group
            .abort_unmanaged_repair(plan, started_at, TIMEOUT)
            .await?;
        ensure!(replayed.membership().repair_status()? == Some(proof));
        ensure!(receipt.result == 7i64.to_be_bytes());
        ensure!(cluster.read(1, 0, &after_seed).await?.result == 12i64.to_be_bytes());
        Ok(())
    }
    .await;
    result.and(cluster.close().await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn native_unmanaged_replacement_promotes_and_restarts_the_exact_voter() -> Result<()> {
    fn sorted_members(members: &[u64]) -> Vec<u64> {
        let mut ordered = members.to_vec();
        ordered.sort_unstable();
        ordered
    }

    let mut cluster = Cluster::open_with_standby(false, true).await?;
    let result = async {
        let before_seed = cluster.write(0, 1, 7).await?;
        let leader = cluster.leader(0).await?;
        let obsolete = MemberId::new(((leader + 1) % VOTERS + 1) as u64)?;
        let history = cluster.births[0].history;
        let group = RaftCellsOperator::new(cluster.service(leader)?).group(history)?;
        let before = group.quorum_membership(TIMEOUT).await?;
        let peer = &cluster.peers[VOTERS];
        let plan = RepairPlan {
            id: ProposalId::new([101; 16])?,
            policy_revision: 1,
            expected_revision: before.membership().revision(),
            obsolete,
            replacement: JoiningMember {
                member: MemberId::new(4)?,
                node: peer.node,
                disk: peer.disk,
            },
        };
        drop(before);
        let deadline = Instant::now() + TIMEOUT;
        let preflight = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                remaining.as_millis() > 0,
                "standby directory view was not observed"
            );
            match group
                .preflight_unmanaged_replacement(plan.clone(), remaining)
                .await
            {
                Err(RuntimeError::NotReady) => tokio::time::sleep(Duration::from_millis(10)).await,
                result => break result?,
            }
        };
        let admitted = group
            .begin_unmanaged_repair(preflight.clone(), TIMEOUT)
            .await?;
        let receipt = admitted
            .membership()
            .repair_status()?
            .context("learner admission")?;
        ensure!(receipt.plan == plan && receipt.phase == RepairPhase::Seeding);
        let started_at = receipt.started_at;
        drop(admitted);
        ensure!(matches!(
            group
                .finish_unmanaged_repair(plan.clone(), started_at, TIMEOUT)
                .await,
            Err(CellGroupControlError::Refused(
                RuntimeError::StaleCompletion
            ))
        ));
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                remaining.as_millis() > 0,
                "learner advice never reached the leader"
            );
            match group
                .promote_unmanaged_repair(plan.clone(), started_at, remaining)
                .await
            {
                Err(CellGroupControlError::Unconfirmed(RuntimeError::NotReady)) => break,
                Err(CellGroupControlError::Refused(
                    RuntimeError::NotReady | RuntimeError::StaleCompletion,
                )) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                outcome => anyhow::bail!(
                    "promotion without installed seed returned {}",
                    outcome
                        .err()
                        .map_or_else(|| "success".into(), |error| error.to_string())
                ),
            }
        }
        let replication = group.replication_status(TIMEOUT).await?;
        ensure!(replication.membership_revision == started_at);
        ensure!(replication.members.iter().any(|member| {
            member.member == plan.replacement.member && !member.voter && member.matched < started_at
        }));
        let activation = LearnerActivation {
            member: plan.replacement.member,
            source: MemberId::new(leader as u64 + 1)?,
            source_node: cluster.peers[leader].node,
            from_s3: false,
            timeout: TIMEOUT,
        };
        activate_static_learner(
            cluster.service(VOTERS)?,
            &preflight,
            started_at,
            activation.clone(),
        )
        .await?;
        let after_seed = cluster.write(0, 2, 5).await?;
        let through = after_seed.witness.position.index;
        ensure!(before_seed.witness.position.index < started_at && started_at < through);
        let target = RaftCellsOperator::new(cluster.service(VOTERS)?).group(history)?;
        let local = target.quorum_membership_after(through, TIMEOUT).await?;
        ensure!(
            local.replica().node_identity() == preflight.standby
                && local.engine() == preflight.standby_engine
        );
        ensure!(
            local.replica().member == plan.replacement.member
                && local.membership().repair_status()? == Some(receipt)
        );
        drop(local);

        let deadline = Instant::now() + TIMEOUT;
        let joint = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                remaining.as_millis() > 0,
                "learner did not catch up for promotion"
            );
            let progress = group.replication_status(remaining).await?;
            ensure!(progress.membership_revision == started_at && progress.committed >= through);
            let matched = progress
                .members
                .iter()
                .find(|member| member.member == plan.replacement.member)
                .context("learner replication progress")?;
            ensure!(!matched.voter);
            if matched.matched < through || !matched.recent_active {
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            match group
                .promote_unmanaged_repair(plan.clone(), started_at, remaining)
                .await
            {
                Err(CellGroupControlError::Unconfirmed(RuntimeError::NotReady)) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                outcome => break outcome?,
            }
        };
        let phase = joint
            .membership()
            .repair_status()?
            .context("joint repair")?;
        let voters: Vec<_> = (1..=4).filter(|member| *member != obsolete.get()).collect();
        ensure!(
            phase.plan == plan && phase.phase == RepairPhase::Joint && phase.changed_at > through
        );
        ensure!(sorted_members(&joint.configuration().voters) == voters);
        ensure!(sorted_members(&joint.configuration().voters_outgoing) == [1, 2, 3]);
        ensure!(joint.configuration().learners.is_empty() && !joint.configuration().auto_leave);
        drop(joint);
        ensure!(matches!(
            group
                .abort_unmanaged_repair(plan.clone(), started_at, TIMEOUT)
                .await,
            Err(CellGroupControlError::Refused(
                RuntimeError::StaleCompletion
            ))
        ));
        let complete = group
            .finish_unmanaged_repair(plan.clone(), started_at, TIMEOUT)
            .await?;
        let proof = complete
            .membership()
            .repair_status()?
            .context("stable repair")?;
        ensure!(
            proof.plan == plan
                && proof.phase == RepairPhase::Complete
                && proof.changed_at > phase.changed_at
        );
        ensure!(
            sorted_members(&complete.configuration().voters) == voters
                && complete.configuration().voters_outgoing.is_empty()
        );
        ensure!(complete.configuration().learners.is_empty());
        drop(complete);
        let replay = group
            .finish_unmanaged_repair(plan.clone(), started_at, TIMEOUT)
            .await?;
        ensure!(replay.membership().repair_status()? == Some(proof.clone()));
        drop(replay);
        let removed = RaftCellsOperator::new(cluster.service((obsolete.get() - 1) as usize)?)
            .group(history)?;
        ensure!(matches!(
            removed
                .quorum_membership_after(proof.changed_at, Duration::from_millis(600))
                .await,
            Err(RuntimeError::DeadlineExceeded
                | RuntimeError::NotReady
                | RuntimeError::NotFound
                | RuntimeError::NotLeader)
        ));
        let settled = target
            .quorum_membership_after(proof.changed_at, TIMEOUT)
            .await?;
        ensure!(settled.membership().repair_status()? == Some(proof.clone()));
        drop(settled);

        // Explicit static assignment resumes the promoted member's permanent
        // engine claim with a new process and newly bound listeners.
        cluster
            .restart_with_assignment(VOTERS, Some(history))
            .await?;
        ensure!(matches!(
            RaftCellsOperator::new(cluster.service(VOTERS)?)
                .activate_unmanaged_learner_group(preflight.clone(), started_at, activation)
                .await,
            Err(CellGroupStartupError::Refused(
                CellGroupControllerError::Invalid("unmanaged learner owner")
            ))
        ));
        let target = RaftCellsOperator::new(cluster.service(VOTERS)?).group(history)?;
        let resumed = target
            .quorum_membership_after(proof.changed_at, TIMEOUT)
            .await?;
        ensure!(resumed.replica().member == plan.replacement.member);
        ensure!(
            resumed.replica().node == preflight.standby.node
                && resumed.replica().disk == preflight.standby.disk
        );
        ensure!(
            resumed.replica().process != preflight.standby.process
                && resumed.engine() == preflight.standby_engine
        );
        ensure!(resumed.membership().repair_status()? == Some(proof));
        ensure!(
            sorted_members(&resumed.configuration().voters) == voters
                && resumed.configuration().voters_outgoing.is_empty()
        );
        let expected = resumed.replica().node_identity();
        drop(resumed);
        let cell = cluster.cell(VOTERS, 0)?;
        let value = cell
            .query(
                ProposalId::new([102; 16])?,
                &cell.contract("Get")?,
                vec![],
                QueryOptions {
                    consistency: QueryConsistency::AtLeast(after_seed.version_token),
                    routing: QueryRouting::Local,
                    ..Default::default()
                },
            )
            .await?;
        ensure!(value.result == 12i64.to_be_bytes());
        ensure!(value.served_by == plan.replacement.member && value.served_by_node == expected);
        Ok(())
    }
    .await;
    result.and(cluster.close().await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn targeted_cold_voters_resolve_both_groups_without_peer_inspection_or_gossip() -> Result<()>
{
    let cluster = Cluster::open_with_directory(true, false, true).await?;
    let result = async {
        for group in 0..GROUPS {
            let receipt = cluster.write(group, 1, 5).await?;
            ensure!(receipt.result == 5_i64.to_be_bytes());
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    cluster.close().await?;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn native_timer_refreshes_restarted_process_across_cell_groups() -> Result<()> {
    let mut cluster = Cluster::start().await?;
    for group in 0..2 {
        assert_eq!(
            cluster.write(group, 1, 5).await?.result,
            5_i64.to_be_bytes()
        );
    }
    let target = (cluster.leader(0).await? + 1) % 3;
    let retired = cluster.service(target)?.clone();
    let previous = cluster.peers[target].clone();
    cluster.restart(target).await?;
    ensure!(RaftCellsOperator::new(&retired).is_closed());
    ensure!(matches!(
        RaftCellsOperator::new(&retired).observe_node(TIMEOUT).await,
        Err(CommandFailure::Unavailable)
    ));
    assert_ne!(cluster.peers[target].process, previous.process);
    assert_ne!(
        cluster.peers[target].control_address,
        previous.control_address
    );
    let before = cluster.store.view_reads.load(Ordering::Acquire);
    tokio::time::sleep(Duration::from_millis(200)).await;
    ensure!(
        cluster.store.view_reads.load(Ordering::Acquire) > before + 3,
        "directory did not run without requests"
    );
    for group in 0..2 {
        let receipt = cluster.write(group, 2, 2).await?;
        assert_eq!(receipt.result, 7_i64.to_be_bytes());
        for reader in 0..3 {
            let read = cluster.read(reader, group, &receipt).await?;
            assert_eq!(read.result, 7_i64.to_be_bytes());
        }
    }
    assert_eq!(
        cluster
            .calls
            .iter()
            .map(|calls| calls.load(Ordering::Acquire))
            .sum::<usize>(),
        4
    );
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn native_directory_outage_preserves_cached_quorum_routes() -> Result<()> {
    let cluster = Cluster::start().await?;
    assert_eq!(cluster.write(0, 1, 1).await?.result, 1_i64.to_be_bytes());
    // Node zero accepts namespace read grants from node two. That grant is
    // insufficient for the Fleet physical-inspection protocol.
    ensure!(matches!(
        RaftCellsOperator::new(cluster.service(2)?)
            .inspect_peer_physical_inventory(cluster.peers[0].node, 1, TIMEOUT)
            .await,
        Err(InspectionError::Refused)
    ));
    cluster
        .store
        .fail_directory_reads
        .store(true, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(100)).await;
    for id in 2..=5 {
        assert_eq!(
            cluster.write(0, id, 1).await?.result,
            i64::from(id).to_be_bytes()
        );
    }
    cluster
        .store
        .fail_directory_reads
        .store(false, Ordering::Release);
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn native_directory_shutdown_joins_paused_metadata() -> Result<()> {
    let cluster = Cluster::start().await?;
    let store = cluster.store.clone();
    store.hold_view_reads.store(true, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.active_view_reads.load(Ordering::Acquire) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    // The directory joins an entered read before returning from shutdown.
    let mut closing = Box::pin(cluster.close());
    ensure!(futures_util::poll!(closing.as_mut()).is_pending());
    ensure!(store.active_view_reads.load(Ordering::Acquire) > 0);
    store.hold_view_reads.store(false, Ordering::Release);
    store.view_reads_resume.notify_waiters();
    tokio::time::timeout(Duration::from_secs(5), closing).await??;
    assert_eq!(store.active_view_reads.load(Ordering::Acquire), 0);
    Ok(())
}

fn superseded_view(bytes: &[u8], process: ProcessGeneration, revision: u64) -> Result<Vec<u8>> {
    use sha2::{Digest, Sha256};
    ensure!(&bytes[..8] == b"CLRCAT01" && bytes[8] == 7);
    let payload = std::str::from_utf8(&bytes[13..bytes.len() - 32])?;
    let value: serde_json::Value = serde_json::from_str(payload)?;
    let old_process = format!("\"process\":{}", serde_json::to_string(&value["process"])?);
    let old_revision = format!(
        "\"revision\":{}",
        serde_json::to_string(&value["revision"])?
    );
    // Preserve the struct's canonical field order. This is a synthetic trusted
    // directory observation, not another process opening or copying live votes.
    let payload = payload
        .replace(
            &old_process,
            &format!("\"process\":{}", serde_json::to_string(&process.bytes())?),
        )
        .replace(&old_revision, &format!("\"revision\":\"{revision}\""));
    let mut result = bytes[..9].to_vec();
    result.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    result.extend_from_slice(payload.as_bytes());
    result.extend_from_slice(&Sha256::digest(&result));
    Ok(result)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn native_self_view_ignores_old_revision_and_joins_superseded_host() -> Result<()> {
    use object_store::ObjectStore;
    let mut cluster = Cluster::start().await?;
    cluster.restart(0).await?;
    let service = cluster.services[0]
        .as_ref()
        .context("missing service")?
        .clone();
    let key = object_store::path::Path::from(format!(
        "directory/native/raft/{}/nodes/{}/view",
        hex::encode([1; 16]),
        hex::encode([1; 16])
    ));
    let original = cluster.store.inner.get(&key).await?.bytes().await?;
    let value: serde_json::Value = serde_json::from_slice(&original[13..original.len() - 32])?;
    let revision = value["revision"]
        .as_str()
        .context("revision")?
        .parse::<u64>()?;
    ensure!(revision > 1);
    let process = ProcessGeneration::new([90; 16])?;
    let stale = superseded_view(&original, process, revision - 1)?;
    cluster.store.inner.put(&key, stale.into()).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    ensure!(
        !RaftCellsOperator::new(&service).is_closed(),
        "stale self observation closed the current owner"
    );
    cluster
        .store
        .inner
        .put(&key, original.clone().into())
        .await?;
    let newer = superseded_view(&original, process, revision + 100)?;
    cluster.store.inner.put(&key, newer.into()).await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !RaftCellsOperator::new(&service).is_closed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    ensure!(matches!(
        RaftCellsOperator::new(&service).observe_node(TIMEOUT).await,
        Err(CommandFailure::Unavailable)
    ));
    ensure!(
        RaftCellsOperator::new(&service)
            .close()
            .await?
            .mutation_outcomes
            == MutationOutcomes::NoUnresolvedLocalProducers
    );
    assert_eq!(cluster.write(0, 1, 1).await?.result, 1_i64.to_be_bytes());
    cluster.close().await
}
