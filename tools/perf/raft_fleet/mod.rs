// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Opt-in managed lab deployment. The ordinary performance fixture stays static.
use super::*;
use cellule::docker::{ContainerId, Docker};
use cellule::fleet::management::{RaftFleetBegin, RaftFleetControl};
use cellule::raft::hosting::{
    fleet_capacity_profile_digest, CatalogOptions, DirectoryLimits, FleetAutomaticTopologyOptions,
    FleetCapacityAction, FleetCapacityRequest, FleetDockerIsolation, FleetDockerResources,
    FleetMovementService, FleetMovementServiceOptions, FleetNodeSpec, FleetNodeState,
    FleetReplicaSeparation, FleetRequestIdentity, InitialMember, RaftCellsOperator,
    RaftManagedHostOptions, RaftNamespaceConfig, RaftNamespaceRegistration,
    RaftNodeDirectoryOptions,
};
use cellule::raft::verification::{
    cell_groups::RangeDirectory, Catalog, FleetCatalog, FleetSnapshot, NamespaceCatalog,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::Mutex;

mod config;
mod initial;
mod recovery;
pub use config::Config;

#[cfg(test)]
#[path = "../raft_fleet_tests.rs"]
mod tests;

const TIMEOUT: Duration = Duration::from_secs(5);
const PREFIX: &str = "perf/managed-fleet/";
const TOPOLOGY_NODE: [u8; 16] = [1; 16];

pub struct Managed {
    pub domain: ExecutionDomain,
    pub catalog: FleetCatalog,
    status_catalog: FleetCatalog,
    pub namespace: NamespaceCatalog,
    pub directory: RangeDirectory,
    pub layout: Arc<crate::raft_groups::Layout>,
    pub declaration: RaftNamespaceRegistration,
    pub config: Config,
}

impl Managed {
    fn movement_options(&self) -> FleetMovementServiceOptions {
        let mut options = FleetMovementServiceOptions::default();
        // An EC2 planning turn includes serial, authenticated S3 catalog reads
        // across all hosts and histories. This is separate from request latency.
        if self.config.ec2.is_some() {
            options.turn_timeout = Duration::from_secs(45);
        }
        options
    }

    pub async fn open(
        bucket: Bucket,
        config: Config,
        namespace: NamespaceConfig,
        class: &str,
        initialize: bool,
    ) -> Result<Self> {
        config.validate()?;
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = async {
            let incarnation = IncarnationId::new(config.incarnation)?;
            let open_catalog = || {
                FleetCatalog::new(
                    &domain,
                    bucket.clone(),
                    namespace.cluster,
                    incarnation,
                    PREFIX,
                )
            };
            let catalog = open_catalog()?;
            // A clone shares the catalog's single nonblocking turn. A slow GET
            // would then compete with local learner activation and settlement.
            // Keep one bounded observer on the same domain and durable root.
            let status_catalog = open_catalog()?;
            if initialize {
                // Separate virtual machines do not prove distinct physical hosts.
                catalog
                    .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, TIMEOUT)
                    .await?;
            } else {
                ensure!(
                    catalog.read(TIMEOUT).await?.replica_separation()
                        == FleetReplicaSeparation::Nodes,
                    "managed lab requires explicit node separation"
                );
            }
            let mut namespace = catalog.bind_namespace(namespace)?;
            namespace.image_storage = RaftImageStorage::Extents;
            let declaration = RaftNamespaceRegistration {
                namespace: namespace.clone(),
                class: class.into(),
            };
            let data = Catalog::new(bucket.raft_store(), Self::catalog_options())?;
            let namespace = domain
                .run(async {
                    if initialize {
                        data.open_namespace(namespace).await
                    } else {
                        data.existing_namespace(namespace).await
                    }
                })
                .await??;
            let layout = Arc::new(crate::raft_groups::Layout::new(
                config.cells as usize,
                config.cells_per_group as usize,
                class,
                0,
            )?);
            let directory = RangeDirectory::new(
                namespace.clone(),
                DirectoryLimits {
                    max_groups: config
                        .group_capacity
                        .checked_mul(u32::from(config.nodes))
                        .context("namespace group bound")?,
                    ..Default::default()
                },
            )?;
            Ok::<_, anyhow::Error>((
                catalog,
                status_catalog,
                namespace,
                directory,
                layout,
                declaration,
            ))
        }
        .await;
        match result {
            Ok((catalog, status_catalog, namespace, directory, layout, declaration)) => Ok(Self {
                domain,
                catalog,
                status_catalog,
                namespace,
                directory,
                layout,
                declaration,
                config,
            }),
            Err(error) => {
                domain.shutdown().await;
                Err(error)
            }
        }
    }

    pub fn catalog_options() -> CatalogOptions {
        CatalogOptions {
            prefix: PREFIX.into(),
            ..Default::default()
        }
    }

    /// Only run before starting hosts. Fixed revisions and identities allow
    /// exact retries after an unknown response, including after later writes.
    /// Conflicting bootstrap inputs fail; they never silently adopt a fleet.
    pub async fn bootstrap(&self, journal: &std::path::Path) -> Result<Value> {
        let standby = self
            .directory
            .prepare_standby_initialization(ProposalId::new([120; 16])?)?;
        crate::raft_setup::persist(
            &self.domain,
            journal.join("standby.json"),
            standby.encode().to_vec(),
        )
        .await?;
        self.domain.run(self.directory.publish(&standby)).await??;
        let cut = self.catalog.read(TIMEOUT).await?;
        self.catalog
            .declare_namespace(
                &cut,
                &self.config.request(1, 1),
                &self.namespace,
                &self.declaration.class,
                TIMEOUT,
            )
            .await?;
        for index in 1..=self.config.nodes {
            let cut = self.catalog.read(TIMEOUT).await?;
            let spec = FleetNodeSpec {
                node: NodeId::new([index; 16])?,
                disk: DiskLineage::new([index + 10; 16])?,
                physical_host: IncarnationId::new(self.config.physical_host)?,
                label: format!("raft-node{index}"),
                server_name: "localhost".into(),
                capability_digest: RaftManagedHostOptions::capability_digest(
                    std::slice::from_ref(&self.declaration),
                )?,
                storage_instance: None,
            };
            self.catalog
                .register_node(
                    &cut,
                    &self.config.request(index + 1, u64::from(index) + 1),
                    &spec,
                    TIMEOUT,
                )
                .await?;
        }
        Ok(json!({"catalog": hex::encode(self.catalog.catalog_id()?),
            "revision": self.catalog.read(TIMEOUT).await?.revision(), "nodes": self.config.nodes}))
    }

    pub async fn configure(&self, config: &mut RaftCellsConfig, node: NodeId) -> Result<()> {
        let cut = self.catalog.read(TIMEOUT).await?;
        let authorization = self.catalog.authorize_host(&cut, node, TIMEOUT).await?;
        ensure!(authorization.state() == FleetNodeState::Registered, "managed startup requires a new enrolled boot; use the intact-return protocol for retained volumes");
        config.groups.clear();
        config.namespaces = vec![RaftNamespaceConfig {
            namespace: self.declaration.namespace.clone(),
            class: self.declaration.class.clone(),
            initialize: None,
        }];
        config.peers.retain(|peer| peer.node == node);
        ensure!(
            config.peers.len() == 1,
            "managed node needs its own endpoint"
        );
        config.catalog = Self::catalog_options();
        let host = &mut config.host;
        // Keep room for the retained ten-node plan, live physical inventories,
        // discovery, membership observations and foreground control requests.
        if self.config.ec2.is_some() {
            host.max_control_bytes = 32 * 1024 * 1024;
        }
        if self.config.ec2.is_some() && self.config.image_bytes == 256 << 10 {
            // Include the bounded GC mark table for the larger extent inventory.
            host.max_control_bytes = 64 << 20;
            // Reserve a quarter of the small image for durable command receipts.
            host.execution.receipt_reserve_bytes = 64 << 10;
        }
        host.max_groups = self.config.group_capacity as usize;
        host.close_report.max_groups = host.max_groups;
        let group_bytes = self.config.image_bytes * 8 * u64::from(self.config.cells_per_group);
        // One shared image bank remains independent of the sum of durable
        // group reservations. Physical image admission may refuse earlier.
        host.images.max_bytes = group_bytes;
        host.node_profile = Some(RaftNodeProfile {
            pool: "managed-lab".into(),
            region: self
                .config
                .ec2
                .as_ref()
                .map(crate::ec2::Host::region)
                .transpose()?
                .unwrap_or("local")
                .into(),
            zone: self
                .config
                .ec2
                .as_ref()
                .map_or("shared-colima", |ec2| ec2.zone.as_str())
                .into(),
            group_capacity: self.config.group_capacity,
            byte_capacity: self.config.durable_bytes,
            bytes_per_group: group_bytes,
            leader_capacity: self.config.group_capacity,
            draining: false,
        });
        host.node_directory = Some(RaftNodeDirectoryOptions::default());
        if self.config.nodes >= 5 && node.bytes() != TOPOLOGY_NODE {
            // A removed member can only be collected by the owner of its
            // original local disk. The topology owner uses its combined worker.
            host.member_cleanup = Some(self.movement_options());
        }
        host.managed = Some(RaftManagedHostOptions {
            authorization,
            namespaces: vec![self.declaration.clone()],
        });
        config.infrastructure.log.max_groups = host.max_groups;
        self.config.configure_log(&mut config.infrastructure.log)?;
        config.infrastructure.log.snapshot_scratch.max_bytes =
            self.config.storage.snapshot_scratch_bytes;
        config.infrastructure.consensus.max_groups = host.max_groups;
        config.shared = crate::raft_limits::shared(
            host,
            self.config.group_capacity as usize * usize::from(self.config.nodes),
            self.config.cells_per_group as usize,
        )?;
        if self.config.ec2.is_some() && self.config.image_bytes == 256 << 10 {
            // Allow archive replay to retain completed proofs beside one
            // in-flight verification of a wide group.
            let archive = config.shared.archive.as_mut().context("dense archive")?;
            archive.io.max_retained_bytes = 128 << 20;
            archive.tails.max_retained_bytes = 1024 << 20;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(tag = "action", deny_unknown_fields)]
enum Command {
    Capacity {
        request: Box<FleetCapacityRequest>,
    },
    Reserve {
        request: FleetRequestIdentity,
        history: History,
        voters: [u8; 3],
    },
    Confirm {
        request: FleetRequestIdentity,
        history: History,
    },
    ActivateInitial {
        history: History,
    },
    InitializeArchive {
        history: History,
    },
    Enroll {
        cell: u32,
    },
    StartRecovery,
    StartTopology,
    StopTopology,
    InstallOrigins,
    AdvanceScaleIn {
        request: Box<RaftFleetBegin>,
    },
    BeginTopology {
        request: Box<RaftFleetBegin>,
    },
    ObserveVoters {
        ordinal: u32,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct History {
    ordinal: u32,
    group: [u8; 16],
    incarnation: [u8; 16],
}

impl History {
    fn scope(&self, managed: &Managed) -> Result<GroupHistory> {
        ensure!(self.ordinal < 1_000_000, "group outside lab range");
        let history = GroupHistory {
            cluster: managed.declaration.namespace.cluster,
            namespace: managed.declaration.namespace.namespace,
            group: GroupId::new(self.group)?,
            incarnation: IncarnationId::new(self.incarnation)?,
        };
        ensure!(
            managed
                .layout
                .groups
                .get(self.ordinal as usize)
                .is_some_and(|g| g.history == history),
            "physical history differs from configured layout"
        );
        Ok(history)
    }
}

struct Container {
    isolation: FleetDockerIsolation,
    resources: FleetDockerResources,
    id: ContainerId,
}

struct Api {
    managed: Arc<Managed>,
    cells: RaftCells,
    node: NodeId,
    container: Option<Container>,
    turn: Mutex<()>,
    retirement: tokio::sync::OnceCell<RaftFleetControl>,
    recovery: std::sync::Mutex<Option<FleetMovementService>>,
    topology: std::sync::Mutex<Option<FleetMovementService>>,
}

impl Api {
    async fn install_origins(&self, cut: &FleetSnapshot) -> Result<Value> {
        let managed = &self.managed;
        ensure!(
            managed.config.nodes >= 5,
            "origin policy requires a managed lab"
        );
        let catalog = &managed.catalog;
        let own = catalog.authorize_host(cut, self.node, TIMEOUT).await?;
        ensure!(
            own.state() == FleetNodeState::Active,
            "origin receiver requires Active capacity"
        );
        let namespace = &managed.declaration.namespace;
        let operator = RaftCellsOperator::new(&self.cells);
        let mut installed = Vec::new();
        for index in 1..=managed.config.nodes {
            let node = NodeId::new([index; 16])?;
            if node == self.node
                || catalog.authorize_host(cut, node, TIMEOUT).await?.state()
                    != FleetNodeState::Active
            {
                continue;
            }
            let view = operator
                .inspect_peer_node(node, cut.revision(), TIMEOUT)
                .await?;
            ensure!(
                view.view.fleet_trust_revision == Some(cut.revision()),
                "origin boot changed during inspection"
            );
            // Only this lab's catalog-verified boots receive an explicit local
            // namespace grant. Group membership grants no traffic authority.
            operator.grant_managed_query_origin(
                namespace.cluster,
                namespace.namespace,
                node,
                cut.revision(),
            )?;
            operator.grant_managed_command_origin(
                namespace.cluster,
                namespace.namespace,
                node,
                cut.revision(),
            )?;
            installed.push(index);
        }
        ensure!(
            catalog.read(TIMEOUT).await?.revision() == cut.revision(),
            "origin policy root changed"
        );
        Ok(json!({"origins": installed, "revision":cut.revision()}))
    }

    fn fleet_control(&self, catalog: &FleetCatalog) -> Result<RaftFleetControl> {
        let managed = &self.managed;
        Ok(RaftFleetControl::new(
            &managed.domain,
            catalog.clone(),
            vec![managed.directory.clone()],
        )?)
    }

    fn require_topology_owner(&self) -> Result<()> {
        ensure!(
            self.managed.config.nodes >= 5 && self.node.bytes() == TOPOLOGY_NODE,
            "topology control belongs to node one of a managed lab"
        );
        Ok(())
    }

    fn topology_running(&self) -> Result<bool> {
        Ok(self
            .topology
            .lock()
            .map_err(|_| anyhow::anyhow!("topology handle poisoned"))?
            .as_ref()
            .is_some_and(|service| service.status().running))
    }

    async fn start_topology(&self) -> Result<Value> {
        self.require_topology_owner()?;
        ensure!(
            self.recovery
                .lock()
                .map_err(|_| anyhow::anyhow!("recovery handle poisoned"))?
                .is_none(),
            "the standalone recovery service owns this lab"
        );
        if self.topology_running()? {
            return Ok(json!({"running":true}));
        }
        let managed = &self.managed;
        let cut = managed.catalog.read(TIMEOUT).await?;
        let host = managed
            .catalog
            .authorize_host(&cut, self.node, TIMEOUT)
            .await?;
        ensure!(
            host.state() == FleetNodeState::Active,
            "topology controller requires Active capacity"
        );
        let resources = &managed.config.resources;
        let service = managed
            .catalog
            .start_automatic_topology_service(
                self.cells.clone(),
                vec![managed.directory.clone()],
                FleetAutomaticTopologyOptions {
                    principal: managed.config.owner.clone(),
                    policy: resources.placement.clone(),
                    resident: resources.resident,
                    peak: resources.peak,
                    reserve: resources.reserve,
                    movement: FleetMovementServiceOptions {
                        reclaim_removed_members: true,
                        ..managed.movement_options()
                    },
                    collection: Default::default(),
                    recovery: None,
                },
            )
            .await?;
        *self
            .topology
            .lock()
            .map_err(|_| anyhow::anyhow!("topology handle poisoned"))? = Some(service);
        Ok(json!({"running":true}))
    }

    async fn observe_voters(&self, ordinal: u32) -> Result<Value> {
        let managed = &self.managed;
        let history = managed
            .layout
            .groups
            .get(ordinal as usize)
            .context("group outside layout")?
            .history;
        let cut = managed.catalog.read(TIMEOUT).await?;
        let birth = managed
            .catalog
            .history(&cut, &history, TIMEOUT)
            .await?
            .initial_placement()?;
        let group = RaftCellsOperator::new(&self.cells).group(history)?;
        let proof = group.quorum_membership(TIMEOUT).await?;
        let configuration = proof.configuration();
        ensure!(
            configuration.voters.len() == 3
                && configuration.voters_outgoing.is_empty()
                && configuration.learners.is_empty()
                && configuration.learners_next.is_empty(),
            "group has no stable RF3 configuration"
        );
        let mut voters = std::collections::BTreeMap::new();
        for member in &configuration.voters {
            let member = MemberId::new(*member)?;
            let node = if let Some((joined, _)) = proof.membership().joined(member)? {
                joined.node
            } else {
                birth
                    .voters
                    .iter()
                    .find(|p| p.member == member)
                    .context("unbound voter in quorum proof")?
                    .node
            };
            ensure!(
                voters
                    .insert(hex::encode(node.bytes()), member.get())
                    .is_none(),
                "reused voter node"
            );
        }
        ensure!(
            managed.catalog.read(TIMEOUT).await?.revision() == cut.revision(),
            "catalog changed during quorum observation"
        );
        Ok(json!({"ordinal":ordinal,"revision":cut.revision(),"members":voters}))
    }

    async fn command(&self, command: Command) -> Result<Value> {
        let _guard = self
            .turn
            .try_lock()
            .context("another deployment operation is in progress")?;
        let m = &self.managed;
        let cut = m.catalog.read(TIMEOUT).await?;
        match command {
            Command::StartRecovery => {
                ensure!(
                    m.config.nodes != 6
                        && !self.topology_running()?
                        && self.retirement.get().is_none(),
                    "a managed lab uses the topology controller"
                );
                self.start_recovery().await
            }
            Command::StartTopology => self.start_topology().await,
            Command::InstallOrigins => self.install_origins(&cut).await,
            Command::StopTopology => {
                self.require_topology_owner()?;
                let service = self
                    .topology
                    .lock()
                    .map_err(|_| anyhow::anyhow!("topology handle poisoned"))?
                    .take();
                if let Some(service) = service {
                    service.shutdown().await;
                }
                Ok(json!({"running":false}))
            }
            Command::AdvanceScaleIn { request } => {
                self.require_topology_owner()?;
                ensure!(self.topology_running()?, "topology controller is stopped");
                let control = self
                    .retirement
                    .get_or_try_init(|| async {
                        Ok::<_, anyhow::Error>(
                            self.fleet_control(&m.catalog)?
                                .with_node_observer(self.cells.clone())
                                .with_removal_verifier(self.archive_verifier().await?)?,
                        )
                    })
                    .await?;
                Ok(serde_json::to_value(
                    control
                        .advance_scale_in(&m.config.owner, *request, Duration::from_secs(25))
                        .await?,
                )?)
            }
            Command::BeginTopology { request } => {
                self.require_topology_owner()?;
                ensure!(self.topology_running()?, "topology controller is stopped");
                ensure!(
                    request.keep.contains(&hex::encode(self.node.bytes())),
                    "keep set must retain the lab controller"
                );
                Ok(serde_json::to_value(
                    self.fleet_control(&m.catalog)?
                        .begin(&m.config.owner, *request, TIMEOUT)
                        .await?,
                )?)
            }
            Command::ObserveVoters { ordinal } => self.observe_voters(ordinal).await,
            Command::Capacity { request } => {
                ensure!(
                    request.attestation.boot.node == self.node.bytes(),
                    "capacity request must name this node"
                );
                if let Some(host) = &m.config.ec2 {
                    host.check(&request.attestation)?;
                } else {
                    ensure!(
                        self.container.is_some(),
                        "missing container resource binding"
                    );
                }
                if request.action == FleetCapacityAction::Activate
                    && request.identity.expected_revision == cut.revision()
                {
                    // Ready -> exact immutable container binding -> live resource
                    // measurement -> Active. Failure never admits placement.
                    if let Some(container) = &self.container {
                        container
                            .isolation
                            .bind_node(self.node, &container.id, TIMEOUT)
                            .await?;
                        container.resources.observe(self.node, TIMEOUT).await?;
                    }
                }
                // An older revision can only reconcile its committed receipt:
                // native admission refuses a new mutation at any other root.
                // Do not require a still-running process/Engine for that receipt.
                let accepted = m
                    .catalog
                    .admit_node_capacity(
                        &cut,
                        &request,
                        &self.cells,
                        std::slice::from_ref(&m.directory),
                        TIMEOUT,
                    )
                    .await?;
                Ok(
                    json!({"revision":accepted.applied_revision(), "state":format!("{:?}",accepted.state())}),
                )
            }
            Command::InitializeArchive { history } => {
                self.initialize_archive(history.scope(m)?, history.ordinal)
                    .await?;
                Ok(json!({"archive_initialized": true}))
            }
            Command::Enroll { cell } => {
                let cell = cell as usize;
                let handle = self.cells.cell(m.layout.history(cell)?)?;
                let receipt = handle.enroll(m.layout.enrollment(cell)?, TIMEOUT).await?;
                Ok(
                    json!({"enrolled":true,"cell":cell,"durability":format!("{:?}",receipt.durability())}),
                )
            }
            Command::Reserve {
                request,
                history,
                voters,
            } => {
                ensure!(
                    voters
                        .iter()
                        .all(|n| (1..=m.config.initial_nodes()).contains(n)),
                    "unknown initial voter"
                );
                ensure!(
                    voters == m.config.placement()?.voters(history.ordinal as usize),
                    "initial voters differ from frozen placement"
                );
                let selected = m
                    .layout
                    .groups
                    .get(history.ordinal as usize)
                    .context("group outside layout")?;
                ensure!(
                    history.scope(m)? == selected.history,
                    "physical history differs from layout"
                );
                let proposal = m.layout.spec(
                    history.ordinal as usize,
                    voters
                        .into_iter()
                        .map(|n| {
                            Ok(InitialMember {
                                node: NodeId::new([n; 16])?,
                                member: MemberId::new(u64::from(n))?,
                            })
                        })
                        .collect::<Result<_>>()?,
                )?;
                let reserved = m
                    .catalog
                    .reserve_birth(
                        &cut,
                        &request,
                        &m.directory,
                        proposal,
                        &m.declaration.class,
                        TIMEOUT,
                    )
                    .await?;
                // Standby selects no routes. Confirm publishes the complete
                // reserved range map before materializing an individual birth.
                Ok(json!({"reserved": true, "revision":reserved.commit.applied_revision}))
            }
            Command::Confirm { request, history } => {
                self.select_initial_ranges().await?;
                let scope = history.scope(m)?;
                let auth = m
                    .catalog
                    .recover_birth_reservation(&cut, &m.directory, &scope, TIMEOUT)
                    .await?;
                // Confirmation materializes the exact originally reserved
                // birth against the now-selected directory route.
                let committed = m
                    .catalog
                    .confirm_birth(&cut, &request, &m.directory, &auth, TIMEOUT)
                    .await?;
                Ok(json!({"revision":committed.applied_revision}))
            }
            Command::ActivateInitial { history } => {
                let scope = history.scope(m)?;
                let auth = m.catalog.authorize_group(&cut, &scope, TIMEOUT).await?;
                let guard = RaftCellsOperator::new(&self.cells)
                    .activate_managed_initial_group(auth, TIMEOUT)
                    .await?;
                Ok(
                    json!({"changed_at":guard.changed_at.get(), "consumed_sequence":guard.consumed_sequence}),
                )
            }
        }
    }

    async fn status(&self) -> Result<Value> {
        let catalog = &self.managed.status_catalog;
        let cut = catalog.read(TIMEOUT).await?;
        let auth = catalog.authorize_host(&cut, self.node, TIMEOUT).await?;
        let view = RaftCellsOperator::new(&self.cells)
            .inspect_peer_node(self.node, cut.revision(), TIMEOUT)
            .await?
            .view;
        let topology = if self.managed.config.nodes >= 5 {
            let status = self.fleet_control(catalog)?.status(TIMEOUT).await?;
            ensure!(
                status.observed_revision == cut.revision(),
                "fleet status changed during observation"
            );
            Some(status)
        } else {
            None
        };
        let worker = self
            .topology
            .lock()
            .map_err(|_| anyhow::anyhow!("topology handle poisoned"))?
            .as_ref()
            .map(FleetMovementService::status);
        let progress = worker.as_ref().map(|status| {
            json!({
                "rounds": status.poll_rounds,
                "consecutive_failures": status.consecutive_round_failures,
                "last_failure": status.last_round_failure.map(|failure| format!("{failure:?}")),
                "checked": status.topology.as_ref().map(|s| s.histories_checked),
                "planned": status.topology.as_ref().and_then(|s| s.planned_movements),
                "attempts": status.execution_attempts,
                "settled": status.settled_movements,
                // A successful polling round can still contain a failing move.
                "work": status.work.iter().map(|entry| json!({
                    "phase": entry.phase.map(|phase| format!("{phase:?}")),
                    "consecutive_failures": entry.consecutive_failures,
                    "last_failure": entry.last_failure.map(|failure| format!("{failure:?}")),
                    "needs_operator": entry.needs_operator,
                })).collect::<Vec<_>>(),
            })
        });
        Ok(
            json!({"revision":cut.revision(), "state":format!("{:?}",auth.state()),
            "boot":view.fleet_boot, "profile_digest":fleet_capacity_profile_digest(&view.node.profile)?,
            "groups":view.node.groups, "reserved_bytes":view.node.reserved_bytes,
            "bounded_buffer_bytes":view.startup_bounds.bounded_buffer_bytes,
            "registered_histories":view.registered_histories, "trust_revision":view.fleet_trust_revision,
            "group_capacity":view.node.profile.group_capacity, "durable_bytes":view.node.profile.byte_capacity,
            "recovery":self.recovery_status()?, "topology":topology,
            "topology_worker":progress, "topology_running":worker.is_some_and(|s| s.running)}),
        )
    }
}

pub fn router(
    managed: Arc<Managed>,
    cells: RaftCells,
    node: NodeId,
    secret: String,
) -> Result<axum::Router> {
    let container = if managed.config.ec2.is_some() {
        None
    } else {
        let id = ContainerId::new(
            std::fs::read_to_string(format!("/config/container{}", node.bytes()[0]))?.trim(),
        )?;
        let isolation = FleetDockerIsolation::new(
            managed.catalog.clone(),
            Docker::new("/var/run/docker.sock"),
            &managed.config.owner,
            vec![managed.directory.clone()],
        )?;
        let resources = FleetDockerResources::new(
            isolation.clone(),
            cells.clone(),
            managed.config.resources.clone(),
        )?;
        Some(Container {
            isolation,
            resources,
            id,
        })
    };
    let api = Arc::new(Api {
        managed,
        cells,
        node,
        container,
        turn: Mutex::new(()),
        retirement: tokio::sync::OnceCell::new(),
        recovery: std::sync::Mutex::new(None),
        topology: std::sync::Mutex::new(None),
    });
    Ok(axum::Router::new().route(
        "/fleet",
        axum::routing::any(move |request: axum::extract::Request| {
            let api = api.clone();
            let secret = secret.clone();
            async move {
                use axum::http::{Method, StatusCode};
                if request
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    != Some(format!("Bearer {secret}").as_str())
                {
                    return (
                        StatusCode::UNAUTHORIZED,
                        json!({"error":"unauthorized"}).to_string(),
                    );
                }
                let method = request.method().clone();
                if method != Method::GET && method != Method::POST {
                    return (StatusCode::METHOD_NOT_ALLOWED, "method not allowed".into());
                }
                let result = api
                    .managed
                    .domain
                    .run(async {
                        let normal = Duration::from_secs(30);
                        let command = if method == Method::GET {
                            None
                        } else {
                            let bytes = cellule::asyncrt::timeout(
                                normal,
                                axum::body::to_bytes(request.into_body(), 16 * 1024),
                            )
                            .await
                            .context("reading deployment request timed out")??;
                            Some(serde_json::from_slice(&bytes)?)
                        };
                        // The first confirmation checks every physical birth
                        // before publishing one complete map. Keep individual
                        // catalog calls and normal operations at their limits.
                        let timeout = if matches!(command, Some(Command::Confirm { .. }))
                            && api.managed.config.ec2.is_some()
                            && api.managed.layout.groups.len() > 10
                        {
                            Duration::from_secs(300)
                        } else {
                            normal
                        };
                        cellule::asyncrt::timeout(timeout, async {
                            match command {
                                None => api.status().await,
                                Some(command) => api.command(command).await,
                            }
                        })
                        .await
                        .context("deployment operation timed out; reconcile the exact request")?
                    })
                    .await;
                match result {
                    Ok(Ok(value)) => (StatusCode::OK, value.to_string()),
                    error => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error":format!("{error:?}"),
                    "outcome":"unconfirmed; retain and reconcile the original request"})
                        .to_string(),
                    ),
                }
            }
        }),
    ))
}
