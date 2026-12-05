// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Learners keep one physical preparation through grant, install and
//! attachment. Neither a reservation nor a staged mapping can create genesis.
use super::*;
use crate::application::consensus::LearnerActivation;
use crate::raft::{
    cache::GroupLog,
    cell_groups::{checkpoint::UnmanagedRepairSeed, CellGroupBirth},
    fleet_catalog::{FleetHostAuthorization, FleetPermitAuthorization},
    member_state::{members, FleetPermitPhase},
    storage::{LogError, ReplicaLog},
    transport::{CellGroupSeedError, CellGroupSeedSession, GroupRoute as PhysicalRoute, RaftPeer},
    transport_options::RaftPeerNode,
};
use cellar_logic::{
    cell_group::GroupHistory,
    consensus::{MemberId, NodeId, ReplicaIdentity},
};

#[derive(Clone)]
pub(super) struct Admission {
    authorization: FleetPermitAuthorization,
    pub member: MemberId,
    source: MemberId,
    source_node: NodeId,
    from_s3: bool,
}

impl Admission {
    pub fn new(
        route: &GroupRoute,
        host: &FleetHostAuthorization,
        authorization: FleetPermitAuthorization,
        activation: LearnerActivation,
    ) -> Result<Self, CellGroupControllerError> {
        let replacement = authorization
            .permit()
            .replacement()
            .map_err(|e| catalog_error(CatalogError::Log(e)))?;
        let boot = host
            .boot_binding()
            .map_err(CatalogError::from)
            .map_err(catalog_error)?;
        if !authorization.matches_scope(&route.history)
            || authorization.permit().binding().fleet() != host.fleet()
            || authorization.target_boot() != Some(&boot)
            || replacement.member != activation.member
            || replacement.node != host.node()
            || replacement.disk != host.disk()
            || activation.member == activation.source
            || activation.source_node == host.node()
        {
            return Err(CellGroupControllerError::Invalid(
                "managed learner admission",
            ));
        }
        Ok(Self {
            authorization,
            member: activation.member,
            source: activation.source,
            source_node: activation.source_node,
            from_s3: activation.from_s3,
        })
    }

    pub(super) fn check_installed(
        &self,
        group: &GroupLog<GroupHistory>,
    ) -> Result<(), CellGroupControllerError> {
        let cache = group.read().map_err(RuntimeError::from)?;
        let status = cache
            .membership
            .fleet_status()
            .ok_or(CellGroupControllerError::Invalid(
                "missing learner fleet guard",
            ))?;
        let permit = self.authorization.permit();
        if group.identity().member != self.member
            || status.permit.as_ref() != Some(permit)
            || &status.binding != permit.binding()
            || status.consumed_sequence != permit.sequence()
            || !matches!(
                status.phase,
                Some(
                    FleetPermitPhase::Seeding
                        | FleetPermitPhase::Joint
                        | FleetPermitPhase::Complete
                )
            )
        {
            return Err(CellGroupControllerError::Invalid(
                "installed learner permit",
            ));
        }
        Ok(())
    }
}

pub(super) fn same_admission(a: Option<&Admission>, b: Option<&Admission>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            // A source endpoint is a fresh-attempt hint, not destination
            // ownership. Leader failure must not strand the exact retained
            // boot/member/permit. A running attempt keeps its original hint;
            // the next attempt reauthorizes its source quorum independently.
            a.authorization.permit() == b.authorization.permit()
                && a.authorization.target_boot() == b.authorization.target_boot()
                && a.member == b.member
                && a.from_s3 == b.from_s3
        }
        _ => false,
    }
}

#[derive(Clone)]
pub(super) struct UnmanagedAdmission {
    pub seed: UnmanagedRepairSeed,
    pub deadline: u64,
    source: MemberId,
    source_node: NodeId,
}

impl UnmanagedAdmission {
    pub fn new(
        seed: UnmanagedRepairSeed,
        activation: LearnerActivation,
        deadline: u64,
    ) -> Result<Self, CellGroupControllerError> {
        let replacement = &seed.plan.replacement;
        if activation.from_s3
            || replacement.member != activation.member
            || replacement.node != seed.standby.node
            || replacement.disk != seed.standby.disk
            || activation.member == activation.source
            || activation.source_node == seed.standby.node
            || seed.started_at <= seed.plan.expected_revision
        {
            return Err(CellGroupControllerError::Invalid(
                "unmanaged learner admission",
            ));
        }
        Ok(Self {
            seed,
            deadline,
            source: activation.source,
            source_node: activation.source_node,
        })
    }

    pub fn check_live(&self, log: &ReplicaLog) -> Result<(), CellGroupControllerError> {
        let now = log
            .domain()
            .mono_ms()
            .map_err(|_| CellGroupControllerError::Closed)?;
        if now >= self.deadline {
            return Err(RuntimeError::DeadlineExceeded.into());
        }
        let local = log.limits();
        if self.deadline - now > 60_000
            || self.seed.standby.node != local.node
            || self.seed.standby.disk != local.disk
            || self.seed.standby.process != local.process
            || self.seed.engine != log.storage_instance().map_err(RuntimeError::from)?
        {
            return Err(CellGroupControllerError::Invalid("unmanaged learner boot"));
        }
        Ok(())
    }
}

#[derive(Clone)]
enum SeedReceipt {
    Managed(Box<Admission>),
    Unmanaged(UnmanagedRepairSeed),
}

impl SeedReceipt {
    fn check_installed(
        &self,
        group: &GroupLog<GroupHistory>,
    ) -> Result<(), CellGroupControllerError> {
        match self {
            Self::Managed(admission) => admission.check_installed(group),
            Self::Unmanaged(seed) => {
                let cache = group.read().map_err(RuntimeError::from)?;
                let local = group.identity();
                if local.member != seed.plan.replacement.member
                    || local.node_identity() != seed.standby
                    || cache
                        .group_seed
                        .is_none_or(|index| index < seed.started_at.get())
                    || !cache.conf_state.learners.contains(&local.member.get())
                {
                    return Err(CellGroupControllerError::Invalid(
                        "installed unmanaged learner",
                    ));
                }
                seed.check_membership(&cache.membership)
                    .map_err(|error| CellGroupControllerError::Checkpoint(Arc::new(error)))
            }
        }
    }

    fn trust_revision(&self) -> Option<u64> {
        match self {
            Self::Managed(admission) => Some(admission.authorization.minimum_trust_revision()),
            Self::Unmanaged(_) => None,
        }
    }
}

pub(super) struct Staged {
    pub prepared: prepare::Prepared,
    session: CellGroupSeedSession,
    birth: CellGroupBirth,
    config: Arc<Config>,
    transport: RaftTransport,
    receipt: SeedReceipt,
    _parallel: tokio::sync::OwnedSemaphorePermit,
}

impl Staged {
    pub async fn install(self) -> Result<CellGroupRegistration, CellGroupControllerError> {
        let (permit, current) = self
            .session
            .install(self.prepared.applier.clone())
            .await
            .map_err(seed_error)?;
        self.receipt.check_installed(permit.group())?;
        let route = physical_route(
            &self.birth,
            permit.group(),
            &self.config,
            &self.transport,
            self.receipt.trust_revision(),
        )?;
        Ok(CellGroupRegistration {
            permit,
            current,
            applier: self.prepared.applier,
            transport: route,
        })
    }
}

pub(super) enum Selection<'a> {
    Managed {
        host: &'a FleetHostAuthorization,
        admission: &'a Admission,
    },
    Unmanaged(&'a UnmanagedAdmission),
}

impl Selection<'_> {
    fn receipt(&self) -> SeedReceipt {
        match self {
            Self::Managed { admission, .. } => SeedReceipt::Managed(Box::new((*admission).clone())),
            Self::Unmanaged(admission) => SeedReceipt::Unmanaged(admission.seed.clone()),
        }
    }

    pub(super) async fn bootstrap(
        &self,
        directory: &RangeDirectory,
        birth: &CellGroupBirth,
        log: &ReplicaLog,
    ) -> Result<crate::raft::cell_groups::CellGroupBootstrapPermit, CellGroupControllerError> {
        let permit = match self {
            Self::Managed { host, admission } => {
                directory
                    .bootstrap_managed_joined_group_member(birth, admission.member, log, host)
                    .await
            }
            Self::Unmanaged(admission) => {
                directory
                    .bootstrap_joined_group_member(
                        birth,
                        admission.seed.plan.replacement.member,
                        log,
                    )
                    .await
            }
        }
        .map_err(catalog_error)?;
        self.receipt().check_installed(permit.group())?;
        Ok(permit)
    }

    fn members(&self) -> (MemberId, MemberId, NodeId) {
        match self {
            Self::Managed { admission, .. } => {
                (admission.member, admission.source, admission.source_node)
            }
            Self::Unmanaged(admission) => (
                admission.seed.plan.replacement.member,
                admission.source,
                admission.source_node,
            ),
        }
    }
}

pub(super) struct Recovery<'a> {
    pub directory: &'a RangeDirectory,
    pub birth: &'a CellGroupBirth,
    pub config: &'a Arc<Config>,
    pub runtime: &'a CellGroupRuntime,
    pub transport: &'a RaftTransport,
    pub selection: Selection<'a>,
    pub deadline: u64,
}

impl Recovery<'_> {
    pub(super) async fn recover(
        self,
        resources: prepare::Resources,
        parallel: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<prepare::Recovery, CellGroupControllerError> {
        let Self {
            directory,
            birth,
            config,
            runtime,
            transport,
            selection,
            deadline,
        } = self;
        let prepare::Resources { existing, archive } = resources;
        let log = runtime.log();
        let installed = match log.cell_group(&birth.route().history) {
            Ok(group) => group
                .read()
                .map_err(RuntimeError::from)?
                .group_seed
                .is_some(),
            Err(LogError::NotFound) => false,
            Err(error) => return Err(RuntimeError::from(error).into()),
        };
        let images = config.images(directory)?;
        let receipt = selection.receipt();
        if installed {
            // A lost install response selects this same durable receipt and claim.
            let permit = selection.bootstrap(directory, birth, log).await?;
            let prepared =
                prepare::recover_pages(config, runtime, permit.group().clone(), images, existing)
                    .await?;
            let route = physical_route(
                birth,
                permit.group(),
                config,
                transport,
                receipt.trust_revision(),
            )?;
            return Ok(prepare::Recovery::Ready(CellGroupRegistration {
                permit,
                current: prepared.current,
                applier: prepared.applier,
                transport: route,
            }));
        }
        let (member, source_member, source_node) = selection.members();
        let peer = match &selection {
            Selection::Managed { admission, .. } => transport
                .managed_group_peer(
                    &birth.route().history,
                    source_node,
                    admission.authorization.minimum_trust_revision(),
                )
                .map_err(CellGroupControllerError::Transport)?,
            Selection::Unmanaged(_) => {
                // Birth IDs get their physical binding from the catalog.
                // The authenticated checkpoint binds any subsequently joined
                // source and proves that it is currently a voter.
                if birth
                    .voters()
                    .iter()
                    .chain(birth.learners())
                    .find(|member| member.member == source_member)
                    .is_some_and(|member| member.node != source_node)
                {
                    return Err(CellGroupControllerError::Invalid(
                        "unmanaged seed source birth binding",
                    ));
                }
                unmanaged_peer(config, transport, source_node)?
            }
        };
        let local = log.limits();
        let target = ReplicaIdentity {
            scope: birth.route().history,
            member,
            node: local.node,
            disk: local.disk,
            process: local.process,
        };
        let source = RaftPeer {
            replica: ReplicaIdentity {
                scope: target.scope,
                member: source_member,
                node: peer.node,
                disk: peer.disk,
                process: peer.process,
            },
            label: peer.label,
            server_name: peer.server_name,
            control_address: peer.control_address,
            data_address: peer.data_address,
            query_address: peer.query_address,
        };
        let session = match selection {
            Selection::Managed { host, admission } if admission.from_s3 => {
                let archive = archive.ok_or(CellGroupControllerError::Invalid(
                    "S3 learner resources unavailable",
                ))?;
                transport
                    .prepare_managed_group_archive_seed(
                        target,
                        source,
                        directory.clone(),
                        birth.clone(),
                        deadline,
                        crate::raft::transport::ManagedArchiveSeed {
                            host: host.clone(),
                            authorization: admission.authorization.clone(),
                            archive,
                        },
                    )
                    .await
            }
            Selection::Managed { host, admission } => {
                transport
                    .prepare_managed_group_seed(
                        target,
                        source,
                        directory.clone(),
                        birth.clone(),
                        deadline,
                        crate::raft::transport::ManagedPeerSeed {
                            host: host.clone(),
                            authorization: admission.authorization.clone(),
                        },
                    )
                    .await
            }
            Selection::Unmanaged(admission) => {
                Box::pin(transport.prepare_unmanaged_repair_seed(
                    target,
                    source,
                    directory.clone(),
                    birth.clone(),
                    deadline,
                    &admission.seed,
                ))
                .await
            }
        }
        .map_err(seed_error)?;
        let prepared =
            prepare::recover_pages(config, runtime, session.group().clone(), images, existing)
                .await?;
        Ok(prepare::Recovery::Seed(Staged {
            prepared,
            session,
            birth: birth.clone(),
            config: config.clone(),
            transport: transport.clone(),
            receipt,
            _parallel: parallel,
        }))
    }
}

fn unmanaged_peer(
    config: &Config,
    transport: &RaftTransport,
    node: NodeId,
) -> Result<RaftPeerNode, CellGroupControllerError> {
    let configured = config
        .settings
        .peers
        .iter()
        .find(|peer| peer.node == node)
        .ok_or(CellGroupControllerError::Invalid(
            "unconfigured unmanaged seed peer",
        ))?;
    let observed = transport
        .observed_peer(node)
        .map_err(CellGroupControllerError::Transport)?;
    Ok(observed.unwrap_or_else(|| configured.clone()))
}

fn physical_route(
    birth: &CellGroupBirth,
    group: &GroupLog<GroupHistory>,
    config: &Config,
    transport: &RaftTransport,
    minimum_revision: Option<u64>,
) -> Result<PhysicalRoute<GroupHistory>, CellGroupControllerError> {
    let bindings = {
        let cache = group.read().map_err(RuntimeError::from)?;
        members(&cache.conf_state)
            .into_iter()
            .map(|id| {
                let member = MemberId::new(id)
                    .map_err(|_| CellGroupControllerError::Invalid("member id"))?;
                let binding = cache
                    .membership
                    .joined(member)
                    .map_err(RuntimeError::from)?
                    .map(|(b, _)| (b.node, b.disk));
                let node = binding
                    .map(|b| b.0)
                    .or_else(|| {
                        birth
                            .voters()
                            .iter()
                            .chain(birth.learners())
                            .find(|b| b.member == member)
                            .map(|b| b.node)
                    })
                    .ok_or(CellGroupControllerError::Invalid("member node binding"))?;
                Ok((member, node, binding.map(|b| b.1)))
            })
            .collect::<Result<Vec<_>, CellGroupControllerError>>()?
    };
    // Resolve after the group read guard drops. Each endpoint is independently
    // checked against rooted trust again by physical registration.
    let mut peers = Vec::new();
    for (member, node, disk) in bindings {
        let peer = if let Some(minimum_revision) = minimum_revision {
            match transport.managed_group_peer(&birth.route().history, node, minimum_revision) {
                Ok(peer) => peer,
                Err(TransportError::StalePeer | TransportError::Refused)
                    if node != group.identity().node =>
                {
                    continue
                }
                Err(error) => return Err(CellGroupControllerError::Transport(error)),
            }
        } else {
            unmanaged_peer(config, transport, node)?
        };
        if disk.is_some_and(|disk| disk != peer.disk) {
            return Err(CellGroupControllerError::Invalid(
                "joined member disk changed",
            ));
        }
        peers.push(RaftPeer {
            replica: ReplicaIdentity {
                scope: birth.route().history,
                member,
                node,
                disk: peer.disk,
                process: peer.process,
            },
            label: peer.label,
            server_name: peer.server_name,
            control_address: peer.control_address,
            data_address: peer.data_address,
            query_address: peer.query_address,
        });
    }
    Ok(PhysicalRoute {
        scope: birth.route().history,
        schema_digest: birth.route().schema_digest,
        revision: config.settings.peer_revision,
        peers,
    })
}

fn seed_error(error: CellGroupSeedError) -> CellGroupControllerError {
    match error {
        CellGroupSeedError::Transport(e) => CellGroupControllerError::Transport(e),
        CellGroupSeedError::Catalog(e) => catalog_error(e),
        CellGroupSeedError::Log(e) => RuntimeError::from(e).into(),
        CellGroupSeedError::Checkpoint(e) => CellGroupControllerError::Checkpoint(Arc::new(e)),
        CellGroupSeedError::Archive(e) => {
            CellGroupControllerError::Archive(Arc::new(CellGroupArchiveControlError::Archive(*e)))
        }
    }
}
