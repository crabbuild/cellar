// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Whole-group static learner admission and abort, backed by a quorum read.
use super::membership::{CellGroupControlError, Change as MembershipChange};
use super::*;
use crate::raft::{
    catalog::CatalogError,
    completion::RuntimeError,
    member_state::{RepairPhase, RepairPlan},
    transport::RaftTransport,
};
use cellar_logic::{
    cell_group::GroupRoute,
    consensus::{LogIndex, LogPosition},
};

/// Descriptive preflight for one replacement request. It records the selected
/// route, committed roster and last accepted standby view at the time of the
/// observation. Admission compares these expectations with current authority.
#[derive(Clone, Debug)]
pub struct UnmanagedReplacementPreflight {
    pub route: GroupRoute,
    pub plan: RepairPlan,
    pub barrier: LogPosition,
    pub voters: Vec<(MemberId, NodeIdentity)>,
    pub learners: Vec<(MemberId, NodeIdentity)>,
    pub standby: NodeIdentity,
    pub standby_engine: EngineInstanceId,
    pub standby_revision: u64,
}

pub(super) enum Change {
    Start {
        plan: RepairPlan,
        route: Box<GroupRoute>,
        barrier: LogPosition,
        standby: NodeIdentity,
        standby_engine: EngineInstanceId,
        standby_revision: u64,
    },
    Abort {
        plan: RepairPlan,
        started_at: LogIndex,
    },
}

impl Change {
    pub(super) fn satisfied(
        &self,
        observed: &CellGroupQuorumMembership,
        admitted: Option<LogPosition>,
    ) -> Result<bool, RuntimeError> {
        if !observed.root().is_active() || observed.membership().fleet_status().is_some() {
            return Err(RuntimeError::Invalid("unmanaged replacement source".into()));
        }
        let (plan, wanted) = match self {
            Self::Start { plan, route, .. } => {
                if route.as_ref() != observed.root().route() {
                    return Err(RuntimeError::StaleCompletion);
                }
                (plan, RepairPhase::Seeding)
            }
            Self::Abort { plan, .. } => (plan, RepairPhase::Aborted),
        };
        let Some(repair) = observed.membership().repair_status()? else {
            return Ok(false);
        };
        if repair.plan.id != plan.id {
            return Ok(false);
        }
        if repair.plan != *plan
            || matches!(self, Self::Abort { started_at, .. } if *started_at != repair.started_at)
        {
            return Err(RuntimeError::StaleCompletion);
        }
        if repair.phase != wanted {
            if wanted == RepairPhase::Aborted && repair.phase == RepairPhase::Seeding {
                return Ok(false);
            }
            return Err(RuntimeError::StaleCompletion);
        }
        Ok(admitted.is_none_or(|position| position.index == repair.changed_at))
    }

    pub(super) fn prepare(
        &self,
        observed: &CellGroupQuorumMembership,
        transport: &RaftTransport,
        deadline: u64,
    ) -> Result<CellGroupMembershipChange, RuntimeError> {
        if observed.status().leader != Some(observed.replica().member.get()) {
            return Err(RuntimeError::NotLeader);
        }
        let change = match self {
            Self::Start {
                plan,
                barrier,
                standby,
                standby_engine,
                standby_revision,
                ..
            } => {
                if barrier.term != observed.barrier().term
                    || barrier.index > observed.barrier().index
                    || plan.expected_revision != observed.membership().revision()
                {
                    return Err(RuntimeError::StaleCompletion);
                }
                let (_, current) =
                    transport.unmanaged_replacement_endpoints(observed, &plan.replacement)?;
                if *standby != current.identity
                    || *standby_engine != current.engine
                    || *standby_revision != current.revision
                {
                    return Err(RuntimeError::StaleCompletion);
                }
                CellGroupMembershipChange::unmanaged_repair_start(
                    observed,
                    plan,
                    transport.clone(),
                    current,
                    deadline,
                )?
            }
            Self::Abort { plan, started_at } => {
                if observed.membership().revision() != *started_at {
                    return Err(RuntimeError::StaleCompletion);
                }
                CellGroupMembershipChange::unmanaged_repair_abort(
                    observed,
                    plan,
                    *started_at,
                    transport.clone(),
                    deadline,
                )?
            }
        };
        Ok(change)
    }
}

impl RaftGroupHandle {
    /// Compare a replacement request to a fresh quorum observation of this
    /// unmanaged group and to the current selected route. The expected
    /// membership revision must match. The standby must have a distinct node
    /// and disk and an accepted static directory view for this cluster.
    ///
    /// Request a new observation after a route, term, roster or standby change.
    /// Pass the observation to `begin_unmanaged_repair` on the active leader.
    pub fn preflight_unmanaged_replacement(
        &self,
        plan: RepairPlan,
        timeout: Duration,
    ) -> impl Future<Output = Result<UnmanagedReplacementPreflight, RuntimeError>> + Send + 'static
    {
        let deadline = if crate::application::consensus::class::callback_active() {
            Err(RuntimeError::Invalid(
                "group repair callback context".into(),
            ))
        } else {
            self.control_deadline(timeout)
        };
        let group = self.clone();
        async move {
            let deadline = deadline?;
            group.control_live(deadline)?;
            let core = &group.owner.handle.core;
            if core.managed.is_some() {
                return Err(RuntimeError::Invalid("unmanaged replacement owner".into()));
            }
            let observed = core
                .runtime
                .quorum_membership(group.history, deadline)
                .await?;
            if observed.membership().revision() != plan.expected_revision {
                return Err(RuntimeError::StaleCompletion);
            }
            if !observed.root().is_active() || observed.membership().fleet_status().is_some() {
                return Err(RuntimeError::Invalid("unmanaged replacement source".into()));
            }
            observed.membership().bind_repair_start(
                &mut ::raft::prelude::ConfChangeV2::default(),
                observed.configuration(),
                &plan,
            )?;

            let route = observed.root().route();
            group
                .require_unmanaged_repair_route(route, deadline)
                .await?;
            let (physical, standby) = core
                .transport
                .unmanaged_replacement_endpoints(&observed, &plan.replacement)?;
            let mut voters = Vec::new();
            let mut learners = Vec::new();
            for peer in &physical.peers {
                let member = peer.replica.member;
                let endpoint = (member, peer.replica.node_identity());
                if observed.configuration().voters.contains(&member.get()) {
                    voters.push(endpoint);
                } else {
                    learners.push(endpoint);
                }
            }
            voters.sort_unstable_by_key(|(member, _)| *member);
            learners.sort_unstable_by_key(|(member, _)| *member);
            group.control_live(deadline)?;
            Ok(UnmanagedReplacementPreflight {
                route: route.clone(),
                plan,
                barrier: observed.barrier(),
                voters,
                learners,
                standby: standby.identity,
                standby_engine: standby.engine,
                standby_revision: standby.revision,
            })
        }
    }

    /// Admit the exact preflight plan as a nonvoting learner on the current
    /// group leader. The result proves durable apply over a fresh quorum. An
    /// exact retry can observe the existing learner after a leadership change.
    pub fn begin_unmanaged_repair(
        &self,
        preflight: UnmanagedReplacementPreflight,
        timeout: Duration,
    ) -> impl Future<Output = Result<CellGroupQuorumMembership, CellGroupControlError>> + Send + 'static
    {
        let UnmanagedReplacementPreflight {
            route,
            plan,
            barrier,
            standby,
            standby_engine,
            standby_revision,
            ..
        } = preflight;
        self.unmanaged_repair_change(
            Change::Start {
                plan,
                route: Box::new(route),
                barrier,
                standby,
                standby_engine,
                standby_revision,
            },
            timeout,
        )
    }

    /// Remove the nonvoting learner for this exact plan on the active leader.
    /// `started_at` is the membership revision that admitted the learner. A
    /// fresh quorum can prove an exact retry after the learner was removed.
    pub fn abort_unmanaged_repair(
        &self,
        plan: RepairPlan,
        started_at: LogIndex,
        timeout: Duration,
    ) -> impl Future<Output = Result<CellGroupQuorumMembership, CellGroupControlError>> + Send + 'static
    {
        self.unmanaged_repair_change(Change::Abort { plan, started_at }, timeout)
    }

    fn unmanaged_repair_change(
        &self,
        change: Change,
        timeout: Duration,
    ) -> impl Future<Output = Result<CellGroupQuorumMembership, CellGroupControlError>> + Send + 'static
    {
        let admitted = self
            .owner
            .metadata_admission(timeout, 64 * 1024)
            .map_err(super::repair::admission_error);
        let group = self.clone();
        async move {
            let (deadline, _memory) = admitted.map_err(CellGroupControlError::Refused)?;
            group
                .change_membership(
                    MembershipChange::UnmanagedRepair(Box::new(change)),
                    deadline,
                )
                .await
        }
    }

    pub(super) async fn require_unmanaged_repair_route(
        &self,
        route: &GroupRoute,
        deadline: u64,
    ) -> Result<(), RuntimeError> {
        self.control_live(deadline)?;
        let core = &self.owner.handle.core;
        if core.managed.is_some() || route.history != self.history {
            return Err(RuntimeError::Invalid("unmanaged replacement owner".into()));
        }
        let directory = core
            .host
            .directory(self.history)
            .map_err(|error| match error {
                CellDispatchError::Runtime(error) => error,
                _ => RuntimeError::Invalid("unmanaged replacement namespace".into()),
            })?;
        let domain = &self.owner.handle.domain;
        super::drain::within(domain, deadline, async {
            domain
                .run(Box::pin(directory.require_unmanaged_selected_route(route)))
                .await
                .map_err(|_| RuntimeError::Closed)?
                .map_err(|error| match error {
                    CatalogError::Fenced => RuntimeError::StaleCompletion,
                    CatalogError::ManagedAdmissionRequired => {
                        RuntimeError::Invalid("unmanaged replacement namespace".into())
                    }
                    CatalogError::Runtime(error) => error,
                    _ => RuntimeError::NotReady,
                })
        })
        .await
    }
}
