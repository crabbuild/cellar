// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Read-only checks against the owned group's durable roster and static peers.
use super::*;
use crate::raft::{catalog::CatalogError, completion::RuntimeError, member_state::RepairPlan};
use cellar_logic::{cell_group::GroupRoute, consensus::LogPosition};

/// Descriptive preflight for one replacement request. It records the selected
/// route, committed roster and last accepted standby view at the time of the
/// observation. Use this snapshot for planning an operator action.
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

impl RaftGroupHandle {
    /// Compare a replacement request to a fresh quorum observation of this
    /// unmanaged group and to the current selected route. The expected
    /// membership revision must match. The standby must have a distinct node
    /// and disk and an accepted static directory view for this cluster.
    ///
    /// Request a new observation after a route, roster or standby change.
    /// A replacement still requires seed availability, durable admission and
    /// a separately authorized configuration change.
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
            let directory = core
                .host
                .directory(group.history)
                .map_err(|error| match error {
                    CellDispatchError::Runtime(error) => error,
                    _ => RuntimeError::Invalid("unmanaged replacement namespace".into()),
                })?;
            super::drain::within(&group.owner.handle.domain, deadline, async {
                directory
                    .require_unmanaged_selected_route(route)
                    .await
                    .map_err(|error| match error {
                        CatalogError::Fenced => RuntimeError::StaleCompletion,
                        CatalogError::ManagedAdmissionRequired => {
                            RuntimeError::Invalid("unmanaged replacement namespace".into())
                        }
                        CatalogError::Runtime(error) => error,
                        _ => RuntimeError::NotReady,
                    })
            })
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
                standby: NodeIdentity {
                    node: standby.peer().node,
                    disk: standby.peer().disk,
                    process: standby.peer().process,
                },
                standby_engine: standby.storage_instance(),
                standby_revision: standby.revision(),
            })
        }
    }
}
