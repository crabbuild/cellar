// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Learner startup belongs to the node's retained provisioning owner.
use super::startup::{admission_error, catalog_error};
use super::*;
use crate::raft::cell_groups::{DispatchFailure, DispatchFault};
use crate::raft::{
    catalog::CatalogError,
    cell_groups::checkpoint::UnmanagedRepairSeed,
    completion::RuntimeError,
    fleet_catalog::{FleetGroupAuthorization, FleetPermitAuthorization},
    member_state::{FleetMembershipStatus, FleetPermitPhase},
};
use cellule_logic::consensus::LogIndex;

impl RaftCellsOperator<'_> {
    /// Install and attach one catalog-selected physical learner. Success is a
    /// local durable receipt; it cannot promote the learner or grant serving.
    /// Once submitted, cancellation retains preparation and joins entered I/O.
    pub fn activate_managed_learner_group(
        &self,
        group: FleetGroupAuthorization,
        authorization: FleetPermitAuthorization,
        activation: LearnerActivation,
    ) -> impl Future<Output = Result<FleetMembershipStatus, CellGroupStartupError>> + Send + 'static
    {
        let admitted =
            (|| {
                let (deadline, memory) = self
                    .cells
                    .metadata_admission(activation.timeout, 4 * 1024 * 1024)
                    .map_err(admission_error)?;
                let host = self
                    .cells
                    .handle
                    .core
                    .managed
                    .clone()
                    .ok_or(CellGroupControllerError::Invalid("managed learner owner"))?;
                let history = group
                    .binding()
                    .scope()
                    .map_err(|e| catalog_error(CatalogError::Log(e)))?;
                if group.binding() != authorization.permit().binding()
                    || group.binding().fleet() != host.fleet()
                {
                    return Err(CellGroupControllerError::Invalid(
                        "managed learner capability",
                    ));
                }
                let directory = self.cells.handle.core.host.directory(history).map_err(
                    |error| match error {
                        CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                            error,
                        ))) => error.into(),
                        _ => CellGroupControllerError::Invalid("learner namespace capability"),
                    },
                )?;
                Ok((deadline, memory, host, history, directory))
            })();
        let owner = self.cells.internal_observer();
        async move {
            use CellGroupStartupError::{Refused, Unconfirmed};
            let (deadline, _memory, host, history, directory) = admitted.map_err(Refused)?;
            let mut submitted = false;
            let work = async {
                owner.startup_live(&host, deadline).map_err(Refused)?;
                let birth = directory
                    .materialize_selected_history(history)
                    .await
                    .map_err(catalog_error)
                    .map_err(Refused)?;
                if !group.check_birth(&directory, &birth) {
                    return Err(Refused(CellGroupControllerError::Invalid("learner birth")));
                }
                let fresh = host
                    .group_authorization(
                        &history,
                        owner.startup_remaining(deadline).map_err(Refused)?,
                    )
                    .await
                    .map_err(CatalogError::from)
                    .map_err(catalog_error)
                    .map_err(Refused)?;
                if fresh.binding() != group.binding() || !fresh.check_birth(&directory, &birth) {
                    return Err(Refused(CellGroupControllerError::Invalid(
                        "learner history changed",
                    )));
                }
                owner.startup_live(&host, deadline).map_err(Refused)?;
                let member = activation.member;
                let call = owner
                    .handle
                    .core
                    .controller
                    .provision_managed_learner(
                        directory.clone(),
                        birth.route().clone(),
                        host.clone(),
                        authorization.clone(),
                        activation,
                        deadline,
                    )
                    .map_err(Refused)?;
                submitted = true;
                call.response()
                    .await
                    .map_err(|e| Unconfirmed((*e).clone()))?;
                owner.startup_live(&host, deadline).map_err(Unconfirmed)?;
                let fresh = host
                    .group_authorization(
                        &history,
                        owner.startup_remaining(deadline).map_err(Unconfirmed)?,
                    )
                    .await
                    .map_err(CatalogError::from)
                    .map_err(catalog_error)
                    .map_err(Unconfirmed)?;
                if fresh.binding() != group.binding() || !fresh.check_birth(&directory, &birth) {
                    return Err(Unconfirmed(CellGroupControllerError::Invalid(
                        "learner history changed",
                    )));
                }
                let core = &owner.handle.core;
                if core
                    .controller
                    .group_failure(history)
                    .map_err(CellGroupControllerError::from)
                    .map_err(Unconfirmed)?
                    .is_some()
                {
                    return Err(Unconfirmed(RuntimeError::GroupQuarantined.into()));
                }
                let local = core
                    .log
                    .cell_group(&history)
                    .map_err(|e| Unconfirmed(RuntimeError::from(e).into()))?;
                let status = {
                    let cache = local
                        .read()
                        .map_err(|e| Unconfirmed(RuntimeError::from(e).into()))?;
                    let joined = cache
                        .membership
                        .joined(member)
                        .map_err(|e| Unconfirmed(RuntimeError::from(e).into()))?;
                    let status = cache.membership.fleet_status().ok_or(Unconfirmed(
                        CellGroupControllerError::Invalid("learner fleet guard"),
                    ))?;
                    if local.identity().member != member
                        || !fresh.matches_replica(local.identity(), &cache.membership)
                        || cache
                            .group_manifest
                            .as_ref()
                            .is_none_or(|m| m.route() != birth.route() || !m.is_active())
                        || joined.is_none_or(|(binding, at)| {
                            binding.node != core.node.node
                                || binding.disk != core.node.disk
                                || cache.group_seed.is_none_or(|seed| seed < at.get())
                        })
                        || status.permit.as_ref() != Some(authorization.permit())
                        || &status.binding != authorization.permit().binding()
                        || status.consumed_sequence != authorization.permit().sequence()
                        || !matches!(
                            status.phase,
                            Some(
                                FleetPermitPhase::Seeding
                                    | FleetPermitPhase::Joint
                                    | FleetPermitPhase::Complete
                            )
                        )
                    {
                        return Err(Unconfirmed(CellGroupControllerError::Invalid(
                            "learner installed receipt",
                        )));
                    }
                    status
                };
                owner.startup_live(&host, deadline).map_err(Unconfirmed)?;
                Ok(status)
            };
            match owner
                .handle
                .core
                .transport
                .seed_control_until(deadline, async {
                    owner
                        .handle
                        .domain
                        .run(work)
                        .await
                        .map_err(|_| crate::raft::transport::TransportError::Closed)
                })
                .await
            {
                Ok(result) => result,
                Err(error) => {
                    let error = CellGroupControllerError::Transport(error);
                    Err(if submitted {
                        Unconfirmed(error)
                    } else {
                        Refused(error)
                    })
                }
            }
        }
    }

    /// Pull a peer seed for the exact committed unmanaged repair and attach the
    /// nonvoting learner on its original standby. `started_at` is the membership
    /// revision that admitted this plan. A fresh source quorum authorizes the
    /// seed, and local durability authorizes the attachment. Use the group's
    /// replication status and applied reads to establish subsequent catch-up.
    pub fn activate_unmanaged_learner_group(
        &self,
        preflight: UnmanagedReplacementPreflight,
        started_at: LogIndex,
        activation: LearnerActivation,
    ) -> impl Future<Output = Result<(), CellGroupStartupError>> + Send + 'static {
        let UnmanagedReplacementPreflight {
            route,
            plan,
            standby,
            standby_engine,
            ..
        } = preflight;
        let seed = UnmanagedRepairSeed {
            plan,
            started_at,
            standby,
            engine: standby_engine,
        };
        let admitted = (|| {
            let (deadline, memory) = self
                .cells
                .metadata_admission(activation.timeout, 4 * 1024 * 1024)
                .map_err(admission_error)?;
            let core = &self.cells.handle.core;
            if core.managed.is_some() || core.node != seed.standby || core.engine != seed.engine {
                return Err(CellGroupControllerError::Invalid("unmanaged learner owner"));
            }
            let directory = core
                .host
                .directory(route.history)
                .map_err(|error| match error {
                    CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(error))) => {
                        error.into()
                    }
                    _ => CellGroupControllerError::Invalid("learner namespace capability"),
                })?;
            Ok((deadline, memory, directory))
        })();
        let owner = self.cells.internal_observer();
        async move {
            use CellGroupStartupError::{Refused, Unconfirmed};
            let (deadline, _memory, directory) = admitted.map_err(Refused)?;
            let core = &owner.handle.core;
            let mut submitted = false;
            let work = async {
                directory
                    .require_unmanaged_selected_route(&route)
                    .await
                    .map_err(catalog_error)
                    .map_err(Refused)?;
                let call = core
                    .controller
                    .provision_unmanaged_learner(directory, route, seed, activation, deadline)
                    .map_err(Refused)?;
                submitted = true;
                call.response().await.map_err(|e| Unconfirmed((*e).clone()))
            };
            let result = core
                .transport
                .seed_control_until(deadline, async {
                    owner
                        .handle
                        .domain
                        .run(work)
                        .await
                        .map_err(|_| crate::raft::transport::TransportError::Closed)
                })
                .await;
            match result {
                Ok(result) => result,
                Err(error) => {
                    let error = CellGroupControllerError::Transport(error);
                    Err(if submitted {
                        Unconfirmed(error)
                    } else {
                        Refused(error)
                    })
                }
            }
        }
    }
}
