// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Select one destination for a mutation before submission.
use super::*;
use crate::raft::group_host::RouterRefreshOutcome;
use crate::raft::transport::{LeaderLookup, LeaderProbeOutcome, RaftTransport, TransportError};
use cellule_logic::cell_group::GroupHistory;
use cellule_logic::consensus::{CommandFailure, MemberId};

/// The controller supplies its minimum retry cadence. Routing distributes the
/// original remaining window across its finite tickets and final execution.
pub(crate) struct MutationRouting<'a> {
    pub transport: &'a RaftTransport,
    pub retry_interval_ms: u64,
}

impl MutationRouting<'_> {
    pub(in crate::raft::cell_groups) async fn backoff(
        &self,
        domain: &DomainToken,
        deadline: u64,
        remaining_attempts: usize,
    ) -> Result<(), CellDispatchError> {
        backoff(domain, deadline, self.retry_interval_ms, remaining_attempts).await
    }
}

pub(in crate::raft::cell_groups) async fn backoff(
    domain: &DomainToken,
    deadline: u64,
    retry_interval_ms: u64,
    remaining_attempts: usize,
) -> Result<(), CellDispatchError> {
    let now = domain.mono_ms().map_err(|_| closed())?;
    if now >= deadline {
        return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
    }
    let wake = retry_at(now, deadline, retry_interval_ms, remaining_attempts);
    domain.sleep_until(wake).map_err(|_| closed())?.await;
    if domain.mono_ms().map_err(|_| closed())? >= deadline {
        return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
    }
    Ok(())
}

/// Distribute the original remaining window geometrically across the remaining
/// retries and their final execution. A small controller poll cadence alone can
/// exhaust every RPC ticket before admitted physical work has time to complete.
fn retry_at(now: u64, deadline: u64, interval_ms: u64, remaining_attempts: usize) -> u64 {
    let shares = (1u64 << remaining_attempts.saturating_add(1).min(17)) - 1;
    let delay = deadline.saturating_sub(now) / shares;
    now.saturating_add(delay.max(interval_ms).max(1))
        .min(deadline)
}

#[derive(Debug)]
pub(in crate::raft::cell_groups) enum MutationSelectionError {
    Retry(CellDispatchError),
    StalePlacement,
    Terminal(CellDispatchError),
}

impl MutationSelectionError {
    pub(in crate::raft::cell_groups) fn into_dispatch(self) -> CellDispatchError {
        match self {
            Self::Retry(error) | Self::Terminal(error) => error,
            Self::StalePlacement => CellDispatchError::runtime(RuntimeError::NotFound),
        }
    }
}

impl From<CellDispatchError> for MutationSelectionError {
    fn from(error: CellDispatchError) -> Self {
        Self::Terminal(error)
    }
}

fn retry(reason: CommandFailure) -> MutationSelectionError {
    MutationSelectionError::Retry(CellDispatchError::execution(ExecutionError::Refused(
        reason,
    )))
}

async fn refresh_membership(
    transport: &RaftTransport,
    history: GroupHistory,
    deadline: u64,
) -> Result<bool, MutationSelectionError> {
    match transport.refresh_cell_router(history, deadline).await {
        Ok(RouterRefreshOutcome::Current) => Ok(true),
        Ok(RouterRefreshOutcome::StalePlacement) => Err(MutationSelectionError::StalePlacement),
        // Unmanaged hosts may lack the joined discovery service.
        Err(RuntimeError::NotFound) => Ok(false),
        Err(RuntimeError::NotReady) => {
            tracing::debug!(?history, "mutation membership discovery is not ready");
            Err(retry(CommandFailure::Unavailable))
        }
        Err(RuntimeError::Overloaded) => Err(retry(CommandFailure::Overloaded)),
        Err(error) => Err(CellDispatchError::runtime(error).into()),
    }
}

async fn refresh_endpoint(
    transport: &RaftTransport,
    route: &cellule_logic::cell_group::GroupRoute,
    node: cellule_logic::consensus::NodeId,
    deadline: u64,
) -> Result<(), MutationSelectionError> {
    transport
        .refresh_cell_endpoint(route, node, deadline)
        .await
        .map_err(|error| match error {
            RuntimeError::NotReady | RuntimeError::NotFound => retry(CommandFailure::Unavailable),
            RuntimeError::Overloaded => retry(CommandFailure::Overloaded),
            error => CellDispatchError::runtime(error).into(),
        })
}

pub(in crate::raft::cell_groups) async fn mutation_peer(
    runtime: &CellGroupRuntime,
    transport: &RaftTransport,
    session: &CellRoutingSession,
    attempt: &CellRouteAttempt,
    keys: &VersionKeys,
    _domain: &DomainToken,
) -> Result<Option<MemberId>, MutationSelectionError> {
    let route = attempt.route();
    let status = match runtime.log().cell_group(&route.history) {
        Ok(group) => {
            let marker = group
                .group_manifest()
                .map_err(|error| CellDispatchError::runtime(RuntimeError::Storage(error)))?;
            if marker
                .as_ref()
                .is_some_and(|marker| marker.source_seal().is_some() || marker.route() != route)
            {
                return Err(MutationSelectionError::StalePlacement);
            }
            runtime.admit().map_err(CellDispatchError::runtime)?;
            if let Some(advice) = group.leader_advice.current() {
                let local = advice.leader == group.identity().member;
                return Ok((!local).then_some(advice.leader));
            }
            runtime
                .routing_status(route.history, session.deadline_ms())
                .await
        }
        Err(crate::raft::storage::LogError::NotFound) => Err(RuntimeError::NotFound),
        Err(error) => return Err(CellDispatchError::runtime(RuntimeError::Storage(error)).into()),
    };
    match status {
        Ok(status) => {
            let Some(leader) = status.leader else {
                let group = runtime
                    .log()
                    .cell_group(&route.history)
                    .map_err(|error| CellDispatchError::runtime(error.into()))?;
                // A former follower can reach the retained candidate without
                // waiting for idle election ticks. This is not leader advice:
                // the receiver still needs ordinary election/admission, and
                // every unknown outcome retains the original identity.
                let member = match transport.cell_leader(route) {
                    Ok(LeaderLookup::Known(member)) => Some(member),
                    // A physical voter need not have a separate non-voter
                    // query cache. Its validated applied group can still name
                    // a candidate, without claiming that candidate is leader.
                    Ok(LeaderLookup::Unknown | LeaderLookup::Unverified) => group
                        .startup_destination_hint(route)
                        .map_err(|error| CellDispatchError::runtime(error.into()))?,
                    Ok(LeaderLookup::Endpoint(node)) => {
                        refresh_endpoint(transport, route, node, session.deadline_ms()).await?;
                        match transport.cell_leader(route) {
                            Ok(LeaderLookup::Known(member)) => Some(member),
                            Ok(_)
                            | Err(TransportError::StalePeer | TransportError::UnknownGroup) => None,
                            Err(error) => return Err(CellDispatchError::transport(error).into()),
                        }
                    }
                    Ok(LeaderLookup::Membership) | Err(TransportError::UnknownGroup) => None,
                    Err(error) => return Err(CellDispatchError::transport(error).into()),
                };
                return Ok(member.filter(|member| *member != group.identity().member));
            };
            let local = runtime
                .log()
                .cell_group(&route.history)
                .map_err(|e| CellDispatchError::runtime(RuntimeError::Storage(e)))?
                .identity()
                .member;
            if leader == local.get() {
                return Ok(None);
            }
            return MemberId::new(leader)
                .map(Some)
                .map_err(|_| CellDispatchError::Invalid("mutation leader identity").into());
        }
        Err(RuntimeError::NotFound) => (),
        Err(RuntimeError::NotReady) => {
            tracing::debug!(history = ?route.history, ordinal = attempt.ordinal(), "local mutation routing observation is not ready");
            return Err(retry(CommandFailure::Unavailable));
        }
        Err(RuntimeError::Overloaded) => return Err(retry(CommandFailure::Overloaded)),
        Err(error) => return Err(CellDispatchError::runtime(error).into()),
    }

    let mut refreshed = match transport.cell_leader(route) {
        Ok(LeaderLookup::Known(member)) => return Ok(Some(member)),
        Ok(LeaderLookup::Endpoint(node)) => {
            refresh_endpoint(transport, route, node, session.deadline_ms()).await?;
            None
        }
        Ok(LeaderLookup::Unverified | LeaderLookup::Membership)
        | Err(TransportError::StalePeer) => {
            Some(refresh_membership(transport, route.history, session.deadline_ms()).await?)
        }
        Ok(LeaderLookup::Unknown) => None,
        Err(error) => return Err(CellDispatchError::transport(error).into()),
    };
    transport.note_managed_router(route.history);
    let candidates = match transport.cell_query_router_members(route, session.maximum_attempts()) {
        Ok(members) => members,
        Err(TransportError::UnknownGroup) => {
            if refreshed.is_none() {
                refreshed = Some(
                    refresh_membership(transport, route.history, session.deadline_ms()).await?,
                );
            }
            if refreshed == Some(false) {
                return Ok(None);
            }
            match transport.cell_query_router_members(route, session.maximum_attempts()) {
                Ok(members) => members,
                Err(TransportError::UnknownGroup) => {
                    return Err(retry(CommandFailure::Unavailable))
                }
                Err(error) => return Err(CellDispatchError::transport(error).into()),
            }
        }
        Err(error) => return Err(CellDispatchError::transport(error).into()),
    };
    session
        .validate_attempt(attempt)
        .map_err(CellDispatchError::routing)?;
    let discovered = transport
        .discover_cell_command_leader(
            route,
            &attempt.request().cell,
            keys.clone(),
            candidates.len(),
            session.deadline_ms(),
        )
        .await;
    session
        .validate_attempt(attempt)
        .map_err(CellDispatchError::routing)?;
    let outcome = match discovered {
        Ok(outcome) => outcome,
        Err(error @ (TransportError::StalePeer | TransportError::Refused)) => {
            match transport.cell_leader(route) {
                Ok(LeaderLookup::Endpoint(node)) => {
                    refresh_endpoint(transport, route, node, session.deadline_ms()).await?;
                    return Err(retry(CommandFailure::Unavailable));
                }
                Ok(LeaderLookup::Known(_) | LeaderLookup::Unknown)
                    if error == TransportError::StalePeer =>
                {
                    // The captured discovery generation changed, while this
                    // exact placement still has verified configuration. Retry
                    // selection under the original bank rather than broadening
                    // an endpoint/advice fence into membership discovery.
                    return Err(retry(CommandFailure::Unavailable));
                }
                Ok(_) => (),
                Err(error) => return Err(CellDispatchError::transport(error).into()),
            }
            match error {
                TransportError::StalePeer => LeaderProbeOutcome::Membership,
                error => return Err(CellDispatchError::transport(error).into()),
            }
        }
        Err(TransportError::UnknownGroup) => LeaderProbeOutcome::Membership,
        Err(TransportError::Timeout | TransportError::Io(_)) => {
            return Err(retry(CommandFailure::Unavailable));
        }
        Err(TransportError::Overloaded) => return Err(retry(CommandFailure::Overloaded)),
        Err(error) => return Err(CellDispatchError::transport(error).into()),
    };
    tracing::debug!(history = ?route.history, ordinal = attempt.ordinal(), ?outcome, refreshed, "mutation probe plan completed");
    match outcome {
        LeaderProbeOutcome::Leader(member) => Ok(Some(member)),
        LeaderProbeOutcome::Endpoint(node) => {
            refresh_endpoint(transport, route, node, session.deadline_ms()).await?;
            Err(retry(CommandFailure::Unavailable))
        }
        LeaderProbeOutcome::Retry(reason) => {
            if reason == CommandFailure::Unavailable && refreshed.is_none() && attempt.ordinal() > 1
            {
                // An unbound peer can close its socket before returning a typed
                // refusal. Repeated connection failures therefore cannot prove
                // that a cached parent is still selected. Check this exact
                // history once, without inferring a placement change from I/O.
                // Only the directory's fenced result requests interval repair.
                refresh_membership(transport, route.history, session.deadline_ms()).await?;
            }
            Err(retry(reason))
        }
        LeaderProbeOutcome::Membership => {
            if refreshed.is_none() {
                refresh_membership(transport, route.history, session.deadline_ms()).await?;
            }
            Err(retry(CommandFailure::Unavailable))
        }
    }
}

#[cfg(test)]
#[path = "mutation_route_tests.rs"]
mod tests;
