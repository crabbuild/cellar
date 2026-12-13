// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Name discovery precedes exact-history handles and never enrolls a cell.

use super::*;
use crate::raft::cell_groups::{DispatchFailure, DispatchFault};
use crate::raft::{budget::Permit, completion::RuntimeError, transport::CellRemoteNameResponse};
use cellar_logic::{
    cell_group::CellId,
    consensus::{ClusterId, IncarnationId, NamespaceId, ProposalId},
};
use futures_util::future::BoxFuture;
use sha2::{Digest, Sha256};

type Outcome = Result<Option<CellHistory>, CellDispatchError>;

/// Control metadata credit for one history discovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DiscoveryCredit {
    /// Reserve the discovery's own credit; a full bank refuses at once.
    Reserve,
    /// The caller holds one admitted reservation for its whole request, which
    /// also bounds this discovery. A second reservation would refuse an
    /// admitted request, and waiting for one would hold credit while waiting.
    Admitted,
}

/// Which locator a discovery may use. Public name discovery keeps its full
/// cut and reserves its own credit; resource metadata may use a local locator.
#[derive(Clone, Copy)]
enum Lookup {
    Name,
    Resource(DiscoveryCredit),
}

struct Resolution {
    owner: RaftCells,
    directory: RangeDirectory,
    candidate: CellHistory,
    options: QueryOptions,
    started: u64,
    deadline: u64,
    _memory: Option<Permit>,
    local_locator: bool,
}

impl RaftCells {
    /// Discover an existing logical name's current incarnation without creating
    /// or invoking it. Absence at this cut is never non-commit reconciliation.
    /// Only linearizable consistency is supported. Discovery and replica
    /// attempts share the original deadline. Inside an ordinary Raft RPC,
    /// dispatch first waits for its source checkpoint; atomic callbacks refuse.
    pub fn resolve_cell_history(
        &self,
        cluster: ClusterId,
        namespace: NamespaceId,
        cell: CellId,
        options: QueryOptions,
    ) -> impl Future<Output = Result<Option<CellHistory>, Arc<CellDispatchError>>> + Send + 'static
    {
        self.resolve_cell_history_scoped(cluster, namespace, cell, options, false, Lookup::Name)
    }

    pub(crate) fn resolve_cell_history_direct(
        &self,
        cluster: ClusterId,
        namespace: NamespaceId,
        cell: CellId,
        options: QueryOptions,
    ) -> impl Future<Output = Result<Option<CellHistory>, Arc<CellDispatchError>>> + Send + 'static
    {
        self.resolve_cell_history_scoped(cluster, namespace, cell, options, true, Lookup::Name)
    }

    /// Internal resource metadata may use an applied local enrollment as a locator
    /// behind a verified namespace route. The subsequent metadata query still
    /// requires fresh quorum and its independent target durability minimum.
    /// Public name discovery and all absence observations keep their full cut.
    pub(super) fn locate_resource_history(
        &self,
        cluster: ClusterId,
        namespace: NamespaceId,
        cell: CellId,
        options: QueryOptions,
        source_proven: bool,
        credit: DiscoveryCredit,
    ) -> impl Future<Output = Result<Option<CellHistory>, Arc<CellDispatchError>>> + Send + 'static
    {
        self.resolve_cell_history_scoped(
            cluster,
            namespace,
            cell,
            options,
            source_proven,
            Lookup::Resource(credit),
        )
    }

    fn resolve_cell_history_scoped(
        &self,
        cluster: ClusterId,
        namespace: NamespaceId,
        cell: CellId,
        mut options: QueryOptions,
        direct: bool,
        lookup: Lookup,
    ) -> impl Future<Output = Result<Option<CellHistory>, Arc<CellDispatchError>>> + Send + 'static
    {
        let (local_locator, credit) = match lookup {
            Lookup::Name => (false, DiscoveryCredit::Reserve),
            Lookup::Resource(credit) => (true, credit),
        };
        let prepared = (|| {
            if !matches!(options.consistency, QueryConsistency::Linearizable) {
                return Err(CellDispatchError::execution(
                    crate::raft::execution::ExecutionError::Refused(
                        cellar_logic::consensus::CommandFailure::UnsupportedConsistency,
                    ),
                ));
            }
            let limits = CellRoutingLimits {
                timeout: options.timeout,
                max_attempts: options.max_attempts,
            };
            let now = self
                .handle
                .domain
                .mono_ms()
                .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?;
            if limits.deadline_at(now).is_none() {
                return Err(CellDispatchError::runtime(RuntimeError::Invalid(
                    "cell name lookup limits".into(),
                )));
            }
            options.routing.validate(limits)?;
            let source = if direct {
                crate::application::consensus::require_framework_dispatch()
                    .map_err(scoped_dispatch::failure)?;
                None
            } else {
                crate::storage::capture_raft_dispatch()
                    .and_then(|source| {
                        source
                            .map(|s| s.limit(self.handle.domain.clone(), options.timeout))
                            .transpose()
                    })
                    .map_err(scoped_dispatch::failure)?
            };
            let directory = self.handle.core.host.name_directory(cluster, namespace)?;
            let bytes = cell
                .as_str()
                .len()
                .checked_mul(2)
                .and_then(|n| n.checked_add(8192))
                .ok_or(CellDispatchError::runtime(RuntimeError::Overloaded))?;
            let refused = |error| {
                CellDispatchError::execution(crate::raft::execution::ExecutionError::Refused(error))
            };
            let (deadline, memory) = match credit {
                DiscoveryCredit::Reserve => {
                    let admitted = if source.is_some() {
                        self.capture_metadata_admission(options.timeout, bytes)
                    } else {
                        self.metadata_admission(options.timeout, bytes)
                    };
                    let (deadline, memory) = admitted.map_err(|error| {
                        if matches!(error, cellar_logic::consensus::CommandFailure::Overloaded) {
                            self.handle.core.log.performance().increment(
                                crate::raft::performance::Counter::CellNameDiscoveryRefusals,
                                1,
                            );
                            tracing::debug!(
                                target: "cellar::raft::read_refusal",
                                site = "name-discovery",
                                cell = %cell.as_str(),
                                bytes,
                                "history discovery refused by full control metadata"
                            );
                        }
                        refused(error)
                    })?;
                    (deadline, Some(memory))
                }
                DiscoveryCredit::Admitted => {
                    // `metadata_admission` refuses an unscoped callback too.
                    if source.is_none() && crate::application::consensus::class::callback_active() {
                        return Err(refused(
                            cellar_logic::consensus::CommandFailure::UnsupportedCapability,
                        ));
                    }
                    let deadline = self
                        .admitted_metadata_deadline(options.timeout)
                        .map_err(refused)?;
                    (deadline, None)
                }
            };
            let resolution = Resolution {
                owner: self.internal_observer(),
                directory,
                candidate: CellHistory {
                    cluster,
                    namespace,
                    cell,
                    // Authenticated name placeholder, never an enrollment identity.
                    incarnation: IncarnationId::new([1; 16])
                        .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?,
                },
                started: deadline
                    .checked_sub(options.timeout.as_millis() as u64)
                    .ok_or(CellDispatchError::runtime(RuntimeError::Closed))?,
                deadline,
                options,
                _memory: memory,
                local_locator,
            };
            let domain = self.handle.domain.clone();
            let future: BoxFuture<'static, Result<_, Arc<CellDispatchError>>> = Box::pin(
                async move {
                    let timer = domain
                        .sleep_until(deadline)
                        .map_err(|_| Arc::new(CellDispatchError::runtime(RuntimeError::Closed)))?;
                    domain
                        .run(async move {
                            crate::asyncrt::select! {
                                result = resolution.run() => result,
                                _ = timer => Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
                            }
                        })
                        .await
                        .map_err(|_| Arc::new(CellDispatchError::runtime(RuntimeError::Closed)))?
                        .map_err(Arc::new)
                },
            );
            Ok::<_, CellDispatchError>((source, future))
        })();
        let future: BoxFuture<'static, Result<_, Arc<CellDispatchError>>> = match prepared {
            Err(error) => Box::pin(async move { Err(Arc::new(error)) }),
            Ok((None, future)) => future,
            Ok((Some(source), future)) => {
                let call = source.schedule(move |_| future);
                Box::pin(async move {
                    call.future
                        .await
                        .map_err(|e| Arc::new(scoped_dispatch::failure(e)))?
                })
            }
        };
        future
    }
}

impl Resolution {
    async fn run(self) -> Outcome {
        use rand::RngCore as _;
        let mut nonce = [0; 16];
        crate::asyncrt::rng("cell-name-discovery").fill_bytes(&mut nonce);
        let invocation =
            ProposalId::new(nonce).map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?;
        let mut hash = Sha256::new();
        hash.update(b"cellar-name-discovery-1");
        hash.update(invocation.bytes());
        hash.update(self.candidate.cell.as_str().as_bytes());
        let mut session = self
            .directory
            .routing_session_in(
                self.owner.handle.domain.clone(),
                CellRouteRequest {
                    cell: self.candidate.clone(),
                    operation: CellRouteOperation::Query(invocation),
                    fingerprint: hash.finalize().into(),
                },
                CellRoutingLimits {
                    timeout: self.options.timeout,
                    max_attempts: self.options.max_attempts,
                },
                None,
                self.started,
            )
            .map_err(name_routing_failure)?;
        let mut attempt = session.begin().await.map_err(name_routing_failure)?;
        let mut previous = None;
        let mut next = 0;
        let mut preferred = None;
        loop {
            self.live()?;
            let route = attempt.route().clone();
            let new_route = previous != Some(route.history);
            if new_route {
                previous = Some(route.history);
                next = 0;
                preferred = None;
            }
            let local = match self.owner.handle.core.log.cell_group(&route.history) {
                Ok(group) if group.consensus_claimed.load(Ordering::Acquire) => {
                    let member = group.identity().member;
                    let current_member = match group.read() {
                        Ok(cache) => {
                            if new_route
                                && matches!(
                                    self.options.routing,
                                    QueryRouting::Automatic | QueryRouting::Adaptive
                                )
                            {
                                let vote = cache.hard_state.vote;
                                if cache.conf_state.voters.contains(&vote)
                                    || cache.conf_state.voters_outgoing.contains(&vote)
                                {
                                    preferred = MemberId::new(vote).ok();
                                }
                            }
                            crate::raft::member_state::members(&cache.conf_state)
                                .contains(&member.get())
                        }
                        Err(LogError::NotFound) => false,
                        Err(error) => return Err(CellDispatchError::runtime(error.into())),
                    };
                    // A removed member can retain its log through restart, but
                    // has no local consensus dispatch. Treat it as an ingress
                    // so an absent router can discover the current replicas.
                    if current_member && self.local_locator {
                        if let Some(history) = group
                            .applied_history_hint(
                                &route,
                                &self.candidate.cell,
                                self.directory.namespace_config().schema_digest,
                            )
                            .map_err(|error| CellDispatchError::runtime(error.into()))?
                        {
                            self.live()?;
                            session
                                .validate_attempt(&attempt)
                                .map_err(name_routing_failure)?;
                            return Ok(Some(history));
                        }
                    }
                    current_member.then_some(member)
                }
                Ok(_) | Err(LogError::NotFound) => None,
                Err(error) => return Err(CellDispatchError::runtime(error.into())),
            };
            let mut members = self.members(&route, local, preferred).await?;
            if let QueryRouting::Replicas {
                leader_fallback: true,
                ..
            } = self.options.routing
            {
                if let Ok(status) = self.owner.handle.core.runtime.status(route.history).await {
                    if let Some(leader) = status
                        .leader
                        .and_then(|id| MemberId::new(id).ok())
                        .filter(|id| !members.contains(id))
                    {
                        members.push(leader);
                    }
                }
            }
            let member = *members
                .get(next)
                .ok_or(CellDispatchError::runtime(RuntimeError::NotReady))?;
            next += 1;
            let now = self
                .owner
                .handle
                .domain
                .mono_ms()
                .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?;
            let remaining = self
                .deadline
                .checked_sub(now)
                .filter(|n| *n != 0)
                .ok_or(CellDispatchError::runtime(RuntimeError::DeadlineExceeded))?;
            // A local replica that knows no leader is the retained-restart
            // case, where the routing hint may name a member that will not
            // campaign. Only a group status read decides this; it grants nothing.
            let leaderless = matches!(
                self.options.routing,
                QueryRouting::Automatic | QueryRouting::Adaptive
            ) && local.is_some()
                && self
                    .owner
                    .handle
                    .core
                    .runtime
                    .status(route.history)
                    .await
                    .is_ok_and(|status| status.leader.is_none());
            let slice = attempt_slice(
                &self.options.routing,
                remaining,
                self.options.max_attempts,
                attempt.ordinal(),
                leaderless,
            );
            let deadline = now.saturating_add(slice).min(self.deadline);
            attempt
                .limit_query_deadline(deadline)
                .map_err(name_routing_failure)?;
            let selected = if local == Some(member) {
                self.owner
                    .handle
                    .core
                    .runtime
                    .resolve_cell_name(route.clone(), self.candidate.clone(), deadline)
                    .await
                    .map_err(CellDispatchError::runtime)
            } else {
                let response: Result<CellRemoteNameResponse, _> = self
                    .owner
                    .handle
                    .core
                    .transport
                    .lookup_cell_name(&route, &self.candidate, member, deadline)
                    .await;
                response
                    .map(|response| response.record().cloned())
                    .map_err(|error| CellDispatchError::transport(error.for_read()))
            };
            tracing::debug!(
                target: "cellar::raft::name_discovery",
                group = %hex::encode(&route.history.group.bytes()[..4]),
                cell = %self.candidate.cell.as_str(),
                ordinal = attempt.ordinal(),
                member = member.get(),
                local = local == Some(member),
                preferred = preferred == Some(member),
                slice_ms = slice,
                elapsed_ms = self.owner.handle.domain.mono_ms().ok().map(|end| end.saturating_sub(now)),
                outcome = ?selected.as_ref().map(Option::is_some),
                "name discovery attempt"
            );
            match selected {
                Ok(record) => {
                    self.live()?;
                    session
                        .validate_attempt(&attempt)
                        .map_err(name_routing_failure)?;
                    return Ok(record.map(|record| record.cell().clone()));
                }
                Err(error)
                    if name_retryable(&error) && attempt.ordinal() < self.options.max_attempts =>
                {
                    attempt = if next < members.len() {
                        // A replica refusal does not invalidate the verified
                        // range. Keep cached peers available during an archive
                        // outage, under the same deadline and attempt bank.
                        session.retry(&attempt).await
                    } else {
                        session.refresh(&attempt).await
                    }
                    .map_err(name_routing_failure)?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn members(
        &self,
        route: &cellar_logic::cell_group::GroupRoute,
        local: Option<MemberId>,
        preferred: Option<MemberId>,
    ) -> Result<Vec<MemberId>, CellDispatchError> {
        match &self.options.routing {
            QueryRouting::Local => Ok(local.into_iter().collect()),
            QueryRouting::Replicas { members, .. } => Ok(members.clone()),
            QueryRouting::Automatic | QueryRouting::Adaptive => {
                let transport = &self.owner.handle.core.transport;
                let mut members =
                    match transport.cell_query_candidates(route, 8, local, None, false) {
                        Err(crate::raft::transport::TransportError::UnknownGroup)
                            if local.is_none() =>
                        {
                            transport
                                .refresh_managed_router(route.history, self.deadline)
                                .await
                                .map_err(CellDispatchError::runtime)?;
                            transport
                                .cell_query_candidates(route, 8, local, None, false)
                                .map(|plan| plan.members)
                                .map_err(CellDispatchError::transport)
                        }
                        Err(crate::raft::transport::TransportError::UnknownGroup) => {
                            Ok(local.into_iter().collect())
                        }
                        result => result
                            .map(|plan| plan.members)
                            .map_err(CellDispatchError::transport),
                    }?;
                // The last durable vote is only a liveness hint. On retained
                // startup its candidate can start the ordinary election before
                // an idle follower consumes a read attempt. Never add a peer:
                // current destination membership, grants and quorum still check
                // the request, and all other trusted candidates retain order.
                // Keep this hint fixed for the route so a later vote cannot
                // move an untried peer behind the retry cursor.
                if let Some(index) =
                    preferred.and_then(|member| members.iter().position(|m| *m == member))
                {
                    members[..=index].rotate_right(1);
                }
                Ok(members)
            }
        }
    }

    fn live(&self) -> Result<(), CellDispatchError> {
        self.owner.check_open()?;
        if self
            .owner
            .handle
            .domain
            .mono_ms()
            .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?
            >= self.deadline
        {
            return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
        }
        Ok(())
    }
}

/// Bound on each non-final attempt while the local replica knows no leader.
/// After a restart only a startup candidate campaigns when a read reaches it;
/// a follower that is not one waits for another member's election. A stale
/// vote hint can therefore name a member that answers only once its slice
/// expires. Probing briefly lets the read reach the candidate, and an election
/// a probe began continues after the probe gives up.
const LEADERLESS_PROBE_MS: u64 = 250;

/// The deadline share of one discovery attempt. Automatic routing divides the
/// remaining time across the attempts left; the final attempt always keeps the
/// whole remainder, so a slow election can still finish within the deadline.
fn attempt_slice(
    routing: &QueryRouting,
    remaining: u64,
    max_attempts: u8,
    ordinal: u8,
    leaderless: bool,
) -> u64 {
    let slice = match routing {
        QueryRouting::Local => remaining,
        QueryRouting::Replicas {
            attempt_timeout, ..
        } => (attempt_timeout.as_millis() as u64).min(remaining),
        QueryRouting::Automatic | QueryRouting::Adaptive => {
            let share = remaining
                / u64::from(max_attempts.saturating_sub(ordinal).saturating_add(1)).max(1);
            if leaderless && ordinal < max_attempts {
                share.min(LEADERLESS_PROBE_MS)
            } else {
                share
            }
        }
    };
    slice.max(1)
}

fn name_retryable(error: &CellDispatchError) -> bool {
    matches!(
        error,
        CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
            RuntimeError::NotReady | RuntimeError::NotFound | RuntimeError::DeadlineExceeded
        ))) | CellDispatchError::Failed(DispatchFailure(DispatchFault::Transport(
            crate::raft::transport::TransportError::Timeout
                | crate::raft::transport::TransportError::UnknownGroup
                | crate::raft::transport::TransportError::StalePeer
                | crate::raft::transport::TransportError::Query(
                    cellar_logic::consensus::CommandFailure::Unavailable
                )
        )))
    )
}

fn name_routing_failure(error: CellRoutingError) -> CellDispatchError {
    // A read's session timer and its outer timer denote the same original
    // deadline. Preserve every other failure, including any mutation ambiguity.
    if matches!(error.reason, CellRoutingFailure::Deadline) && error.ambiguous_command.is_none() {
        CellDispatchError::runtime(RuntimeError::DeadlineExceeded)
    } else {
        CellDispatchError::routing(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn automatic_attempts_share_the_remaining_deadline() {
        let routing = QueryRouting::Automatic;
        assert_eq!(attempt_slice(&routing, 3000, 4, 1, false), 750);
        assert_eq!(attempt_slice(&routing, 2250, 4, 2, false), 750);
        assert_eq!(attempt_slice(&routing, 1500, 4, 3, false), 750);
        assert_eq!(attempt_slice(&routing, 750, 4, 4, false), 750);
        assert_eq!(attempt_slice(&routing, 0, 4, 1, false), 1);
    }

    #[test]
    fn leaderless_probes_bound_only_non_final_automatic_attempts() {
        let routing = QueryRouting::Automatic;
        for ordinal in 1..4 {
            assert_eq!(
                attempt_slice(&routing, 3000, 4, ordinal, true),
                LEADERLESS_PROBE_MS
            );
        }
        // The final attempt keeps the whole remainder for a slow election.
        assert_eq!(attempt_slice(&routing, 2250, 4, 4, true), 2250);
        // A share already below the probe is unchanged.
        assert_eq!(attempt_slice(&routing, 400, 4, 1, true), 100);
        // One attempt is always final.
        assert_eq!(attempt_slice(&routing, 3000, 1, 1, true), 3000);
    }

    #[test]
    fn explicit_routing_ignores_the_leaderless_probe() {
        assert_eq!(attempt_slice(&QueryRouting::Local, 3000, 4, 1, true), 3000);
        let replicas = QueryRouting::Replicas {
            members: vec![MemberId::new(1).unwrap()],
            attempt_timeout: Duration::from_millis(900),
            leader_fallback: false,
        };
        assert_eq!(attempt_slice(&replicas, 3000, 4, 1, true), 900);
        assert_eq!(attempt_slice(&replicas, 600, 4, 1, true), 600);
    }

    #[test]
    fn name_session_deadline_retains_the_public_deadline_type() {
        let error = name_routing_failure(CellRoutingError {
            reason: CellRoutingFailure::Deadline,
            ambiguous_command: None,
        });
        assert!(matches!(
            error,
            CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                RuntimeError::DeadlineExceeded
            )))
        ));
    }

    #[test]
    fn name_deadline_mapping_preserves_ambiguity_and_other_refusals() {
        let command =
            CommandId::new(cellar_logic::consensus::ClientId::new([1; 16]).unwrap(), 1).unwrap();
        let error = name_routing_failure(CellRoutingError {
            reason: CellRoutingFailure::Deadline,
            ambiguous_command: Some(command),
        });
        assert!(
            matches!(error, CellDispatchError::Failed(DispatchFailure(DispatchFault::Routing(error))) if error.ambiguous_command == Some(command))
        );
        let error = name_routing_failure(CellRoutingError {
            reason: CellRoutingFailure::InvalidHint,
            ambiguous_command: None,
        });
        assert!(matches!(
            error,
            CellDispatchError::Failed(DispatchFailure(DispatchFault::Routing(CellRoutingError {
                reason: CellRoutingFailure::InvalidHint,
                ..
            })))
        ));
    }
}
