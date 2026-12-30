// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One controller invocation owns every replica attempt and its original budget.
use super::*;
use crate::application::consensus::RegistrationError;
use crate::raft::cell_groups::{
    CellDispatchError as Error, CellQueryInvocation, CellQueryResponse, CellQueryRouting,
    CellSqlOptions, DispatchFailure, DispatchFault,
};
use crate::raft::host_sql::cell_groups::ReadRetention;
use crate::raft::storage::LogError;
use crate::raft::transport::{CellQueryCandidates, TransportError};
use cellule_logic::consensus::{CommandFailure, MemberId};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
use std::time::Duration;

enum QueryWinner {
    Primary(Result<CellQueryResponse, Error>),
    Fallback(Result<CellQueryResponse, Error>),
}

/// A completed first read cannot cancel a catalog confirmation already entered
/// by its fallback. Keep its existing response/admission until that same future
/// confirms a route, then validate the original ticket before returning it.
struct QueryHandoff {
    ranked_primary: Option<MemberId>,
    routing: AtomicBool,
    response: Mutex<Option<CellQueryResponse>>,
    attempt: crate::raft::cell_groups::CellRouteAttempt,
}

impl QueryHandoff {
    fn begin_routing(&self) {
        self.routing.store(true, Ordering::Release);
    }

    fn offer(&self, response: CellQueryResponse) -> Result<(), Error> {
        let mut slot = self
            .response
            .lock()
            .map_err(|_| Error::runtime(RuntimeError::Closed))?;
        if slot.is_some() {
            return Err(Error::Invalid("duplicate primary query handoff"));
        }
        *slot = Some(response);
        Ok(())
    }

    /// Only call after routing and minimum validation complete. A replacement,
    /// fence or expired original session still refuses the retained response.
    fn finish_routing(
        &self,
        invocation: &CellQueryInvocation,
    ) -> Result<Option<CellQueryResponse>, Error> {
        self.routing.store(false, Ordering::Release);
        let response = self
            .response
            .lock()
            .map_err(|_| Error::runtime(RuntimeError::Closed))?
            .take();
        if response.is_some() {
            invocation.validate_query_result(&self.attempt)?;
        }
        Ok(response)
    }
}

// Exhausting fallback tickets or its deadline never invalidates an outstanding
// first read. Catalog fences and other terminal failures still refuse at once.
fn wait_for_primary(error: &Error) -> bool {
    retryable(error)
        || matches!(
            error,
            Error::Failed(DispatchFailure(DispatchFault::Routing(
                crate::raft::cell_groups::CellRoutingError {
                    reason: crate::raft::cell_groups::CellRoutingFailure::AttemptsExhausted
                        | crate::raft::cell_groups::CellRoutingFailure::Deadline,
                    ..
                }
            )))
        )
}

struct Destination<'a> {
    runtime: &'a CellGroupRuntime,
    sql: &'a CellGroupSqlPool,
    transport: &'a RaftTransport,
    shared: &'a Shared,
}

pub(super) async fn execute(
    invocation: &mut CellQueryInvocation,
    runtime: &CellGroupRuntime,
    sql: &CellGroupSqlPool,
    transport: &RaftTransport,
    shared: &Shared,
    options: CellSqlOptions,
    permit: Arc<admission::Retention>,
) -> Result<CellQueryResponse, Error> {
    let destination = Destination {
        runtime,
        sql,
        transport,
        shared,
    };
    invocation.begin_at(runtime).await?;
    invocation.validate_minimum().await?;
    let (members, attempt_timeout, leader_fallback) = match invocation.routing() {
        CellQueryRouting::Local => return destination.local(invocation, options, permit).await,
        CellQueryRouting::Automatic
        | CellQueryRouting::Adaptive
        | CellQueryRouting::LeaderPreferred
        | CellQueryRouting::FollowerPreferred
        | CellQueryRouting::NearestReplica
        | CellQueryRouting::LeastLoaded => {
            return destination.automatic(invocation, options, permit).await;
        }
        CellQueryRouting::Replicas {
            members,
            attempt_timeout,
            leader_fallback,
        } => (members, Some(attempt_timeout), leader_fallback),
    };
    let mut last = None;
    for (n, member) in members.iter().enumerate() {
        if n > 0 {
            invocation.retry().await?;
        }
        let timeout = match attempt_timeout {
            Some(timeout) => timeout,
            None => {
                let now = shared
                    .domain
                    .mono_ms()
                    .map_err(|_| Error::runtime(RuntimeError::Closed))?;
                let remaining = invocation.deadline_ms().saturating_sub(now);
                // Leave time for other trusted replicas after a blackholed peer.
                Duration::from_millis((remaining / (members.len() - n) as u64).max(1))
            }
        };
        invocation.limit_attempt(timeout)?;
        let result = destination
            .attempt(invocation, *member, options.clone(), permit.clone())
            .await;
        match result {
            Ok(Some(response)) => return Ok(response),
            // An explicit plan cannot follow a successor; keep its plan.
            Ok(None) => last = Some(superseded()),
            Err(error) if retryable(&error) => last = Some(error),
            Err(error) => return Err(error),
        }
    }
    if let Some(attempt_timeout) = attempt_timeout.filter(|_| leader_fallback) {
        let history = invocation
            .attempt()
            .ok_or(Error::Invalid("missing route"))?
            .route()
            .history;
        let timer = shared
            .domain
            .sleep_until(invocation.deadline_ms())
            .map_err(|_| Error::runtime(RuntimeError::Closed))?;
        let status = crate::asyncrt::select! {
            status = runtime.status(history) => status,
            _ = timer => return Err(Error::runtime(RuntimeError::DeadlineExceeded)),
        };
        let hint = match status {
            Ok(status) => status
                .leader
                .and_then(|member| MemberId::new(member).ok())
                .or(invocation.leader_hint()),
            Err(RuntimeError::NotFound) => invocation.leader_hint(),
            Err(error) => return Err(Error::runtime(error)),
        };
        if let Some(leader) = hint.filter(|leader| !members.contains(leader)) {
            invocation.retry().await?;
            invocation.limit_attempt(attempt_timeout)?;
            return destination
                .attempt(invocation, leader, options, permit)
                .await?
                .ok_or_else(superseded);
        }
    }
    Err(last.unwrap_or(Error::Invalid("empty query routing plan")))
}

impl Destination<'_> {
    /// Refresh this group's managed router view. `Ok(false)` reports a stale
    /// placement: a split, merge or move superseded the history, so no ticket
    /// on its route can succeed until the invocation refreshes that route.
    async fn refresh_router(
        &self,
        history: cellule_logic::cell_group::GroupHistory,
        deadline: u64,
    ) -> Result<bool, RuntimeError> {
        use crate::raft::group_host::RouterRefreshOutcome;
        match self
            .transport
            .refresh_cell_router(history, deadline)
            .await?
        {
            RouterRefreshOutcome::Current => Ok(true),
            RouterRefreshOutcome::StalePlacement => Ok(false),
        }
    }

    /// `None` means the route was superseded.
    async fn router_members(
        &self,
        route: &cellule_logic::cell_group::GroupRoute,
        maximum: usize,
        deadline: u64,
        prefer_leader: bool,
    ) -> Result<Option<CellQueryCandidates>, Error> {
        match self
            .transport
            .cell_query_candidates(route, maximum, None, None, prefer_leader)
        {
            Err(TransportError::UnknownGroup) => {
                if !self
                    .refresh_router(route.history, deadline)
                    .await
                    .map_err(Error::runtime)?
                {
                    return Ok(None);
                }
                self.transport
                    .cell_query_candidates(route, maximum, None, None, prefer_leader)
                    .map(Some)
                    .map_err(Error::transport)
            }
            result => result.map(Some).map_err(Error::transport),
        }
    }

    fn observe(
        &self,
        sample: Option<adaptive::Sample<'_>>,
        result: &Result<CellQueryResponse, Error>,
    ) {
        if result.as_ref().is_err_and(|error| !retryable(error)) {
            return;
        }
        if let Some(sample) = sample {
            if let Ok(now) = self.shared.domain.mono_us() {
                sample.finish(now, result.as_ref().ok());
            }
        }
    }

    async fn automatic(
        &self,
        invocation: &mut CellQueryInvocation,
        options: CellSqlOptions,
        permit: Arc<admission::Retention>,
    ) -> Result<CellQueryResponse, Error> {
        let attempt = invocation
            .attempt()
            .ok_or(Error::Invalid("missing route"))?;
        let route = attempt.route().clone();
        let ordinal = usize::from(attempt.ordinal());
        let ranked = invocation.ranks_replicas();
        let mut plan = match self
            .members(
                invocation,
                &route,
                invocation.maximum_attempts(),
                invocation.deadline_ms(),
            )
            .await
        {
            Ok(members) => members.unwrap_or_default(),
            // A woken group can still be electing, so router discovery finds no
            // ready target yet. The serial lane retries selection within the
            // original deadline, as the park fence requires of a read.
            Err(error) if retryable(&error) => {
                trace_failed_attempt("primary", None, ordinal, &error);
                CellQueryCandidates::default()
            }
            Err(error) => return Err(error),
        };
        if plan.members.len() < 2 || (!ranked && ordinal >= invocation.maximum_attempts()) {
            return self
                .automatic_from(invocation, options, permit, None, 0, None)
                .await;
        }
        let now = self
            .shared
            .domain
            .mono_ms()
            .map_err(|_| Error::runtime(RuntimeError::Closed))?;
        let mut sample = if ranked {
            let start = self
                .shared
                .domain
                .mono_us()
                .map_err(|_| Error::runtime(RuntimeError::Closed))?;
            self.shared
                .select_replica(route.history, invocation, &mut plan, start, &[], false)
        } else {
            None
        };
        let primary_member = plan.members[0];
        if ordinal >= invocation.maximum_attempts() {
            let result = self
                .attempt(invocation, primary_member, options, permit)
                .await
                .and_then(|response| response.ok_or_else(superseded));
            self.observe(sample, &result);
            return result;
        }
        let tickets = (invocation.maximum_attempts() - ordinal + 1).min(plan.members.len());
        let delay = (invocation.deadline_ms().saturating_sub(now) / tickets as u64).max(1);
        let delay = sample
            .as_ref()
            .map_or(delay, |sample| delay.min(sample.hedge_ms()));
        let timer = self
            .shared
            .domain
            .sleep_until(now.saturating_add(delay))
            .map_err(|_| Error::runtime(RuntimeError::Closed))?;
        // Consume one original ticket. Its immutable request/admission are shared,
        // never a copied retry bank. The first reader keeps the original deadline
        // while a bounded serial fallback lane can rescue a stalled replica.
        let execution = invocation.take_execution()?;
        let handoff = QueryHandoff {
            ranked_primary: ranked.then_some(primary_member),
            routing: AtomicBool::new(false),
            response: Mutex::new(None),
            attempt: execution.attempt().clone(),
        };
        let (primary_options, primary_permit) = (options.clone(), permit.clone());
        let mut primary = Box::pin(async {
            let result = self
                .execute_snapshot(execution, primary_member, primary_options, primary_permit)
                .await;
            self.observe(sample.take(), &result);
            if let Err(error) = &result {
                trace_failed_attempt("primary", Some(primary_member), ordinal, error);
            }
            result
        });
        let first = crate::asyncrt::select! {
            result = primary.as_mut() => Some(result),
            _ = timer => None,
        };
        let outcome = {
            let mut fallback = Box::pin(async {
                handoff.begin_routing();
                invocation.retry().await?;
                invocation.validate_minimum().await?;
                if let Some(response) = handoff.finish_routing(invocation)? {
                    return Ok(response);
                }
                self.automatic_from(
                    invocation,
                    options,
                    permit,
                    Some(route.history),
                    usize::from(!ranked),
                    Some(&handoff),
                )
                .await
            });
            match first {
                Some(Err(error)) if retryable(&error) => QueryWinner::Fallback(fallback.await),
                Some(result) => QueryWinner::Primary(result),
                None => crate::asyncrt::select! {
                    result = primary.as_mut() => {
                        match result {
                            Err(error) if retryable(&error) => QueryWinner::Fallback(fallback.await),
                            Ok(response) if handoff.routing.load(Ordering::Acquire) => {
                                // Dropping fallback here would cancel its
                                // confirmation and leave the session inactive.
                                // It must reach a verified routing boundary
                                // before the completed first ticket can escape.
                                handoff.offer(response)?;
                                QueryWinner::Fallback(fallback.await)
                            }
                            result => QueryWinner::Primary(result),
                        }
                    }
                    result = fallback.as_mut() => {
                        if result.as_ref().err().is_some_and(wait_for_primary) {
                            QueryWinner::Primary(primary.as_mut().await)
                        } else {
                            QueryWinner::Fallback(result)
                        }
                    }
                },
            }
        };
        drop(primary);
        // A fallback that beats a still-pending primary is also a latency
        // signal. Dropping the whole invocation carries no such observation.
        if let Some(sample) = sample {
            if let Ok(now) = self.shared.domain.mono_us() {
                sample.finish(now, None);
            }
        }
        match outcome {
            QueryWinner::Primary(result) => {
                let response = result?;
                // A fallback may have refreshed to a successor. An older read
                // cannot escape a newly observed route/fence or expired session.
                invocation.validate_query_result(&handoff.attempt)?;
                Ok(response)
            }
            QueryWinner::Fallback(result) => result,
        }
    }

    /// `None` means the route was superseded.
    async fn members(
        &self,
        invocation: &CellQueryInvocation,
        route: &cellule_logic::cell_group::GroupRoute,
        maximum: usize,
        deadline: u64,
    ) -> Result<Option<CellQueryCandidates>, Error> {
        // Retained obsolete logs are physical debt, not serving replicas.
        let local = match self.runtime.log().cell_group(&route.history) {
            Ok(group)
                if self
                    .shared
                    .groups
                    .contains(&route.history)
                    .map_err(Error::runtime)? =>
            {
                Some(group.identity().member)
            }
            Ok(_) | Err(LogError::NotFound) => None,
            Err(error) => return Err(Error::runtime(RuntimeError::Storage(error))),
        };
        // Rank the whole placement even with a one-ticket budget. Discovery
        // does not spend attempts; execution still consumes the original bank.
        let ranked = invocation.ranks_replicas();
        let maximum = if ranked { 32 } else { maximum };
        if let Some(local) = local {
            self.local_members(invocation, route, local, maximum)
                .await
                .map(Some)
        } else {
            self.router_members(
                route,
                maximum,
                deadline,
                ranked || invocation.prefers_leader(),
            )
            .await
        }
    }

    async fn local_members(
        &self,
        invocation: &CellQueryInvocation,
        route: &cellule_logic::cell_group::GroupRoute,
        local: MemberId,
        maximum: usize,
    ) -> Result<CellQueryCandidates, Error> {
        // Ordinary caught-up local reads need neither a leader observation nor
        // consensus work. Status is advisory and does not wake parked groups.
        let mut local_load = None;
        let leader = if invocation.prefers_leader() || invocation.ranks_replicas() {
            let timer = self
                .shared
                .domain
                .sleep_until(invocation.deadline_ms())
                .map_err(|_| Error::runtime(RuntimeError::Closed))?;
            let status = crate::asyncrt::select! {
                status = self.runtime.status(route.history) => status,
                _ = timer => return Err(Error::runtime(RuntimeError::DeadlineExceeded)),
            };
            match status {
                Ok(status) => {
                    if matches!(
                        invocation.routing(),
                        CellQueryRouting::Adaptive | CellQueryRouting::LeastLoaded
                    ) {
                        local_load = self.shared.read_load(&status);
                    }
                    status.leader.and_then(|member| MemberId::new(member).ok())
                }
                Err(RuntimeError::NotFound | RuntimeError::NotReady) => None,
                Err(error) => return Err(Error::runtime(error)),
            }
        } else {
            None
        };
        match self.transport.cell_query_candidates(
            route,
            maximum,
            Some(local),
            leader,
            invocation.prefers_leader(),
        ) {
            // A local proof remains available while no physical send view is
            // installed. Missing routing metadata never grants remote access.
            Err(TransportError::UnknownGroup) => Ok(CellQueryCandidates {
                members: vec![local],
                ..Default::default()
            }),
            result => {
                let mut plan = result.map_err(Error::transport)?;
                plan.local_load = local_load;
                let members = &mut plan.members;
                // A linearizable read prefers the current leader (RO-10): the
                // candidate plan leads with it, and trusted followers remain
                // fallbacks within the same deadline and attempt bank. Other
                // consistencies prefer the active local replica.
                if !invocation.prefers_leader() {
                    if let Some(position) = members.iter().position(|member| *member == local) {
                        members.swap(0, position);
                    }
                }
                Ok(plan)
            }
        }
    }

    async fn execute_snapshot(
        &self,
        mut execution: crate::raft::cell_groups::dispatch::CellQueryExecution,
        member: MemberId,
        options: CellSqlOptions,
        permit: Arc<admission::Retention>,
    ) -> Result<CellQueryResponse, Error> {
        let is_local = self
            .local_destination(execution.attempt(), member)
            .await?
            .ok_or_else(superseded)?;
        if is_local {
            if !self
                .shared
                .groups
                .contains(&execution.attempt().route().history)
                .map_err(Error::runtime)?
            {
                return Err(Error::runtime(RuntimeError::NotFound));
            }
            execution
                .execute_retained(
                    self.runtime,
                    self.sql,
                    options,
                    Some(ReadRetention::new(permit)),
                )
                .await
        } else {
            execution
                .execute_remote(self.transport, member)
                .await
                .map(CellQueryResponse::remote)
        }
    }

    async fn automatic_from(
        &self,
        invocation: &mut CellQueryInvocation,
        options: CellSqlOptions,
        permit: Arc<admission::Retention>,
        mut previous: Option<cellule_logic::cell_group::GroupHistory>,
        mut next_member: usize,
        handoff: Option<&QueryHandoff>,
    ) -> Result<CellQueryResponse, Error> {
        let mut fallback_members = Vec::new();
        loop {
            if let Some(handoff) = handoff {
                if let Some(response) = handoff.finish_routing(invocation)? {
                    return Ok(response);
                }
            }
            let attempt = invocation
                .attempt()
                .ok_or(Error::Invalid("missing route"))?;
            let route = attempt.route().clone();
            let history = route.history;
            let ordinal = usize::from(attempt.ordinal());
            let mut exhausted_router = false;
            let mut superseded_route = false;
            let mut tried = None;
            if previous != Some(history) {
                next_member = 0;
                fallback_members.clear();
                previous = Some(history);
            }
            let result = async {
                let Some(mut plan) = self
                    .members(
                        invocation,
                        &route,
                        invocation.maximum_attempts(),
                        invocation.deadline_ms(),
                    )
                    .await?
                else {
                    superseded_route = true;
                    return Err(superseded());
                };
                // Rank only untried peers in the freshly discovered placement.
                // A replacement group starts its own plan with the remaining tickets.
                let ranked = invocation.ranks_replicas();
                let mut sample = None;
                if ranked {
                    if let Some(first) = handoff
                        .filter(|h| h.attempt.route().history == history)
                        .and_then(|h| h.ranked_primary)
                    {
                        if plan.members.len() > 1 {
                            plan.members.retain(|id| *id != first);
                        }
                    }
                    if plan.members.iter().all(|id| fallback_members.contains(id)) {
                        fallback_members.clear();
                    }
                    let remaining = invocation.maximum_attempts().saturating_sub(ordinal) + 1;
                    let reserve = remaining == 1
                        && (matches!(invocation.routing(), CellQueryRouting::FollowerPreferred)
                            || (matches!(invocation.routing(), CellQueryRouting::Adaptive)
                                && invocation.linearizable()));
                    let now = self
                        .shared
                        .domain
                        .mono_us()
                        .map_err(|_| Error::runtime(RuntimeError::Closed))?;
                    sample = self.shared.select_replica(
                        history,
                        invocation,
                        &mut plan,
                        now,
                        &fallback_members,
                        reserve,
                    );
                    plan.members.retain(|id| !fallback_members.contains(id));
                }
                let members = plan.members;
                if !members.is_empty() {
                    let index = if ranked {
                        0
                    } else {
                        next_member % members.len()
                    };
                    let member = members[index];
                    tried = Some(member);
                    if ranked {
                        fallback_members.push(member);
                        exhausted_router = members.len() == 1;
                    } else {
                        next_member += 1;
                        exhausted_router = next_member >= members.len();
                    }
                    let now = self
                        .shared
                        .domain
                        .mono_ms()
                        .map_err(|_| Error::runtime(RuntimeError::Closed))?;
                    let remaining = invocation.deadline_ms().saturating_sub(now);
                    let tickets = (invocation.maximum_attempts().saturating_sub(ordinal) + 1)
                        .min(members.len() - index)
                        .max(1);
                    // Even a present voter can lag in apply or retain a
                    // blocked SQL reader. Leave the original invocation
                    // time for other trusted destinations; expiry never
                    // cancels or refunds its entered physical SQL work.
                    invocation.limit_attempt(Duration::from_millis(
                        (remaining / tickets as u64).max(1),
                    ))?;
                    let result = self
                        .attempt(invocation, member, options.clone(), permit.clone())
                        .await;
                    if let Some(sample) = sample {
                        if let Ok(end) = self.shared.domain.mono_us() {
                            match &result {
                                Ok(Some(response)) => sample.finish(end, Some(response)),
                                Err(error) if retryable(error) => sample.finish(end, None),
                                _ => (),
                            }
                        }
                    }
                    let response = result?;
                    superseded_route = response.is_none();
                    response.ok_or_else(superseded)
                } else {
                    Err(Error::runtime(RuntimeError::NotFound))
                }
            }
            .await;
            if let Err(error) = &result {
                trace_failed_attempt("fallback", tried, ordinal, error);
            }
            match result {
                Ok(response) => return Ok(response),
                Err(error) if retryable(&error) && ordinal < invocation.maximum_attempts() => {
                    if let Some(handoff) = handoff {
                        handoff.begin_routing();
                    }
                    let stale = if superseded_route {
                        true
                    } else if exhausted_router {
                        // Try cached destinations first, including during an
                        // archive outage. Only an exhausted stale view needs
                        // fresh rooted discovery before the next read ticket.
                        match self.refresh_router(history, invocation.deadline_ms()).await {
                            Ok(current) => !current,
                            Err(RuntimeError::NotFound) => false,
                            Err(error) => return Err(Error::runtime(error)),
                        }
                    } else {
                        // Selection that found no destination would fail the same
                        // way at once, as while a woken group elects. Wait for a
                        // share of the remaining deadline instead of spending
                        // every ticket inside the election.
                        if tried.is_none() {
                            crate::raft::cell_groups::dispatch::mutation_route::backoff(
                                &self.shared.domain,
                                invocation.deadline_ms(),
                                self.shared.limits.retry_interval_ms,
                                invocation.maximum_attempts() - ordinal,
                            )
                            .await?;
                        }
                        // A slow replica supplies no relocation evidence. Try
                        // the remaining trusted peers before requiring rooted
                        // discovery, including while the archive is unavailable.
                        invocation.retry().await?;
                        invocation.validate_minimum().await?;
                        continue;
                    };
                    // A selected successor can have completely different
                    // members. Replan against a verified root without
                    // replenishing the invocation's deadline or attempt bank.
                    invocation.refresh().await?;
                    // The directory no longer selects a stale history. If it
                    // has not selected a successor either, as while a recovery
                    // or transition publishes, its members cannot serve now.
                    if stale
                        && invocation
                            .attempt()
                            .is_some_and(|attempt| attempt.route().history == history)
                    {
                        return Err(superseded());
                    }
                    invocation.validate_minimum().await?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// `None` means the route was superseded before this ticket was sent.
    async fn attempt(
        &self,
        invocation: &mut CellQueryInvocation,
        member: MemberId,
        options: CellSqlOptions,
        permit: Arc<admission::Retention>,
    ) -> Result<Option<CellQueryResponse>, Error> {
        let attempt = invocation
            .attempt()
            .ok_or(Error::Invalid("missing route"))?;
        let Some(is_local) = self.local_destination(attempt, member).await? else {
            return Ok(None);
        };
        if is_local {
            self.local(invocation, options, permit).await.map(Some)
        } else {
            invocation
                .execute_remote(self.transport, member)
                .await
                .map(|response| Some(CellQueryResponse::remote(response)))
        }
    }

    /// `None` means the route was superseded.
    async fn local_destination(
        &self,
        attempt: &crate::raft::cell_groups::CellRouteAttempt,
        member: MemberId,
    ) -> Result<Option<bool>, Error> {
        let route = attempt.route();
        let history = route.history;
        let (is_local, router) = match self.runtime.log().cell_group(&history) {
            Ok(group)
                if self
                    .shared
                    .groups
                    .contains(&history)
                    .map_err(Error::runtime)? =>
            {
                (group.identity().member == member, false)
            }
            Ok(_) | Err(LogError::NotFound) => (false, true),
            Err(error) => return Err(Error::runtime(RuntimeError::Storage(error))),
        };
        if router {
            self.transport.note_managed_router(history);
            match self.transport.cell_query_router_has_member(route, member) {
                Ok(true) => (),
                Ok(false) | Err(TransportError::UnknownGroup) => {
                    // Refresh only discovery, before transmitting this exact
                    // read ticket. Keep the member selector and attempt deadline.
                    match self.refresh_router(history, attempt.deadline_ms()).await {
                        Ok(true) | Err(RuntimeError::NotFound) => (),
                        Ok(false) => return Ok(None),
                        Err(error) => return Err(Error::runtime(error)),
                    }
                }
                Err(error) => return Err(Error::transport(error)),
            }
        }
        if !is_local {
            self.transport
                .refresh_cell_query_endpoint(route, member, router, attempt.deadline_ms())
                .await
                .map_err(|error| match error {
                    TransportError::Runtime(error) => Error::runtime(error),
                    error => Error::transport(error),
                })?;
        }
        Ok(Some(is_local))
    }

    async fn local(
        &self,
        invocation: &mut CellQueryInvocation,
        options: CellSqlOptions,
        permit: Arc<admission::Retention>,
    ) -> Result<CellQueryResponse, Error> {
        let history = invocation
            .attempt()
            .ok_or(Error::Invalid("missing route"))?
            .route()
            .history;
        if !self
            .shared
            .groups
            .contains(&history)
            .map_err(Error::runtime)?
        {
            return Err(Error::runtime(RuntimeError::NotFound));
        }
        invocation
            .execute_retained(
                self.runtime,
                self.sql,
                options,
                Some(ReadRetention::new(permit)),
            )
            .await
    }
}

/// Failed attempts are rare; tracing only them keeps an ordinary read silent.
fn trace_failed_attempt(
    phase: &'static str,
    member: Option<MemberId>,
    ordinal: usize,
    error: &Error,
) {
    tracing::debug!(
        target: "cellule::raft::read_refusal",
        phase,
        member = ?member,
        ordinal,
        retryable = retryable(error),
        ?error,
        "cell read attempt failed"
    );
}

/// A stale placement without a selected successor remains the transient
/// `NotReady` it was before: a recovery or transition has not yet published.
fn superseded() -> Error {
    Error::runtime(RuntimeError::NotReady)
}

fn unavailable(failure: &CommandFailure) -> bool {
    matches!(
        failure,
        CommandFailure::NotLeader { .. }
            | CommandFailure::Unavailable
            | CommandFailure::Overloaded
            | CommandFailure::VersionUnavailable
    )
}

pub(super) fn retryable(error: &Error) -> bool {
    match error {
        Error::Failed(DispatchFailure(DispatchFault::Runtime(
            RuntimeError::NotLeader
            | RuntimeError::NotReady
            | RuntimeError::NotFound
            | RuntimeError::DeadlineExceeded
            | RuntimeError::Overloaded,
        )))
        | Error::Registration(RegistrationError::UnknownOperation(_)) => true,
        Error::Failed(DispatchFailure(DispatchFault::Execution(
            crate::raft::execution::ExecutionError::Refused(failure),
        ))) => unavailable(failure),
        Error::Failed(DispatchFailure(DispatchFault::Transport(TransportError::Query(
            failure,
        )))) => unavailable(failure),
        Error::Failed(DispatchFailure(DispatchFault::Transport(
            TransportError::Io(_)
            | TransportError::Timeout
            | TransportError::UnknownGroup
            | TransportError::StalePeer
            | TransportError::Overloaded,
        ))) => true,
        _ => false,
    }
}
