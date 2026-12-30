// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable replica preferences are observations, never destination authority.
use super::*;
use cellule_logic::consensus::MemberId;
use std::time::Duration;

/// Replica preferences for one logical cell query. Candidates and an optional
/// untried observed leader share the original invocation deadline and attempt
/// bank. Every destination independently authorizes the request. Incoming RPCs
/// always execute locally, regardless of the origin's preferences.
#[derive(Clone, Debug, Default)]
pub enum CellQueryRouting {
    #[default]
    Local,
    /// Prefer the observed leader for linearizable reads and the active local
    /// replica for other reads, then try trusted group destinations.
    /// The first reader keeps the original deadline while a serial fallback
    /// lane can rescue a stalled replica. At most two waiters run concurrently;
    /// both consume the original attempt budget and destination admission.
    Automatic,
    /// Prefer the observed leader for every consistency, then other trusted replicas.
    LeaderPreferred,
    /// Prefer responsive non-leaders. Reserve a fallback for the observed leader.
    FollowerPreferred,
    /// Prefer the lowest observed query latency, with local execution on cold ties.
    NearestReplica,
    /// Spread first attempts by in-flight requests and recent SQL worker pressure.
    LeastLoaded,
    /// Prefer responsive followers and spread concurrent reads over trusted
    /// replicas. Preserves the original consistency, deadline and retry budget.
    /// Includes apply lag, write pressure and locality when observed.
    /// Name discovery retains automatic routing for all of these preferences.
    Adaptive,
    /// One to eight distinct members; attempt_timeout is positive and no larger
    /// than the original timeout. Missing leader advice never grants authority.
    Replicas {
        members: Vec<MemberId>,
        attempt_timeout: Duration,
        leader_fallback: bool,
    },
}

impl CellQueryRouting {
    pub(crate) fn uses_discovery(&self) -> bool {
        !matches!(self, Self::Local | Self::Replicas { .. })
    }

    pub(crate) fn validate(&mut self, limits: CellRoutingLimits) -> Result<(), CellDispatchError> {
        if let Self::Replicas {
            members,
            attempt_timeout,
            ..
        } = self
        {
            if members.is_empty()
                || members.len() > 8
                || members
                    .iter()
                    .enumerate()
                    .any(|(n, member)| members[..n].contains(member))
                || attempt_timeout.as_millis() == 0
                || *attempt_timeout > limits.timeout
            {
                return Err(CellDispatchError::Invalid("query replica routing bounds"));
            }
            *members = std::mem::take(members).into_boxed_slice().into_vec();
        }
        Ok(())
    }

    pub(super) fn fingerprint(&self, hash: &mut Sha256) {
        match self {
            Self::Local => hash.update([0]),
            Self::Automatic => hash.update([2]),
            Self::Adaptive => hash.update([3]),
            Self::LeaderPreferred => hash.update([4]),
            Self::FollowerPreferred => hash.update([5]),
            Self::NearestReplica => hash.update([6]),
            Self::LeastLoaded => hash.update([7]),
            Self::Replicas {
                members,
                attempt_timeout,
                leader_fallback,
            } => {
                hash.update([1, members.len() as u8, u8::from(*leader_fallback)]);
                for member in members {
                    hash.update(member.get().to_be_bytes());
                }
                hash.update(attempt_timeout.as_nanos().to_be_bytes());
            }
        }
    }
}

impl CellQueryInvocation {
    /// Reject invalid minima before any replica attempt can reinterpret a
    /// destination refusal as transient unavailability.
    pub(crate) async fn validate_minimum(&self) -> Result<(), CellDispatchError> {
        let attempt = self
            .attempt
            .as_ref()
            .ok_or(CellDispatchError::Invalid("missing route"))?;
        if let CellQueryConsistency::AtLeast(token)
        | CellQueryConsistency::LinearizableAfter(token) = &self.request.consistency
        {
            self.dispatcher
                .keys
                .verify_cell(
                    token,
                    &attempt.request().cell,
                    self.dispatcher.class.schema_digest(),
                    self.now().await?,
                )
                .map_err(CellDispatchError::Version)?;
        }
        self.session
            .validate_attempt(attempt)
            .map_err(CellDispatchError::routing)
    }

    pub(crate) fn deadline_ms(&self) -> u64 {
        self.session.deadline_ms()
    }

    pub(crate) fn maximum_attempts(&self) -> usize {
        self.session.maximum_attempts()
    }

    pub(crate) fn routing(&self) -> CellQueryRouting {
        self.routing.clone()
    }

    pub(crate) fn linearizable(&self) -> bool {
        self.request.consistency.is_linearizable()
    }

    pub(crate) fn prefers_leader(&self) -> bool {
        self.linearizable() || matches!(self.routing, CellQueryRouting::LeaderPreferred)
    }

    pub(crate) fn ranks_replicas(&self) -> bool {
        matches!(
            self.routing,
            CellQueryRouting::FollowerPreferred
                | CellQueryRouting::NearestReplica
                | CellQueryRouting::LeastLoaded
                | CellQueryRouting::Adaptive
        )
    }

    pub(crate) fn operation_digest(&self) -> [u8; 32] {
        self.request.contract.digest
    }

    pub(crate) fn leader_hint(&self) -> Option<MemberId> {
        self.leader_hint
    }

    /// Shortening one ticket never renews the session or any earlier physical read.
    pub(crate) fn limit_attempt(&mut self, timeout: Duration) -> Result<(), CellDispatchError> {
        let now = self.dispatcher.domain.mono_ms().map_err(|_| closed())?;
        let attempt = self
            .attempt
            .as_mut()
            .ok_or(CellDispatchError::Invalid("missing route"))?;
        let deadline = now
            .checked_add(timeout.as_millis() as u64)
            .ok_or(CellDispatchError::Invalid("query attempt deadline"))?
            .min(attempt.deadline_ms());
        attempt
            .limit_query_deadline(deadline)
            .map_err(CellDispatchError::routing)
    }
}
