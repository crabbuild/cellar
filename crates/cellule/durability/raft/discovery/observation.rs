// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Local observations only. Reading a page never dials a peer or acquires
//! membership authority. An old generation cannot satisfy the current roster.
use super::*;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

/// Local scheduling policy, independent of trust freshness and SWIM phase.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftDiscoveryMode {
    #[default]
    Active,
    ObserveOnly,
    TargetedOnly,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RaftDiscoveryMember {
    pub service_only: bool,
    pub node: String,
    pub epoch: u64,
    pub generation: u64,
    pub observed: bool,
    pub revoked: bool,
    pub trust_stage: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RaftDiscoveryRollout {
    pub operation_id: String,
    pub participants: usize,
    /// Counts include participants that have already completed later steps.
    pub overlap_ready: usize,
    pub leaves_ready: usize,
    pub retired: usize,
    pub paused_for_disruption: bool,
    /// Recent authenticated traffic for a local managed root retirement.
    /// Absent when this observer cannot evaluate or does not need the check.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub managed_inbound_recent: Option<bool>,
    /// An authenticated outbound receipt cannot substitute for inbound traffic.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub managed_outbound_recent: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RaftDiscoveryPage {
    pub catalog_id: String,
    pub fleet_id: String,
    pub observer: String,
    /// Opaque precondition for a managed observer's local policy change.
    /// This is public metadata and never authorizes an operation.
    pub mode_basis: Option<String>,
    /// Zero-based local Foca partition. Peer counts and pages are local.
    pub partition: u16,
    pub partitions: u16,
    /// Other partitions use targeted discovery. Includes published services.
    pub remote_participants: usize,
    pub observed_revision: u64,
    pub trust_age_ms: u64,
    pub fresh: bool,
    /// The sampled catalog reserves the disruption slot. A suspended
    /// listener cannot publish a new generation until the slot is free.
    pub disruption_held: bool,
    pub generation: u64,
    pub phase: String,
    pub mode: RaftDiscoveryMode,
    /// Advisory refresh proposals counted before queue coalescing and capacity limits.
    pub proposed_refreshes: u64,
    pub suppressed_refreshes: u64,
    pub trust_bundle: String,
    pub certificate_sha256: String,
    pub revoked_peers: usize,
    pub rollout: Option<RaftDiscoveryRollout>,
    pub eligible_peers: usize,
    pub observed_peers: usize,
    pub exchange_age_ms: Option<u64>,
    pub rejected_frames: u64,
    pub failed_connections: u64,
    pub connection_failures: RaftDiscoveryConnectionFailures,
    pub dropped_frames: u64,
    /// Announcements admitted to the dial pool, including supplemental samples.
    pub feed_requests: u64,
    /// Subset of feed_requests for renewal catch-up or mixed issuer rollout.
    pub renewal_samples: u64,
    /// Direct announcements to missing peers by connected large-partition owners.
    pub missing_requests: u64,
    /// Transport failures among missing_requests, also counted in failed_connections.
    pub missing_failures: u64,
    /// Missing-peer rounds skipped before selecting a destination or opening a socket.
    pub missing_deferred: u64,
    /// Subset of deferred turns due to observed growth after any retry
    /// deadline. Absent when the responding observer lacks this counter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_growth_deferred: Option<u64>,
    /// Matched, authenticated Feed replies accepted by Foca on the original dial.
    pub feed_replies: u64,
    /// Current local traffic backoff. No peer or credential identifiers.
    pub backoff_reason: Option<String>,
    pub renewals: u64,
    /// Successful automatic replacements, excluding operator resumes and credential changes.
    pub automatic_renewals: u64,
    /// Fixed cause of the most recent confirmed local generation change.
    pub last_renewal: Option<String>,
    pub rollout_steps: u64,
    pub members: Vec<RaftDiscoveryMember>,
    pub next_cursor: Option<String>,
}

/// Disjoint transport outcomes. Deadlines include the handshake, frame and
/// receipt. A remote close is counted as a failure, not a local timeout.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct RaftDiscoveryConnectionFailures {
    pub inbound_errors: u64,
    pub inbound_timeouts: u64,
    pub outbound_errors: u64,
    pub outbound_timeouts: u64,
}

impl RaftDiscoveryConnectionFailures {
    pub(super) fn total(self) -> u64 {
        self.inbound_errors
            .saturating_add(self.inbound_timeouts)
            .saturating_add(self.outbound_errors)
            .saturating_add(self.outbound_timeouts)
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Renewal {
    Resume,
    Rotation,
    Rollout,
    Defunct,
    TrustExpired,
    TimerCapacity,
    MembershipCapacity,
    ServiceFailure,
}

impl std::fmt::Display for Renewal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Resume => "resume",
            Self::Rotation => "certificate_rotation",
            Self::Rollout => "trust_rollout",
            Self::Defunct => "defunct",
            Self::TrustExpired => "trust_expired",
            Self::TimerCapacity => "timer_capacity",
            Self::MembershipCapacity => "membership_capacity",
            Self::ServiceFailure => "service_failure",
        })
    }
}

impl std::error::Error for Renewal {}

pub(super) enum Direction {
    Inbound,
    Outbound(Option<Feed>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Feed {
    Ordinary,
    Cold,
    Resumed,
    Supplemental,
    Missing,
}

// Count completed outbound transports by the purpose chosen at dispatch.
// Keep this detailed breakdown in the scale harness, off the public API.
#[cfg(test)]
#[derive(Clone, Copy, Default)]
pub(super) struct DialOutcomes {
    pub completed: u64,
    pub failed: u64,
    pub timed_out: u64,
}

#[cfg(test)]
pub(super) const DIAL_CLASSES: [(&str, Option<Feed>); 6] = [
    ("cold", Some(Feed::Cold)),
    ("resumed", Some(Feed::Resumed)),
    ("ordinary", Some(Feed::Ordinary)),
    ("supplemental", Some(Feed::Supplemental)),
    ("missing", Some(Feed::Missing)),
    ("protocol", None),
];

#[cfg(test)]
pub(super) struct LoopbackTraffic {
    pub missing: (u64, u64, u64, u64),
    pub failures: RaftDiscoveryConnectionFailures,
    pub dials: [DialOutcomes; DIAL_CLASSES.len()],
    pub reduced: u64,
    pub late: u64,
    pub final_samples: u64,
}

// The host and the recovery controller may have different monotonic origins.
// Always age trust and exchange timestamps on the recording host's clock.
struct Source {
    local: NodeId,
    clock: crate::asyncrt::DomainToken,
    rx: watch::Receiver<Trust>,
}

impl Source {
    fn fresh(&self) -> Option<watch::Ref<'_, Trust>> {
        self.rx.has_changed().ok()?;
        let cut = self.rx.borrow();
        (self.clock.mono_ms().ok()?.checked_sub(cut.0)? < 5000).then_some(cut)
    }
}

#[derive(Default)]
struct State {
    source: Option<Source>,
    mode: RaftDiscoveryMode,
    policy_revision: u64,
    control: Option<mpsc::Sender<mode::Request>>,
    proposed: u64,
    suppressed: u64,
    phase: &'static str,
    observed: Roster,
    suspects: Roster,
    last: Option<u64>,
    incoming: Option<(Peer, u64)>,
    managed: rollout::ManagedTraffic,
    rejected: u64,
    failures: RaftDiscoveryConnectionFailures,
    dropped: u64,
    feed_requests: u64,
    renewal_samples: u64,
    missing_requests: u64,
    missing_failures: u64,
    missing_deferred: u64,
    missing_growth_deferred: u64,
    feed_replies: u64,
    #[cfg(test)]
    dials: [DialOutcomes; DIAL_CLASSES.len()],
    #[cfg(test)]
    cold_reduced: u64,
    #[cfg(test)]
    late_preferred: u64,
    #[cfg(test)]
    final_samples: u64,
    #[cfg(test)]
    probe_replies: u64,
    #[cfg(test)]
    drop_ack: bool,
    #[cfg(test)]
    suspicion_replies: u64,
    backoff_reason: Option<&'static str>,
    renewals: u64,
    automatic_renewals: u64,
    last_renewal: Option<Renewal>,
    rollout_steps: u64,
}

#[derive(Clone, Default)]
pub(crate) struct Monitor(Arc<Mutex<State>>);

impl State {
    #[cfg(test)]
    fn completed(&mut self, purpose: Option<Feed>) -> &mut DialOutcomes {
        let i = DIAL_CLASSES
            .iter()
            .position(|(_, p)| *p == purpose)
            .unwrap();
        let counts = &mut self.dials[i];
        counts.completed += 1;
        counts
    }

    fn mode_basis(
        &self,
        local: NodeId,
        trust: &crate::raft::fleet_catalog::FleetTrustSnapshot,
    ) -> Option<String> {
        use sha2::{Digest, Sha256};
        if self.control.as_ref()?.is_closed() || self.policy_revision == u64::MAX {
            return None;
        }
        let host = trust.node(local).filter(|h| h.permits_transport())?;
        let (generation, ad) = trust.discovery_for(host)?;
        let peer = Peer::from_host(host, generation).ok()?;
        // Even Active -> ObserveOnly -> Active must invalidate the first
        // sample, although neither change needs a new catalog publication.
        let mode = match self.mode {
            RaftDiscoveryMode::Active => 1,
            RaftDiscoveryMode::ObserveOnly => 2,
            RaftDiscoveryMode::TargetedOnly => 3,
        };
        Some(hex::encode(
            Sha256::new()
                .chain_update(b"cellule-discovery-mode-1")
                .chain_update(trust.catalog())
                .chain_update(trust.revision().to_be_bytes())
                .chain_update(local.bytes())
                .chain_update(peer.boot.bytes())
                .chain_update(peer.process.bytes())
                .chain_update(peer.epoch.to_be_bytes())
                .chain_update(generation.get().to_be_bytes())
                .chain_update(ad.certificate)
                .chain_update(self.policy_revision.to_be_bytes())
                .chain_update([mode])
                .finalize(),
        ))
    }
}

impl Monitor {
    pub(super) fn issuance_due(
        &self,
        operation: [u8; 16],
        stage: crate::raft::fleet_catalog::TrustStage,
    ) -> bool {
        let state = self.0.lock();
        let Some(cut) = state.source.as_ref().and_then(Source::fresh) else {
            return false;
        };
        !cut.1.disruption_held
            && cut.1.rollout.as_ref().is_some_and(|policy| {
                policy.services.is_some()
                    && policy.operation == operation
                    && policy.floor == stage
                    && stage.next() != stage
            })
    }

    #[cfg(test)]
    pub(super) fn loopback_updates(&self) -> Option<watch::Receiver<Trust>> {
        Some(self.0.lock().source.as_ref()?.rx.clone())
    }

    #[cfg(test)]
    pub(super) fn loopback_trust(&self) -> Option<crate::raft::fleet_catalog::FleetTrustSnapshot> {
        let state = self.0.lock();
        let cut = state.source.as_ref()?.fresh()?;
        Some(cut.1.clone())
    }

    #[cfg(test)]
    pub(super) fn loopback_members(&self) -> (NodeId, Roster) {
        let state = self.0.lock();
        (state.source.as_ref().unwrap().local, state.observed.clone())
    }

    #[cfg(test)]
    pub(super) fn loopback_observer(&self) -> NodeId {
        let state = self.0.lock();
        let local = state.source.as_ref().unwrap().local;
        assert!(!state.observed.contains_key(&local));
        local
    }

    // Sample all owners inside the overload schedule without constructing
    // and walking every diagnostic roster. Keep the public page checks at
    // both boundaries. A suspended monitor must have no queued suspect,
    // including a suspect that would have been discarded by next_probe.
    #[cfg(test)]
    pub(super) fn loopback_load_ready(&self, revision: u64, suspended: bool) -> bool {
        let state = self.0.lock();
        let Some(trust) = state.source.as_ref().and_then(Source::fresh) else {
            return false;
        };
        if trust.1.revision() < revision {
            return false;
        }
        if suspended {
            state.mode == RaftDiscoveryMode::TargetedOnly
                && state.phase == "suspended"
                && state.observed.is_empty()
                && state.suspects.is_empty()
                && state.last.is_none()
        } else {
            state.mode == RaftDiscoveryMode::Active && state.phase == "active"
        }
    }

    #[cfg(test)]
    pub(super) fn loopback_current(&self, revision: u64) -> bool {
        let state = self.0.lock();
        state
            .source
            .as_ref()
            .and_then(Source::fresh)
            .is_some_and(|cut| cut.1.revision() == revision)
    }

    // Count only the currently authorized generations. Copy the observed
    // roster under the lock, without formatting a million diagnostic rows.
    #[cfg(test)]
    pub(super) fn loopback_sample(&self, roster: &Roster) -> (usize, bool, u64, u64, u64, u64) {
        let state = self.0.lock();
        let now = state.source.as_ref().and_then(|s| s.clock.mono_ms().ok());
        let observed = state.observed.clone();
        let (last, failed, dropped, rejected, renewals) = (
            state.last,
            state.failures.total(),
            state.dropped,
            state.rejected,
            state.renewals,
        );
        drop(state);
        (
            observed
                .values()
                .filter(|p| roster.get(&p.node) == Some(*p))
                .count(),
            last.and_then(|t| now?.checked_sub(t))
                .is_some_and(|age| age <= 30_000),
            failed,
            dropped,
            rejected,
            renewals,
        )
    }

    pub(crate) fn attach(
        &self,
        local: NodeId,
        clock: crate::asyncrt::DomainToken,
        rx: watch::Receiver<Trust>,
    ) {
        let mut state = self.0.lock();
        state.phase = "joining";
        state.source = Some(Source { local, clock, rx });
    }

    pub(super) fn follow_services(&self, rx: watch::Receiver<Trust>) {
        if let Some(source) = self.0.lock().source.as_mut() {
            source.rx = rx;
        }
    }

    pub(super) fn control(&self, observe_only: bool) -> mpsc::Receiver<mode::Request> {
        let (tx, rx) = mpsc::channel(1);
        let mut s = self.0.lock();
        s.control = Some(tx);
        if observe_only {
            s.mode = RaftDiscoveryMode::ObserveOnly;
        }
        rx
    }

    pub(crate) async fn set_mode(&self, mode: RaftDiscoveryMode) -> anyhow::Result<()> {
        self.request_mode(mode, None).await
    }

    pub(crate) async fn request_mode(
        &self,
        mode: RaftDiscoveryMode,
        basis: Option<String>,
    ) -> anyhow::Result<()> {
        let (reply, result) = tokio::sync::oneshot::channel();
        {
            let s = self.0.lock();
            anyhow::ensure!(
                mode == RaftDiscoveryMode::TargetedOnly || s.phase != "renewing",
                "Foca renewal in progress"
            );
            s.control
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("no local Foca owner"))?
                .try_send(mode::Request { mode, basis, reply })
                .map_err(|_| anyhow::anyhow!("Foca control busy or stopped"))?;
        }
        result
            .await
            .map_err(|_| anyhow::anyhow!("Foca owner stopped, check mode"))?
    }

    // Recheck in the supervisor after dequeue. In particular, a stale
    // observer may still stop its listener but may not enable gossip.
    pub(super) fn accepts_mode(&self, mode: RaftDiscoveryMode, basis: &str) -> bool {
        let s = self.0.lock();
        let Some(source) = &s.source else {
            return false;
        };
        let cut = if mode == RaftDiscoveryMode::TargetedOnly {
            source.rx.borrow()
        } else {
            let Some(cut) = source.fresh() else {
                return false;
            };
            if s.mode == RaftDiscoveryMode::TargetedOnly && cut.1.disruption_held {
                return false;
            }
            let valid = cut
                .1
                .node(source.local)
                .and_then(|host| cut.1.discovery_for(host))
                .is_some_and(|(_, ad)| !cut.1.revoked(ad.certificate));
            if !valid {
                return false;
            }
            cut
        };
        s.mode_basis(source.local, &cut.1).as_deref() == Some(basis)
    }

    pub(super) fn mode(&self) -> RaftDiscoveryMode {
        self.0.lock().mode
    }

    pub(super) fn policy(&self, mode: RaftDiscoveryMode) {
        let mut s = self.0.lock();
        s.policy_revision = s.policy_revision.saturating_add(1);
        s.mode = mode;
        if mode != RaftDiscoveryMode::Active {
            s.suspects.clear();
        }
    }

    pub(super) fn propose_refresh(&self) -> bool {
        let mut s = self.0.lock();
        s.proposed = s.proposed.saturating_add(1);
        if s.mode == RaftDiscoveryMode::Active {
            return true;
        }
        s.suppressed = s.suppressed.saturating_add(1);
        false
    }

    pub(super) fn up(&self, peer: Peer) {
        let mut s = self.0.lock();
        s.suspects.remove(&peer.node);
        s.observed.insert(peer.node, peer);
    }

    /// A fresh observation may change the order of a bounded fallback list.
    /// Never add, remove or authorize an assignment from the local roster.
    pub(super) fn prefer_observed(&self, candidates: &mut [(NodeId, ProposalId)]) {
        if candidates.len() < 2 {
            return;
        }
        let state = self.0.lock();
        if state.mode != RaftDiscoveryMode::Active || state.phase != "active" {
            return;
        }
        let Some(source) = state.source.as_ref() else {
            return;
        };
        let Some(trust) = source.fresh() else { return };
        if !state.last.is_some_and(|at| {
            source
                .clock
                .mono_ms()
                .ok()
                .and_then(|now| now.checked_sub(at))
                .is_some_and(|age| age <= 30_000)
        }) {
            return;
        }
        candidates.sort_by_key(|(node, boot)| {
            !trust.1.services.entries.get(node).is_some_and(|row| {
                !trust.1.revoked(row.ad.certificate)
                    && Peer::from_service(*node, row).is_ok_and(|peer| {
                        peer.boot == *boot && state.observed.get(node) == Some(&peer)
                    })
            })
        });
    }

    pub(super) fn observed_names(&self, peers: &BTreeMap<String, Peer>) -> Vec<String> {
        let state = self.0.lock();
        peers
            .iter()
            .filter(|(_, peer)| state.observed.get(&peer.node) == Some(*peer))
            .map(|(name, _)| name.clone())
            .collect()
    }

    pub(super) fn last_inbound(&self) -> Option<Peer> {
        let state = self.0.lock();
        let (peer, _) = state.incoming?;
        (state.observed.get(&peer.node) == Some(&peer)).then_some(peer)
    }

    pub(super) fn down(&self, peer: Peer) {
        let mut s = self.0.lock();
        if s.observed.get(&peer.node) == Some(&peer) {
            s.observed.remove(&peer.node);
            if !peer.service_only && s.mode == RaftDiscoveryMode::Active && s.suspects.len() < 256 {
                s.suspects.insert(peer.node, peer);
            }
        }
    }

    // A rumor selects a direct probe only. Match the current authorized
    // generation and let the caller independently check its recovery cut.
    pub(crate) fn next_probe(&self) -> Option<(NodeId, BootBinding)> {
        let mut state = self.0.lock();
        let (id, peer) = state.suspects.pop_first()?;
        let source = state.source.as_ref()?;
        let trust = source.fresh()?;
        let host = trust.1.node(id)?;
        if host.discovery_partition() != trust.1.node(source.local)?.discovery_partition() {
            return None;
        }
        let boot = host.boot_binding().ok()?;
        let (generation, ad) = trust.1.discovery_for(host)?;
        if trust.1.revoked(ad.certificate) {
            return None;
        }
        (host.permits_transport() && Peer::from_binding(&boot, generation).ok()? == peer)
            .then_some((id, boot))
    }

    pub(crate) fn phase(&self, phase: &'static str) {
        let mut s = self.0.lock();
        s.phase = phase;
        if matches!(phase, "renewing" | "stopped" | "revoked" | "suspended") {
            s.backoff_reason = None;
            s.observed.clear();
            s.suspects.clear();
            s.last = None;
            s.incoming = None;
            s.managed = rollout::ManagedTraffic::default();
        }
    }

    pub(super) fn renewed(&self, cause: Renewal) {
        let mut s = self.0.lock();
        s.phase = if s.mode == RaftDiscoveryMode::TargetedOnly {
            "suspended"
        } else {
            "joining"
        };
        s.renewals = s.renewals.saturating_add(1);
        s.last_renewal = Some(cause);
        match cause {
            Renewal::Rollout => s.rollout_steps = s.rollout_steps.saturating_add(1),
            Renewal::Rotation | Renewal::Resume => (),
            _ => s.automatic_renewals = s.automatic_renewals.saturating_add(1),
        }
    }

    #[cfg(test)]
    pub(super) fn loopback_generation_changes(&self) -> u64 {
        self.0.lock().renewals
    }

    #[cfg(test)]
    pub(super) fn loopback_renewals(&self) -> (u64, Option<Renewal>) {
        let s = self.0.lock();
        (s.automatic_renewals, s.last_renewal)
    }

    #[cfg(test)]
    pub(super) fn loopback_renewing(&self) -> bool {
        self.0.lock().phase == "renewing"
    }

    pub(super) fn accepted(&self, peer: Peer, now: u64) {
        let mut s = self.0.lock();
        s.last = Some(now);
        s.incoming = Some((peer, now));
        s.managed.inbound(peer, now);
    }

    pub(super) fn sent(&self, peer: Peer, now: u64) {
        self.0.lock().managed.outbound(peer, now);
    }

    pub(super) fn managed_traffic(&self) -> rollout::ManagedTraffic {
        self.0.lock().managed.clone()
    }

    pub(super) fn rejected(&self) {
        let mut s = self.0.lock();
        s.rejected = s.rejected.saturating_add(1);
    }

    pub(super) fn failed(&self, direction: Direction, timeout: bool) {
        let mut s = self.0.lock();
        if let Direction::Outbound(feed) = direction {
            if feed == Some(Feed::Missing) {
                s.missing_failures = s.missing_failures.saturating_add(1);
            }
            #[cfg(test)]
            {
                let counts = s.completed(feed);
                counts.failed += 1;
                counts.timed_out += u64::from(timeout);
            }
        }
        let count = match (direction, timeout) {
            (Direction::Inbound, false) => &mut s.failures.inbound_errors,
            (Direction::Inbound, true) => &mut s.failures.inbound_timeouts,
            (Direction::Outbound(_), false) => &mut s.failures.outbound_errors,
            (Direction::Outbound(_), true) => &mut s.failures.outbound_timeouts,
        };
        *count = count.saturating_add(1);
    }

    #[cfg(test)]
    pub(super) fn failures(&self) -> RaftDiscoveryConnectionFailures {
        self.0.lock().failures
    }

    #[cfg(test)]
    pub(super) fn loopback_traffic(&self) -> LoopbackTraffic {
        let s = self.0.lock();
        LoopbackTraffic {
            missing: (
                s.missing_requests,
                s.missing_failures,
                s.missing_deferred,
                s.missing_growth_deferred,
            ),
            failures: s.failures,
            dials: s.dials,
            reduced: s.cold_reduced,
            late: s.late_preferred,
            final_samples: s.final_samples,
        }
    }

    #[cfg(test)]
    pub(super) fn loopback_reduced(&self) {
        self.0.lock().cold_reduced += 1;
    }

    #[cfg(test)]
    pub(super) fn loopback_late(&self) {
        self.0.lock().late_preferred += 1;
    }

    #[cfg(test)]
    pub(super) fn loopback_final_sample(&self) {
        self.0.lock().final_samples += 1;
    }

    pub(super) fn dropped(&self) {
        let mut s = self.0.lock();
        s.dropped = s.dropped.saturating_add(1);
    }

    pub(super) fn feed_request(&self, feed: Feed) {
        let mut s = self.0.lock();
        s.feed_requests = s.feed_requests.saturating_add(1);
        match feed {
            Feed::Ordinary | Feed::Cold | Feed::Resumed => (),
            Feed::Supplemental => s.renewal_samples = s.renewal_samples.saturating_add(1),
            Feed::Missing => s.missing_requests = s.missing_requests.saturating_add(1),
        }
    }

    #[cfg(test)]
    pub(super) fn dial_succeeded(&self, purpose: Option<Feed>) {
        self.0.lock().completed(purpose);
    }

    pub(super) fn missing_deferred(&self, growing: bool) {
        let mut s = self.0.lock();
        s.missing_deferred = s.missing_deferred.saturating_add(1);
        if growing {
            s.missing_growth_deferred = s.missing_growth_deferred.saturating_add(1);
        }
    }

    pub(super) fn accepted_reply(&self, message: &foca::Message<Peer>) {
        if matches!(message, foca::Message::Feed) {
            let mut s = self.0.lock();
            s.feed_replies = s.feed_replies.saturating_add(1);
        }
        #[cfg(test)]
        if matches!(message, foca::Message::Ack(_)) {
            let mut s = self.0.lock();
            s.probe_replies = s.probe_replies.saturating_add(1);
        }
        #[cfg(test)]
        if matches!(message, foca::Message::Gossip) {
            let mut s = self.0.lock();
            s.suspicion_replies = s.suspicion_replies.saturating_add(1);
        }
    }

    #[cfg(test)]
    pub(super) fn lose_next_loopback_ack(&self) {
        self.0.lock().drop_ack = true;
    }

    #[cfg(test)]
    pub(super) fn drop_loopback_ack(&self) -> bool {
        std::mem::take(&mut self.0.lock().drop_ack)
    }

    #[cfg(test)]
    pub(super) fn loopback_suspicion_replies(&self) -> Option<u64> {
        let s = self.0.lock();
        (!s.drop_ack).then_some(s.suspicion_replies)
    }

    #[cfg(test)]
    pub(super) fn loopback_probe_replies(&self) -> u64 {
        self.0.lock().probe_replies
    }

    pub(super) fn backoff(&self, reason: Option<&'static str>) {
        self.0.lock().backoff_reason = reason;
    }

    pub(crate) fn page(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Option<RaftDiscoveryPage>> {
        anyhow::ensure!((1..=256).contains(&limit), "invalid discovery limit");
        let s = self.0.lock();
        let Some(Source { local, clock, rx }) = &s.source else {
            return Ok(None);
        };
        let local = *local;
        let (at, trust) = rx.borrow().clone();
        let now = clock.mono_ms()?;
        let age = now
            .checked_sub(at)
            .ok_or_else(|| anyhow::anyhow!("discovery clock regressed"))?;
        let fresh = age < 5000 && rx.has_changed().is_ok();
        let observer = hex::encode(local.bytes());
        let mut page = RaftDiscoveryPage {
            catalog_id: hex::encode(trust.catalog()),
            fleet_id: hex::encode(trust.fleet()),
            mode_basis: s.mode_basis(local, &trust),
            observer,
            partition: trust.partition_of(local),
            partitions: trust.discovery_partitions.get(),
            remote_participants: (trust.service_count as usize)
                .checked_sub(trust.services.entries.len())
                .ok_or_else(|| anyhow::anyhow!("invalid service count"))?,
            observed_revision: trust.revision(),
            trust_age_ms: age,
            fresh,
            disruption_held: trust.disruption_held,
            generation: 0,
            trust_bundle: String::new(),
            certificate_sha256: String::new(),
            revoked_peers: 0,
            rollout: trust.rollout.as_ref().map(|r| RaftDiscoveryRollout {
                operation_id: hex::encode(r.operation),
                participants: 0,
                overlap_ready: 0,
                leaves_ready: 0,
                retired: 0,
                paused_for_disruption: trust.disruption_held,
                managed_inbound_recent: None,
                managed_outbound_recent: None,
            }),
            mode: s.mode,
            proposed_refreshes: s.proposed,
            suppressed_refreshes: s.suppressed,
            phase: if fresh { s.phase } else { "stale" }.into(),
            eligible_peers: 0,
            observed_peers: 0,
            exchange_age_ms: s.last.map(|t| now.saturating_sub(t)),
            rejected_frames: s.rejected,
            failed_connections: s.failures.total(),
            connection_failures: s.failures,
            dropped_frames: s.dropped,
            feed_requests: s.feed_requests,
            renewal_samples: s.renewal_samples,
            missing_requests: s.missing_requests,
            missing_failures: s.missing_failures,
            missing_deferred: s.missing_deferred,
            missing_growth_deferred: Some(s.missing_growth_deferred),
            feed_replies: s.feed_replies,
            backoff_reason: s.backoff_reason.map(str::to_owned),
            renewals: s.renewals,
            automatic_renewals: s.automatic_renewals,
            last_renewal: s.last_renewal.map(|cause| cause.to_string()),
            rollout_steps: s.rollout_steps,
            members: Vec::with_capacity(limit),
            next_cursor: None,
        };
        let observed = s.observed.clone();
        let managed = (fresh
            && trust.rollout.is_some()
            && matches!(s.phase, "active" | "joining")
            && s.mode != RaftDiscoveryMode::TargetedOnly)
            .then(|| s.managed.clone());
        drop(s);
        let prefix = format!(
            "{}.{}.{}.",
            page.catalog_id, page.observer, page.observed_revision
        );
        let start = match cursor {
            None => 0,
            Some(text) => text
                .strip_prefix(&prefix)
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|&v| v > 0 && v < 2048)
                .ok_or_else(|| anyhow::anyhow!("stale discovery cursor"))?,
        };
        let append = |page: &mut RaftDiscoveryPage,
                      peer: Peer,
                      revoked: bool,
                      trust_stage: Option<String>| {
            let seen = !revoked && observed.get(&peer.node) == Some(&peer);
            if page.eligible_peers >= start && page.members.len() < limit {
                page.members.push(RaftDiscoveryMember {
                    service_only: peer.service_only,
                    node: hex::encode(peer.node.bytes()),
                    epoch: peer.epoch,
                    generation: peer.generation.get(),
                    observed: seen,
                    revoked,
                    trust_stage,
                });
            }
            page.eligible_peers += 1;
            page.observed_peers += usize::from(seen);
        };
        for host in trust.nodes().iter().filter(|h| h.permits_transport()) {
            let Some((generation, ad)) = trust.discovery_for(host) else {
                continue;
            };
            let mut trust_stage = None;
            if let (Some(policy), Some(status)) = (&trust.rollout, &mut page.rollout) {
                use crate::raft::fleet_catalog::TrustStage;
                let stage = policy.stage(ad)?;
                status.participants += 1;
                status.overlap_ready += usize::from(stage >= TrustStage::Overlap);
                status.leaves_ready += usize::from(stage >= TrustStage::Reissued);
                status.retired += usize::from(stage == TrustStage::Final);
                if let Some(traffic) = managed.as_ref().filter(|_| {
                    host.node() == local
                        && stage == TrustStage::Reissued
                        && !trust.revoked(ad.certificate)
                        && rollout::has_local_peer(&trust, local)
                }) {
                    let (incoming, outgoing) = traffic.directions(&trust, local, now);
                    status.managed_inbound_recent = Some(incoming);
                    status.managed_outbound_recent = Some(outgoing);
                }
                trust_stage = Some(stage.label().to_owned());
            }
            let revoked = trust.revoked(ad.certificate);
            if host.node() == local {
                page.certificate_sha256 = hex::encode(ad.certificate);
                if revoked && fresh {
                    page.phase = "revoked".into();
                    page.exchange_age_ms = None;
                }
                page.trust_bundle = hex::encode(ad.bundle);
                page.generation = generation.get();
                continue;
            }
            page.revoked_peers += usize::from(revoked);
            if host.discovery_partition() != page.partition {
                page.remote_participants += 1;
                continue;
            }
            let peer = Peer::from_host(host, generation)?;
            append(&mut page, peer, revoked, trust_stage);
        }
        if let (Some(policy), Some(status)) = (&trust.rollout, &mut page.rollout) {
            // The final barrier releases the counters. All subsequent boots
            // must already use the new issuer.
            let counts = policy.services.unwrap_or([0, 0, 0, trust.service_count]);
            status.participants += counts.iter().map(|&n| n as usize).sum::<usize>();
            status.overlap_ready += counts[1..].iter().map(|&n| n as usize).sum::<usize>();
            status.leaves_ready += counts[2..].iter().map(|&n| n as usize).sum::<usize>();
            status.retired += counts[3] as usize;
        }
        for (&node, row) in &trust.services.entries {
            let revoked = trust.revoked(row.ad.certificate);
            if node == local {
                page.certificate_sha256 = hex::encode(row.ad.certificate);
                page.trust_bundle = hex::encode(row.ad.bundle);
                page.generation = row.generation.get();
                if revoked && fresh {
                    page.phase = "revoked".into();
                    page.exchange_age_ms = None;
                }
            } else {
                page.revoked_peers += usize::from(revoked);
                let stage = trust
                    .rollout
                    .as_ref()
                    .map(|p| p.stage(row.ad))
                    .transpose()?
                    .map(|s| s.label().to_owned());
                append(&mut page, Peer::from_service(node, row)?, revoked, stage);
            }
        }
        anyhow::ensure!(
            page.generation != 0 && (start == 0 || start < page.eligible_peers),
            "missing discovery identity"
        );
        if start + limit < page.eligible_peers {
            page.next_cursor = Some(format!("{prefix}{}", start + limit));
        }
        Ok(Some(page))
    }
}

impl RaftDiscoveryPage {
    /// Operational guidance only. No discovery response establishes a majority.
    pub fn recommendation(&self) -> &'static str {
        if !self.fresh {
            "Restore catalog access and verify the local managed boot."
        } else if self.phase == "revoked" || self.revoked_peers > 0 {
            "Replace revoked discovery leaves. Targeted lookup remains available. Check quorum separately."
        } else if self.mode == RaftDiscoveryMode::TargetedOnly && self.disruption_held {
            "Keep using targeted resolution until the fleet operation releases the disruption slot."
        } else if self.mode == RaftDiscoveryMode::TargetedOnly {
            "Foca is suspended. Check targeted endpoint resolution and each quorum separately."
        } else if matches!(self.phase.as_str(), "renewing" | "stopped") {
            "Check certificate validity and generation admission. Continue targeted resolution."
        } else if let Some(r) = self.rollout.as_ref().filter(|r| r.retired < r.participants) {
            match (r.managed_inbound_recent, r.managed_outbound_recent) {
                (Some(false), Some(false)) => "Check both directions of managed peer traffic before retiring old roots. Service traffic cannot satisfy this check.",
                (Some(false), Some(true)) => "Verify managed peers can reach this listener before retiring old roots.",
                (Some(true), Some(false)) => "Verify outbound connections to managed peers before retiring old roots.",
                _ => "Check the trust rollout stage on each eligible boot before retiring old roots.",
            }
        } else if self.eligible_peers == 0 {
            "No other eligible discovery participants are enrolled in this partition."
        } else if self.exchange_age_ms.is_none_or(|age| age > 30_000) {
            "Check listener reachability, the trust bundle and the enrolled certificate pins."
        } else if self.observed_peers < self.eligible_peers {
            match self.backoff_reason.as_deref() {
                Some("slow_transfer") => "Check handshake and reply latency. Compare feed requests and accepted replies while sampling slows.",
                Some("dial_timeout" | "dial_slots") => "Check outbound timeouts, connection capacity and listener reachability. Supplemental sampling is paused.",
                Some("timer_lag") => "Check scheduler delays and host load. Supplemental sampling is paused.",
                Some("trust_age") => "Check catalog poll latency before trust expires. Supplemental sampling is paused.",
                _ => "Compare member generations and verify missing peers directly.",
            }
        } else if self.mode == RaftDiscoveryMode::ObserveOnly {
            "Foca is observing only. Refreshes and probes use independent scheduling."
        } else {
            "Discovery has recent traffic. Verify quorum separately for each group."
        }
    }
}
