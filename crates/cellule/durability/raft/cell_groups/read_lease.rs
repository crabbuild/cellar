// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Leader read leases for linearizable cell reads.
//!
//! Without a lease, every linearizable read cohort proves leadership with a
//! quorum heartbeat. With `RaftRuntimeOptions::lease_reads`, a leader can reuse
//! a recent proof. A member that acknowledges a heartbeat refuses every vote
//! that is not a leadership transfer for a full election timeout. It also
//! cannot campaign on its own clock before then. The runtime ticks a group at
//! most once per scheduling round, and rounds are at least one tick interval
//! apart. So a quorum that acknowledged a heartbeat sent at time `t` cannot
//! elect another leader before `t + (ELECTION_TICKS - 2) * tick` on any member.
//! The lease ends one tick earlier and keeps a 10% margin for clock-rate
//! differences between members.
//!
//! The lease ends at a term, role or membership change. It does not exist
//! while a configuration change is unapplied. It also ends for the rest of a
//! term once that term starts a leadership transfer or a park, because either
//! can elect a new leader without waiting for the vote lease. A restarted or
//! reattached member has lost its vote lease. Until one election timeout less
//! two ticks after it opens, it votes only for a leadership transfer and
//! starts no explicit campaign. A member at genesis has never acknowledged a
//! leader, so it skips this quiet period. While it follows a leader it also
//! refuses explicit campaigns.
//!
//! Every member of a group must use the same tick interval and lease setting.
//! A member without lease reads keeps no quiet period after it opens.

use std::collections::VecDeque;

/// The owner configures Raft with this election timeout.
pub(super) const ELECTION_TICKS: u64 = 20;

/// Probe contexts renew the lease of a group that keeps serving lease reads.
/// They never reach a read waiter; the public ReadIndex API refuses them.
pub(super) const PROBE_PREFIX: &[u8] = b"cellule-read-lease-probe-1\0";

/// At most one record per admitted ReadIndex request.
const MAX_ISSUED: usize = 4096;

/// What a released ReadIndex context proved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Confirmation {
    /// Not issued by this leader's lease bookkeeping.
    Unknown,
    /// A quorum acknowledged a heartbeat sent after this request.
    Renewed,
    /// A renewed lease probe. It has no waiter.
    Probe,
}

pub(super) struct ReadLease {
    duration_ms: u64,
    quiet_until: u64,
    term: u64,
    configuration: u64,
    expires_at: u64,
    poisoned_term: u64,
    issued_term: u64,
    // Safe ReadIndex contexts with their issue time and membership revision.
    issued: VecDeque<(Vec<u8>, u64, u64)>,
    probe: Option<(Vec<u8>, u64)>,
    probe_sequence: u64,
    last_read_at: Option<u64>,
}

impl ReadLease {
    /// `None` ticks have no wall-clock bound, so they never grant a lease.
    /// `acknowledged` says the durable term could include a leader's
    /// heartbeat. A genesis member has never acknowledged one, so it opens
    /// without a quiet period.
    pub(super) fn new(
        enabled: bool,
        tick_interval_ms: Option<u64>,
        now: u64,
        acknowledged: bool,
    ) -> Self {
        let (duration_ms, quiet_ms) = match tick_interval_ms {
            Some(tick) if enabled => (
                (ELECTION_TICKS - 3).saturating_mul(tick) * 9 / 10,
                (ELECTION_TICKS - 2).saturating_mul(tick),
            ),
            _ => (0, 0),
        };
        Self {
            duration_ms,
            quiet_until: if acknowledged {
                now.saturating_add(quiet_ms)
            } else {
                now
            },
            term: 0,
            configuration: 0,
            expires_at: 0,
            poisoned_term: 0,
            issued_term: 0,
            issued: VecDeque::new(),
            probe: None,
            probe_sequence: 0,
            last_read_at: None,
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.duration_ms != 0
    }

    #[cfg(test)]
    pub(super) fn duration_ms(&self) -> u64 {
        self.duration_ms
    }

    /// A newly opened member may still hold an unknown earlier acknowledgement.
    pub(super) fn quiet(&self, now: u64) -> bool {
        self.enabled() && now < self.quiet_until
    }

    /// Record a Safe ReadIndex request this leader is about to submit.
    pub(super) fn issue(&mut self, term: u64, configuration: u64, context: &[u8], now: u64) {
        if !self.enabled() {
            return;
        }
        if self.issued_term != term {
            self.issued.clear();
            self.probe = None;
            self.issued_term = term;
        }
        let horizon = now.saturating_sub(self.duration_ms);
        while self
            .issued
            .front()
            .is_some_and(|(_, issued_at, _)| *issued_at < horizon)
        {
            self.issued.pop_front();
        }
        // Raft ignores a duplicate pending context. Keep the earliest time.
        if self.issued.iter().any(|(issued, ..)| issued == context) {
            return;
        }
        if self.issued.len() == MAX_ISSUED {
            self.issued.pop_front();
        }
        self.issued
            .push_back((context.to_vec(), now, configuration));
    }

    /// Raft released `context` after a quorum acknowledged its heartbeat.
    /// Every probe context reports `Probe`, even a replaced or aged-out one,
    /// so none reaches a read waiter.
    pub(super) fn confirm(
        &mut self,
        term: u64,
        configuration: u64,
        context: &[u8],
    ) -> Confirmation {
        let probe = context.starts_with(PROBE_PREFIX);
        if probe
            && self
                .probe
                .as_ref()
                .is_some_and(|(current, _)| current.as_slice() == context)
        {
            self.probe = None;
        }
        let renewed = self.renew(term, configuration, context);
        if probe {
            Confirmation::Probe
        } else if renewed {
            Confirmation::Renewed
        } else {
            Confirmation::Unknown
        }
    }

    fn renew(&mut self, term: u64, configuration: u64, context: &[u8]) -> bool {
        if !self.enabled() || self.issued_term != term {
            return false;
        }
        let Some(position) = self
            .issued
            .iter()
            .position(|(issued, ..)| issued == context)
        else {
            return false;
        };
        let (_, issued_at, issued_configuration) =
            self.issued.remove(position).expect("issued lease context");
        if self.poisoned_term != term && issued_configuration == configuration {
            let expires_at = issued_at.saturating_add(self.duration_ms);
            if self.term != term || self.configuration != configuration {
                self.term = term;
                self.configuration = configuration;
                self.expires_at = expires_at;
            } else {
                self.expires_at = self.expires_at.max(expires_at);
            }
        }
        true
    }

    /// A transfer or park can elect another leader without the vote lease.
    pub(super) fn poison(&mut self, term: u64) {
        self.poisoned_term = term;
        self.expires_at = 0;
        self.probe = None;
    }

    pub(super) fn valid(&self, term: u64, configuration: u64, now: u64) -> bool {
        self.enabled()
            && self.poisoned_term != term
            && self.term == term
            && self.configuration == configuration
            && now < self.expires_at
    }

    pub(super) fn served(&mut self, now: u64) {
        self.last_read_at = Some(now);
    }

    /// Renew a lease that served reads recently before it lapses. An idle
    /// group lets it lapse, and its next read pays one quorum heartbeat.
    pub(super) fn probe_due(&mut self, term: u64, member: u64, now: u64) -> Option<Vec<u8>> {
        if !self.enabled()
            || self.poisoned_term == term
            || self.term != term
            || self
                .last_read_at
                .is_none_or(|read| now.saturating_sub(read) >= self.duration_ms)
            || self.expires_at > now.saturating_add(self.duration_ms / 2)
        {
            return None;
        }
        if let Some((_, issued_at)) = &self.probe {
            // A lost probe heartbeat may never be acknowledged.
            if now.saturating_sub(*issued_at) < self.duration_ms / 2 {
                return None;
            }
        }
        self.probe_sequence = self.probe_sequence.wrapping_add(1);
        let mut context = PROBE_PREFIX.to_vec();
        context.extend_from_slice(&member.to_be_bytes());
        context.extend_from_slice(&self.probe_sequence.to_be_bytes());
        self.probe = Some((context.clone(), now));
        Some(context)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TICK: u64 = 100;

    fn lease(now: u64) -> ReadLease {
        ReadLease::new(true, Some(TICK), now, true)
    }

    #[test]
    fn duration_stays_inside_the_scheduled_vote_lease() {
        let lease = lease(0);
        // A member cannot vote elsewhere for (ELECTION_TICKS - 2) ticks.
        assert!(lease.duration_ms() < (ELECTION_TICKS - 2) * TICK);
        assert_eq!(lease.duration_ms(), 1530);
        assert!(lease.quiet(0));
        assert!(lease.quiet((ELECTION_TICKS - 2) * TICK - 1));
        assert!(!lease.quiet((ELECTION_TICKS - 2) * TICK));
        assert!(!ReadLease::new(true, None, 0, true).enabled());
        assert!(!ReadLease::new(false, Some(TICK), 0, true).quiet(0));
        // A genesis member cannot hold another leader's acknowledgement.
        let genesis = ReadLease::new(true, Some(TICK), 0, false);
        assert!(genesis.enabled() && !genesis.quiet(0));
    }

    #[test]
    fn only_a_confirmed_issue_grants_a_lease_from_its_issue_time() {
        let mut lease = lease(0);
        assert!(!lease.valid(3, 7, 10));
        assert_eq!(lease.confirm(3, 7, b"a"), Confirmation::Unknown);
        lease.issue(3, 7, b"a", 100);
        assert!(!lease.valid(3, 7, 101));
        // Confirmation arrives late; the lease still starts at issue time.
        assert_eq!(lease.confirm(3, 7, b"a"), Confirmation::Renewed);
        assert!(lease.valid(3, 7, 100 + 1529));
        assert!(!lease.valid(3, 7, 100 + 1530));
        // Another term, configuration or a repeated release grants nothing.
        assert!(!lease.valid(4, 7, 200));
        assert!(!lease.valid(3, 8, 200));
        assert_eq!(lease.confirm(3, 7, b"a"), Confirmation::Unknown);
    }

    #[test]
    fn duplicate_contexts_keep_the_earliest_issue_time() {
        let mut lease = lease(0);
        lease.issue(3, 7, b"a", 100);
        lease.issue(3, 7, b"a", 900);
        assert_eq!(lease.confirm(3, 7, b"a"), Confirmation::Renewed);
        assert!(!lease.valid(3, 7, 100 + 1530));
    }

    #[test]
    fn membership_changes_refuse_older_proofs() {
        let mut lease = lease(0);
        lease.issue(3, 7, b"a", 100);
        assert_eq!(lease.confirm(3, 8, b"a"), Confirmation::Renewed);
        assert!(!lease.valid(3, 8, 200));
        assert!(!lease.valid(3, 7, 200));
        lease.issue(3, 8, b"b", 300);
        assert_eq!(lease.confirm(3, 8, b"b"), Confirmation::Renewed);
        assert!(lease.valid(3, 8, 400));
    }

    #[test]
    fn transfer_or_park_poisons_the_rest_of_the_term() {
        let mut lease = lease(0);
        lease.issue(3, 7, b"a", 100);
        lease.issue(3, 7, b"b", 150);
        assert_eq!(lease.confirm(3, 7, b"a"), Confirmation::Renewed);
        assert!(lease.valid(3, 7, 200));
        lease.poison(3);
        assert!(!lease.valid(3, 7, 200));
        assert_eq!(lease.confirm(3, 7, b"b"), Confirmation::Renewed);
        assert!(!lease.valid(3, 7, 200));
        lease.issue(4, 7, b"c", 300);
        assert_eq!(lease.confirm(4, 7, b"c"), Confirmation::Renewed);
        assert!(lease.valid(4, 7, 400));
    }

    #[test]
    fn a_new_term_discards_older_issues() {
        let mut lease = lease(0);
        lease.issue(3, 7, b"a", 100);
        lease.issue(4, 7, b"b", 200);
        assert_eq!(lease.confirm(3, 7, b"a"), Confirmation::Unknown);
        assert_eq!(lease.confirm(4, 7, b"a"), Confirmation::Unknown);
        assert_eq!(lease.confirm(4, 7, b"b"), Confirmation::Renewed);
        assert!(lease.valid(4, 7, 300));
    }

    #[test]
    fn probes_renew_only_read_hot_leases() {
        let mut lease = lease(0);
        lease.issue(3, 7, b"a", 0);
        assert_eq!(lease.confirm(3, 7, b"a"), Confirmation::Renewed);
        // Idle: the lease lapses without traffic.
        assert_eq!(lease.probe_due(3, 1, 1000), None);
        lease.served(900);
        // Plenty of lease left.
        assert_eq!(lease.probe_due(3, 1, 500), None);
        let probe = lease.probe_due(3, 1, 1000).expect("lease probe");
        assert!(probe.starts_with(PROBE_PREFIX));
        // One probe at a time until it is lost.
        assert_eq!(lease.probe_due(3, 1, 1100), None);
        lease.issue(3, 7, &probe, 1000);
        assert_eq!(lease.confirm(3, 7, &probe), Confirmation::Probe);
        assert!(lease.valid(3, 7, 2000));
        assert!(!lease.valid(3, 7, 2530));
        // A lost probe is replaced after half a lease.
        lease.served(1600);
        let lost = lease.probe_due(3, 1, 1800).expect("second probe");
        assert_eq!(lease.probe_due(3, 1, 2000), None);
        let replacement = lease.probe_due(3, 1, 1800 + 765).expect("replacement");
        assert_ne!(lost, replacement);
        lease.poison(3);
        lease.served(2600);
        assert_eq!(lease.probe_due(3, 1, 2600), None);
    }

    #[test]
    fn every_probe_context_stays_internal() {
        let mut lease = lease(0);
        lease.issue(3, 7, b"a", 0);
        assert_eq!(lease.confirm(3, 7, b"a"), Confirmation::Renewed);
        lease.served(900);
        let first = lease.probe_due(3, 1, 1000).expect("probe");
        lease.issue(3, 7, &first, 1000);
        lease.served(1700);
        let second = lease.probe_due(3, 1, 1765).expect("replacement");
        lease.issue(3, 7, &second, 1765);
        // A replaced probe still renews from its own issue time.
        assert_eq!(lease.confirm(3, 7, &first), Confirmation::Probe);
        assert!(lease.valid(3, 7, 2529) && !lease.valid(3, 7, 2530));
        assert_eq!(lease.confirm(3, 7, &second), Confirmation::Probe);
        assert!(lease.valid(3, 7, 3294) && !lease.valid(3, 7, 3295));
        // A probe the record no longer holds never reaches a read waiter.
        assert_eq!(lease.confirm(3, 7, &first), Confirmation::Probe);
        assert_eq!(lease.confirm(3, 7, b"unknown"), Confirmation::Unknown);
    }

    #[test]
    fn issue_record_is_bounded_and_ages_out() {
        let mut lease = lease(0);
        for sequence in 0..(MAX_ISSUED as u64 + 8) {
            lease.issue(3, 7, &sequence.to_be_bytes(), 10);
        }
        assert_eq!(lease.issued.len(), MAX_ISSUED);
        assert_eq!(
            lease.confirm(3, 7, &0u64.to_be_bytes()),
            Confirmation::Unknown
        );
        lease.issue(3, 7, b"late", 10 + 1531);
        assert_eq!(lease.issued.len(), 1);
    }
}

#[cfg(test)]
#[path = "read_lease_tests.rs"]
mod runtime_tests;
