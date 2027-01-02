// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::Peer;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Renewal {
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

pub(crate) enum Direction {
    Inbound,
    Outbound(Option<Feed>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Feed {
    Ordinary,
    Cold,
    Resumed,
    Supplemental,
    Missing,
}

/// Local observations and scheduling policy only. No callback grants admission.
pub(crate) trait Observer {
    fn phase(&self, phase: &'static str);

    fn propose_refresh(&self) -> bool;

    fn up(&self, peer: Peer);

    fn down(&self, peer: Peer);

    fn accepted(&self, peer: Peer, now: u64);

    fn sent(&self, peer: Peer, now: u64);

    fn rejected(&self);

    fn failed(&self, direction: Direction, timeout: bool);

    fn dropped(&self);

    fn feed_request(&self, feed: Feed);

    fn missing_deferred(&self, growing: bool);

    #[cfg(test)]
    fn loopback_reduced(&self);

    #[cfg(test)]
    fn loopback_late(&self);

    #[cfg(test)]
    fn loopback_final_sample(&self);

    #[cfg(test)]
    fn dial_succeeded(&self, purpose: Option<Feed>);

    fn accepted_reply(&self, message: &foca::Message<Peer>);

    #[cfg(test)]
    fn drop_loopback_ack(&self) -> bool;

    fn backoff(&self, reason: Option<&'static str>);
}
