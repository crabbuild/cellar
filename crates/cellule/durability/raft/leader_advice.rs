// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Owner observations select destinations; they never grant serving authority.
use cellule_logic::{cell_group::GroupHistory, consensus::MemberId};
use std::sync::{Arc, PoisonError, RwLock, Weak};

/// The authenticated RPC route supplies the history and issuer endpoint binding.
/// The committed configuration, Raft term and range epoch remain independent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LeaderAdvice {
    pub history: GroupHistory,
    pub membership_revision: u64,
    pub configuration_digest: [u8; 32],
    pub term: u64,
    pub leader: MemberId,
}

/// Where readers outside a group's owner find the advice it gives now. The
/// owner keeps the advice alive, so none outlives it. Without any, ask the
/// owner: only it can wake a parked group or start an election.
#[derive(Default)]
pub(crate) struct SharedAdvice(RwLock<Weak<LeaderAdvice>>);

impl SharedAdvice {
    pub(crate) fn publish(&self, advice: &Arc<LeaderAdvice>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = Arc::downgrade(advice);
    }

    pub(crate) fn current(&self) -> Option<LeaderAdvice> {
        let shared = self.0.read().unwrap_or_else(PoisonError::into_inner);
        shared.upgrade().map(|advice| *advice)
    }
}

/// Advisory scheduling data only. Distances in the log are relative to this
/// replica's own known commit. They never prove that the replica is current.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(crate) struct ReadLoad {
    /// 64 per SQL worker's worth of reserved or executing work, capped at 255.
    pub sql: u8,
    /// Active command executions on this host, capped at 255.
    pub writes: u8,
    pub apply_lag: u16,
    /// Fingerprint of the configured region and zone, or zero when unknown.
    pub zone: u64,
}

pub(crate) struct RoutingObservation {
    pub status: crate::raft::cell_groups::CellGroupStatus,
    pub park: Option<cellule_logic::cell_group::ParkGeneration>,
    pub advice: Option<LeaderAdvice>,
}

/// A rejection is proof about this attempt only. It cannot settle a previous
/// transmission of the same command, including one whose response was lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MutationDisposition {
    Applied,
    /// This attempt cannot commit at the destination: it was refused before
    /// controller admission, or its delivered error is definite because no SQL
    /// worker received the command there or its preparation was sealed.
    RejectedBeforeAdmission,
    AdmittedOrUnknown,
}
