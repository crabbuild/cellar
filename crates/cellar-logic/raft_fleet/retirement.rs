// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Committed terminal retirement of one cell history.
//!
//! A record exists only for a committed retirement marker; reduced traffic or
//! an idle cell never creates one. The history stays in the live inventory
//! until its membership is stable, every admitted lifecycle action is
//! terminal, all three current voters have durably applied the marker and a
//! verified archive covers it. A missing or lagging voter holds the release;
//! it is repaired first or reported as blocked.
//!
//! Release stops counting serving replicas but retains each voter's physical
//! reservation. A retained copy is released only by a reclamation bound to
//! the exact marker and node, which an adapter issues when retention policy
//! permits. These values grant no deletion, membership or catalog authority.

use super::Resources;
use crate::cell_group::GroupHistory;
use crate::consensus::{LogIndex, NodeId};

/// The committed terminal marker of one incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetirementMarker {
    pub history: GroupHistory,
    pub index: LogIndex,
}

/// A fresh authenticated observation of one voter's durable apply position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VoterApplied {
    pub node: NodeId,
    pub durable: LogIndex,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetirementView {
    pub history: GroupHistory,
    /// The current committed voter set. It may differ from the set that
    /// committed the marker after a concurrent evacuation or repair.
    pub voters: [NodeId; 3],
    /// A joint or otherwise unfinished membership change exists.
    pub joint: bool,
    /// Admitted lifecycle actions for this history without a terminal outcome.
    pub unresolved_actions: u32,
    /// At most one observation per current voter. Absence is unknown, not zero.
    pub applied: Vec<VoterApplied>,
    /// Highest index covered by a verified archive with its dependencies.
    pub archive_verified: Option<LogIndex>,
}

/// Why a committed retirement cannot yet leave the live inventory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetirementHold {
    MembershipChanging,
    ActionsPending,
    VoterUnobserved(NodeId),
    VoterBehind(NodeId),
    ArchiveBehind,
}

/// A retired copy whose physical reservation remains charged to its node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedCopy {
    pub node: NodeId,
    pub resources: Resources,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RetirementPhase {
    /// Admission is closed. The history still counts as live inventory.
    Committed,
    /// No serving replicas are counted. Copies stay charged, in node order,
    /// until each is reclaimed.
    Released { retained: Vec<RetainedCopy> },
}

/// Permission to release one retained copy, bound to the exact marker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reclamation {
    pub marker: RetirementMarker,
    pub node: NodeId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetirementError {
    /// Another history, repeated voters, or observations that are repeated
    /// or name a node outside the current voter set.
    InvalidInput,
    WrongPhase,
    Hold(RetirementHold),
    MarkerMismatch,
    /// The node holds no retained copy, or it was already reclaimed.
    UnknownCopy,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetirementRecord {
    marker: RetirementMarker,
    phase: RetirementPhase,
}

impl RetirementRecord {
    /// Record a committed marker. Command admission for the incarnation is
    /// closed from here on, including after restart.
    pub fn committed(marker: RetirementMarker) -> Self {
        Self {
            marker,
            phase: RetirementPhase::Committed,
        }
    }

    pub fn marker(&self) -> RetirementMarker {
        self.marker
    }

    pub fn phase(&self) -> &RetirementPhase {
        &self.phase
    }

    /// Whether the history still belongs to the live placement inventory.
    pub fn live(&self) -> bool {
        self.phase == RetirementPhase::Committed
    }

    /// The physical reservation this retirement still charges to `node`.
    /// Zero while live: the ordinary serving reservation applies instead.
    pub fn retained(&self, node: NodeId) -> Resources {
        match &self.phase {
            RetirementPhase::Committed => Resources::default(),
            RetirementPhase::Released { retained } => retained
                .iter()
                .find(|copy| copy.node == node)
                .map(|copy| copy.resources)
                .unwrap_or_default(),
        }
    }

    /// Whether every retained copy has been reclaimed.
    pub fn reclaimed(&self) -> bool {
        matches!(&self.phase, RetirementPhase::Released { retained } if retained.is_empty())
    }

    /// Check whether the live inventory may release this history now.
    pub fn assess(&self, view: &RetirementView) -> Result<(), RetirementError> {
        if self.phase != RetirementPhase::Committed {
            return Err(RetirementError::WrongPhase);
        }
        let [a, b, c] = view.voters;
        if view.history != self.marker.history
            || a == b
            || a == c
            || b == c
            || view.applied.len() > view.voters.len()
        {
            return Err(RetirementError::InvalidInput);
        }
        for (position, sample) in view.applied.iter().enumerate() {
            if !view.voters.contains(&sample.node)
                || view.applied[..position]
                    .iter()
                    .any(|earlier| earlier.node == sample.node)
            {
                return Err(RetirementError::InvalidInput);
            }
        }
        let hold = |reason| Err(RetirementError::Hold(reason));
        if view.joint {
            return hold(RetirementHold::MembershipChanging);
        }
        if view.unresolved_actions != 0 {
            return hold(RetirementHold::ActionsPending);
        }
        for voter in view.voters {
            match view.applied.iter().find(|sample| sample.node == voter) {
                None => return hold(RetirementHold::VoterUnobserved(voter)),
                Some(sample) if sample.durable < self.marker.index => {
                    return hold(RetirementHold::VoterBehind(voter))
                }
                Some(_) => {}
            }
        }
        if view.archive_verified < Some(self.marker.index) {
            return hold(RetirementHold::ArchiveBehind);
        }
        Ok(())
    }

    /// Release the history from the live inventory, retaining each current
    /// voter's physical footprint. `footprints` follows `view.voters`.
    pub fn release(
        &self,
        view: &RetirementView,
        footprints: [Resources; 3],
    ) -> Result<Self, RetirementError> {
        self.assess(view)?;
        let mut retained: Vec<_> = view
            .voters
            .iter()
            .zip(footprints)
            .map(|(&node, resources)| RetainedCopy { node, resources })
            .collect();
        retained.sort_by_key(|copy| copy.node);
        Ok(Self {
            marker: self.marker,
            phase: RetirementPhase::Released { retained },
        })
    }

    /// Release one retained copy's reservation. Retirement alone never does.
    pub fn reclaim(&self, permit: Reclamation) -> Result<Self, RetirementError> {
        let RetirementPhase::Released { retained } = &self.phase else {
            return Err(RetirementError::WrongPhase);
        };
        if permit.marker != self.marker {
            return Err(RetirementError::MarkerMismatch);
        }
        if !retained.iter().any(|copy| copy.node == permit.node) {
            return Err(RetirementError::UnknownCopy);
        }
        Ok(Self {
            marker: self.marker,
            phase: RetirementPhase::Released {
                retained: retained
                    .iter()
                    .filter(|copy| copy.node != permit.node)
                    .copied()
                    .collect(),
            },
        })
    }
}

#[cfg(test)]
#[path = "retirement_tests.rs"]
mod tests;
