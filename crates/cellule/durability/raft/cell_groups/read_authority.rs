// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One invocation's coherent cell pin, never a reusable leadership lease.

use super::{CellImagePin, CellManifestLeaf};
use crate::raft::{budget::Permit, cache::GroupLog, completion::RuntimeError};
use cellule_logic::{
    cell_group::*,
    consensus::{LogPosition, Term},
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

#[derive(Clone)]
pub enum CellReadConsistency {
    /// Explicitly allows a locally committed older image, including on followers.
    Stale,
    /// A bounded-age observation of the current source; never a quorum proof.
    RecentSource {
        max_age_ms: u64,
    },
    /// The dispatcher must first authenticate the version and its schema/lineage.
    AtLeast(CellVersion),
    Linearizable,
    /// Wait for this logical cell to advance, then use a fresh quorum barrier.
    LinearizableAfter(CellVersion),
}

impl CellReadConsistency {
    pub(super) fn is_linearizable(&self) -> bool {
        matches!(self, Self::Linearizable | Self::LinearizableAfter(_))
    }
}

pub(super) struct ReadSelection {
    pub group: GroupLog<GroupHistory>,
    pub route: GroupRoute,
    pub cell: CellManifestLeaf,
    pub image: CellImagePin,
    pub applied: LogPosition,
    pub barrier: Option<LogPosition>,
    pub leader: Option<(Term, Arc<AtomicU64>)>,
    pub source: Option<(Term, u64, Arc<AtomicU64>)>,
    pub source_deadline: Option<u64>,
}

/// Consumed by one SQL query. The image and its admission cannot be cloned out
/// of this proof. A strong selection requires a fresh correlated ReadIndex and
/// contiguous apply; unrelated cell progress never becomes a cell version.
pub struct CellReadAuthority {
    selection: ReadSelection,
    deadline: u64,
    _node: Permit,
    _group: Permit,
}

impl CellReadAuthority {
    pub(super) fn new(
        selection: ReadSelection,
        deadline: u64,
        mut node: Permit,
        mut group: Permit,
    ) -> Result<Self, RuntimeError> {
        let bytes = usize::try_from(selection.cell.geometry.length)
            .ok()
            .and_then(|n| n.checked_add(4096))
            .ok_or(RuntimeError::Overloaded)?;
        if !node.grow_to(bytes) || !group.grow_to(bytes) {
            return Err(RuntimeError::Overloaded);
        }
        let deadline = selection
            .source_deadline
            .map_or(deadline, |source| deadline.min(source));
        Ok(Self {
            selection,
            deadline,
            _node: node,
            _group: group,
        })
    }

    pub fn cell(&self) -> &CellManifestLeaf {
        &self.selection.cell
    }

    pub fn replica(&self) -> &cellule_logic::consensus::ReplicaIdentity<GroupHistory> {
        self.selection.group.identity()
    }

    pub fn route(&self) -> &GroupRoute {
        &self.selection.route
    }

    pub fn applied(&self) -> LogPosition {
        self.selection.applied
    }

    pub fn barrier(&self) -> Option<LogPosition> {
        self.selection.barrier
    }

    pub fn deadline(&self) -> u64 {
        self.deadline
    }

    pub(crate) fn is_local_leader_read(&self) -> bool {
        self.selection.leader.is_some()
    }

    pub(crate) fn image(&self) -> &CellImagePin {
        &self.selection.image
    }

    pub(crate) fn belongs_to_engine(&self, engine: &Arc<()>) -> bool {
        Arc::ptr_eq(engine, &self.selection.group.owner)
    }

    pub(crate) fn check(&self, now: u64) -> Result<(), RuntimeError> {
        if now >= self.deadline {
            return Err(RuntimeError::DeadlineExceeded);
        }
        let s = &self.selection;
        let cache = s.group.read()?;
        if cache
            .group_manifest
            .as_ref()
            .is_none_or(|m| m.route() != &s.route || !m.is_active())
            || !cache.membership.permits_group(s.group.identity())
            || s.source.as_ref().is_some_and(|(term, epoch, source)| {
                cache.hard_state.term != term.get()
                    || *epoch == 0
                    || source.load(Ordering::Acquire) != *epoch
            })
            || s.leader.as_ref().is_some_and(|(term, leader)| {
                cache.hard_state.term != term.get()
                    || leader.load(Ordering::Acquire) != term.get()
                    || !cache
                        .conf_state
                        .voters
                        .contains(&s.group.identity().member.get())
            })
        {
            return Err(RuntimeError::NotReady);
        }
        Ok(())
    }
}
