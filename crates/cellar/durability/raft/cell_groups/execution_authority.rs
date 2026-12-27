// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A private-execution observation, never an acknowledgement or query lease.

use super::{CellImagePin, CellManifestLeaf, PreparedGroupManifest};
use crate::application::consensus::cell_routing_key;
use crate::raft::{cache::GroupLog, completion::RuntimeError};
use cellar_logic::{cell_group::*, consensus::Term};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, RwLock, Weak,
};

impl GroupLog<GroupHistory> {
    /// Applied startup metadata can locate a candidate before a leader
    /// is known. This is only a destination hint, never a leader observation or
    /// serving authority. The destination must run ordinary Raft and recheck all
    /// command/enrollment admission and output proofs.
    pub(crate) fn startup_destination_hint(
        &self,
        route: &GroupRoute,
    ) -> Result<Option<cellar_logic::consensus::MemberId>, crate::raft::storage::LogError> {
        use crate::raft::storage::LogError;
        if self.identity.scope != route.history
            || !self.consensus_claimed.load(Ordering::Acquire)
            || self.closed.load(Ordering::Acquire)
            || self.reclaimed.load(Ordering::Acquire)
        {
            return Ok(None);
        }
        let cache = match self.read() {
            Ok(cache) => cache,
            Err(LogError::Closed | LogError::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        let Some(manifest) = &cache.group_manifest else {
            return Ok(None);
        };
        if !manifest.is_active()
            || manifest.route() != route
            || cache.hard_state.term != manifest.position().term.get()
            || cache.hard_state.commit != manifest.position().index.get()
            || !cache.membership.permits_group(&self.identity)
            || !cache
                .conf_state
                .voters
                .iter()
                .chain(&cache.conf_state.voters_outgoing)
                .any(|member| *member == self.identity.member.get())
        {
            return Ok(None);
        }
        Ok(super::startup::candidate(
            &cache.hard_state,
            &cache.conf_state,
            manifest.position(),
        ))
    }

    /// A locator from a live local voter's fully applied tree. Callers must
    /// first select this exact route through bounded verified namespace routing
    /// or its charged range cache.
    /// This grants no read lease, execution, enrollment or durability authority.
    pub(crate) fn applied_history_hint(
        &self,
        route: &GroupRoute,
        cell: &CellId,
        schema: [u8; 32],
    ) -> Result<Option<CellHistory>, crate::raft::storage::LogError> {
        use crate::raft::storage::LogError;
        if self.identity.scope != route.history
            || !self.consensus_claimed.load(Ordering::Acquire)
            || self.closed.load(Ordering::Acquire)
            || self.reclaimed.load(Ordering::Acquire)
        {
            return Ok(None);
        }
        let key = cell_routing_key(route.history.namespace, cell);
        if !route.range.contains(&key) {
            return Ok(None);
        }
        let cache = match self.read() {
            Ok(cache) => cache,
            Err(LogError::Closed | LogError::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        if !cache.membership.permits_group(&self.identity)
            || !cache
                .conf_state
                .voters
                .iter()
                .chain(&cache.conf_state.voters_outgoing)
                .any(|member| *member == self.identity.member.get())
            || cache
                .serving_manifest()
                .is_none_or(|manifest| !manifest.is_active() || manifest.route() != route)
        {
            return Ok(None);
        }
        Ok(cache
            .serving_pins()
            .and_then(|pins| pins.get(&key))
            .filter(|(leaf, _)| leaf.enrollment.schema() == schema)
            .map(|(leaf, _)| leaf.version.history.clone()))
    }
}

/// A weak cache fence, never execution, image or durability authority.
#[derive(Clone)]
pub(crate) struct CellActivationFence {
    owner: Weak<()>,
    closed: Weak<std::sync::atomic::AtomicBool>,
    reclaimed: Weak<std::sync::atomic::AtomicBool>,
    cache: Weak<RwLock<crate::raft::cache::CachedGroup>>,
    leader_term: Weak<AtomicU64>,
    identity: cellar_logic::consensus::ReplicaIdentity<GroupHistory>,
    route: GroupRoute,
    term: Term,
    version: CellVersion,
}

impl CellActivationFence {
    /// Select a proven successor without acquiring execution or image custody.
    /// The caller must match its prepared final image to the committed receipt;
    /// cache admission still checks the original leader and current image.
    pub(crate) fn advanced(&self, version: &CellVersion) -> Option<Self> {
        if !version.covers(&self.version).ok()? {
            return None;
        }
        let mut fence = self.clone();
        fence.version = version.clone();
        Some(fence)
    }

    /// Both fences admit the same leader, route and exact cell image.
    pub(crate) fn same_image(&self, other: &Self) -> bool {
        self.owner.ptr_eq(&other.owner)
            && self.route == other.route
            && self.term == other.term
            && self.version == other.version
    }

    pub(crate) fn accepts_continuation(&self, authority: &CellExecutionAuthority) -> bool {
        self.owner.ptr_eq(&Arc::downgrade(&authority.group.owner))
            && self.route == authority.route
            && self.term == authority.term
            && authority
                .leaf
                .version
                .covers(&self.version)
                .is_ok_and(|covers| covers)
            && self.term_current()
            && authority.check().is_ok()
    }

    /// Refresh an existing invocation while it owns its cell writer.
    /// Reconciliation alone grants no execution: the original ready barrier,
    /// live leader fence and exact current cell image are all still required.
    /// The writer excludes another producer for this cell while unrelated
    /// committed group entries await physical apply.
    pub(crate) fn resume_authority(
        &self,
        proof: &CellReconciliationAuthority,
    ) -> Result<CellExecutionAuthority, RuntimeError> {
        proof.check()?;
        let authority = CellExecutionAuthority {
            group: proof.group.clone(),
            route: proof.route.clone(),
            term: proof.term,
            leader_term: self.leader_term.upgrade().ok_or(RuntimeError::NotReady)?,
            leaf: proof.leaf.clone(),
            image: proof.image.clone(),
        };
        if !self.accepts_continuation(&authority) {
            return Err(RuntimeError::NotReady);
        }
        Ok(authority)
    }

    pub(crate) fn term_current(&self) -> bool {
        self.leader_term
            .upgrade()
            .is_some_and(|term| term.load(Ordering::Acquire) == self.term.get())
            && self
                .closed
                .upgrade()
                .is_some_and(|closed| !closed.load(Ordering::Acquire))
            && self
                .reclaimed
                .upgrade()
                .is_some_and(|closed| !closed.load(Ordering::Acquire))
    }

    pub(crate) fn accepts(&self, authority: &CellExecutionAuthority) -> bool {
        self.owner.ptr_eq(&Arc::downgrade(&authority.group.owner))
            && self.route == authority.route
            && self.term == authority.term
            && self.version == authority.leaf.version
            && self.current()
    }

    pub(crate) fn current(&self) -> bool {
        self.current_version(false)
    }

    /// The leader replica that executes under this fence.
    pub(crate) fn replica(&self) -> &cellar_logic::consensus::ReplicaIdentity<GroupHistory> {
        &self.identity
    }

    pub(crate) fn route(&self) -> &GroupRoute {
        &self.route
    }

    /// The leader term this fence admits.
    pub(crate) fn leader_term(&self) -> u64 {
        self.term.get()
    }

    /// The group's schema digest, as its routing views record it.
    pub(crate) fn schema_digest(&self) -> [u8; 32] {
        self.route.schema_digest
    }

    pub(crate) fn continuation_current(&self) -> bool {
        self.current_version(true)
    }

    /// A routing hint from this group's authenticated applied tree. This is
    /// neither a read lease nor admission: the source proof records the exact
    /// history and the destination must still validate it under quorum.
    pub(crate) fn history_hint(
        &self,
        cluster: cellar_logic::consensus::ClusterId,
        namespace: cellar_logic::consensus::NamespaceId,
        cell: &CellId,
    ) -> Option<CellHistory> {
        if cluster != self.route.history.cluster
            || namespace != self.route.history.namespace
            || !self.continuation_current()
        {
            return None;
        }
        let key = cell_routing_key(namespace, cell);
        if !self.route.range.contains(&key) {
            return None;
        }
        let cache = self.cache.upgrade()?;
        let cache = cache.read().ok()?;
        let current = cache.serving_manifest()?;
        if !current.is_active() || current.route() != &self.route {
            return None;
        }
        cache
            .serving_pins()?
            .get(&key)
            .map(|(leaf, _)| leaf.version.history.clone())
    }

    fn current_version(&self, successor: bool) -> bool {
        let (Some(closed), Some(reclaimed), Some(leader), Some(cache)) = (
            self.closed.upgrade(),
            self.reclaimed.upgrade(),
            self.leader_term.upgrade(),
            self.cache.upgrade(),
        ) else {
            return false;
        };
        if self.owner.strong_count() == 0
            || closed.load(Ordering::Acquire)
            || reclaimed.load(Ordering::Acquire)
            || leader.load(Ordering::Acquire) != self.term.get()
        {
            return false;
        }
        let Ok(cache) = cache.read() else {
            return false;
        };
        let key = cell_routing_key(self.route.history.namespace, &self.version.history.cell);
        cache
            .serving_manifest()
            .is_some_and(|manifest| manifest.is_active() && manifest.route() == &self.route)
            && cache.hard_state.term == self.term.get()
            && cache.membership.permits_group(&self.identity)
            && cache
                .conf_state
                .voters
                .contains(&self.identity.member.get())
            && cache
                .serving_pins()
                .and_then(|pins| pins.get(&key))
                .is_some_and(|(leaf, _)| {
                    if successor {
                        leaf.version.covers(&self.version).unwrap_or(false)
                    } else {
                        leaf.version == self.version
                    }
                })
            && leader.load(Ordering::Acquire) == self.term.get()
    }
}

/// Issued only by the actual leader after its current-term applied barrier.
/// It pins one cell, not every image in the group. Other cells may advance while
/// this cell prepares; its own selected base, route or leader term may not.
/// Proposal admission must still recheck authority after physical preparation.
pub struct CellExecutionAuthority {
    group: GroupLog<GroupHistory>,
    route: GroupRoute,
    term: Term,
    leader_term: Arc<AtomicU64>,
    leaf: CellManifestLeaf,
    image: CellImagePin,
}

impl CellExecutionAuthority {
    /// Issue a command's authority from the group's shared state, without a
    /// turn on its worker. Nothing committed waited for its apply when the
    /// worker's last turn ended. As after an answer from the worker, more work
    /// may have arrived since. The authority only admits a private preparation;
    /// the owner checks the base version, the work in flight and its own state
    /// again when the proposal arrives.
    ///
    /// `None` says nothing about the cell or its leader: ask the worker.
    pub(super) fn observe(group: GroupLog<GroupHistory>, cell: &CellHistory) -> Option<Self> {
        let (leader_term, term) = group.leadership.current()?;
        let (route, leaf, image) = {
            let cache = group.read().ok()?;
            let current = cache.serving_manifest()?;
            // An applied entry of this term covers all that earlier leaders
            // committed, as the worker's applied barrier does.
            if current.position().term != term {
                return None;
            }
            let route = current.route().clone();
            let key = cell_routing_key(route.history.namespace, &cell.cell);
            let (leaf, image) = cache.serving_pins()?.get(&key)?;
            (route, leaf.clone(), image)
        };
        let authority = Self {
            group,
            route,
            term,
            leader_term,
            leaf,
            image,
        };
        (&authority.leaf.version.history == cell && authority.check().is_ok()).then_some(authority)
    }

    pub(crate) fn activation_fence(&self) -> CellActivationFence {
        CellActivationFence {
            owner: Arc::downgrade(&self.group.owner),
            closed: Arc::downgrade(&self.group.closed),
            reclaimed: Arc::downgrade(&self.group.reclaimed),
            cache: Arc::downgrade(&self.group.cache),
            leader_term: Arc::downgrade(&self.leader_term),
            identity: self.group.identity().clone(),
            route: self.route.clone(),
            term: self.term,
            version: self.leaf.version.clone(),
        }
    }

    pub(crate) fn reserve_log(
        &self,
        envelope: crate::raft::hosting::EnvelopeLimits,
    ) -> Result<Arc<super::log_retention::LogReservation>, RuntimeError> {
        self.group
            .log_retention()
            .ok_or_else(|| RuntimeError::Protocol("missing cell-group log retention".into()))?
            .reserve_execution(envelope)
            .map_err(|error| match error {
                crate::raft::storage::LogError::Overloaded => RuntimeError::Overloaded,
                other => RuntimeError::Storage(other),
            })
    }

    pub(crate) fn engine_owner(&self) -> &Arc<()> {
        &self.group.owner
    }

    pub(crate) fn accepts_reconciliation(&self, proof: &CellReconciliationAuthority) -> bool {
        Arc::ptr_eq(&self.group.owner, &proof.group.owner)
            && self.route == proof.route
            && self.leaf.version.history == proof.leaf.version.history
    }

    pub(super) fn new(
        group: GroupLog<GroupHistory>,
        current: &PreparedGroupManifest,
        cell: &CellHistory,
        term: Term,
        leader_term: Arc<AtomicU64>,
    ) -> Result<Self, RuntimeError> {
        let (leaf, image) = current.pin_cell(&cell.cell).ok_or(RuntimeError::NotFound)?;
        if &leaf.version.history != cell {
            return Err(RuntimeError::Invalid("cell execution history".into()));
        }
        let authority = Self {
            group,
            route: current.marker().route().clone(),
            term,
            leader_term,
            leaf: leaf.clone(),
            image,
        };
        authority.check()?;
        Ok(authority)
    }

    pub(crate) fn belongs_to_engine(&self, owner: &Arc<()>) -> bool {
        Arc::ptr_eq(&self.group.owner, owner)
    }

    pub fn route(&self) -> &GroupRoute {
        &self.route
    }

    pub fn term(&self) -> Term {
        self.term
    }

    pub(crate) fn term_current(&self) -> bool {
        self.leader_term.load(Ordering::Acquire) == self.term.get()
    }

    pub fn cell(&self) -> &CellManifestLeaf {
        &self.leaf
    }

    pub fn image(&self) -> &CellImagePin {
        &self.image
    }

    /// Whether this leader selects a committed mutation without its image.
    pub(crate) fn defers_images(&self) -> bool {
        self.group.defers_images.load(Ordering::Acquire)
    }

    pub(crate) fn check_committed_entry(&self, bytes: &[u8]) -> Result<(), RuntimeError> {
        self.check()?;
        let cache = self.group.read()?;
        let position = self.leaf.last_mutation;
        let entry = cache
            .entries
            .get(&position.index.get())
            .ok_or(RuntimeError::NotReady)?;
        if entry.term != position.term.get()
            || entry.data.as_ref() != bytes
            || cache.serving_commit() < position.index.get()
        {
            return Err(RuntimeError::StaleCompletion);
        }
        Ok(())
    }

    pub fn check(&self) -> Result<(), RuntimeError> {
        if !self.term_current() {
            return Err(RuntimeError::NotReady);
        }
        let cache = self.group.read()?;
        let current = cache.serving_manifest().ok_or(RuntimeError::NotReady)?;
        let key = cell_routing_key(
            self.route.history.namespace,
            &self.leaf.version.history.cell,
        );
        if !current.is_active()
            || cache.hard_state.term != self.term.get()
            || !cache
                .conf_state
                .voters
                .contains(&self.group.identity().member.get())
            || current.route() != &self.route
            || !cache.membership.permits_group(self.group.identity())
            || cache
                .serving_pins()
                .and_then(|pins| pins.get(&key))
                .is_none_or(|(leaf, _)| leaf != &self.leaf)
            || self.leader_term.load(Ordering::Acquire) != self.term.get()
        {
            return Err(RuntimeError::NotReady);
        }
        Ok(())
    }
}

/// Custody of an already committed outbox claim. It retains the selected
/// image and leader fence while unrelated cells or later business writes may
/// advance. It grants neither SQL execution nor an acknowledgement.
pub(crate) struct CellEffectAuthority {
    execution: CellExecutionAuthority,
    minimum: cellar_logic::cell_group::CellVersion,
}

impl CellExecutionAuthority {
    pub(crate) fn effect_authority(
        self,
        minimum: &cellar_logic::cell_group::CellVersion,
        term: Term,
    ) -> Result<CellEffectAuthority, RuntimeError> {
        // The execution observation was minted at a ready applied barrier.
        // Its own cell has since advanced through the exact committed claim;
        // checking equality with that older leaf would invalidate every claim.
        if term != self.term
            || !minimum
                .covers(&self.leaf.version)
                .map_err(|_| RuntimeError::Invalid("effect claim history".into()))?
        {
            return Err(RuntimeError::NotReady);
        }
        let authority = CellEffectAuthority {
            execution: self,
            minimum: minimum.clone(),
        };
        authority.check()?;
        Ok(authority)
    }
}

impl CellEffectAuthority {
    pub(crate) fn check(&self) -> Result<(), RuntimeError> {
        let execution = &self.execution;
        if execution.leader_term.load(Ordering::Acquire) != execution.term.get() {
            return Err(RuntimeError::NotReady);
        }
        let cache = execution.group.read()?;
        let current = cache.serving_manifest().ok_or(RuntimeError::NotReady)?;
        let key = cell_routing_key(
            execution.route.history.namespace,
            &self.minimum.history.cell,
        );
        let (leaf, _pin) = cache
            .serving_pins()
            .and_then(|pins| pins.get(&key))
            .ok_or(RuntimeError::NotReady)?;
        if !current.is_active()
            || current.route() != &execution.route
            || cache.hard_state.term != execution.term.get()
            || !cache
                .conf_state
                .voters
                .iter()
                .chain(&cache.conf_state.voters_outgoing)
                .any(|id| *id == execution.group.identity().member.get())
            || !cache.membership.permits_group(execution.group.identity())
            || !leaf
                .version
                .covers(&self.minimum)
                .map_err(|_| RuntimeError::NotReady)?
            || execution.leader_term.load(Ordering::Acquire) != execution.term.get()
        {
            return Err(RuntimeError::NotReady);
        }
        Ok(())
    }
}

/// A committed current-term applied cut, including on a follower. This permits
/// receipt inspection and retirement of older-term producers, never new SQL
/// execution, a linearizable query, or an S3 acknowledgement.
pub struct CellReconciliationAuthority {
    group: GroupLog<GroupHistory>,
    route: GroupRoute,
    term: Term,
    leaf: CellManifestLeaf,
    image: CellImagePin,
}

impl CellReconciliationAuthority {
    pub fn route(&self) -> &GroupRoute {
        &self.route
    }

    pub(super) fn new(
        group: GroupLog<GroupHistory>,
        current: &PreparedGroupManifest,
        cell: &CellHistory,
    ) -> Result<Self, RuntimeError> {
        let (leaf, image) = current.pin_cell(&cell.cell).ok_or(RuntimeError::NotFound)?;
        if &leaf.version.history != cell {
            return Err(RuntimeError::Invalid("cell reconciliation history".into()));
        }
        let proof = Self {
            group,
            route: current.marker().route().clone(),
            term: current.marker().position().term,
            leaf: leaf.clone(),
            image,
        };
        proof.check()?;
        Ok(proof)
    }

    pub(crate) fn belongs_to_engine(&self, owner: &Arc<()>) -> bool {
        Arc::ptr_eq(&self.group.owner, owner)
    }

    pub fn term(&self) -> Term {
        self.term
    }

    pub fn cell(&self) -> &CellManifestLeaf {
        &self.leaf
    }

    pub fn image(&self) -> &CellImagePin {
        &self.image
    }

    /// A compacted or different entry supplies no frozen-writer proof. Its
    /// selected image remains eligible for ordinary receipt reconciliation.
    pub(crate) fn retains_committed_entry(&self, bytes: &[u8]) -> Result<bool, RuntimeError> {
        self.check()?;
        let cache = self.group.read()?;
        let position = self.leaf.last_mutation;
        Ok(cache.serving_commit() >= position.index.get()
            && cache
                .entries
                .get(&position.index.get())
                .is_some_and(|entry| {
                    entry.term == position.term.get() && entry.data.as_ref() == bytes
                }))
    }

    pub fn check(&self) -> Result<(), RuntimeError> {
        let cache = self.group.read()?;
        let current = cache.serving_manifest().ok_or(RuntimeError::NotReady)?;
        let key = cell_routing_key(
            self.route.history.namespace,
            &self.leaf.version.history.cell,
        );
        if !current.is_active()
            || self.term.get() == 0
            || cache.hard_state.term != self.term.get()
            || current.position().term != self.term
            || current.position().index.get() > cache.serving_commit()
            || current.route() != &self.route
            || !cache.membership.permits_group(self.group.identity())
            || cache
                .serving_pins()
                .and_then(|pins| pins.get(&key))
                .is_none_or(|(leaf, _)| leaf != &self.leaf)
        {
            return Err(RuntimeError::NotReady);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "execution_authority_tests.rs"]
mod tests;
