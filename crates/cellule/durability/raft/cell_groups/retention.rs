// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Physical retention around engine publication. An uncertain write keeps both
//! closures and disables collection until a new owner recovers durable markers.

use super::{GroupManifest, ManifestError, ManifestPins, PreparedGroupManifest};
use crate::raft::cache::GroupLog;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    },
};

type GroupKey = [[u8; 16]; 4];

struct Root {
    marker: GroupManifest,
    _pins: ManifestPins,
}

struct Group {
    engine: Arc<()>,
    closed: Arc<AtomicBool>,
    current: Option<Root>,
    pending: Option<Root>,
    checkpoint: Option<Root>,
    expected_checkpoint: Option<GroupManifest>,
    pending_checkpoint: bool,
}

#[derive(Default)]
struct State {
    groups: BTreeMap<GroupKey, Group>,
    retained: Vec<ManifestPins>,
    reconciled: bool,
    quarantined: bool,
}

pub(super) struct RootRetentions {
    state: Mutex<State>,
    max_roots: usize,
}

fn key(marker: &GroupManifest) -> GroupKey {
    let h = marker.route().history;
    [
        h.cluster.bytes(),
        h.namespace.bytes(),
        h.group.bytes(),
        h.incarnation.bytes(),
    ]
}

impl RootRetentions {
    pub(super) fn new(max_roots: usize) -> Self {
        Self {
            state: Mutex::new(State::default()),
            max_roots,
        }
    }

    fn state(&self) -> Result<MutexGuard<'_, State>, ManifestError> {
        let state = self.state.lock().map_err(|_| ManifestError::Quarantined)?;
        if state.quarantined {
            return Err(ManifestError::Quarantined);
        }
        Ok(state)
    }

    fn used_roots(state: &State) -> usize {
        state.groups.len() * 2
            + state.retained.len()
            + state
                .groups
                .values()
                .filter(|g| g.checkpoint.is_some() || g.pending_checkpoint)
                .count()
    }

    fn admit_group(&self, state: &State, key: GroupKey) -> Result<(), ManifestError> {
        // Reserve current + pending slots before a group can submit a write.
        if !state.groups.contains_key(&key) && Self::used_roots(state) + 2 > self.max_roots {
            return Err(ManifestError::Limit);
        }
        Ok(())
    }

    pub(super) fn recover<S>(
        &self,
        group: &GroupLog<S>,
        marker: &GroupManifest,
        pins: &ManifestPins,
    ) -> Result<(), ManifestError> {
        if group.closed.load(Ordering::Acquire) {
            return Err(ManifestError::Quarantined);
        }
        let expected_checkpoint = group
            .checkpoint_manifest()
            .map_err(|_| ManifestError::Invalid("closed engine"))?;
        let mut state = self.state()?;
        let key = key(marker);
        self.admit_group(&state, key)?;
        let selected = state.groups.entry(key).or_insert_with(|| Group {
            engine: group.owner.clone(),
            closed: group.closed.clone(),
            current: None,
            pending: None,
            checkpoint: None,
            expected_checkpoint,
            pending_checkpoint: false,
        });
        if !Arc::ptr_eq(&selected.engine, &group.owner)
            || selected.pending.is_some()
            || selected
                .current
                .as_ref()
                .is_some_and(|r| r.marker != *marker)
        {
            return Err(ManifestError::Conflict);
        }
        if selected.current.is_none() {
            selected.current = Some(Root {
                marker: marker.clone(),
                _pins: pins.clone(),
            });
        }
        Ok(())
    }

    pub(super) fn recover_checkpoint<S>(
        &self,
        group: &GroupLog<S>,
        marker: &GroupManifest,
        pins: &ManifestPins,
    ) -> Result<(), ManifestError> {
        let mut state = self.state()?;
        let key = key(marker);
        let selected = state
            .groups
            .get(&key)
            .ok_or(ManifestError::Invalid("recover applied root first"))?;
        if !Arc::ptr_eq(&selected.engine, &group.owner)
            || selected.pending.is_some()
            || selected.closed.load(Ordering::Acquire)
            || selected.expected_checkpoint.as_ref() != Some(marker)
            || selected
                .checkpoint
                .as_ref()
                .is_some_and(|r| r.marker != *marker)
        {
            return Err(ManifestError::Conflict);
        }
        if selected.checkpoint.is_none() {
            if Self::used_roots(&state) >= self.max_roots {
                return Err(ManifestError::Limit);
            }
            state
                .groups
                .get_mut(&key)
                .ok_or(ManifestError::Conflict)?
                .checkpoint = Some(Root {
                marker: marker.clone(),
                _pins: pins.clone(),
            });
        }
        Ok(())
    }

    pub(super) fn begin<S>(
        self: &Arc<Self>,
        group: &GroupLog<S>,
        prepared: &PreparedGroupManifest,
        previous: Option<&GroupManifest>,
        checkpoint: bool,
    ) -> Result<PublicationPin, ManifestError> {
        self.begin_owned(&group.owner, &group.closed, prepared, previous, checkpoint)
    }

    pub(super) fn begin_genesis(
        self: &Arc<Self>,
        permit: &crate::raft::catalog::RecoverySeedPermit,
        closed: &Arc<AtomicBool>,
        prepared: &PreparedGroupManifest,
    ) -> Result<PublicationPin, ManifestError> {
        if prepared.marker() != permit.genesis()
            || !Arc::ptr_eq(&prepared.engine_owner, permit.owner())
            || !prepared.marker().is_recovery_genesis()
        {
            return Err(ManifestError::Invalid("genesis retention grant"));
        }
        self.begin_owned(permit.owner(), closed, prepared, None, false)
    }

    pub(super) fn begin_transfer_genesis(
        self: &Arc<Self>,
        permit: &crate::raft::catalog::TransferSeedPermit,
        closed: &Arc<AtomicBool>,
        prepared: &PreparedGroupManifest,
    ) -> Result<PublicationPin, ManifestError> {
        if prepared.marker() != &permit.genesis
            || !Arc::ptr_eq(&prepared.engine_owner, &permit.owner)
            || !prepared.marker().is_transfer_genesis()
        {
            return Err(ManifestError::Invalid("transfer genesis retention grant"));
        }
        self.begin_owned(&permit.owner, closed, prepared, None, false)
    }

    fn begin_owned(
        self: &Arc<Self>,
        engine: &Arc<()>,
        closed: &Arc<AtomicBool>,
        prepared: &PreparedGroupManifest,
        previous: Option<&GroupManifest>,
        checkpoint: bool,
    ) -> Result<PublicationPin, ManifestError> {
        if closed.load(Ordering::Acquire) {
            return Err(ManifestError::Quarantined);
        }
        if !prepared.images.is_stored() {
            // Recovery reads the selected root's pages and images back.
            return Err(ManifestError::Invalid("unstored root selection"));
        }
        let mut state = self.state()?;
        let key = key(prepared.marker());
        self.admit_group(&state, key)?;
        if !state.groups.contains_key(&key) && previous.is_some() {
            return Err(ManifestError::Invalid(
                "selected root has not been recovered",
            ));
        }
        if checkpoint
            && state
                .groups
                .get(&key)
                .is_none_or(|g| g.checkpoint.is_none())
            && Self::used_roots(&state) + usize::from(!state.groups.contains_key(&key)) * 2
                >= self.max_roots
        {
            return Err(ManifestError::Limit);
        }
        let selected = state.groups.entry(key).or_insert_with(|| Group {
            engine: engine.clone(),
            closed: closed.clone(),
            current: None,
            pending: None,
            checkpoint: None,
            expected_checkpoint: None,
            pending_checkpoint: false,
        });
        if !Arc::ptr_eq(&selected.engine, engine)
            || selected.pending.is_some()
            || selected.current.as_ref().map(|r| &r.marker) != previous
        {
            return Err(ManifestError::Conflict);
        }
        selected.pending_checkpoint = checkpoint;
        selected.pending = Some(Root {
            marker: prepared.marker().clone(),
            _pins: prepared.images.clone(),
        });
        Ok(PublicationPin {
            owner: self.clone(),
            key,
            checkpoint,
            preserve_current: false,
            armed: false,
            finished: false,
        })
    }

    /// Validate an already verified physical closure without rebuilding it.
    /// Marker equality alone cannot clear pending or uncertain publication.
    pub(super) fn require_selected<S>(
        &self,
        group: &GroupLog<S>,
        marker: &GroupManifest,
    ) -> Result<(), ManifestError> {
        let checkpoint = group
            .checkpoint_manifest()
            .map_err(|_| ManifestError::Invalid("closed engine"))?;
        let state = self.state()?;
        let selected = state
            .groups
            .get(&key(marker))
            .ok_or(ManifestError::Invalid("selected root not recovered"))?;
        if !Arc::ptr_eq(&selected.engine, &group.owner)
            || group.closed.load(Ordering::Acquire)
            || selected.closed.load(Ordering::Acquire)
            || selected.pending.is_some()
            || selected.pending_checkpoint
            || selected.current.as_ref().map(|root| &root.marker) != Some(marker)
            || selected.expected_checkpoint != checkpoint
            || selected.checkpoint.as_ref().map(|root| &root.marker) != checkpoint.as_ref()
        {
            return Err(ManifestError::Conflict);
        }
        Ok(())
    }

    pub(super) fn require_checkpoint<S>(&self, group: &GroupLog<S>) -> Result<(), ManifestError> {
        let expected = group
            .checkpoint_manifest()
            .map_err(|_| ManifestError::Invalid("closed engine"))?;
        let Some(expected) = expected else {
            return Ok(());
        };
        let state = self.state()?;
        let selected = state
            .groups
            .get(&key(&expected))
            .ok_or(ManifestError::Invalid("checkpoint not recovered"))?;
        if !Arc::ptr_eq(&selected.engine, &group.owner)
            || selected.checkpoint.as_ref().map(|r| &r.marker) != Some(&expected)
        {
            return Err(ManifestError::Invalid("checkpoint not recovered"));
        }
        Ok(())
    }

    pub(super) fn checkpoint<S>(
        &self,
        group: &GroupLog<S>,
        marker: &GroupManifest,
    ) -> Result<ManifestPins, ManifestError> {
        let state = self.state()?;
        let selected = state
            .groups
            .get(&key(marker))
            .ok_or(ManifestError::Invalid("checkpoint not recovered"))?;
        if !Arc::ptr_eq(&selected.engine, &group.owner)
            || selected.closed.load(Ordering::Acquire)
            || selected.expected_checkpoint.as_ref() != Some(marker)
        {
            return Err(ManifestError::Conflict);
        }
        let root = selected
            .checkpoint
            .as_ref()
            .filter(|root| &root.marker == marker)
            .ok_or(ManifestError::Invalid("checkpoint not recovered"))?;
        Ok(root._pins.clone())
    }

    pub(super) fn reconcile(&self, retained: Vec<ManifestPins>) -> Result<(), ManifestError> {
        let mut state = self.state()?;
        if state
            .groups
            .values()
            .any(|g| g.closed.load(Ordering::Acquire))
        {
            return Err(ManifestError::Quarantined);
        }
        if state.groups.values().any(|g| g.pending.is_some()) {
            return Err(ManifestError::Conflict);
        }
        if Self::used_roots(&state) - state.retained.len() + retained.len() > self.max_roots {
            return Err(ManifestError::Limit);
        }
        state.retained = retained;
        state.reconciled = true;
        Ok(())
    }

    pub(super) fn prepare_source_reclamation(
        &self,
        group: &GroupLog<cellule_logic::cell_group::GroupHistory>,
        source: &super::source_reclaim::Source,
    ) -> Result<(), ManifestError> {
        self.prepare_reclamation(group, |marker| source.check_marker(marker))
    }

    pub(super) fn prepare_member_reclamation(
        &self,
        group: &GroupLog<cellule_logic::cell_group::GroupHistory>,
        member: &super::member_reclaim::Member,
    ) -> Result<(), ManifestError> {
        self.prepare_reclamation(group, |marker| member.check_marker(marker))
    }

    fn prepare_reclamation(
        &self,
        group: &GroupLog<cellule_logic::cell_group::GroupHistory>,
        check: impl FnOnce(&GroupManifest) -> Result<(), crate::raft::storage::LogError>,
    ) -> Result<(), ManifestError> {
        let marker = group
            .group_manifest()
            .map_err(|_| ManifestError::Conflict)?
            .ok_or(ManifestError::Conflict)?;
        check(&marker).map_err(|_| ManifestError::Conflict)?;
        self.require_selected(group, &marker)?;
        if !self.state()?.retained.is_empty() {
            return Err(ManifestError::Conflict);
        }
        Ok(())
    }

    pub(super) fn detach_reclaimed_source(
        &self,
        group: &GroupLog<cellule_logic::cell_group::GroupHistory>,
        source: &super::source_reclaim::Source,
    ) -> Result<(), ManifestError> {
        self.detach_reclaimed(group, source.history, |marker| source.check_marker(marker))
    }

    pub(super) fn detach_reclaimed_member(
        &self,
        group: &GroupLog<cellule_logic::cell_group::GroupHistory>,
        member: &super::member_reclaim::Member,
    ) -> Result<(), ManifestError> {
        self.detach_reclaimed(group, member.history, |marker| member.check_marker(marker))
    }

    fn detach_reclaimed(
        &self,
        group: &GroupLog<cellule_logic::cell_group::GroupHistory>,
        history: [[u8; 16]; 4],
        check: impl FnOnce(&GroupManifest) -> Result<(), crate::raft::storage::LogError>,
    ) -> Result<(), ManifestError> {
        if !group.reclaimed.load(Ordering::Acquire) || group.closed.load(Ordering::Acquire) {
            return Err(ManifestError::Conflict);
        }
        let mut state = self.state()?;
        if !state.retained.is_empty() {
            return Err(ManifestError::Conflict);
        }
        if let Some(selected) = state.groups.get(&history) {
            if !Arc::ptr_eq(&selected.engine, &group.owner)
                || selected.pending.is_some()
                || selected.pending_checkpoint
                || selected.checkpoint.as_ref().map(|r| &r.marker)
                    != selected.expected_checkpoint.as_ref()
            {
                return Err(ManifestError::Conflict);
            }
            let marker = &selected
                .current
                .as_ref()
                .ok_or(ManifestError::Conflict)?
                .marker;
            check(marker).map_err(|_| ManifestError::Conflict)?;
            state.groups.remove(&history);
        }
        state.reconciled = true;
        Ok(())
    }

    pub(super) fn can_reclaim(&self) -> Result<(), ManifestError> {
        let state = self.state()?;
        if state
            .groups
            .values()
            .any(|g| g.closed.load(Ordering::Acquire))
        {
            return Err(ManifestError::Quarantined);
        }
        if state
            .groups
            .values()
            .any(|g| g.checkpoint.as_ref().map(|r| &r.marker) != g.expected_checkpoint.as_ref())
        {
            return Err(ManifestError::Invalid("checkpoint not recovered"));
        }
        if !state.reconciled {
            return Err(ManifestError::Invalid("root inventory not reconciled"));
        }
        if state.groups.values().any(|g| g.pending.is_some()) {
            return Err(ManifestError::Conflict);
        }
        Ok(())
    }
}

pub(crate) struct PublicationPin {
    owner: Arc<RootRetentions>,
    key: GroupKey,
    checkpoint: bool,
    preserve_current: bool,
    armed: bool,
    finished: bool,
}

impl PublicationPin {
    /// A local checkpoint changes only the snapshot selection. Unlike an
    /// incoming snapshot it must never roll the durable application root back.
    pub(crate) fn preserve_current(&mut self) {
        self.preserve_current = true;
    }

    pub(crate) fn arm(&mut self) {
        self.armed = true;
    }

    pub(crate) fn commit(mut self) -> Result<(), ManifestError> {
        {
            let mut state = self.owner.state()?;
            let group = state
                .groups
                .get_mut(&self.key)
                .ok_or(ManifestError::Conflict)?;
            let pending = group.pending.take().ok_or(ManifestError::Conflict)?;
            if self.checkpoint {
                group.expected_checkpoint = Some(pending.marker.clone());
                group.checkpoint = Some(Root {
                    marker: pending.marker.clone(),
                    _pins: pending._pins.clone(),
                });
            }
            group.pending_checkpoint = false;
            if !self.preserve_current {
                group.current = Some(pending);
            }
        }
        self.finished = true;
        Ok(())
    }
}

impl Drop for PublicationPin {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut state = self.owner.state.lock().unwrap_or_else(|e| e.into_inner());
        if self.armed {
            // Do not release either old or new image/page pins after an unknown
            // engine outcome, including unwinding between sync and publication.
            state.quarantined = true;
        } else if let Some(group) = state.groups.get_mut(&self.key) {
            group.pending = None;
            group.pending_checkpoint = false;
            if group.current.is_none() {
                state.groups.remove(&self.key);
            }
        }
    }
}
