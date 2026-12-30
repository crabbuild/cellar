// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Complete-root preparation and engine metadata. Neither a marker observation
//! nor physical image seals establish current-term quorum/serving authority.

use super::{
    CellImagePin, CellManifestLeaf, ManifestError, ManifestLimits, ManifestPageStore, ManifestPins,
    ManifestRoot, ManifestTree,
};
use crate::{application::consensus::cell_routing_key, raft::json::JsonWriter};
use cellule_logic::{cell_group::*, consensus::*};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireRoot", into = "WireRoot")]
pub struct GroupManifest {
    pub(super) route: GroupRoute,
    pub(super) position: LogPosition,
    pub(super) membership_revision: u64,
    pub(super) root: ManifestRoot,
    pub(super) recovery: Option<Box<super::recovery::RecoveryState>>,
    seal: Option<Box<GroupSourceSeal>>,
    transfer: Option<Box<GroupTransferOrigin>>,
    park: Option<Box<super::GroupParkCut>>,
}

/// Exact sealed-source provenance for a child prepared before activation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupTransferOrigin {
    operation: [u8; 16],
    plan: [u8; 32],
    sealed_sources: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    activation: Option<super::recovery::Activation>,
}

impl GroupTransferOrigin {
    pub(super) fn new(operation: ProposalId, plan: [u8; 32], sealed_sources: [u8; 32]) -> Self {
        Self {
            operation: operation.bytes(),
            plan,
            sealed_sources,
            activation: None,
        }
    }

    pub fn operation(&self) -> [u8; 16] {
        self.operation
    }

    pub fn plan(&self) -> [u8; 32] {
        self.plan
    }

    pub fn sealed_sources(&self) -> [u8; 32] {
        self.sealed_sources
    }

    fn same_provenance(&self, prior: &Self) -> bool {
        self.operation == prior.operation
            && self.plan == prior.plan
            && self.sealed_sources == prior.sealed_sources
    }

    fn check(&self, position: LogPosition) -> Result<(), ManifestError> {
        if let Some(activation) = &self.activation {
            activation.validate(position)?;
        }
        if ProposalId::new(self.operation).is_err()
            || self.plan == [0; 32]
            || self.sealed_sources == [0; 32]
        {
            return Err(ManifestError::Invalid("child transfer provenance"));
        }
        Ok(())
    }
}

/// Exact, irreversible cut selected by committed source apply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupSourceSeal {
    transition: [u8; 16],
    authorization: [u8; 32],
    payload: [u8; 32],
    index: u64,
    term: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retirement: Option<GroupSourceRetirement>,
}

/// A committed source tombstone. The certificate identifies the replacement
/// partition, and the original seal keeps the source permanently fenced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupSourceRetirement {
    publication: [u8; 32],
    index: u64,
    term: u64,
}

impl GroupSourceRetirement {
    pub fn publication(&self) -> [u8; 32] {
        self.publication
    }

    pub fn position(&self) -> LogPosition {
        LogPosition {
            index: LogIndex::new(self.index),
            term: Term::new(self.term),
        }
    }

    fn valid_at(&self, sealed: LogPosition, applied: LogPosition) -> bool {
        let retired = self.position();
        self.publication != [0; 32]
            && retired.index > sealed.index
            && retired.term >= sealed.term
            && retired.index <= applied.index
            && retired.term <= applied.term
            && (retired.index != applied.index || retired.term == applied.term)
    }
}

impl GroupSourceSeal {
    pub(crate) fn transition(&self) -> [u8; 16] {
        self.transition
    }

    pub fn position(&self) -> LogPosition {
        LogPosition {
            index: LogIndex::new(self.index),
            term: Term::new(self.term),
        }
    }

    pub fn authorization(&self) -> [u8; 32] {
        self.authorization
    }

    pub fn retirement(&self) -> Option<&GroupSourceRetirement> {
        self.retirement.as_ref()
    }

    fn same_cut(&self, previous: &Self) -> bool {
        self.transition == previous.transition
            && self.authorization == previous.authorization
            && self.payload == previous.payload
            && self.position() == previous.position()
    }

    pub(crate) fn matches(
        &self,
        transition: TransitionId,
        authorization: [u8; 32],
        payload: [u8; 32],
    ) -> bool {
        self.transition == transition.bytes()
            && self.authorization == authorization
            && self.payload == payload
    }
}

impl GroupManifest {
    pub fn route(&self) -> &GroupRoute {
        &self.route
    }

    pub fn position(&self) -> LogPosition {
        self.position
    }

    pub fn membership_revision(&self) -> u64 {
        self.membership_revision
    }

    pub fn root(&self) -> ManifestRoot {
        self.root
    }

    fn check_next(&self, position: LogPosition) -> Result<(), ManifestError> {
        if self.position.index.get().checked_add(1) != Some(position.index.get())
            || position.term < self.position.term
        {
            return Err(ManifestError::Invalid("noncontiguous no-op"));
        }
        Ok(())
    }

    fn check_mutation(&self, leaf: &CellManifestLeaf) -> Result<(), ManifestError> {
        if !self.is_active() {
            return Err(ManifestError::Invalid("group is not active"));
        }
        if self.position.index.get().checked_add(1) != Some(leaf.last_mutation.index.get())
            || leaf.last_mutation.term < self.position.term
            || leaf.witness.group != self.route.history
            || leaf.witness.position != leaf.last_mutation
        {
            return Err(ManifestError::Invalid("noncontiguous mutation"));
        }
        Ok(())
    }

    fn after_mutation(
        &self,
        position: LogPosition,
        root: ManifestRoot,
    ) -> Result<Self, ManifestError> {
        let marker = Self {
            route: self.route.clone(),
            position,
            membership_revision: self.membership_revision,
            root,
            recovery: self.recovery.clone(),
            seal: None,
            transfer: self.transfer.clone(),
            park: self.park.clone(),
        };
        marker.check()?;
        Ok(marker)
    }

    /// Data imported into a fresh history remains unavailable to application
    /// reads/writes until its replicated activation decision is selected.
    pub fn is_active(&self) -> bool {
        self.transfer
            .as_ref()
            .is_none_or(|state| state.activation.is_some())
            && self.seal.is_none()
            && self.recovery.as_ref().is_none_or(|state| state.active())
    }

    /// A deferred checkpoint can cross data and election entries only.
    /// Membership, lifecycle and routing authority must remain unchanged.
    pub(crate) fn is_checkpoint_prefix_of(&self, current: &Self) -> bool {
        self.position.index < current.position.index
            && self.is_active()
            && self.route == current.route
            && self.membership_revision == current.membership_revision
            && self.recovery == current.recovery
            && self.seal == current.seal
            && self.transfer == current.transfer
            && self.park == current.park
    }

    pub fn transfer_origin(&self) -> Option<&GroupTransferOrigin> {
        self.transfer.as_deref()
    }

    pub(crate) fn is_transfer_genesis(&self) -> bool {
        self.transfer
            .as_ref()
            .is_some_and(|state| state.activation.is_none())
            && self.position.index.get() == 1
            && self.position.term.get() == 1
            && self.membership_revision == 1
    }

    pub(crate) fn pending_transfer_genesis(&self) -> Result<Self, ManifestError> {
        let origin = self.transfer_origin().ok_or(ManifestError::Conflict)?;
        if self.transfer_activation().is_some() || self.membership_revision != 1 {
            return Err(ManifestError::Conflict);
        }
        Self::transfer_genesis(self.route.clone(), self.root, origin.clone())
    }

    pub(crate) fn preserves_transfer(&self, previous: &Self) -> bool {
        match (previous.transfer_origin(), self.transfer_origin()) {
            (None, None) => true,
            (Some(prior), Some(next)) if next.same_provenance(prior) => {
                if prior.activation.is_some() {
                    return next.activation == prior.activation;
                }
                match self.transfer_activation() {
                    Some((_, manifest, position)) => {
                        position.index > previous.position.index
                            && position.term >= previous.position.term
                            && previous.transfer_commitment().ok().flatten() == Some(manifest)
                    }
                    None => self.root == previous.root,
                }
            }
            _ => false,
        }
    }

    pub(crate) fn transfer_activation(&self) -> Option<([u8; 32], [u8; 32], LogPosition)> {
        self.transfer_origin()?
            .activation
            .as_ref()
            .map(super::recovery::Activation::parts)
    }

    pub(crate) fn transfer_commitment(&self) -> Result<Option<[u8; 32]>, ManifestError> {
        use sha2::{Digest, Sha256};

        let Some(origin) = self.transfer_origin() else {
            return Ok(None);
        };
        if let Some(activation) = &origin.activation {
            return Ok(Some(activation.parts().1));
        }
        let genesis = Self::transfer_genesis(self.route.clone(), self.root, origin.clone())?;
        let bytes = serde_json::to_vec(&genesis)
            .map_err(|_| ManifestError::Invalid("transfer genesis encoding"))?;
        let mut digest = Sha256::new();
        digest.update(b"cellule-cell-group-transfer-genesis-1\0");
        digest.update(bytes);
        Ok(Some(digest.finalize().into()))
    }

    pub(super) fn activate(
        &mut self,
        transition: TransitionId,
        publication: [u8; 32],
        manifest: [u8; 32],
    ) -> Result<(), ManifestError> {
        if let Some(expected) = self.recovery_commitment()? {
            return self
                .recovery
                .as_deref_mut()
                .ok_or(ManifestError::Invalid("recovery activation state"))?
                .activate(transition, publication, manifest, expected, self.position);
        }
        let expected = self.transfer_commitment()?;
        let origin = self
            .transfer
            .as_deref_mut()
            .ok_or(ManifestError::Invalid("missing transfer activation state"))?;
        if origin.operation != transition.bytes()
            || expected != Some(manifest)
            || publication == [0; 32]
        {
            return Err(ManifestError::Invalid("transfer activation binding"));
        }
        if let Some(existing) = &origin.activation {
            if existing.parts().0 != publication {
                return Err(ManifestError::Conflict);
            }
        } else {
            origin.activation = Some(super::recovery::Activation::new(
                publication,
                manifest,
                self.position,
            ));
        }
        self.check()
    }

    /// The latest applied PreparePark cut. A later entry can make it
    /// ineligible for a park acknowledgement without deleting its history.
    pub fn park_cut(&self) -> Option<&super::GroupParkCut> {
        self.park.as_deref()
    }

    pub(super) fn prepare_park(
        &mut self,
        generation: ParkGeneration,
        term: Term,
        membership: MembershipRevision,
    ) -> Result<(), ManifestError> {
        if !self.is_active()
            || self
                .park_cut()
                .is_some_and(|cut| cut.generation() >= generation.get())
        {
            return Err(ManifestError::Conflict);
        }
        let cut = super::GroupParkCut::prepare(
            generation,
            term,
            membership,
            self.position,
            self.membership_revision,
        )?;
        self.park = Some(Box::new(cut));
        self.check()
    }

    pub(crate) fn preserves_park_cut(&self, previous: &Self) -> bool {
        match (previous.park_cut(), self.park_cut()) {
            (None, None) => true,
            (Some(prior), Some(next)) if prior == next => true,
            (_, Some(next)) => {
                next.position().index > previous.position.index
                    && next.position().term >= previous.position.term
                    && next.membership_revision() >= previous.membership_revision
            }
            (Some(_), None) => false,
        }
    }

    pub fn source_seal(&self) -> Option<&GroupSourceSeal> {
        self.seal.as_deref()
    }

    pub(super) fn seal_source(
        &mut self,
        transition: TransitionId,
        authorization: [u8; 32],
        payload: [u8; 32],
    ) -> Result<(), ManifestError> {
        if !self.is_active() {
            return Err(ManifestError::Invalid("source is not active"));
        }
        self.seal = Some(Box::new(GroupSourceSeal {
            transition: transition.bytes(),
            authorization,
            payload,
            index: self.position.index.get(),
            term: self.position.term.get(),
            retirement: None,
        }));
        self.check()
    }

    pub(super) fn retire_source(
        &mut self,
        transition: TransitionId,
        publication: [u8; 32],
    ) -> Result<(), ManifestError> {
        let seal = self
            .seal
            .as_deref_mut()
            .ok_or(ManifestError::Invalid("source retirement without seal"))?;
        if seal.transition != transition.bytes() || publication == [0; 32] {
            return Err(ManifestError::Invalid("source retirement binding"));
        }
        if let Some(retired) = &seal.retirement {
            if retired.publication != publication {
                return Err(ManifestError::Conflict);
            }
        } else {
            seal.retirement = Some(GroupSourceRetirement {
                publication,
                index: self.position.index.get(),
                term: self.position.term.get(),
            });
        }
        self.check()
    }

    pub(crate) fn preserves_source_seal(&self, previous: &Self) -> bool {
        match (previous.source_seal(), self.source_seal()) {
            (Some(previous_seal), Some(next_seal)) => {
                next_seal.same_cut(previous_seal)
                    && match (previous_seal.retirement(), next_seal.retirement()) {
                        (Some(prior), next) => next == Some(prior),
                        (None, Some(next)) => {
                            next.position().index > previous.position.index
                                && next.position().term >= previous.position.term
                        }
                        (None, None) => true,
                    }
                    && previous.root == self.root
                    && previous.membership_revision == self.membership_revision
            }
            (Some(_), None) => false,
            (None, Some(next_seal)) => {
                next_seal.index > previous.position.index.get()
                    && next_seal.term >= previous.position.term.get()
            }
            (None, None) => true,
        }
    }

    /// Commitment to the immutable recovery intent and retained source archive.
    /// This is provenance, never a fence, membership or serving permission.
    pub fn recovery_request(&self) -> Option<[u8; 32]> {
        self.recovery.as_ref().map(|state| state.request())
    }

    pub(crate) fn recovery_operation(&self) -> Option<[u8; 16]> {
        self.recovery.as_ref().map(|state| state.operation())
    }

    pub(crate) fn is_recovery_genesis(&self) -> bool {
        self.recovery.is_some()
            && !self.is_active()
            && self.position.index.get() == 1
            && self.position.term.get() == 1
            && self.membership_revision == 1
    }

    pub(crate) fn recovery_commitment(&self) -> Result<Option<[u8; 32]>, ManifestError> {
        self.recovery
            .as_deref()
            .map(|state| match state.activation_manifest() {
                Some(commitment) => Ok(commitment),
                None => state.seed_commitment(self),
            })
            .transpose()
    }

    pub(crate) fn recovery_activation(&self) -> Option<([u8; 32], [u8; 32], LogPosition)> {
        self.recovery.as_ref().and_then(|state| state.activation())
    }

    /// A retained history cannot forget or replace its recovery lineage. Only
    /// an authenticated empty learner may acquire that lineage via a snapshot.
    pub(crate) fn preserves_recovery(&self, previous: &Self) -> bool {
        match (&previous.recovery, &self.recovery) {
            (None, None) => true,
            (Some(previous), Some(next)) => next.succeeds(previous),
            _ => false,
        }
    }

    pub(crate) fn check(&self) -> Result<(), ManifestError> {
        self.position
            .validate()
            .map_err(|_| ManifestError::Invalid("root position"))?;
        if self.position.index.get() == 0
            || self.membership_revision == 0
            || self.membership_revision > self.position.index.get()
        {
            return Err(ManifestError::Invalid("root membership"));
        }
        ManifestTree::new(self.route.clone(), ManifestLimits::default())?;
        if let Some(recovery) = &self.recovery {
            recovery.validate(self.position)?;
            if !recovery.active() && self.membership_revision != 1 {
                return Err(ManifestError::Invalid(
                    "pending recovery membership changed",
                ));
            }
        }
        if let Some(transfer) = &self.transfer {
            transfer.check(self.position)?;
            if self.recovery.is_some()
                || (transfer.activation.is_none()
                    && (self.seal.is_some() || self.membership_revision != 1))
            {
                return Err(ManifestError::Invalid("pending child transfer lifecycle"));
            }
        }
        if let Some(seal) = self.source_seal() {
            if TransitionId::new(seal.transition).is_err()
                || seal.authorization == [0; 32]
                || seal.payload == [0; 32]
                || seal.index < 2
                || seal.term == 0
                || seal.index > self.position.index.get()
                || seal.term > self.position.term.get()
                || (seal.index == self.position.index.get()
                    && seal.term != self.position.term.get())
                || self.membership_revision >= seal.index
                || seal
                    .retirement()
                    .is_some_and(|retired| !retired.valid_at(seal.position(), self.position))
                || self.recovery.as_ref().is_some_and(|state| !state.active())
            {
                return Err(ManifestError::Invalid("source seal"));
            }
        }
        if let Some(park) = self.park_cut() {
            let at = park.position();
            if !park.valid_at(self.position, self.membership_revision)
                || self
                    .source_seal()
                    .is_some_and(|seal| seal.position().index <= at.index)
                || self.transfer.as_ref().is_some_and(|transfer| {
                    transfer
                        .activation
                        .as_ref()
                        .is_none_or(|a| a.parts().2.index >= at.index)
                })
                || self.recovery.as_ref().is_some_and(|recovery| {
                    recovery
                        .activation()
                        .is_none_or(|(_, _, activation)| activation.index >= at.index)
                })
                || self
                    .root
                    .last_mutation()
                    .is_some_and(|mutation| mutation.index == at.index)
            {
                return Err(ManifestError::Invalid("historical park cut"));
            }
        }
        if let Some(root) = self.root.0 {
            if root.cells == 0
                || root.cells > 1_000_000
                || root.height == 0
                || root.height > 32
                || root.last_mutation_index == 0
                || root.last_mutation_term == 0
                || root.last_mutation_index > self.position.index.get()
                || root.last_mutation_term > self.position.term.get()
                || root.last_mutation_index == self.position.index.get()
                    && root.last_mutation_term != self.position.term.get()
                || root
                    .next_due_unix_millis
                    .is_some_and(|due| due > i64::MAX as u64)
            {
                return Err(ManifestError::Invalid("root bounds"));
            }
        }
        Ok(())
    }

    pub(crate) fn matches_group<S>(&self, scope: &S, birth: [u8; 32]) -> bool
    where
        for<'a> GroupHistory: From<&'a S>,
    {
        self.route.history == GroupHistory::from(scope) && self.route.birth_digest == birth
    }

    pub(crate) fn genesis(route: GroupRoute) -> Result<Self, ManifestError> {
        let marker = Self {
            route,
            position: LogPosition {
                index: LogIndex::new(1),
                term: Term::new(1),
            },
            membership_revision: 1,
            root: ManifestRoot::default(),
            recovery: None,
            seal: None,
            transfer: None,
            park: None,
        };
        marker.check()?;
        Ok(marker)
    }

    pub(super) fn transfer_genesis(
        route: GroupRoute,
        root: ManifestRoot,
        origin: GroupTransferOrigin,
    ) -> Result<Self, ManifestError> {
        let marker = Self {
            root,
            transfer: Some(Box::new(origin)),
            ..Self::genesis(route)?
        };
        marker.check()?;
        Ok(marker)
    }

    pub(crate) fn recovery_genesis(
        route: GroupRoute,
        root: ManifestRoot,
        request: [u8; 32],
        operation: ProposalId,
    ) -> Result<Self, ManifestError> {
        let marker = Self {
            root,
            recovery: Some(Box::new(super::recovery::RecoveryState::pending(
                request, operation,
            )?)),
            ..Self::genesis(route)?
        };
        marker.check()?;
        Ok(marker)
    }
}

/// Physical syncs that a live apply deferred and a prepared root still owes. No
/// engine write may select the root before they settle; serving it needs none.
#[derive(Clone, Default)]
pub(crate) struct RootBarriers {
    pages: Option<super::page_store::PageBarrier>,
    images: Option<cellule_ltx::internal::ExtentBarrier>,
    /// The root exists only in memory. No sync can settle it: its pages and
    /// images must first be written, which returns the barriers they owe.
    unwritten: bool,
}

impl RootBarriers {
    pub(crate) fn new(
        pages: super::page_store::PageBarrier,
        images: Option<cellule_ltx::internal::ExtentBarrier>,
    ) -> Self {
        Self {
            pages: Some(pages),
            images,
            unwritten: false,
        }
    }

    fn unwritten() -> Self {
        Self {
            unwritten: true,
            ..Self::default()
        }
    }

    /// Whether the root's pages and images exist as files, synced or not.
    pub(crate) fn written(&self) -> bool {
        !self.unwritten
    }

    pub(crate) fn settled(&self) -> bool {
        !self.unwritten
            && self
                .pages
                .as_ref()
                .is_none_or(super::page_store::PageBarrier::settled)
            && self
                .images
                .as_ref()
                .is_none_or(cellule_ltx::internal::ExtentBarrier::settled)
    }

    /// Whether this root must settle before later roots defer more pages.
    pub(super) fn crowded(&self) -> bool {
        self.pages
            .as_ref()
            .is_some_and(super::page_store::PageBarrier::crowded)
    }

    pub(super) fn pages_pending(&self) -> bool {
        self.pages.as_ref().is_some_and(|b| !b.settled())
    }

    /// The two stores own independent files and barriers. A live worker
    /// can overlap the syncs, but must join both before selecting the root.
    pub(super) fn split_pending_pages(&mut self) -> Option<Self> {
        if self.images.as_ref().is_some_and(|b| !b.settled()) && self.pages_pending() {
            Some(Self {
                pages: self.pages.take(),
                ..Self::default()
            })
        } else {
            None
        }
    }

    /// Sync on the caller's blocking owner. A failure leaves the failed store
    /// refusing, so the root stays unselectable.
    pub(crate) fn settle(&self) -> Result<(), ManifestError> {
        self.settle_observed(None)
    }

    pub(super) fn settle_observed(
        &self,
        performance: Option<&std::sync::Arc<crate::raft::performance::Registry>>,
    ) -> Result<(), ManifestError> {
        use crate::raft::performance::Operation;
        if self.unwritten {
            return Err(ManifestError::Invalid("unwritten root sync"));
        }
        let settle_pages = || -> Result<(), ManifestError> {
            if let Some(pages) = self.pages.as_ref().filter(|b| !b.settled()) {
                pages.settle()?;
            }
            Ok(())
        };
        // Avoid releasing a whole generation of waiting groups into page
        // sync together. Use the same blocking owner for independent work
        // while the image helpers are occupied. Neither proof is optional.
        let pages_first = self.pages.is_some()
            && self
                .images
                .as_ref()
                .is_some_and(|images| images.would_wait());
        if pages_first {
            settle_pages()?;
        }
        if let Some(images) = self.images.as_ref().filter(|b| !b.settled()) {
            use cellule_ltx::internal::ExtentSync;
            let mut physical = None;
            let result = images.settle_observed(|event| match event {
                ExtentSync::File => {
                    physical = performance.map(|p| p.timer(Operation::CellRootImageFileSync))
                }
                ExtentSync::Directory => {
                    physical = performance.map(|p| p.timer(Operation::CellRootImageDirectorySync))
                }
                ExtentSync::Complete | ExtentSync::Failed => {
                    if let Some(timer) = physical.take() {
                        timer.finish(event == ExtentSync::Complete);
                    }
                }
            });
            result.map_err(|_| ManifestError::Invalid("deferred image sync failed"))?;
        }
        if !pages_first {
            settle_pages()?;
        }
        Ok(())
    }
}

/// A complete closure, synced except for any syncs `barriers` still owes.
/// Image pins remain alive while the engine request is queued or syncing.
/// Durable-root retention must also survive uncertain outcomes; physical
/// stores must reconcile engine roots before any reclamation.
#[derive(Clone)]
pub struct PreparedGroupManifest {
    pub(crate) marker: GroupManifest,
    // The pins are deliberately inaccessible to mutation/publication callers.
    pub(crate) images: ManifestPins,
    pub(crate) engine_owner: Arc<()>,
    pub(crate) base: Option<GroupManifest>,
    /// Import admission follows every clone of this private physical closure.
    pub(super) recovery_admission: Option<Arc<crate::raft::budget::Permit>>,
    pub(super) page_owner: Arc<super::page_store::PageOwner>,
    retention: Arc<super::retention::RootRetentions>,
    pub(crate) barriers: RootBarriers,
}

/// Private storage identity for archive preparation, with no Raft engine,
/// member, disk lineage or publication permission. Never accept a caller's token.
pub(super) struct ArchiveManifestOwner {
    identity: Arc<()>,
    closed: std::sync::atomic::AtomicBool,
}

impl ArchiveManifestOwner {
    pub(super) fn new() -> Self {
        Self {
            identity: Arc::new(()),
            closed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(super) fn require_live(&self) -> Result<(), ManifestError> {
        if self.closed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(ManifestError::Invalid("closed archive store"));
        }
        Ok(())
    }

    pub(super) fn close(&self) {
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn owns(&self, root: &PreparedGroupManifest) -> bool {
        Arc::ptr_eq(&self.identity, &root.engine_owner)
    }
}

impl PreparedGroupManifest {
    pub fn marker(&self) -> &GroupManifest {
        &self.marker
    }

    pub fn pinned_images(&self) -> usize {
        self.images.len()
    }

    /// Pin the exact image/version selected by this coherent root. This is a
    /// physical read view; the caller still needs the requested read authority.
    pub fn pin_cell(&self, cell: &CellId) -> Option<(&CellManifestLeaf, CellImagePin)> {
        self.images
            .get(&cell_routing_key(self.marker.route.history.namespace, cell))
    }

    /// Select one due cell from this immutable physical closure without I/O,
    /// wrapping after the routing-key cursor. Like `pin_cell`, this is a data
    /// view only; it grants no execution, leadership or delivery permission.
    pub fn next_due(
        &self,
        now_unix_millis: u64,
        after: Option<&CellId>,
    ) -> Option<(&CellManifestLeaf, CellImagePin)> {
        let after = after.map(|cell| cell_routing_key(self.marker.route.history.namespace, cell));
        self.images.next_due(now_unix_millis, after.as_ref())
    }

    /// Advance one committed no-op or election entry in memory. As for a stored
    /// successor, the owner supplies the actual next committed position.
    pub(super) fn succeed_unchanged(&self, position: LogPosition) -> Result<Self, ManifestError> {
        self.marker.check_next(position)?;
        let mut marker = self.marker.clone();
        marker.position = position;
        marker.check()?;
        Ok(self.successor(marker, self.images.clone()))
    }

    /// Advance one committed mutation in memory, selecting its image before it
    /// is written. This is the same root that `ManifestTree::prepare_update`
    /// stores; only its pages and new images wait for `CellGroupApplier::write`.
    pub(super) fn succeed(
        &self,
        leaf: CellManifestLeaf,
        image: CellImagePin,
    ) -> Result<Self, ManifestError> {
        let route = &self.marker.route;
        self.marker.check_mutation(&leaf)?;
        image.check(&leaf, route.schema_digest)?;
        let key = leaf.validate(route)?;
        let (old, _) = self.images.get(&key).ok_or(ManifestError::Conflict)?;
        old.check_successor(&leaf)?;
        let position = leaf.last_mutation;
        let images = self.images.replaced(route, &key, leaf, image)?;
        let marker = self.marker.after_mutation(position, images.root())?;
        Ok(self.successor(marker, images))
    }

    fn successor(&self, marker: GroupManifest, images: ManifestPins) -> Self {
        Self {
            marker,
            images,
            base: Some(self.marker.clone()),
            engine_owner: self.engine_owner.clone(),
            recovery_admission: self.recovery_admission.clone(),
            page_owner: self.page_owner.clone(),
            retention: self.retention.clone(),
            barriers: RootBarriers::unwritten(),
        }
    }

    pub(super) fn require_selected<S>(
        &self,
        group: &crate::raft::cache::GroupLog<S>,
    ) -> Result<(), ManifestError> {
        self.retention.require_selected(group, &self.marker)
    }

    pub(crate) fn require_checkpoint<S>(
        &self,
        group: &crate::raft::cache::GroupLog<S>,
    ) -> Result<(), ManifestError> {
        self.retention.require_checkpoint(group)
    }

    pub(crate) fn retained_checkpoint<S>(
        &self,
        group: &crate::raft::cache::GroupLog<S>,
    ) -> Result<Self, ManifestError> {
        if !Arc::ptr_eq(&self.engine_owner, &group.owner) {
            return Err(ManifestError::Conflict);
        }
        let marker = group
            .checkpoint_manifest()
            .map_err(|_| ManifestError::Invalid("closed engine"))?
            .ok_or(ManifestError::Invalid("checkpoint not published"))?;
        let images = self.retention.checkpoint(group, &marker)?;
        Ok(Self {
            marker,
            images,
            base: None,
            ..self.clone()
        })
    }

    pub(super) fn checkpoint_from_store<S>(
        group: &crate::raft::cache::GroupLog<S>,
        store: &ManifestPageStore,
    ) -> Result<Self, ManifestError> {
        store.require_live()?;
        let marker = group
            .checkpoint_manifest()
            .map_err(|_| ManifestError::Invalid("closed engine"))?
            .ok_or(ManifestError::Invalid("checkpoint not published"))?;
        let images = store.retention.checkpoint(group, &marker)?;
        Ok(Self {
            marker,
            images,
            engine_owner: group.owner.clone(),
            base: None,
            recovery_admission: None,
            page_owner: store.owner.clone(),
            retention: store.retention.clone(),
            barriers: RootBarriers::default(),
        })
    }

    pub(crate) fn reserved_bytes(&self) -> usize {
        self.images.reserved_bytes()
    }

    pub(crate) fn begin_publication<S>(
        &self,
        group: &crate::raft::cache::GroupLog<S>,
        previous: Option<&GroupManifest>,
        checkpoint: bool,
    ) -> Result<super::retention::PublicationPin, ManifestError> {
        self.retention.begin(group, self, previous, checkpoint)
    }

    pub(super) fn begin_genesis(
        &self,
        permit: &crate::raft::catalog::RecoverySeedPermit,
        closed: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<super::retention::PublicationPin, ManifestError> {
        self.retention.begin_genesis(permit, closed, self)
    }

    pub(super) fn begin_transfer_genesis(
        &self,
        permit: &crate::raft::catalog::TransferSeedPermit,
        closed: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<super::retention::PublicationPin, ManifestError> {
        self.retention.begin_transfer_genesis(permit, closed, self)
    }
}

pub(super) struct PreparedCellUpdate {
    pub(super) leaf: CellManifestLeaf,
    pub(super) expected: Option<CellVersion>,
    pub(super) image: CellImagePin,
}

impl ManifestTree {
    /// Advance one committed no-op or duplicate enrollment without changing any
    /// cell version. The owner must supply the actual next committed position;
    /// this preparation alone proves neither commitment nor serving authority.
    pub fn prepare_unchanged(
        &self,
        store: &ManifestPageStore,
        previous: &PreparedGroupManifest,
        position: LogPosition,
    ) -> Result<PreparedGroupManifest, ManifestError> {
        store.require_live()?;
        if previous.marker.route != self.route || !Arc::ptr_eq(&previous.page_owner, &store.owner) {
            return Err(ManifestError::Invalid("root/page owner"));
        }
        previous.marker.check_next(position)?;
        let mut prepared = previous.clone();
        prepared.base = Some(previous.marker.clone());
        prepared.marker.position = position;
        prepared.marker.check()?;
        Ok(prepared)
    }

    /// Full closure verification for bootstrap, recovery and checkpoint install.
    /// Ordinary cell mutations use `prepare_update` instead.
    /// The callback returns actual sealed images, never merely accepted markers.
    pub fn prepare_complete<S>(
        &self,
        group: &crate::raft::cache::GroupLog<S>,
        store: &mut ManifestPageStore,
        root: ManifestRoot,
        position: LogPosition,
        membership_revision: u64,
        mut image: impl FnMut(&CellManifestLeaf) -> Result<CellImagePin, ManifestError>,
    ) -> Result<PreparedGroupManifest, ManifestError>
    where
        for<'a> GroupHistory: From<&'a S>,
    {
        let mut marker = GroupManifest {
            route: self.route.clone(),
            position,
            membership_revision,
            root,
            recovery: None,
            seal: None,
            transfer: None,
            park: None,
        };
        // Reopening must retain the selected recovery lifecycle, rather than
        // silently turning a pending imported root into an ordinary active one.
        let mut lifecycle_selected = false;
        let mut matched = false;
        for selected in [group.group_manifest(), group.checkpoint_manifest()] {
            if let Some(selected) = selected.map_err(|_| ManifestError::Invalid("closed engine"))? {
                lifecycle_selected |= selected.recovery.is_some()
                    || selected.seal.is_some()
                    || selected.transfer.is_some()
                    || selected.park.is_some();
                if selected.route == marker.route
                    && selected.position == marker.position
                    && selected.membership_revision == marker.membership_revision
                    && selected.root == marker.root
                {
                    marker = selected;
                    matched = true;
                    break;
                }
            }
        }
        if lifecycle_selected && !matched {
            return Err(ManifestError::Invalid("complete lifecycle marker required"));
        }
        self.prepare_bound_complete(group, store, marker, &mut image)
    }

    pub(super) fn prepare_bound_complete<S>(
        &self,
        group: &crate::raft::cache::GroupLog<S>,
        store: &mut ManifestPageStore,
        marker: GroupManifest,
        image: &mut dyn FnMut(&CellManifestLeaf) -> Result<CellImagePin, ManifestError>,
    ) -> Result<PreparedGroupManifest, ManifestError>
    where
        for<'a> GroupHistory: From<&'a S>,
    {
        if marker.route != self.route {
            return Err(ManifestError::Conflict);
        }
        marker.check()?;
        group
            .cache_revision()
            .map_err(|_| ManifestError::Invalid("closed engine"))?;
        if !marker.matches_group(&group.identity().scope, group.birth_digest) {
            return Err(ManifestError::Invalid("root/engine identity"));
        }
        let prepared = self.prepare_physical(store, marker.clone(), group.owner.clone(), image)?;
        // Recover physical ownership only from the engine's selected marker.
        // A prospective checkpoint or mutation remains a preparation capability.
        if group
            .group_manifest()
            .map_err(|_| ManifestError::Invalid("closed engine"))?
            .as_ref()
            == Some(&marker)
        {
            store.retention.recover(group, &marker, &prepared.images)?;
        }
        if group
            .checkpoint_manifest()
            .map_err(|_| ManifestError::Invalid("closed engine"))?
            .as_ref()
            == Some(&marker)
        {
            store
                .retention
                .recover_checkpoint(group, &marker, &prepared.images)?;
        }
        Ok(prepared)
    }

    pub(super) fn prepare_archive_complete(
        &self,
        owner: &ArchiveManifestOwner,
        store: &mut ManifestPageStore,
        marker: GroupManifest,
        image: &mut dyn FnMut(&CellManifestLeaf) -> Result<CellImagePin, ManifestError>,
    ) -> Result<PreparedGroupManifest, ManifestError> {
        owner.require_live()?;
        if marker.route() != self.route() {
            return Err(ManifestError::Invalid("archive root route"));
        }
        self.prepare_physical(store, marker, owner.identity.clone(), image)
    }

    /// Called only with the catalog's process-local engine grant. No engine
    /// selection/retention is recovered before sync.
    pub(super) fn prepare_recovery_genesis(
        &self,
        permit: &crate::raft::catalog::RecoverySeedPermit,
        store: &mut ManifestPageStore,
        source: &PreparedGroupManifest,
    ) -> Result<PreparedGroupManifest, ManifestError> {
        if !source.marker.is_recovery_genesis()
            || source.marker.route != self.route
            || !Arc::ptr_eq(&source.page_owner, &store.owner)
            || source.marker != *permit.genesis()
        {
            return Err(ManifestError::Invalid("recovery genesis physical binding"));
        }
        self.prepare_imported_genesis(store, source, permit.owner())
    }

    pub(super) fn prepare_transfer_install(
        &self,
        permit: &crate::raft::catalog::TransferSeedPermit,
        store: &mut ManifestPageStore,
        source: &PreparedGroupManifest,
    ) -> Result<PreparedGroupManifest, ManifestError> {
        if !source.marker.is_transfer_genesis()
            || source.marker.route != self.route
            || !Arc::ptr_eq(&source.page_owner, &store.owner)
            || source.marker != permit.genesis
        {
            return Err(ManifestError::Invalid("transfer genesis physical binding"));
        }
        self.prepare_imported_genesis(store, source, &permit.owner)
    }

    fn prepare_imported_genesis(
        &self,
        store: &mut ManifestPageStore,
        source: &PreparedGroupManifest,
        owner: &Arc<()>,
    ) -> Result<PreparedGroupManifest, ManifestError> {
        self.prepare_physical(store, source.marker.clone(), owner.clone(), &mut |leaf| {
            source
                .pin_cell(&leaf.version.history.cell)
                .filter(|(selected, _)| *selected == leaf)
                .map(|(_, pin)| pin)
                .ok_or(ManifestError::Invalid("imported genesis closure"))
        })
    }

    fn prepare_physical(
        &self,
        store: &mut ManifestPageStore,
        marker: GroupManifest,
        owner: Arc<()>,
        image: &mut dyn FnMut(&CellManifestLeaf) -> Result<CellImagePin, ManifestError>,
    ) -> Result<PreparedGroupManifest, ManifestError> {
        marker.check()?;
        store.require_live()?;
        self.verify(store, marker.root(), marker.position(), |_| Ok(()))?;
        let pins = ManifestPins::complete(self, store, marker.root(), &mut |leaf| image(leaf))?;
        // Each complete pin rechecks its bytes and requires its pack's completed
        // file/directory barriers on this exact store owner before returning.
        Ok(PreparedGroupManifest {
            marker,
            images: pins,
            engine_owner: owner,
            base: None,
            recovery_admission: None,
            page_owner: store.owner.clone(),
            retention: store.retention.clone(),
            barriers: RootBarriers::default(),
        })
    }

    /// Prepare one cell mutation/enrollment at the next contiguous group index.
    /// The previous complete capability supplies unchanged physical image pins;
    /// only the changed image and O(log cells) page path need preparation. It
    /// may be chained for staging, but engine publication still checks order.
    pub fn prepare_update(
        &self,
        store: &mut ManifestPageStore,
        previous: &PreparedGroupManifest,
        leaf: CellManifestLeaf,
        expected: Option<&CellVersion>,
        image: CellImagePin,
    ) -> Result<PreparedGroupManifest, ManifestError> {
        self.check_update(store, previous, &leaf, &image)?;
        let root = self.update(store, previous.marker.root, leaf.clone(), expected)?;
        self.finish_update(store, previous, leaf, image, root)
    }

    fn check_update(
        &self,
        store: &ManifestPageStore,
        previous: &PreparedGroupManifest,
        leaf: &CellManifestLeaf,
        image: &CellImagePin,
    ) -> Result<(), ManifestError> {
        if previous.marker.route != self.route || !Arc::ptr_eq(&previous.page_owner, &store.owner) {
            return Err(ManifestError::Invalid("root/page owner"));
        }
        previous.marker.check_mutation(leaf)?;
        image.check(leaf, self.route.schema_digest)?;
        Ok(())
    }

    fn finish_update(
        &self,
        store: &ManifestPageStore,
        previous: &PreparedGroupManifest,
        leaf: CellManifestLeaf,
        image: CellImagePin,
        root: ManifestRoot,
    ) -> Result<PreparedGroupManifest, ManifestError> {
        let pins = previous.images.updated(self, store, root, &leaf, &image)?;
        let marker = previous.marker.after_mutation(leaf.last_mutation, root)?;
        Ok(PreparedGroupManifest {
            marker,
            images: pins,
            engine_owner: previous.engine_owner.clone(),
            base: Some(previous.marker.clone()),
            recovery_admission: previous.recovery_admission.clone(),
            page_owner: store.owner.clone(),
            retention: store.retention.clone(),
            barriers: previous.barriers.clone(),
        })
    }

    pub(super) fn prepare_pair(
        &self,
        store: &mut ManifestPageStore,
        previous: &PreparedGroupManifest,
        [first, second]: [PreparedCellUpdate; 2],
    ) -> Result<[PreparedGroupManifest; 2], ManifestError> {
        self.check_update(store, previous, &first.leaf, &first.image)?;
        if previous.marker.root.depth() > 14
            || first.leaf.version.history.cell == second.leaf.version.history.cell
            || first.leaf.last_mutation.index.get().checked_add(1)
                != Some(second.leaf.last_mutation.index.get())
            || second.leaf.last_mutation.term < first.leaf.last_mutation.term
        {
            return Err(ManifestError::Invalid("prepared pair prefix/bound"));
        }
        second.image.check(&second.leaf, self.route.schema_digest)?;
        let roots = store.with_directory_batch(|store| {
            let a = self.update_in_batch(
                store,
                previous.marker.root,
                first.leaf.clone(),
                first.expected.as_ref(),
            )?;
            let b =
                self.update_in_batch(store, a, second.leaf.clone(), second.expected.as_ref())?;
            Ok([a, b])
        })?;
        // No closure, page pin or selector can escape the common file and
        // directory barriers. Each result still has its exact individual base.
        let a = self.finish_update(store, previous, first.leaf, first.image, roots[0])?;
        self.check_update(store, &a, &second.leaf, &second.image)?;
        let b = self.finish_update(store, &a, second.leaf, second.image, roots[1])?;
        Ok([a, b])
    }
}

const ROOT_DOMAIN: &str = "cellule-group-root-1";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireRoot {
    domain: String,
    cluster: [u8; 16],
    namespace: [u8; 16],
    group: [u8; 16],
    incarnation: [u8; 16],
    lower: Bound,
    upper: Bound,
    route_epoch: u64,
    birth: [u8; 32],
    schema: [u8; 32],
    index: u64,
    term: u64,
    membership_revision: u64,
    #[serde(deserialize_with = "required_root")]
    root: Option<super::page_wire::PageRef>,
    #[serde(deserialize_with = "required_recovery")]
    recovery: Option<Box<super::recovery::RecoveryState>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seal: Option<Box<GroupSourceSeal>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transfer: Option<Box<GroupTransferOrigin>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    park: Option<Box<super::GroupParkCut>>,
}

fn required_recovery<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Option<Box<super::recovery::RecoveryState>>, D::Error> {
    Option::deserialize(decoder)
}

fn required_root<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Option<super::page_wire::PageRef>, D::Error> {
    Option::deserialize(decoder)
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "bound", content = "cell", deny_unknown_fields)]
pub(super) enum Bound {
    NegativeInfinity,
    Key(String),
    PositiveInfinity,
}

impl Bound {
    pub(super) fn encode(value: &CellBound) -> Self {
        match value {
            CellBound::NegativeInfinity => Self::NegativeInfinity,
            CellBound::Key(k) => Self::Key(k.cell().as_str().into()),
            CellBound::PositiveInfinity => Self::PositiveInfinity,
        }
    }

    pub(super) fn decode(self, namespace: NamespaceId) -> Result<CellBound, ManifestError> {
        Ok(match self {
            Self::NegativeInfinity => CellBound::NegativeInfinity,
            Self::PositiveInfinity => CellBound::PositiveInfinity,
            Self::Key(s) => CellBound::Key(cell_routing_key(
                namespace,
                &CellId::new(s).map_err(|_| ManifestError::Invalid("range ID"))?,
            )),
        })
    }
}

impl GroupManifest {
    /// Append the bytes that this marker's `Serialize` gives. Every log
    /// persist stores two of them.
    pub(in crate::raft) fn write_json(&self, json: &mut JsonWriter) -> serde_json::Result<()> {
        let route = &self.route;
        json.raw(r#"{"domain":"#)
            .value(ROOT_DOMAIN)?
            .raw(r#","cluster":"#)
            .bytes(&route.history.cluster.bytes())
            .raw(r#","namespace":"#)
            .bytes(&route.history.namespace.bytes())
            .raw(r#","group":"#)
            .bytes(&route.history.group.bytes())
            .raw(r#","incarnation":"#)
            .bytes(&route.history.incarnation.bytes())
            .raw(r#","lower":"#)
            .value(&Bound::encode(route.range.lower()))?
            .raw(r#","upper":"#)
            .value(&Bound::encode(route.range.upper()))?
            .raw(r#","route_epoch":"#)
            .value(&route.epoch.get())?
            .raw(r#","birth":"#)
            .bytes(&route.birth_digest)
            .raw(r#","schema":"#)
            .bytes(&route.schema_digest)
            .raw(r#","index":"#)
            .value(&self.position.index.get())?
            .raw(r#","term":"#)
            .value(&self.position.term.get())?
            .raw(r#","membership_revision":"#)
            .value(&self.membership_revision)?
            .raw(r#","root":"#);
        match &self.root.0 {
            Some(root) => super::page_wire::write_reference(json, root)?,
            None => {
                json.raw("null");
            }
        }
        json.raw(r#","recovery":"#).value(&self.recovery)?;
        if let Some(seal) = &self.seal {
            json.raw(r#","seal":"#).value(seal)?;
        }
        if let Some(transfer) = &self.transfer {
            json.raw(r#","transfer":"#).value(transfer)?;
        }
        if let Some(park) = &self.park {
            json.raw(r#","park":"#).value(park)?;
        }
        json.raw("}");
        Ok(())
    }
}

impl From<GroupManifest> for WireRoot {
    fn from(m: GroupManifest) -> Self {
        Self {
            domain: ROOT_DOMAIN.into(),
            cluster: m.route.history.cluster.bytes(),
            namespace: m.route.history.namespace.bytes(),
            group: m.route.history.group.bytes(),
            incarnation: m.route.history.incarnation.bytes(),
            lower: Bound::encode(m.route.range.lower()),
            upper: Bound::encode(m.route.range.upper()),
            route_epoch: m.route.epoch.get(),
            birth: m.route.birth_digest,
            schema: m.route.schema_digest,
            index: m.position.index.get(),
            term: m.position.term.get(),
            membership_revision: m.membership_revision,
            root: m.root.0,
            recovery: m.recovery,
            seal: m.seal,
            transfer: m.transfer,
            park: m.park,
        }
    }
}

impl TryFrom<WireRoot> for GroupManifest {
    type Error = ManifestError;

    fn try_from(w: WireRoot) -> Result<Self, Self::Error> {
        if w.domain != ROOT_DOMAIN {
            return Err(ManifestError::Invalid("root domain"));
        }
        let invalid = |_| ManifestError::Invalid("root identity");
        let namespace = NamespaceId::new(w.namespace).map_err(invalid)?;
        let result = Self {
            route: GroupRoute {
                history: GroupHistory {
                    cluster: ClusterId::new(w.cluster).map_err(invalid)?,
                    namespace,
                    group: GroupId::new(w.group).map_err(invalid)?,
                    incarnation: IncarnationId::new(w.incarnation).map_err(invalid)?,
                },
                range: CellRange::new(w.lower.decode(namespace)?, w.upper.decode(namespace)?)
                    .map_err(invalid)?,
                epoch: RouteEpoch::new(w.route_epoch).map_err(invalid)?,
                birth_digest: w.birth,
                schema_digest: w.schema,
            },
            position: LogPosition {
                index: LogIndex::new(w.index),
                term: Term::new(w.term),
            },
            membership_revision: w.membership_revision,
            root: ManifestRoot(w.root),
            recovery: w.recovery,
            seal: w.seal,
            transfer: w.transfer,
            park: w.park,
        };
        result.check()?;
        Ok(result)
    }
}
