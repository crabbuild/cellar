// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Irreversible fencing, complete fresh genesis, publication and activation.
//! Archive data and catalog observations never grant quorum or serving authority.
//! Rare catalog operations own boxed futures so composing them cannot inflate
//! a controller polling frame with multiple complete recovery state machines.
mod activation;
mod bootstrap;
mod publication;
mod request;
mod seed;
use super::*;
use crate::raft::{
    catalog::DisasterFenceAuthority,
    cell_groups::{
        CellGroupArchiveBindingError, CellGroupArchiveCheckpointReceiver, CellGroupArchiveCoverage,
        CellGroupArchiveError, CellGroupArchiveExecution, CellGroupArchivePool,
        CellGroupArchiveTailPool,
    },
};
pub use activation::{CellGroupRecoveryActivationAck, CellGroupRecoveryActivationPermit};
pub(in crate::raft::catalog::range_directory) use bootstrap::RecoveryStartup;
pub(in crate::raft::catalog::range_directory) use publication::RecoveryPublication;
pub use request::{CellGroupDisasterFenceRequest, CellGroupRecoveryRequest};
pub(crate) use seed::RecoverySeedPermit;
mod managed_bootstrap;
mod managed_completion;
pub(super) use managed_bootstrap::ManagedRecoveryStartup;
mod managed_publication;
pub(in crate::raft::catalog::range_directory) use managed_publication::ManagedRecoveryPublication;
pub(crate) use managed_publication::ManagedRecoveryPublicationInput;
mod managed_seed;
pub use managed_seed::{ManagedRecoverySeedQuorum, ManagedRecoveryVoterSeed};
use serde::{Deserialize, Serialize};

#[derive(Debug)]
pub enum CellGroupRecoveryError {
    Catalog(CatalogError),
    Archive(CellGroupArchiveError),
}

impl std::fmt::Display for CellGroupRecoveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cell group recovery: {self:?}")
    }
}

impl std::error::Error for CellGroupRecoveryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Catalog(error) => error,
            Self::Archive(error) => error,
        })
    }
}

impl From<CatalogError> for CellGroupRecoveryError {
    fn from(error: CatalogError) -> Self {
        Self::Catalog(error)
    }
}

impl From<CellGroupArchiveError> for CellGroupRecoveryError {
    fn from(error: CellGroupArchiveError) -> Self {
        Self::Archive(error)
    }
}

impl From<CellGroupArchiveBindingError> for CellGroupRecoveryError {
    fn from(error: CellGroupArchiveBindingError) -> Self {
        match error {
            CellGroupArchiveBindingError::Catalog(error) => Self::Catalog(error),
            CellGroupArchiveBindingError::Archive(error) => Self::Archive(error),
        }
    }
}

/// A topology-head CAS closes old startup and all competing topology mutations
/// atomically. It never stands in for stopping a running deployment.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::raft::catalog::range_directory) struct RecoveryLock {
    request: [u8; 32],
    base: [u8; 32],
    source: wire::Route,
    phase: RecoveryPhase,
    /// The sealed, unpublished split an unmanaged recovery supersedes.
    transition: Option<LockedTransition>,
}

/// An unmanaged recovery of a split's only parent owns that transition while
/// the lock exists: the transition cannot advance, and neither the parent nor
/// any child can start.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LockedTransition {
    operation: [u8; 16],
    plan: [u8; 32],
    /// Every parent and child history, sorted.
    groups: Vec<([u8; 16], [u8; 16])>,
}

/// The rooted Fleet owner of one managed recovery lock. An interrupted split
/// or merge recovers its connected transition component. A stable selection
/// recovers groups that no transition owns, under the Fleet `Recovery` slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) enum ManagedRecoveryOwner {
    /// The admitted transition operation and its directory plan digest.
    Transition { operation: [u8; 16], plan: [u8; 32] },
    /// The recovery operation and the digest of its rooted Fleet admission.
    Stable {
        operation: [u8; 16],
        admission: [u8; 32],
    },
}

impl ManagedRecoveryOwner {
    /// The operation that owns the directory lock: the interrupted transition,
    /// or the stable recovery itself.
    pub(crate) fn operation(&self) -> [u8; 16] {
        match self {
            Self::Transition { operation, .. } | Self::Stable { operation, .. } => *operation,
        }
    }

    pub(crate) fn transition(&self) -> Option<([u8; 16], [u8; 32])> {
        match *self {
            Self::Transition { operation, plan } => Some((operation, plan)),
            Self::Stable { .. } => None,
        }
    }

    pub(crate) fn is_valid(&self) -> bool {
        match self {
            Self::Transition { operation, plan } => *operation != [0; 16] && *plan != [0; 32],
            Self::Stable {
                operation,
                admission,
            } => *operation != [0; 16] && *admission != [0; 32],
        }
    }

    /// A transition lock covers parents and children (at least three ranges).
    /// A stable selection covers one or more current ranges. Publication adds
    /// one replacement per selected source.
    fn group_limits(&self, published: bool) -> std::ops::RangeInclusive<usize> {
        match (self, published) {
            (Self::Transition { .. }, false) => 3..=65,
            (Self::Transition { .. }, true) => 4..=129,
            (Self::Stable { .. }, false) => 1..=64,
            (Self::Stable { .. }, true) => 2..=128,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum RecoveryPhase {
    Source,
    ManagedSource {
        owner: ManagedRecoveryOwner,
        groups: Vec<([u8; 16], [u8; 16])>,
    },
    ManagedPublished {
        owner: ManagedRecoveryOwner,
        groups: Vec<([u8; 16], [u8; 16])>,
        replacement: [u8; 32],
        seeds: [u8; 32],
        publication: [u8; 32],
    },
    Published {
        publication: [u8; 32],
        manifest: [u8; 32],
    },
}

impl RecoveryLock {
    pub(in crate::raft::catalog::range_directory) fn managed(
        directory: &RangeDirectory,
        request: [u8; 32],
        basis: &crate::raft::fleet_catalog::ManagedRecoveryIntentBasis,
        source: &GroupRoute,
        routes: impl Iterator<Item = GroupHistory>,
    ) -> Result<Self, CatalogError> {
        let mut groups: Vec<_> = routes
            .map(|history| (history.group.bytes(), history.incarnation.bytes()))
            .collect();
        groups.sort_unstable();
        let lock = Self {
            request,
            base: basis.directory_root,
            source: wire::Route::encode(source, directory)?,
            phase: RecoveryPhase::ManagedSource {
                owner: basis.owner,
                groups,
            },
            transition: None,
        };
        lock.check(directory)?;
        Ok(lock)
    }

    fn managed_owner(&self) -> Option<&ManagedRecoveryOwner> {
        match &self.phase {
            RecoveryPhase::ManagedSource { owner, .. }
            | RecoveryPhase::ManagedPublished { owner, .. } => Some(owner),
            _ => None,
        }
    }

    /// True only for the managed recovery of this exact interrupted transition.
    /// A stable recovery never owns a transition.
    pub(in crate::raft::catalog::range_directory) fn owns_transition(
        &self,
        operation: ProposalId,
    ) -> bool {
        self.managed_owner()
            .and_then(ManagedRecoveryOwner::transition)
            .is_some_and(|(transition, _)| transition == operation.bytes())
            || self
                .transition
                .as_ref()
                .is_some_and(|locked| locked.operation == operation.bytes())
    }

    /// True when this managed lock belongs to the owner operation: the
    /// interrupted transition, or the stable recovery operation.
    pub(in crate::raft::catalog::range_directory) fn owned_by(
        &self,
        operation: ProposalId,
    ) -> bool {
        self.managed_owner()
            .is_some_and(|owner| owner.operation() == operation.bytes())
    }

    pub(in crate::raft::catalog::range_directory) fn blocks_startup(
        &self,
        directory: &RangeDirectory,
        route: &GroupRoute,
    ) -> Result<bool, CatalogError> {
        let source = self.source_route(directory)?;
        Ok(match &self.phase {
            RecoveryPhase::ManagedSource { groups, .. }
            | RecoveryPhase::ManagedPublished { groups, .. } => {
                route.history.cluster == source.history.cluster
                    && route.history.namespace == source.history.namespace
                    && groups
                        .binary_search(&(
                            route.history.group.bytes(),
                            route.history.incarnation.bytes(),
                        ))
                        .is_ok()
            }
            _ => {
                source == *route
                    || self.transition.as_ref().is_some_and(|locked| {
                        route.history.cluster == source.history.cluster
                            && route.history.namespace == source.history.namespace
                            && locked
                                .groups
                                .binary_search(&(
                                    route.history.group.bytes(),
                                    route.history.incarnation.bytes(),
                                ))
                                .is_ok()
                    })
            }
        })
    }

    pub(in crate::raft::catalog::range_directory) fn blocks_application_route(
        &self,
        directory: &RangeDirectory,
        route: &GroupRoute,
    ) -> Result<bool, CatalogError> {
        Ok(matches!(self.phase, RecoveryPhase::ManagedPublished { .. })
            && self.blocks_startup(directory, route)?)
    }

    pub(super) fn check(&self, directory: &RangeDirectory) -> Result<(), CatalogError> {
        if self.request == [0; 32] || self.base == [0; 32] {
            return Err(CatalogError::Corrupt("group recovery lock"));
        }
        if let RecoveryPhase::Published {
            publication,
            manifest,
        } = self.phase
        {
            if publication == [0; 32] || manifest == [0; 32] {
                return Err(CatalogError::Corrupt("published recovery lock"));
            }
        }
        let source = self.source_route(directory)?;
        let managed = match &self.phase {
            RecoveryPhase::ManagedSource { owner, groups } => {
                Some((owner, groups, owner.group_limits(false)))
            }
            RecoveryPhase::ManagedPublished {
                owner,
                groups,
                replacement,
                seeds,
                publication,
            } => {
                if [*replacement, *seeds, *publication].contains(&[0; 32]) {
                    return Err(CatalogError::Corrupt("managed recovery publication"));
                }
                Some((owner, groups, owner.group_limits(true)))
            }
            _ => None,
        };
        if let Some(locked) = &self.transition {
            if managed.is_some()
                || locked.operation == [0; 16]
                || locked.plan == [0; 32]
                || !(3..=65).contains(&locked.groups.len())
                || locked.groups.windows(2).any(|pair| pair[0] >= pair[1])
                || locked
                    .groups
                    .binary_search(&(
                        source.history.group.bytes(),
                        source.history.incarnation.bytes(),
                    ))
                    .is_err()
            {
                return Err(CatalogError::Corrupt("transition recovery lock"));
            }
        }
        if let Some((owner, groups, limits)) = managed {
            if !owner.is_valid()
                || !limits.contains(&groups.len())
                || groups
                    .iter()
                    .any(|(group, incarnation)| *group == [0; 16] || *incarnation == [0; 16])
                || groups.windows(2).any(|pair| pair[0] >= pair[1])
                || groups
                    .binary_search(&(
                        source.history.group.bytes(),
                        source.history.incarnation.bytes(),
                    ))
                    .is_err()
            {
                return Err(CatalogError::Corrupt("managed recovery lock"));
            }
        }
        Ok(())
    }

    pub(in crate::raft::catalog::range_directory) fn source_route(
        &self,
        directory: &RangeDirectory,
    ) -> Result<GroupRoute, CatalogError> {
        self.source.decode(directory)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Complete {
    request: [u8; 32],
    evidence: Vec<u8>,
}

/// A complete selected archive and independently verified permanent fence.
/// Retain its dedicated remote hold until recovery and entered work finish.
/// This deliberately cannot be supplied to ordinary bootstrap or live apply.
/// Clones share the same admitted cut when preparing multiple destinations.
#[derive(Clone)]
pub struct FencedCellGroupRecovery {
    request: Arc<CellGroupRecoveryRequest>,
    coverage: CellGroupArchiveCoverage,
}

impl FencedCellGroupRecovery {
    pub fn request(&self) -> &CellGroupRecoveryRequest {
        &self.request
    }

    pub fn coverage(&self) -> &CellGroupArchiveCoverage {
        &self.coverage
    }
}

impl RangeDirectory {
    fn recovery_key(&self, request: &CellGroupRecoveryRequest, suffix: &str) -> Path {
        self.key(&format!(
            "recovery/{}/{suffix}",
            hex::encode(request.digest())
        ))
    }

    async fn recovery_source(
        &self,
        request: &CellGroupRecoveryRequest,
    ) -> Result<CellGroupBirth, CatalogError> {
        let (view, _) = self.current().await?;
        self.check_recovery_view(&view, request)?;
        if Index::new(self)
            .lookup(
                view.head.operations,
                &hex::encode(request.operation().bytes()),
            )
            .await?
            .is_some()
        {
            return Err(CatalogError::Conflict(
                "group recovery operation already published",
            ));
        }
        self.selected_route_in(&view, request.source().route())
            .await?;
        self.verify_birth_reservation(request.source().route())
            .await?;
        let bytes = self
            .namespace
            .inner
            .read_versioned_bounded(&self.group_birth_key(request.source().route()), wire::LIMIT)
            .await?
            .ok_or(CatalogError::Corrupt("missing recovery source birth"))?
            .0;
        if bytes != request.source().encode() {
            return Err(CatalogError::Corrupt("recovery source birth binding"));
        }
        Ok(CellGroupBirth {
            request: Arc::new(request.source().clone()),
            owner: self.namespace.inner.owner.clone(),
        })
    }

    /// The transition binding a lock for this request carries.
    fn locked_transition(
        &self,
        request: &CellGroupRecoveryRequest,
    ) -> Result<Option<LockedTransition>, CatalogError> {
        let Some(plan) = request.transition() else {
            return Ok(None);
        };
        let (parents, children) = self.transition_routes(plan)?;
        let mut groups: Vec<_> = parents
            .iter()
            .chain(&children)
            .map(|route| {
                (
                    route.history.group.bytes(),
                    route.history.incarnation.bytes(),
                )
            })
            .collect();
        groups.sort_unstable();
        Ok(Some(LockedTransition {
            operation: plan.operation().bytes(),
            plan: plan.digest(),
            groups,
        }))
    }

    fn check_recovery_view(
        &self,
        view: &DirectoryView,
        request: &CellGroupRecoveryRequest,
    ) -> Result<(), CatalogError> {
        match &view.head.recovery {
            Some(lock)
                if lock.phase == RecoveryPhase::Source
                    && lock.request == request.digest()
                    && Some(lock.base) == request.mutation().request.expected
                    && lock.source_route(self)? == *request.source().route()
                    && lock.transition == self.locked_transition(request)? =>
            {
                Ok(())
            }
            Some(_) => Err(CatalogError::Conflict(
                "different group recovery owns topology",
            )),
            None if Some(view.digest) == request.mutation().request.expected => Ok(()),
            None => Err(CatalogError::Conflict("stale group recovery topology")),
        }
    }

    async fn lock_recovery(&self, request: &CellGroupRecoveryRequest) -> Result<(), CatalogError> {
        self.bounded(async {
            let (mut view, version) = self.current().await?;
            match request.transition() {
                // A static recovery never competes with an owning transition.
                None if self.transition_active(&view.head).await?.is_some() => {
                    return Err(CatalogError::Fenced);
                }
                None => {}
                Some(plan) if view.head.recovery.is_none() => {
                    self.check_unpublished_transition_recovery(&view.head, plan)
                        .await?;
                }
                Some(_) => {}
            }
            self.check_recovery_view(&view, request)?;
            if view.head.recovery.is_some() {
                return Ok(());
            }
            self.selected_route_in(&view, request.source().route())
                .await?;
            view.head.recovery = Some(Box::new(RecoveryLock {
                request: request.digest(),
                base: view.digest,
                source: wire::Route::encode(request.source().route(), self)?,
                phase: RecoveryPhase::Source,
                transition: self.locked_transition(request)?,
            }));
            let bytes = record::encode(wire::HEAD, &view.head, wire::LIMIT)?;
            // A lost response can follow a committed CAS. Observe the exact
            // lock; never issue another request or rebase onto a newer head.
            let _ = self
                .namespace
                .inner
                .store
                .put_opts(
                    &self.key("head"),
                    bytes.into(),
                    PutOptions::from(PutMode::Update(version)),
                )
                .await;
            let (after, _) = self
                .current()
                .await
                .map_err(|_| CatalogError::Unconfirmed)?;
            self.check_recovery_view(&after, request)?;
            if after.head.recovery.is_none() {
                return Err(CatalogError::Unconfirmed);
            }
            Ok(())
        })
        .await
    }

    /// A static recovery refuses while any transition owns the topology. A
    /// transition recovery requires its own sealed, unpublished split. Its
    /// existing lock lets an exact retry resume.
    async fn check_recovery_transition(
        &self,
        request: &CellGroupRecoveryRequest,
    ) -> Result<(), CatalogError> {
        let (view, _) = self.current().await?;
        if view
            .head
            .recovery
            .as_deref()
            .is_some_and(|lock| lock.request == request.digest())
        {
            return Ok(());
        }
        match request.transition() {
            None if self.transition_active(&view.head).await?.is_some() => {
                Err(CatalogError::Fenced)
            }
            None => Ok(()),
            Some(plan) => {
                self.check_unpublished_transition_recovery(&view.head, plan)
                    .await
            }
        }
    }

    /// Fresh replacement members exclude every child's reserved members and
    /// nodes, as they already exclude the parent's.
    async fn check_transition_recovery_target(
        &self,
        request: &CellGroupRecoveryRequest,
    ) -> Result<(), CatalogError> {
        let Some(plan) = request.transition() else {
            return Ok(());
        };
        let (_, children) = self.transition_routes(plan)?;
        for child in &children {
            let (birth, _) = self.birth_reservation(child).await?;
            for member in request
                .replacement()
                .voters()
                .iter()
                .chain(request.replacement().learners())
            {
                if birth
                    .voters()
                    .iter()
                    .chain(birth.learners())
                    .any(|old| old.node == member.node || old.member == member.member)
                {
                    return Err(CatalogError::Conflict(
                        "reused transition child member or node",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Verify the exact held closure, serialize recovery with fleet import and
    /// topology, then permanently fence every possible old writer. Persist
    /// `request.encode()` before calling. A failed/unknown outcome is resumable
    /// ONLY with those bytes; there is no abort or unfence operation.
    ///
    /// The authority must use external deployment/launch inventory, including
    /// later joins, removed hosts, routers and effects; independently verify
    /// evidence bound to the request digest and exclude every replacement node
    /// from the old lineage. A marker or caller assertion cannot satisfy it.
    /// This static unmanaged boundary does not publish a replacement or seed a
    /// Raft engine. Fresh genesis, restored histories and quorum remain required.
    pub async fn fence_group_recovery(
        &self,
        domain: &impl CellGroupArchiveExecution,
        archives: &CellGroupArchivePool,
        tails: &CellGroupArchiveTailPool,
        request: &CellGroupRecoveryRequest,
        receiver: CellGroupArchiveCheckpointReceiver,
        authority: &dyn DisasterFenceAuthority<CellGroupDisasterFenceRequest>,
    ) -> Result<FencedCellGroupRecovery, CellGroupRecoveryError> {
        domain
            .run(async {
                let request = self.decode_group_recovery(request.encode())?;
                let birth = self.bounded(self.recovery_source(&request)).await?;
                // Refuse an owning transition before claiming the namespace or
                // reserving the replacement. The lock CAS checks it again.
                self.bounded(self.check_recovery_transition(&request))
                    .await?;
                let registry = self.open_recovery_archive(domain, archives, &birth).await?;
                // No inventory claim, topology lock or infrastructure action until
                // every cell/base/control dependency has been physically verified.
                let coverage = registry
                    .verify_hold(domain, request.hold(), tails, receiver)
                    .await?;
                coverage
                    .recovery()
                    .check_disaster_target(request.replacement())?;
                self.bounded(self.check_transition_recovery_target(&request))
                    .await?;
                self.namespace.claim_disaster_namespace().await?;
                self.reserve_recovery_birth(&request).await?;
                self.bounded(async {
                    let observed = self
                        .namespace
                        .inner
                        .create_and_observe_bounded(
                            &self.recovery_key(&request, "intent"),
                            request.encode(),
                            wire::LIMIT,
                        )
                        .await?;
                    if observed != request.encode() {
                        return Err(CatalogError::Conflict("group recovery intent"));
                    }
                    Ok(())
                })
                .await?;
                self.lock_recovery(&request).await?;
                let fence = CellGroupDisasterFenceRequest::new(request);
                let complete_key = self.recovery_key(fence.recovery(), "fence");
                let existing = self
                    .bounded(async {
                        Ok(self
                            .namespace
                            .inner
                            .read_versioned_bounded(&complete_key, wire::LIMIT)
                            .await?
                            .map(|v| v.0))
                    })
                    .await?;
                let bytes = if let Some(bytes) = existing {
                    bytes
                } else {
                    let evidence = authority
                        .fence(&fence)
                        .await
                        .map_err(|e| CatalogError::Fence(e.to_string()))?;
                    check_evidence(&evidence)?;
                    authority
                        .verify(&fence, &evidence)
                        .await
                        .map_err(|e| CatalogError::Fence(e.to_string()))?;
                    let bytes = record::encode(
                        wire::GROUP_FENCE,
                        &Complete {
                            request: fence.digest(),
                            evidence,
                        },
                        wire::LIMIT,
                    )?;
                    self.bounded(self.namespace.inner.create_and_observe_bounded(
                        &complete_key,
                        &bytes,
                        wire::LIMIT,
                    ))
                    .await?
                };
                // Concurrent controllers may return different valid evidence. Verify
                // the winning durable receipt independently, including on reopen.
                let complete: Complete = record::decode(wire::GROUP_FENCE, &bytes, wire::LIMIT)?;
                if complete.request != fence.digest() {
                    return Err(CatalogError::Corrupt("group fence request binding").into());
                }
                check_evidence(&complete.evidence)?;
                authority
                    .verify(&fence, &complete.evidence)
                    .await
                    .map_err(|e| CatalogError::Fence(e.to_string()))?;
                self.bounded(self.recovery_source(fence.recovery())).await?;
                Ok(FencedCellGroupRecovery {
                    request: Arc::new(fence.into_recovery()),
                    coverage,
                })
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }
}

fn check_evidence(evidence: &[u8]) -> Result<(), CatalogError> {
    if evidence.is_empty() || evidence.len() > 4096 {
        return Err(CatalogError::Invalid("group fence evidence length"));
    }
    Ok(())
}
