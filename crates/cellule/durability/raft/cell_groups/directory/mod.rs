// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Range discovery and conditional topology metadata. Neither a route nor a
//! directory publication grants Raft, transfer, birth or serving authority.

use super::{CatalogError, NamespaceCatalog};
use crate::application::consensus::cell_routing_key;
use crate::raft::{catalog_wire as record, coordination_index::Index};
use cellule_logic::{
    cell_group::*,
    consensus::{GroupId, IncarnationId, NamespaceId, ProposalId},
};
use object_store::{path::Path, PutMode, PutOptions, UpdateVersion};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

mod archive;
pub use archive::{CellGroupArchiveBindingError, PreparedCellGroupArchiveBinding};
mod birth;
mod bootstrap;
mod import;
pub use import::CellGroupBirthDisposition;
mod initial;
mod inventory;
pub use inventory::{CellGroupDirectoryCursor, CellGroupDirectoryPage};
mod recovery;
pub use recovery::{
    CellGroupDisasterFenceRequest, CellGroupRecoveryActivationAck,
    CellGroupRecoveryActivationPermit, CellGroupRecoveryError, CellGroupRecoveryRequest,
    FencedCellGroupRecovery, ManagedRecoverySeedQuorum, ManagedRecoveryVoterSeed,
};
pub(crate) use recovery::{
    ManagedRecoveryOwner, ManagedRecoveryPublicationInput, RecoverySeedPermit,
};
mod route_cache;
mod routing;
mod routing_proof;
pub use route_cache::CellRouteCacheUsage;
pub(crate) use route_cache::RouteCache;
mod store;
mod transition;
pub(crate) use transition::ManagedTransitionRecoverySelection;
mod transition_acquires;
mod transition_activation;
pub use transition_activation::{
    CellGroupTransferActivationAck, CellGroupTransferActivationPermit,
};
mod transition_archive;
mod transition_baseline;
pub use transition_archive::CellGroupTransferArchive;
mod transition_child_archive;
mod transition_child_quorum;
pub use transition::{CellGroupSealPermit, TransitionJournal, TransitionPhase};
mod transition_source_slots;
mod transition_sources;
pub use transition_sources::{CellGroupTransitionSource, VerifiedCellGroupTransitionSources};
mod transition_install;
pub(crate) use transition_install::TransferSeedPermit;
pub use transition_install::{InstalledTransferVoter, TransferInstallQuorum};
mod transition_preparation;
mod transition_retirement;
pub use transition_preparation::{
    CellGroupTransitionPreparationInputs, PreparedManagedCellGroupTransition,
};
pub use transition_retirement::{CellGroupSourceRetirementAck, CellGroupSourceRetirementPermit};
mod tree;
mod wire;

pub(crate) use birth::CheckedBirth;
pub use birth::{CellGroupBirth, CellGroupBirthRequest, CellGroupBirthSpec};
pub use bootstrap::CellGroupBootstrapPermit;
pub use routing::{
    CellRouteAttempt, CellRouteOperation, CellRouteRequest, CellRoutingError, CellRoutingFailure,
    CellRoutingLimits, CellRoutingSession, ResolvedCellRoute,
};

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryLimits {
    pub max_groups: u32,
    pub max_mutations: u64,
    pub max_cached_pages: usize,
    pub max_cache_bytes: usize,
    pub operation_timeout_ms: u64,
}

impl Default for DirectoryLimits {
    fn default() -> Self {
        Self {
            max_groups: 1_000_000,
            max_mutations: 1_000_000,
            max_cached_pages: 64,
            max_cache_bytes: 4 * 1024 * 1024,
            operation_timeout_ms: 5000,
        }
    }
}

#[derive(Clone)]
pub struct RangeDirectory {
    namespace: NamespaceCatalog,
    limits: DirectoryLimits,
    cache: Arc<Mutex<store::Cache>>,
}

impl RangeDirectory {
    /// Namespace identity for the owning fleet's rooted declarations. This
    /// exposes metadata inside the host, never an application-cell birth API.
    pub(crate) fn namespace(&self) -> &NamespaceCatalog {
        &self.namespace
    }
}

/// A pinned catalog observation, not authority or an automatic freshness claim.
#[derive(Clone)]
pub struct DirectoryView {
    head: wire::Head,
    digest: [u8; 32],
    owner: Arc<()>,
}

impl DirectoryView {
    pub fn revision(&self) -> u64 {
        self.head.revision
    }

    pub fn groups(&self) -> u32 {
        self.head.tree.as_ref().map_or(0, |tree| tree.groups)
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

/// Persist these canonical bytes before issuing a topology mutation. Resuming
/// decodes the same expected root and operation, rather than rebasing a retry.
pub struct DirectoryMutation {
    /// Every parent and child, including an initial map's continuation pages.
    request: wire::Request,
    bytes: Vec<u8>,
    digest: [u8; 32],
    operation: ProposalId,
}

impl DirectoryMutation {
    /// The request record, followed by an initial map's continuation pages.
    /// Each record is self-delimiting and bounded; together they are the intent.
    pub fn encode(&self) -> &[u8] {
        &self.bytes
    }

    /// Digest of the request record, which commits to every continuation page.
    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub(crate) fn expected_directory_digest(&self) -> Option<[u8; 32]> {
        self.request.expected
    }

    pub fn operation(&self) -> ProposalId {
        self.operation
    }
}

/// Exact historical catalog decision. A later directory head may supersede its
/// ranges; destination admission still needs the replicated transition protocol.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryPublication {
    operation: ProposalId,
    revision: u64,
    tree: Option<[u8; 32]>,
    journal: [u8; 32],
    transfer_archive: Option<[u8; 32]>,
}

enum PublicationAuthority<'a> {
    Ordinary,
    Recovery(&'a recovery::RecoveryPublication),
    ManagedRecovery(&'a recovery::ManagedRecoveryPublication<'a>),
    Transfer([u8; 32]),
}

impl DirectoryPublication {
    pub fn operation(&self) -> ProposalId {
        self.operation
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// None confirms a standby genesis with no selected ranges. It grants no
    /// cell route, birth, membership, capacity or serving authority.
    pub fn tree_digest(&self) -> Option<[u8; 32]> {
        self.tree
    }

    pub fn journal_digest(&self) -> [u8; 32] {
        self.journal
    }

    pub fn transfer_archive(&self) -> Option<[u8; 32]> {
        self.transfer_archive
    }
}

impl RangeDirectory {
    pub(crate) fn cache_capacity_bytes(&self) -> usize {
        self.limits.max_cache_bytes
    }

    /// Immutable namespace properties for binding schema and image resources.
    /// This does not refresh routing metadata or grant member admission.
    pub fn namespace_config(&self) -> &crate::raft::catalog::NamespaceConfig {
        self.namespace.config()
    }

    pub fn new(namespace: NamespaceCatalog, limits: DirectoryLimits) -> Result<Self, CatalogError> {
        namespace.require_mode(cellule_logic::NamespaceMode::Raft)?;
        if !(1..=1_000_000).contains(&limits.max_groups)
            || !(1..=1_000_000).contains(&limits.max_mutations)
            || limits.max_cached_pages > 1024
            || limits.max_cache_bytes > 64 * 1024 * 1024
            || (limits.max_cached_pages == 0) != (limits.max_cache_bytes == 0)
            || !(1..=60_000).contains(&limits.operation_timeout_ms)
        {
            return Err(CatalogError::Limit);
        }
        Ok(Self {
            namespace,
            limits,
            cache: Arc::new(Mutex::new(store::Cache::default())),
        })
    }

    fn check_view(&self, view: &DirectoryView) -> Result<(), CatalogError> {
        if !Arc::ptr_eq(&view.owner, &self.namespace.inner.owner)
            || view.head.namespace != self.namespace.root_digest
        {
            return Err(CatalogError::Conflict("foreign directory view"));
        }
        Ok(())
    }

    /// A replacement changes at most one page of parents and one of children.
    /// An initial map (no parents) selects up to the directory's group bound.
    fn check_route_counts(&self, parents: usize, children: usize) -> Result<(), CatalogError> {
        let limit = if parents == 0 {
            usize::try_from(self.limits.max_groups).map_err(|_| CatalogError::Limit)?
        } else {
            wire::PAGE_ROUTES
        };
        if parents > wire::PAGE_ROUTES || children > limit {
            return Err(CatalogError::Limit);
        }
        Ok(())
    }

    fn request(
        &self,
        operation: ProposalId,
        expected: Option<[u8; 32]>,
        parents: &[GroupRoute],
        children: &[GroupRoute],
    ) -> Result<DirectoryMutation, CatalogError> {
        self.check_route_counts(parents.len(), children.len())?;
        let request = wire::Request {
            namespace: self.namespace.root_digest,
            operation: operation.bytes(),
            expected,
            parents: parents
                .iter()
                .map(|r| wire::Route::encode(r, self))
                .collect::<Result<_, _>>()?,
            children: children
                .iter()
                .map(|r| wire::Route::encode(r, self))
                .collect::<Result<_, _>>()?,
            next: None,
        };
        self.decode_mutation(&self.encode_request(request)?)
    }

    pub fn prepare_initialization(
        &self,
        operation: ProposalId,
        ranges: &[GroupRoute],
    ) -> Result<DirectoryMutation, CatalogError> {
        if ranges.is_empty() {
            return Err(CatalogError::Invalid("empty initial range set"));
        }
        self.request(operation, None, &[], ranges)
    }

    /// Explicitly initialize a new namespace before any range is selected.
    /// Publish and retain this exact intent like any other topology mutation.
    /// Inventory can then prove zero groups without treating absence as empty.
    pub fn prepare_standby_initialization(
        &self,
        operation: ProposalId,
    ) -> Result<DirectoryMutation, CatalogError> {
        self.request(operation, None, &[], &[])
    }

    /// Select the first complete range map from an exact standby observation.
    /// Every child still needs its permanent birth reservation before publication.
    /// A concurrent initializer loses this CAS; retry the original intent after
    /// an uncertain response rather than rebasing onto a later observation.
    pub fn prepare_initialization_at(
        &self,
        standby: &DirectoryView,
        operation: ProposalId,
        ranges: &[GroupRoute],
    ) -> Result<DirectoryMutation, CatalogError> {
        self.check_view(standby)?;
        if standby.head.tree.is_some() || ranges.is_empty() {
            return Err(CatalogError::Conflict("not a standby directory"));
        }
        self.request(operation, Some(standby.digest), &[], ranges)
    }

    pub(crate) fn prepare_managed_first_group(
        &self,
        standby: [u8; 32],
        operation: ProposalId,
        route: &GroupRoute,
    ) -> Result<DirectoryMutation, CatalogError> {
        if self.namespace.config().managed_fleet.is_none() || standby == [0; 32] {
            return Err(CatalogError::Invalid("managed standby identity"));
        }
        self.request(operation, Some(standby), &[], std::slice::from_ref(route))
    }

    /// Accept the original empty root or the exact operation's durable receipt.
    pub(crate) async fn check_managed_first_group(
        &self,
        mutation: &DirectoryMutation,
    ) -> Result<(), CatalogError> {
        self.check_request(&mutation.request)?;
        self.bounded(self.first_group_publication(mutation)).await?;
        Ok(())
    }

    async fn first_group_publication(
        &self,
        mutation: &DirectoryMutation,
    ) -> Result<Option<DirectoryPublication>, CatalogError> {
        let (view, _) = self.current().await?;
        if view.head.revision == 1
            && view.head.tree.is_none()
            && mutation.request.expected == Some(view.digest)
        {
            return Ok(None);
        }
        self.confirmed(&view.head, mutation)
            .await?
            .map(Some)
            .ok_or(CatalogError::Conflict("managed first group standby"))
    }

    /// Resolve cancellation at the immutable birth decision before selecting the
    /// range. A Live decision alone cannot admit a member. A losing range CAS
    /// leaves the exact birth inventoried, without granting serving authority.
    pub(crate) async fn publish_managed_first_group(
        &self,
        mutation: &DirectoryMutation,
        authorization: &crate::raft::fleet_catalog::FleetBirthAuthorization,
    ) -> Result<(), CatalogError> {
        self.check_request(&mutation.request)?;
        authorization.check_namespace(&self.namespace)?;
        self.bounded(async {
            let request = &mutation.request;
            let [child] = request.children.as_slice() else {
                return Err(CatalogError::Invalid("managed first group range"));
            };
            if self.namespace.cell_group_owner().await?.as_ref() != Some(authorization.owner())
                || request.expected.is_none()
                || !request.parents.is_empty()
                || child.decode(self)? != *authorization.route()
            {
                return Err(CatalogError::ManagedAdmissionRequired);
            }
            let proposal = authorization.proposal();
            let birth = if self.first_group_publication(mutation).await?.is_some() {
                match self.group_birth_disposition(&proposal).await? {
                    Some(CellGroupBirthDisposition::Live(birth)) => birth,
                    _ => return Err(CatalogError::Corrupt("missing published first group birth")),
                }
            } else {
                let birth = self.decide_live_birth(&proposal).await?;
                self.publish_inner(mutation, PublicationAuthority::Ordinary)
                    .await?;
                birth
            };
            self.require_current_group_birth(&birth).await
        })
        .await
    }

    /// Prepare metadata for one exact contiguous replacement. The topology
    /// owner must separately obtain seal/install/archive/activation proofs before
    /// using this publication; this staging API does not perform a transfer.
    pub fn prepare_replacement(
        &self,
        view: &DirectoryView,
        operation: ProposalId,
        parents: &[GroupRoute],
        children: &[GroupRoute],
    ) -> Result<DirectoryMutation, CatalogError> {
        self.check_view(view)?;
        self.request(operation, Some(view.digest), parents, children)
    }

    /// Prepare a split of one selected range into adjacent fresh child routes.
    /// Bounds are whole cell keys. The ordered children must cover the exact
    /// parent range and share its successor epoch.
    pub fn prepare_split(
        &self,
        view: &DirectoryView,
        operation: ProposalId,
        parent: &GroupRoute,
        children: &[GroupRoute],
    ) -> Result<DirectoryMutation, CatalogError> {
        let plan =
            self.prepare_replacement(view, operation, std::slice::from_ref(parent), children)?;
        self.check_transition_plan(&plan)?;
        Ok(plan)
    }

    /// Prepare a merge of adjacent selected ranges into one fresh child route.
    /// The child covers their exact union at the highest parent epoch plus one.
    pub fn prepare_merge(
        &self,
        view: &DirectoryView,
        operation: ProposalId,
        parents: &[GroupRoute],
        child: &GroupRoute,
    ) -> Result<DirectoryMutation, CatalogError> {
        let plan =
            self.prepare_replacement(view, operation, parents, std::slice::from_ref(child))?;
        self.check_transition_plan(&plan)?;
        Ok(plan)
    }

    pub fn decode_mutation(&self, bytes: &[u8]) -> Result<DirectoryMutation, CatalogError> {
        let (request, digest) = self.decode_request(bytes)?;
        self.check_request(&request)?;
        let operation = ProposalId::new(request.operation)
            .map_err(|_| CatalogError::Invalid("directory operation"))?;
        Ok(DirectoryMutation {
            request,
            operation,
            digest,
            bytes: bytes.to_vec(),
        })
    }

    fn union(&self, routes: &[wire::Route]) -> Result<CellRange, CatalogError> {
        let first = routes
            .first()
            .ok_or(CatalogError::Invalid("empty range set"))?
            .decode(self)?;
        let mut range = first.range;
        let mut ids = BTreeSet::from([first.history.group]);
        for route in &routes[1..] {
            let route = route.decode(self)?;
            if !ids.insert(route.history.group) {
                return Err(CatalogError::Conflict("duplicate range group"));
            }
            range = range
                .merge(&route.range)
                .map_err(|_| CatalogError::Conflict("overlap or gap in range set"))?;
        }
        Ok(range)
    }

    fn check_request(&self, request: &wire::Request) -> Result<(), CatalogError> {
        if request.namespace != self.namespace.root_digest {
            return Err(CatalogError::Conflict("directory namespace"));
        }
        if request.children.is_empty() {
            return if request.expected.is_none()
                && request.parents.is_empty()
                && request.next.is_none()
            {
                Ok(())
            } else {
                Err(CatalogError::Invalid("empty replacement range set"))
            };
        }
        self.check_route_counts(request.parents.len(), request.children.len())?;
        if request.next.is_some()
            && (!request.parents.is_empty() || request.children.len() <= wire::PAGE_ROUTES)
        {
            return Err(CatalogError::Invalid("directory request continuation"));
        }
        let children = self.union(&request.children)?;
        let epoch = if request.parents.is_empty() {
            if children != CellRange::all() {
                return Err(CatalogError::Invalid("initial range coverage"));
            }
            1
        } else {
            if request.expected.is_none() {
                return Err(CatalogError::Invalid("initial parent ranges"));
            }
            if self.union(&request.parents)? != children {
                return Err(CatalogError::Conflict("changed range union"));
            }
            request
                .parents
                .iter()
                .map(|r| r.epoch)
                .max()
                .ok_or(CatalogError::Invalid("parent ranges"))?
                .checked_add(1)
                .ok_or(CatalogError::Limit)?
        };
        if request.children.iter().any(|r| r.epoch != epoch) {
            return Err(CatalogError::Conflict("range epoch successor"));
        }
        Ok(())
    }

    fn check_head(&self, head: &wire::Head) -> Result<(), CatalogError> {
        if head.namespace != self.namespace.root_digest
            || head.revision == 0
            || head.revision > self.limits.max_mutations
            || head.genesis == [0; 32]
            || head.journal == [0; 32]
            || head.operations.is_none()
        {
            return Err(CatalogError::Corrupt("directory head"));
        }
        if head.import.is_some_and(|id| ProposalId::new(id).is_err())
            || (head.import.is_some() && head.recovery.is_some())
        {
            return Err(CatalogError::Corrupt("directory import fence"));
        }
        if let Some(recovery) = &head.recovery {
            recovery.check(self)?;
        }
        match &head.tree {
            Some(tree) if head.groups.is_some() => tree.require_complete(self),
            None if head.groups.is_none()
                && ((head.revision == 1 && head.import.is_none())
                    || (head.revision > 1 && head.import.is_some()))
                && head.recovery.is_none() =>
            {
                Ok(())
            }
            _ => Err(CatalogError::Corrupt("directory range state")),
        }
    }

    async fn head(&self) -> Result<Option<(DirectoryView, UpdateVersion)>, CatalogError> {
        self.namespace
            .inner
            .read_versioned_bounded(&self.key("head"), wire::LIMIT)
            .await?
            .map(|(bytes, version)| {
                let head: wire::Head = record::decode(wire::HEAD, &bytes, wire::LIMIT)?;
                self.check_head(&head)?;
                if !version.e_tag.as_ref().is_some_and(|s| !s.is_empty())
                    && !version.version.as_ref().is_some_and(|s| !s.is_empty())
                {
                    return Err(CatalogError::Corrupt("directory CAS token"));
                }
                Ok((
                    DirectoryView {
                        head,
                        digest: record::digest(&bytes),
                        owner: self.namespace.inner.owner.clone(),
                    },
                    version,
                ))
            })
            .transpose()
    }

    async fn current(&self) -> Result<(DirectoryView, UpdateVersion), CatalogError> {
        let (view, version, _) = self.current_with_journal().await?;
        Ok((view, version))
    }

    async fn current_with_journal(
        &self,
    ) -> Result<(DirectoryView, UpdateVersion, wire::Journal), CatalogError> {
        let pin: wire::Pin = record::decode(
            wire::PIN,
            &self
                .read("pin")
                .await?
                .ok_or(CatalogError::Corrupt("missing directory pin"))?,
            wire::LIMIT,
        )?;
        let (view, version) = self
            .head()
            .await?
            .ok_or(CatalogError::Corrupt("missing directory head"))?;
        if pin.namespace != self.namespace.root_digest || pin.genesis != view.head.genesis {
            return Err(CatalogError::Corrupt("directory genesis pin"));
        }
        let journal = self.journal(view.head.journal).await?;
        if journal.revision != view.head.revision
            || journal.tree != view.head.tree
            || (journal.revision == 1 && view.head.genesis != view.head.journal)
            || Index::new(self)
                .lookup(view.head.operations, &hex::encode(journal.operation))
                .await?
                != Some(view.head.journal.to_vec())
        {
            return Err(CatalogError::Corrupt("directory head/journal disagreement"));
        }
        self.check_confirmed_transfer(&view.head, &journal, view.head.journal)
            .await?;
        Ok((view, version, journal))
    }

    /// The latest journal, operation index and transfer proof were checked
    /// together against this head. Only older operations need a second lookup.
    async fn current_publication(
        &self,
        mutation: &DirectoryMutation,
    ) -> Result<(DirectoryView, Option<DirectoryPublication>), CatalogError> {
        let (view, _, journal) = self.current_with_journal().await?;
        let publication = if journal.operation == mutation.request.operation {
            Some(Self::receipt(mutation, &journal, view.head.journal)?)
        } else {
            self.confirmed(&view.head, mutation).await?
        };
        Ok((view, publication))
    }

    fn bounded<T>(
        &self,
        work: impl std::future::Future<Output = Result<T, CatalogError>>,
    ) -> impl std::future::Future<Output = Result<T, CatalogError>> {
        let duration = Duration::from_millis(self.limits.operation_timeout_ms);
        // Bootstrap revalidation nests catalog operations during attachment.
        // Box before constructing the timeout future so each wrapper retains
        // only a pointer instead of copying the complete nested operation.
        let work = Box::pin(work);
        async move {
            crate::asyncrt::timeout(duration, work)
                .await
                .map_err(|_| CatalogError::Unconfirmed)?
        }
    }

    pub async fn observe(&self) -> Result<DirectoryView, CatalogError> {
        self.bounded(async { Ok(self.current().await?.0) }).await
    }

    /// Looks up only an immutable tree path. No head refresh, namespace listing
    /// or object-store call is required when that path is already cached.
    pub async fn lookup(
        &self,
        view: &DirectoryView,
        cell: &CellId,
    ) -> Result<GroupRoute, CatalogError> {
        self.check_view(view)?;
        let tree = view
            .head
            .tree
            .as_ref()
            .ok_or(CatalogError::Conflict("directory has no selected ranges"))?;
        self.bounded(self.lookup_tree(tree, cell)).await
    }

    async fn confirmed(
        &self,
        head: &wire::Head,
        mutation: &DirectoryMutation,
    ) -> Result<Option<DirectoryPublication>, CatalogError> {
        let key = hex::encode(mutation.request.operation);
        let Some(value) = Index::new(self).lookup(head.operations, &key).await? else {
            return Ok(None);
        };
        let id: [u8; 32] = value
            .try_into()
            .map_err(|_| CatalogError::Corrupt("directory journal pointer"))?;
        let journal = self.journal(id).await?;
        if journal.operation != mutation.request.operation || journal.revision > head.revision {
            return Err(CatalogError::Corrupt("directory journal identity"));
        }
        let receipt = Self::receipt(mutation, &journal, id)?;
        self.check_confirmed_transfer(head, &journal, id).await?;
        Ok(Some(receipt))
    }

    fn receipt(
        mutation: &DirectoryMutation,
        journal: &wire::Journal,
        id: [u8; 32],
    ) -> Result<DirectoryPublication, CatalogError> {
        if journal.request != mutation.digest {
            return Err(CatalogError::Conflict("directory operation reused"));
        }
        Ok(DirectoryPublication {
            operation: mutation.operation,
            revision: journal.revision,
            tree: journal.tree.as_ref().map(|tree| tree.digest),
            journal: id,
            transfer_archive: journal.transfer_archive,
        })
    }

    async fn journal(&self, id: [u8; 32]) -> Result<wire::Journal, CatalogError> {
        let bytes = self
            .read(&format!("journal/{}", hex::encode(id)))
            .await?
            .ok_or(CatalogError::Corrupt("missing directory journal"))?;
        if record::digest(&bytes) != id {
            return Err(CatalogError::Corrupt("directory journal hash"));
        }
        let journal: wire::Journal = record::decode(wire::JOURNAL, &bytes, wire::LIMIT)?;
        if let Some(tree) = &journal.tree {
            tree.require_complete(self)?;
        }
        if journal.namespace != self.namespace.root_digest
            || journal.revision == 0
            || journal.revision > self.limits.max_mutations
            || ProposalId::new(journal.operation).is_err()
            || journal.previous.is_none() != (journal.revision == 1)
            || journal.transfer_archive == Some([0; 32])
            || (journal.revision == 1 && journal.transfer_archive.is_some())
        {
            return Err(CatalogError::Corrupt("directory journal identity"));
        }
        Ok(journal)
    }

    /// `None` is an observation, never permission to replace the operation ID
    /// of a potentially submitted mutation. Re-submit the identical bytes.
    pub async fn publication(
        &self,
        mutation: &DirectoryMutation,
    ) -> Result<Option<DirectoryPublication>, CatalogError> {
        self.check_request(&mutation.request)?;
        self.bounded(async { Ok(self.current_publication(mutation).await?.1) })
            .await
    }

    pub async fn publish(
        &self,
        mutation: &DirectoryMutation,
    ) -> Result<DirectoryPublication, CatalogError> {
        self.check_request(&mutation.request)?;
        self.bounded(self.publish_inner(mutation, PublicationAuthority::Ordinary))
            .await
    }

    async fn publish_inner(
        &self,
        mutation: &DirectoryMutation,
        authority: PublicationAuthority<'_>,
    ) -> Result<DirectoryPublication, CatalogError> {
        let request = &mutation.request;
        let (recovery, transfer_archive, managed_recovery) = match authority {
            PublicationAuthority::Ordinary => (None, None, None),
            PublicationAuthority::Recovery(recovery) => (Some(recovery), None, None),
            PublicationAuthority::Transfer(archive) => (None, Some(archive), None),
            PublicationAuthority::ManagedRecovery(recovery) => (None, None, Some(recovery)),
        };
        let mut transition = None;
        let current = if request.expected.is_some() {
            Some(self.current().await?)
        } else {
            if self.read("pin").await?.is_some() {
                return self
                    .current_publication(mutation)
                    .await?
                    .1
                    .ok_or(CatalogError::Conflict("directory already initialized"));
            }
            let head = self.head().await?;
            if head.as_ref().is_some_and(|(v, _)| v.head.revision != 1) {
                return Err(CatalogError::Corrupt("missing active directory pin"));
            }
            head
        };
        if let Some((view, _)) = &current {
            if view.head.import.is_some() {
                return Err(CatalogError::BirthsFrozen);
            }
            if let Some(publication) = self.confirmed(&view.head, mutation).await? {
                if request.expected.is_some() {
                    if transfer_archive.is_some()
                        && publication.transfer_archive() != transfer_archive
                    {
                        return Err(CatalogError::Fenced);
                    }
                    if let Some(recovery) = managed_recovery {
                        recovery.check_selected(self, view, &publication).await?;
                    }
                    return Ok(publication);
                }
                // An interrupted genesis resumes only its identical first head.
            }
            if let Some(archive) = transfer_archive {
                transition = Some(
                    self.check_transfer_publication(view, mutation, archive)
                        .await?,
                );
            } else if let Some(recovery) = managed_recovery {
                recovery.check(view, mutation)?;
                if self
                    .transition_record(&view.head, mutation.operation)
                    .await?
                    .is_some()
                {
                    return Err(CatalogError::Conflict("transition operation reused"));
                }
            } else {
                // A sealed-split recovery replaces the parent while its lock
                // owns that transition. No other publication may then proceed.
                let active = self.transition_active(&view.head).await?;
                if active.is_some()
                    && !recovery.is_some_and(|recovery| recovery.owns_transition(active))
                {
                    return Err(CatalogError::Fenced);
                }
                if self
                    .transition_record(&view.head, mutation.operation)
                    .await?
                    .is_some()
                {
                    return Err(CatalogError::Conflict("transition operation reused"));
                }
                if let Some(recovery) = recovery {
                    recovery.check(self, view, mutation)?;
                } else {
                    if view.head.recovery.is_some() {
                        return Err(CatalogError::Fenced);
                    }
                    if request
                        .expected
                        .is_some_and(|expected| expected != view.digest)
                    {
                        return Err(CatalogError::Conflict("stale directory root"));
                    }
                }
            }
        }
        let base = if request.expected.is_some() {
            current.as_ref().map(|(v, _)| &v.head)
        } else {
            None
        };
        if request.expected.is_some()
            && request.parents.is_empty()
            && base.is_none_or(|head| head.tree.is_some())
        {
            return Err(CatalogError::Conflict("directory already has ranges"));
        }
        let revision = base
            .map_or(Some(1), |h| h.revision.checked_add(1))
            .ok_or(CatalogError::Limit)?;
        if revision > self.limits.max_mutations {
            return Err(CatalogError::Limit);
        }
        let (tree, groups) = if request.parents.is_empty() {
            if recovery.is_some() || managed_recovery.is_some() || transition.is_some() {
                // Recovery and transfer publications replace selected ranges.
                return Err(CatalogError::Fenced);
            }
            self.select_initial_map(base, &request.children).await?
        } else {
            let mut tree = base.and_then(|h| h.tree.clone());
            // A route can be lazy, but its exact cell-independent birth and global
            // group identity must be reserved before it can enter the directory.
            for child in &request.children {
                let route = child.decode(self)?;
                if let Some(recovery) = recovery {
                    recovery.check_child(&route)?;
                } else if let Some(recovery) = managed_recovery {
                    recovery.check_child(self, &route).await?;
                } else {
                    let birth = self.require_ordinary_birth_reservation(&route).await?;
                    if transition.is_some() {
                        self.decide_live_birth(&birth).await?;
                    }
                }
            }
            for parent in &request.parents {
                tree = self.remove(tree, parent.clone(), 0).await?;
            }
            let mut groups = base.and_then(|h| h.groups);
            for child in &request.children {
                let key = hex::encode(child.group);
                if Index::new(self).lookup(groups, &key).await?.is_some() {
                    return Err(CatalogError::Conflict("group identity already assigned"));
                }
                groups = Index::new(self)
                    .update(groups, &key, Some(child.incarnation.to_vec()), 0)
                    .await?;
                tree = Some(self.insert(tree, child.clone(), 0).await?);
            }
            (tree, groups)
        };
        if let Some(tree) = &tree {
            tree.require_complete(self)?;
        } else if revision != 1 || request.expected.is_some() {
            return Err(CatalogError::Invalid("empty directory replacement"));
        }
        let journal = wire::Journal {
            namespace: self.namespace.root_digest,
            operation: request.operation,
            request: mutation.digest,
            revision,
            previous: base.map(|h| h.journal),
            transfer_archive,
            tree: tree.clone(),
        };
        // The journal already commits this digest. Retain its exact bounded
        // intent so caches can verify the complete changed interval without
        // inventing a second topology authority or scanning the full history.
        self.retain_request(mutation).await?;
        let bytes = record::encode(wire::JOURNAL, &journal, wire::LIMIT)?;
        let id = record::digest(&bytes);
        self.immutable("journal", id, &bytes).await?;
        let mut operations = Index::new(self)
            .update(
                base.and_then(|h| h.operations),
                &hex::encode(request.operation),
                Some(id.to_vec()),
                0,
            )
            .await?;
        if let Some(transition) = transition {
            operations = self
                .root_transfer_publication(operations, mutation, transition, id)
                .await?;
        }
        let head = wire::Head {
            namespace: self.namespace.root_digest,
            genesis: base.map_or(id, |h| h.genesis),
            revision,
            tree,
            operations,
            groups,
            journal: id,
            recovery: match managed_recovery {
                Some(grant) => Some(
                    grant.published_lock(&current.as_ref().ok_or(CatalogError::Fenced)?.0, id)?,
                ),
                None => recovery
                    .map(|grant| {
                        grant.published_lock(&current.as_ref().ok_or(CatalogError::Fenced)?.0, id)
                    })
                    .transpose()?,
            },
            import: None,
        };
        self.check_head(&head)?;
        let bytes = record::encode(wire::HEAD, &head, wire::LIMIT)?;
        if request.expected.is_none() {
            // Unlike an immutable page, this object may advance after Create
            // succeeds and before its read-back. Confirm via its pinned journal.
            let _ = self
                .namespace
                .inner
                .store
                .put_opts(
                    &self.key("head"),
                    bytes.into(),
                    PutOptions::from(PutMode::Create),
                )
                .await;
            let (observed, _) = self
                .head()
                .await
                .map_err(after_submission)?
                .ok_or(CatalogError::Unconfirmed)?;
            if observed.head != head {
                if observed.head.genesis != head.genesis {
                    return Err(CatalogError::Conflict("directory genesis winner"));
                }
                return self
                    .current_publication(mutation)
                    .await
                    .map_err(after_submission)?
                    .1
                    .ok_or(CatalogError::Corrupt("missing genesis operation"));
            }
            let pin = record::encode(
                wire::PIN,
                &wire::Pin {
                    namespace: head.namespace,
                    genesis: head.genesis,
                },
                wire::LIMIT,
            )?;
            if self
                .namespace
                .inner
                .create_and_observe_bounded(&self.key("pin"), &pin, wire::LIMIT)
                .await
                .map_err(after_submission)?
                != pin
            {
                return Err(CatalogError::Corrupt("directory pin collision"));
            }
        } else {
            let (_, version) = current.ok_or(CatalogError::Conflict("missing directory base"))?;
            // A transport error can follow a committed CAS. Reconcile by the
            // root-selected operation index, including after subsequent writes.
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
        }
        let (after, publication) = self
            .current_publication(mutation)
            .await
            .map_err(after_submission)?;
        match publication {
            Some(publication)
                if transfer_archive.is_none()
                    || publication.transfer_archive() == transfer_archive =>
            {
                if let Some(recovery) = managed_recovery {
                    recovery
                        .check_selected(self, &after, &publication)
                        .await
                        .map_err(after_submission)?;
                }
                Ok(publication)
            }
            Some(_) => Err(CatalogError::Fenced),
            None if transfer_archive.is_none()
                && request.expected.is_some_and(|base| base != after.digest) =>
            {
                Err(CatalogError::Conflict("directory CAS lost"))
            }
            None => Err(CatalogError::Unconfirmed),
        }
    }
}

/// A failed read after a conditional write leaves its outcome unknown. Keep
/// definitive integrity failures and conflicting operation identities visible.
fn after_submission(error: CatalogError) -> CatalogError {
    match error {
        CatalogError::Storage(_) => CatalogError::Unconfirmed,
        other => other,
    }
}
