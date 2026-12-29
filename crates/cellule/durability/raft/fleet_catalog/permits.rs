//! Opaque capabilities minted only from an admitted immutable catalog index.
//! A capability never replaces the group's current quorum or consumed sequence.
use super::*;
use crate::raft::member_state::{FleetGroupBinding, FleetMembershipPermit};
use cellule_logic::{
    cell_group::GroupHistory,
    consensus::{DiskLineage, MemberId, NodeId},
};

#[derive(Clone, Debug)]
pub struct FleetGroupAuthorization {
    binding: FleetGroupBinding,
    history: Box<super::histories::FleetHistory>,
    owner: super::super::catalog::ManagedBirthOwner,
}

pub(super) struct PinnedHistory {
    history: FleetHistory,
    digest: [u8; 32],
    owner: super::super::catalog::ManagedBirthOwner,
}

impl PinnedHistory {
    fn decode(catalog: &FleetCatalog, key: &str, bytes: &[u8]) -> Result<Self> {
        let history = FleetHistory::decode(bytes)?;
        let binding = history.binding();
        let scope = binding
            .scope()
            .map_err(|_| FleetCatalogError::Corrupt("history scope"))?;
        if binding
            .key()
            .map_err(|_| FleetCatalogError::Corrupt("history key"))?
            != key
            || catalog.binding(&scope)? != *binding
        {
            return Err(FleetCatalogError::Corrupt("history index binding"));
        }
        Ok(Self {
            history,
            digest: hash(bytes),
            owner: catalog.birth_owner()?,
        })
    }

    pub(super) fn history(&self) -> &FleetHistory {
        &self.history
    }

    pub(super) fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub(super) fn authorize(self, expected: FleetGroupBinding) -> Result<FleetGroupAuthorization> {
        if self.history.binding() != &expected || *self.history.state() != FleetHistoryState::Live {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(FleetGroupAuthorization {
            binding: expected,
            history: Box::new(self.history),
            owner: self.owner,
        })
    }
}

/// Rooted hints locate observations; only the separate authorization and
/// destination's actual quorum observation permit installing an advisory route.
pub(crate) struct RouterDiscovery {
    pub(crate) authorization: FleetGroupAuthorization,
    pub(crate) voters: Option<std::collections::BTreeMap<NodeId, MemberId>>,
}

pub(crate) struct RouterVoter {
    pub(crate) member: MemberId,
    pub(crate) node: NodeId,
    pub(crate) joined_disk: Option<DiskLineage>,
}

impl FleetGroupAuthorization {
    pub(super) fn authorized_history(&self) -> &FleetHistory {
        &self.history
    }

    pub(crate) fn matches_replica<S>(
        &self,
        replica: &cellule_logic::consensus::ReplicaIdentity<S>,
        membership: &crate::raft::member_state::GroupMembership,
    ) -> bool
    where
        for<'a> GroupHistory: From<&'a S>,
    {
        if !self.matches_scope(&replica.scope) || !membership.permits(replica) {
            return false;
        }
        match membership.joined(replica.member) {
            Ok(Some((joined, _))) => joined.node == replica.node && joined.disk == replica.disk,
            Ok(None) => self.initial_member_node(replica.member) == Some(replica.node),
            Err(_) => false,
        }
    }

    /// Resolve all current physical occupants from the immutable birth or the
    /// committed joining bindings. An advisory route may omit an isolated peer.
    pub(crate) fn placement_nodes(
        &self,
        observed: &crate::raft::cell_groups::CellGroupQuorumMembership,
    ) -> std::result::Result<Vec<NodeId>, crate::raft::storage::LogError> {
        let invalid =
            || crate::raft::storage::LogError::Invalid("group placement authority".into());
        if !self.matches_replica(observed.replica(), observed.membership())
            || self.history_digests()
                != (
                    observed.root().route().birth_digest,
                    observed.root().route().schema_digest,
                )
        {
            return Err(invalid());
        }
        crate::raft::member_state::members(observed.configuration())
            .into_iter()
            .map(|id| {
                let member = cellule_logic::consensus::MemberId::new(id).map_err(|_| invalid())?;
                if let Some((binding, _)) = observed.membership().joined(member)? {
                    return Ok(binding.node);
                }
                self.initial_member_node(member).ok_or_else(invalid)
            })
            .collect()
    }

    /// Resolve initial or joined voters from one authenticated quorum sample.
    /// A member number alone supplies no endpoint or boot authority.
    pub(crate) fn router_voters(
        &self,
        observed: &crate::raft::host::FleetMembershipObservation,
    ) -> Result<Vec<RouterVoter>> {
        if !self.matches_scope(&observed.replica().scope)
            || self.binding() != &observed.status().binding
            || self.history_digests() != (observed.birth_digest(), observed.schema_digest())
        {
            return Err(FleetCatalogError::Conflict);
        }
        let conf = observed.configuration();
        let members = conf
            .voters()
            .iter()
            .chain(conf.outgoing_voters())
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        members
            .into_iter()
            .map(|member| {
                if let Some((joined, _)) = observed
                    .joined_member(member)
                    .map_err(|_| FleetCatalogError::Invalid("router member binding"))?
                {
                    return Ok(RouterVoter {
                        member,
                        node: joined.node,
                        joined_disk: Some(joined.disk),
                    });
                }
                let node = self
                    .initial_member_node(member)
                    .ok_or(FleetCatalogError::Conflict)?;
                Ok(RouterVoter {
                    member,
                    node,
                    joined_disk: None,
                })
            })
            .collect()
    }

    fn initial_member_node(&self, member: MemberId) -> Option<NodeId> {
        self.history
            .voters
            .iter()
            .chain(&self.history.learners)
            .find(|initial| initial.member == member.get())
            .and_then(|initial| NodeId::new(initial.node).ok())
    }

    pub(crate) fn history_digests(&self) -> ([u8; 32], [u8; 32]) {
        (self.history.birth_digest(), self.history.schema_digest())
    }

    pub(crate) fn allows_managed_genesis(&self) -> bool {
        self.history.allows_managed_genesis()
    }

    pub(crate) fn check_birth(
        &self,
        directory: &crate::raft::cell_groups::RangeDirectory,
        birth: &crate::raft::cell_groups::CellGroupBirth,
    ) -> bool {
        self.history.check_birth(directory, birth)
            && directory
                .namespace()
                .config()
                .managed_fleet
                .as_ref()
                .is_none_or(|owner| owner == &self.owner)
    }

    pub(crate) fn binding(&self) -> &FleetGroupBinding {
        &self.binding
    }

    pub(crate) fn matches_scope<S>(&self, scope: &S) -> bool
    where
        for<'a> GroupHistory: From<&'a S>,
    {
        self.binding.matches_scope(scope)
    }
}

#[derive(Clone, Debug)]
pub struct FleetPermitAuthorization {
    permit: FleetMembershipPermit,
    minimum_trust_revision: u64,
    // Low-level unmanaged permits have no physical reservation. Such a
    // capability cannot authorize managed placement or excluded-slot creation.
    target: Option<crate::raft::fleet_stop::BootBinding>,
}

impl FleetPermitAuthorization {
    pub(super) fn admitted(
        permit: FleetMembershipPermit,
        minimum_trust_revision: u64,
        target: Option<crate::raft::fleet_stop::BootBinding>,
    ) -> Self {
        Self {
            permit,
            minimum_trust_revision,
            target,
        }
    }

    pub(crate) fn target_boot(&self) -> Option<&crate::raft::fleet_stop::BootBinding> {
        self.target.as_ref()
    }

    pub(crate) fn minimum_trust_revision(&self) -> u64 {
        self.minimum_trust_revision
    }

    pub(crate) fn permit(&self) -> &FleetMembershipPermit {
        &self.permit
    }

    pub(crate) fn matches_scope<S>(&self, scope: &S) -> bool
    where
        for<'a> GroupHistory: From<&'a S>,
    {
        self.permit.binding().matches_scope(scope)
    }
}

impl FleetCatalog {
    /// Resolve an enrollment capability from this adapter's rooted history
    /// snapshot. A saved snapshot is not a lease; group state owns fencing.
    pub async fn authorize_group(
        &self,
        snapshot: &FleetSnapshot,
        scope: &GroupHistory,
        timeout: Duration,
    ) -> Result<FleetGroupAuthorization> {
        self.check_snapshot(snapshot)?;
        let expected = self.binding(scope)?;
        let key = expected
            .key()
            .map_err(|_| FleetCatalogError::Invalid("group binding"))?;
        self.run(timeout, self.authorize_live_group(snapshot, expected, &key))
            .await
    }

    pub(super) async fn authorize_live_group(
        &self,
        snapshot: &FleetSnapshot,
        expected: FleetGroupBinding,
        key: &str,
    ) -> Result<FleetGroupAuthorization> {
        let bytes = self
            .inner
            .lookup(snapshot.head.tables[FleetTable::Histories.slot()], key)
            .await?
            .ok_or(FleetCatalogError::Conflict)?;
        PinnedHistory::decode(self, key, &bytes)?.authorize(expected)
    }

    /// Only the catalog can construct these rows. A decoded receipt or an
    /// arbitrary history supplied by a caller cannot mint a capability.
    pub(super) async fn pinned_histories(
        &self,
        snapshot: &FleetSnapshot,
        keys: &[&str],
    ) -> Result<Vec<PinnedHistory>> {
        self.check_snapshot(snapshot)?;
        let values = self
            .inner
            .lookup_many(snapshot.head.tables[FleetTable::Histories.slot()], keys)
            .await?;
        if values.len() != keys.len() {
            return Err(FleetCatalogError::InventoryIncomplete);
        }
        keys.iter()
            .zip(values)
            .map(|(key, row)| {
                let bytes = row.ok_or(FleetCatalogError::InventoryIncomplete)?;
                PinnedHistory::decode(self, key, &bytes)
            })
            .collect()
    }

    pub(super) async fn authorize_router_history(
        &self,
        snapshot: &FleetSnapshot,
        expected: FleetGroupBinding,
        key: &str,
        directory: &crate::raft::cell_groups::RangeDirectory,
        birth: &crate::raft::cell_groups::CellGroupBirth,
    ) -> Result<FleetGroupAuthorization> {
        let bytes = self
            .inner
            .lookup(snapshot.head.tables[FleetTable::Histories.slot()], key)
            .await?
            .ok_or(FleetCatalogError::Conflict)?;
        let history = super::histories::FleetHistory::decode(&bytes)?;
        if history.binding() != &expected || !history.check_birth(directory, birth) {
            return Err(FleetCatalogError::Conflict);
        }
        match history.state() {
            FleetHistoryState::Live => (),
            FleetHistoryState::Reserved => {
                // Publication can make a child serve before retirement promotes
                // its Fleet history. This capability only discovers that exact
                // published child; it grants no enrollment, votes or writes.
                // The destination still needs activation and fresh quorum.
                let operation = cellule_logic::consensus::ProposalId::new(history.operation)
                    .map_err(|_| FleetCatalogError::Corrupt("router transition operation"))?;
                let observed = self
                    .observe_managed_transition_at(snapshot, directory, operation)
                    .await?
                    .ok_or(FleetCatalogError::Conflict)?;
                let transition = &observed.transition;
                use crate::raft::cell_groups::TransitionPhase;
                if !observed.fleet_slot_held
                    || !transition.journal.as_ref().is_some_and(|journal| {
                        matches!(
                            journal.phase(),
                            TransitionPhase::Published
                                | TransitionPhase::Active
                                | TransitionPhase::Retired
                        )
                    })
                    || !directory
                        .transition_routes(&transition.plan)
                        .map_err(super::histories::catalog_error)?
                        .1
                        .iter()
                        .any(|route| route == birth.route())
                {
                    return Err(FleetCatalogError::Conflict);
                }
            }
            FleetHistoryState::Retired { .. } | FleetHistoryState::Cancelled { .. } => {
                return Err(FleetCatalogError::Conflict);
            }
        }
        Ok(FleetGroupAuthorization {
            binding: expected,
            history: Box::new(history),
            owner: self.birth_owner()?,
        })
    }

    pub(super) async fn authorize_router_discovery(
        &self,
        snapshot: &FleetSnapshot,
        expected: FleetGroupBinding,
        key: &str,
        directory: &crate::raft::cell_groups::RangeDirectory,
        birth: &crate::raft::cell_groups::CellGroupBirth,
    ) -> Result<RouterDiscovery> {
        let authorization = self
            .authorize_router_history(snapshot, expected, key, directory, birth)
            .await?;
        let voters = self
            .router_voter_hints(snapshot, &authorization.history)
            .await?;
        Ok(RouterDiscovery {
            authorization,
            voters,
        })
    }

    /// Resolve the exact rooted admission for a registered history. Replaying
    /// this capability after cancellation is refused by its committed sequence.
    pub async fn authorize_membership(
        &self,
        snapshot: &FleetSnapshot,
        scope: &GroupHistory,
        timeout: Duration,
    ) -> Result<FleetPermitAuthorization> {
        self.check_snapshot(snapshot)?;
        let expected = self.binding(scope)?;
        let key = expected
            .key()
            .map_err(|_| FleetCatalogError::Invalid("group binding"))?;
        self.run(timeout, async {
            let group = self
                .inner
                .lookup(snapshot.head.tables[FleetTable::Histories.slot()], &key)
                .await?
                .ok_or(FleetCatalogError::Conflict)?;
            let history = super::histories::FleetHistory::decode(&group)?;
            if history.binding() != &expected || *history.state() != FleetHistoryState::Live {
                return Err(FleetCatalogError::Conflict);
            }
            let bytes = self
                .inner
                .lookup(snapshot.head.tables[FleetTable::Admissions.slot()], &key)
                .await?
                .ok_or(FleetCatalogError::Conflict)?;
            let permit = FleetMembershipPermit::decode(&bytes)
                .map_err(|_| FleetCatalogError::Corrupt("membership permit"))?;
            if permit.binding() != &expected {
                return Err(FleetCatalogError::Conflict);
            }
            self.resource_permit_authorization(snapshot, permit).await
        })
        .await
    }

    pub(super) fn binding<S>(&self, scope: &S) -> Result<FleetGroupBinding>
    where
        for<'a> GroupHistory: From<&'a S>,
    {
        let scope = GroupHistory::from(scope);
        if scope.cluster.bytes() != self.inner.cluster {
            return Err(FleetCatalogError::Conflict);
        }
        FleetGroupBinding::new(
            IncarnationId::new(self.inner.incarnation)
                .map_err(|_| FleetCatalogError::Corrupt("fleet incarnation"))?,
            &scope,
            self.birth_owner()?.catalog,
        )
        .map_err(|_| FleetCatalogError::Invalid("group scope"))
    }

    /// Exact catalog-scoped descriptor. The value itself grants no authority.
    pub fn group_binding(&self, scope: &GroupHistory) -> Result<FleetGroupBinding> {
        self.binding(scope)
    }
}
