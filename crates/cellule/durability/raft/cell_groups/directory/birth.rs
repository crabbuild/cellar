// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Cell-independent immutable group births. A selected birth is metadata; only
//! durable genesis plus permanent member claims can authorize voter startup.

use super::super::InitialMember;
use super::*;
use futures_util::{StreamExt, TryStreamExt};

#[derive(Clone)]
pub struct CellGroupBirthSpec {
    pub history: GroupHistory,
    pub range: CellRange,
    pub epoch: RouteEpoch,
    pub creation: ProposalId,
    pub voters: Vec<InitialMember>,
    pub learners: Vec<InitialMember>,
}

/// Persist the canonical request before reserving its global group ID. Retrying
/// must keep these bytes, including placement, creation identity and incarnation.
#[derive(Clone, Debug)]
pub struct CellGroupBirthRequest {
    bytes: Vec<u8>,
    route: GroupRoute,
    creation: ProposalId,
    voters: Vec<InitialMember>,
    learners: Vec<InitialMember>,
}

impl CellGroupBirthRequest {
    pub fn encode(&self) -> &[u8] {
        &self.bytes
    }

    pub fn route(&self) -> &GroupRoute {
        &self.route
    }

    pub fn creation(&self) -> ProposalId {
        self.creation
    }

    pub fn voters(&self) -> &[InitialMember] {
        &self.voters
    }

    pub fn learners(&self) -> &[InitialMember] {
        &self.learners
    }
}

/// Read-back of an immutable birth selected by an observed directory root.
/// This grants neither membership nor permission to initialize a blank disk.
#[derive(Clone)]
pub struct CellGroupBirth {
    pub(super) request: Arc<CellGroupBirthRequest>,
    pub(super) owner: Arc<()>,
}

impl CellGroupBirth {
    pub fn encode(&self) -> &[u8] {
        self.request.encode()
    }

    pub fn route(&self) -> &GroupRoute {
        self.request.route()
    }

    pub fn creation(&self) -> ProposalId {
        self.request.creation()
    }

    pub fn voters(&self) -> &[InitialMember] {
        self.request.voters()
    }

    pub fn learners(&self) -> &[InitialMember] {
        self.request.learners()
    }
}

impl RangeDirectory {
    /// Resolve a physical placement by its complete history. The permanent
    /// reservation only supplies candidate metadata: directory selection is
    /// rechecked before materializing it, and bootstrap still requires a permit.
    pub async fn materialize_selected_history(
        &self,
        history: GroupHistory,
    ) -> Result<CellGroupBirth, CatalogError> {
        let request = self.selected_history_request(history).await?;
        if self.namespace.cell_group_owner().await?.is_some() {
            self.observe_selected_birth(request).await
        } else {
            self.materialize_group_birth(&request).await
        }
    }

    /// Read an exact managed birth without creating a missing record.
    pub(crate) async fn open_managed_selected_history(
        &self,
        history: GroupHistory,
        owner: &crate::raft::catalog::ManagedBirthOwner,
    ) -> Result<CellGroupBirth, CatalogError> {
        if self.namespace.cell_group_owner().await?.as_ref() != Some(owner) {
            return Err(CatalogError::ManagedAdmissionRequired);
        }
        let request = self.selected_history_request(history).await?;
        self.observe_selected_birth(request).await
    }

    pub(super) async fn selected_history_request(
        &self,
        history: GroupHistory,
    ) -> Result<CellGroupBirthRequest, CatalogError> {
        if history.cluster != self.namespace.config.cluster
            || history.namespace != self.namespace.config.namespace
        {
            return Err(CatalogError::Conflict("group placement namespace"));
        }
        self.bounded(async {
            let key = Path::from(format!(
                "{}groups/{}",
                self.namespace.inner.prefix,
                hex::encode(history.group.bytes())
            ));
            let (bytes, _) = self
                .namespace
                .inner
                .read_versioned_bounded(&key, wire::LIMIT)
                .await?
                .ok_or(CatalogError::Corrupt("missing group birth reservation"))?;
            let reservation: wire::BirthReservation =
                record::decode(wire::GROUP_BIRTH_RESERVATION, &bytes, wire::LIMIT)?;
            if reservation.recovery == Some([0; 32]) {
                return Err(CatalogError::Corrupt("recovery reservation identity"));
            }
            let request = self.decode_group_birth(&reservation.birth)?;
            if request.route().history != history {
                return Err(CatalogError::Fenced);
            }
            Ok(request)
        })
        .await
    }

    async fn observe_selected_birth(
        &self,
        request: CellGroupBirthRequest,
    ) -> Result<CellGroupBirth, CatalogError> {
        let birth = CellGroupBirth {
            request: Arc::new(request),
            owner: self.namespace.inner.owner.clone(),
        };
        self.require_current_group_birth(&birth).await?;
        Ok(birth)
    }

    /// Recover the immutable reservation for an already selected range. This
    /// never chooses placement or allocates another group in response to a cell.
    pub async fn materialize_selected_group(
        &self,
        route: &GroupRoute,
    ) -> Result<CellGroupBirth, CatalogError> {
        self.unmanaged_birth()?;
        self.bounded(async {
            self.selected_birth_route(route).await?;
            let request = self.verify_birth_reservation(route).await?;
            self.materialize_group_birth(&request).await
        })
        .await
    }

    pub(crate) fn same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.cache, &other.cache)
    }

    pub(super) fn unmanaged_birth(&self) -> Result<(), CatalogError> {
        if self.namespace.config.managed_fleet.is_some() {
            return Err(CatalogError::ManagedAdmissionRequired);
        }
        Ok(())
    }

    pub fn prepare_group_birth(
        &self,
        spec: CellGroupBirthSpec,
    ) -> Result<CellGroupBirthRequest, CatalogError> {
        self.unmanaged_birth()?;
        self.prepare_birth(spec)
    }

    pub(crate) fn prepare_fleet_group_birth(
        &self,
        spec: CellGroupBirthSpec,
        owner: &crate::raft::catalog::ManagedBirthOwner,
    ) -> Result<CellGroupBirthRequest, CatalogError> {
        if self
            .namespace
            .config
            .managed_fleet
            .as_ref()
            .is_some_and(|configured| configured != owner)
        {
            return Err(CatalogError::ManagedAdmissionRequired);
        }
        self.prepare_birth(spec)
    }

    fn prepare_birth(
        &self,
        mut spec: CellGroupBirthSpec,
    ) -> Result<CellGroupBirthRequest, CatalogError> {
        if spec.history.cluster != self.namespace.config.cluster
            || spec.history.namespace != self.namespace.config.namespace
        {
            return Err(CatalogError::Conflict("group birth namespace"));
        }
        if spec.voters.len() > 32 || spec.learners.len() > 32 {
            return Err(CatalogError::Limit);
        }
        spec.voters.sort_by_key(|m| m.member);
        spec.learners.sort_by_key(|m| m.member);
        self.namespace.check_members(&spec.voters, &spec.learners)?;
        let value = wire::Birth {
            namespace: self.namespace.root_digest,
            group: spec.history.group.bytes(),
            incarnation: spec.history.incarnation.bytes(),
            lower: wire::Bound::from_bound(spec.range.lower()),
            upper: wire::Bound::from_bound(spec.range.upper()),
            epoch: spec.epoch.get(),
            creation: spec.creation.bytes(),
            voters: spec
                .voters
                .into_iter()
                .map(record::Member::encode)
                .collect(),
            learners: spec
                .learners
                .into_iter()
                .map(record::Member::encode)
                .collect(),
        };
        let request =
            self.decode_group_birth(&record::encode(wire::GROUP_BIRTH, &value, wire::LIMIT)?)?;
        if request.route.range != spec.range {
            return Err(CatalogError::Invalid("noncanonical group birth range"));
        }
        Ok(request)
    }

    pub fn decode_group_birth(&self, bytes: &[u8]) -> Result<CellGroupBirthRequest, CatalogError> {
        let value: wire::Birth = record::decode(wire::GROUP_BIRTH, bytes, wire::LIMIT)?;
        if value.namespace != self.namespace.root_digest {
            return Err(CatalogError::Conflict("group birth namespace"));
        }
        let voters = value
            .voters
            .iter()
            .map(record::Member::decode)
            .collect::<Result<Vec<_>, _>>()?;
        let learners = value
            .learners
            .iter()
            .map(record::Member::decode)
            .collect::<Result<Vec<_>, _>>()?;
        self.namespace.check_members(&voters, &learners)?;
        let route = wire::Route {
            group: value.group,
            incarnation: value.incarnation,
            lower: value.lower,
            upper: value.upper,
            epoch: value.epoch,
            birth: record::digest(bytes),
        }
        .decode(self)?;
        let creation = ProposalId::new(value.creation)
            .map_err(|_| CatalogError::Corrupt("group birth creation"))?;
        Ok(CellGroupBirthRequest {
            bytes: bytes.to_vec(),
            route,
            creation,
            voters,
            learners,
        })
    }

    fn reservation_key(&self, route: &GroupRoute) -> Path {
        // Same permanent global key as the prior catalog: an occupied identity
        // cannot be reused across namespaces, incarnations or semantic domains.
        Path::from(format!(
            "{}groups/{}",
            self.namespace.inner.prefix,
            hex::encode(route.history.group.bytes())
        ))
    }

    pub(super) fn group_birth_key(&self, route: &GroupRoute) -> Path {
        self.key(&format!(
            "births/{}/{}",
            hex::encode(route.history.group.bytes()),
            hex::encode(route.history.incarnation.bytes())
        ))
    }

    /// Permanently reserve before directory publication. An orphan reservation
    /// is retained; a failed topology CAS does not release its identity.
    pub async fn reserve_group_birth(
        &self,
        request: &CellGroupBirthRequest,
    ) -> Result<(), CatalogError> {
        self.unmanaged_birth()?;
        self.reserve_birth_record(
            request,
            &wire::BirthReservation {
                birth: request.encode().to_vec(),
                recovery: None,
            },
        )
        .await?;
        self.bounded(self.namespace.admit_cell_group(request)).await
    }

    pub(crate) async fn require_unreserved_fleet_group(
        &self,
        request: &CellGroupBirthRequest,
        owner: &crate::raft::catalog::ManagedBirthOwner,
    ) -> Result<(), CatalogError> {
        if self.namespace.cell_group_owner().await?.as_ref() != Some(owner) {
            return Err(CatalogError::ManagedAdmissionRequired);
        }
        self.bounded(async {
            if self
                .namespace
                .inner
                .read_versioned_bounded(&self.reservation_key(request.route()), wire::LIMIT)
                .await?
                .is_some()
            {
                return Err(CatalogError::Conflict("group birth identity reserved"));
            }
            Ok(())
        })
        .await
    }

    /// A provisional permanent identity claim precedes the fleet root CAS.
    /// Losing that CAS retains this claim; it grants no materialization,
    /// bootstrap or quorum authority without the rooted birth capability.
    pub(crate) async fn reserve_fleet_group_identity(
        &self,
        request: &CellGroupBirthRequest,
        owner: &crate::raft::catalog::ManagedBirthOwner,
    ) -> Result<(), CatalogError> {
        if self.namespace.cell_group_owner().await?.as_ref() != Some(owner) {
            return Err(CatalogError::ManagedAdmissionRequired);
        }
        self.reserve_birth_record(
            request,
            &wire::BirthReservation {
                birth: request.encode().to_vec(),
                recovery: None,
            },
        )
        .await
    }

    /// `recovery` is the lock's owner operation: the interrupted transition,
    /// or the stable recovery operation.
    pub(crate) async fn reserve_managed_recovery_identity(
        &self,
        request: &CellGroupBirthRequest,
        owner: &crate::raft::catalog::ManagedBirthOwner,
        recovery: ProposalId,
        barrier: [u8; 32],
        plan: [u8; 32],
    ) -> Result<(), CatalogError> {
        if plan == [0; 32] || self.namespace.cell_group_owner().await?.as_ref() != Some(owner) {
            return Err(CatalogError::ManagedAdmissionRequired);
        }
        let view = self.observe().await?;
        if view.digest != barrier
            || !view
                .head
                .recovery
                .as_ref()
                .is_some_and(|lock| lock.owned_by(recovery))
        {
            return Err(CatalogError::Fenced);
        }
        self.reserve_birth_record(
            request,
            &wire::BirthReservation {
                birth: request.encode().to_vec(),
                recovery: Some(plan),
            },
        )
        .await
    }

    pub(crate) async fn require_managed_recovery_identity(
        &self,
        request: &CellGroupBirthRequest,
        plan: [u8; 32],
    ) -> Result<(), CatalogError> {
        self.bounded(async {
            let (birth, origin) = self.birth_reservation(request.route()).await?;
            if origin != Some(plan) || birth.encode() != request.encode() {
                return Err(CatalogError::Fenced);
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn reserve_recovery_birth(
        &self,
        request: &super::CellGroupRecoveryRequest,
    ) -> Result<(), CatalogError> {
        self.reserve_birth_record(
            request.replacement(),
            &wire::BirthReservation {
                birth: request.replacement().encode().to_vec(),
                recovery: Some(request.digest()),
            },
        )
        .await
    }

    async fn reserve_birth_record(
        &self,
        request: &CellGroupBirthRequest,
        reservation: &wire::BirthReservation,
    ) -> Result<(), CatalogError> {
        self.decode_group_birth(request.encode())?;
        let bytes = record::encode(wire::GROUP_BIRTH_RESERVATION, reservation, wire::LIMIT)?;
        self.bounded(async {
            let observed = self
                .namespace
                .inner
                .create_and_observe_bounded(
                    &self.reservation_key(request.route()),
                    &bytes,
                    wire::LIMIT,
                )
                .await?;
            if observed != bytes {
                return Err(CatalogError::Conflict("group birth identity reserved"));
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn verify_birth_reservation(
        &self,
        route: &GroupRoute,
    ) -> Result<CellGroupBirthRequest, CatalogError> {
        self.birth_reservation(route).await.map(|record| record.0)
    }

    pub(super) async fn require_ordinary_birth_reservation(
        &self,
        route: &GroupRoute,
    ) -> Result<CellGroupBirthRequest, CatalogError> {
        let (request, recovery) = self.birth_reservation(route).await?;
        if recovery.is_some() {
            return Err(CatalogError::Fenced);
        }
        if self.namespace.config.managed_fleet.is_none()
            && self.namespace.cell_group_owner().await?.is_none()
        {
            self.namespace.verify_cell_group_intent(&request).await?;
        }
        Ok(request)
    }

    /// The same checks for many routes: every exact reservation, then their
    /// ordinary intents against one inventory observation, each with at most
    /// `window` reads in flight.
    pub(super) async fn require_ordinary_birth_reservations(
        &self,
        routes: &[GroupRoute],
        window: usize,
    ) -> Result<(), CatalogError> {
        // A standby genesis selects no route and reads no birth inventory.
        if routes.is_empty() {
            return Ok(());
        }
        let reads = routes
            .iter()
            .map(|route| self.birth_reservation(route))
            .collect::<Vec<_>>();
        let reserved = futures_util::stream::iter(reads)
            .buffer_unordered(window.max(1))
            .try_collect::<Vec<_>>()
            .await?;
        let mut requests = Vec::with_capacity(reserved.len());
        for (request, recovery) in reserved {
            if recovery.is_some() {
                return Err(CatalogError::Fenced);
            }
            requests.push(request);
        }
        if self.namespace.config.managed_fleet.is_none()
            && self.namespace.cell_group_owner().await?.is_none()
        {
            self.namespace
                .verify_cell_group_intents(&requests, window)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn birth_reservation(
        &self,
        route: &GroupRoute,
    ) -> Result<(CellGroupBirthRequest, Option<[u8; 32]>), CatalogError> {
        let bytes = self
            .namespace
            .inner
            .read_versioned_bounded(&self.reservation_key(route), wire::LIMIT)
            .await?
            .ok_or(CatalogError::Corrupt("missing group birth reservation"))?
            .0;
        let reservation: wire::BirthReservation =
            record::decode(wire::GROUP_BIRTH_RESERVATION, &bytes, wire::LIMIT)?;
        if reservation.recovery == Some([0; 32]) {
            return Err(CatalogError::Corrupt("recovery reservation identity"));
        }
        let request = self.decode_group_birth(&reservation.birth)?;
        if request.route() != route {
            return Err(CatalogError::Conflict("group birth reservation binding"));
        }
        Ok((request, reservation.recovery))
    }

    /// The digest of the directory head that selects `route`.
    async fn selected_birth_route(&self, route: &GroupRoute) -> Result<[u8; 32], CatalogError> {
        let (view, _) = self.current().await?;
        if let Some(lock) = &view.head.recovery {
            if lock.blocks_startup(self, route)? {
                return Err(CatalogError::Fenced);
            }
        }
        self.selected_route_in(&view, route).await?;
        Ok(view.digest)
    }

    pub(crate) async fn require_unmanaged_selected_route(
        &self,
        route: &GroupRoute,
    ) -> Result<(), CatalogError> {
        self.unmanaged_birth()?;
        self.bounded(async {
            self.namespace.require_cell_group_unmanaged().await?;
            self.selected_birth_route(route).await.map(|_| ())
        })
        .await
    }

    pub(super) async fn selected_route_in(
        &self,
        view: &DirectoryView,
        route: &GroupRoute,
    ) -> Result<(), CatalogError> {
        let mut next = view.head.tree.clone();
        for _ in 0..32 {
            let reference = next.take().ok_or(CatalogError::Fenced)?;
            let page = self.page(&reference).await?;
            let found = page.route.decode(self)?;
            match route.range.lower().cmp(found.range.lower()) {
                std::cmp::Ordering::Less => next = page.left,
                std::cmp::Ordering::Greater => next = page.right,
                std::cmp::Ordering::Equal => {
                    return if found == *route {
                        Ok(())
                    } else {
                        Err(CatalogError::Fenced)
                    }
                }
            }
        }
        Err(CatalogError::Limit)
    }

    /// Materialize the exact reserved birth only after directory selection.
    /// This is lazy metadata creation, not local genesis or a bootstrap permit.
    pub async fn materialize_group_birth(
        &self,
        request: &CellGroupBirthRequest,
    ) -> Result<CellGroupBirth, CatalogError> {
        self.unmanaged_birth()?;
        self.namespace.require_cell_group_unmanaged().await?;
        self.materialize_birth(request).await
    }

    /// Only a rooted fleet reservation can create managed birth metadata.
    /// Materialization supplies no voter, quorum or application authority.
    pub async fn materialize_fleet_group_birth(
        &self,
        authorization: &crate::raft::fleet_catalog::FleetBirthAuthorization,
    ) -> Result<CellGroupBirth, CatalogError> {
        authorization.check_namespace(&self.namespace)?;
        if self.namespace.cell_group_owner().await?.as_ref() != Some(authorization.owner()) {
            return Err(CatalogError::ManagedAdmissionRequired);
        }
        let request = authorization.proposal();
        let decoded = self.decode_group_birth(request.encode())?;
        if decoded.encode() != request.encode() {
            return Err(CatalogError::Conflict("managed group birth request"));
        }
        self.bounded(self.require_ordinary_birth_reservation(request.route()))
            .await?;
        self.materialize_birth(&request).await
    }

    pub(super) async fn materialize_import_birth(
        &self,
        request: &CellGroupBirthRequest,
    ) -> Result<CellGroupBirth, CatalogError> {
        self.materialize_birth(request).await
    }

    async fn materialize_birth(
        &self,
        request: &CellGroupBirthRequest,
    ) -> Result<CellGroupBirth, CatalogError> {
        self.decode_group_birth(request.encode())?;
        self.bounded(async {
            self.selected_birth_route(request.route()).await?;
            let birth = self.decide_live_birth(request).await?;
            self.selected_birth_route(request.route()).await?;
            Ok(birth)
        })
        .await
    }

    pub(super) async fn decide_live_birth(
        &self,
        request: &CellGroupBirthRequest,
    ) -> Result<CellGroupBirth, CatalogError> {
        self.verify_birth_reservation(request.route()).await?;
        let observed = self
            .namespace
            .inner
            .create_and_observe_bounded(
                &self.group_birth_key(request.route()),
                request.encode(),
                wire::LIMIT,
            )
            .await?;
        match self.decode_group_disposition(request, &observed)? {
            CellGroupBirthDisposition::Live(birth) => Ok(birth),
            CellGroupBirthDisposition::Cancelled { .. } => Err(CatalogError::BirthCancelled),
        }
    }

    pub(super) async fn open_historical_birth(
        &self,
        route: &GroupRoute,
    ) -> Result<CellGroupBirth, CatalogError> {
        let request = self.verify_birth_reservation(route).await?;
        let bytes = self
            .namespace
            .inner
            .read_versioned_bounded(&self.group_birth_key(route), wire::LIMIT)
            .await?
            .ok_or(CatalogError::Corrupt("missing historical group birth"))?
            .0;
        match self.decode_group_disposition(&request, &bytes)? {
            CellGroupBirthDisposition::Live(birth) => Ok(birth),
            CellGroupBirthDisposition::Cancelled { .. } => Err(CatalogError::BirthCancelled),
        }
    }

    /// Recheck a birth observation's current directory and immutable metadata.
    /// Future voter admission must additionally verify disk claims and quorum.
    pub async fn require_current_group_birth(
        &self,
        birth: &CellGroupBirth,
    ) -> Result<(), CatalogError> {
        self.current_group_birth(birth).await.map(|_| ())
    }

    /// The same check for one owner that repeats it. The head is the only
    /// mutable record involved: every other one is immutable or named by its
    /// digest. While the head is byte for byte the one under which `checked`
    /// verified them all, reading it again is the complete check.
    pub(crate) async fn recheck_current_group_birth(
        &self,
        birth: &CellGroupBirth,
        checked: &CheckedBirth,
    ) -> Result<(), CatalogError> {
        let previous = checked.0.lock().map_or(None, |head| *head);
        if let Some(previous) = previous {
            if !Arc::ptr_eq(&birth.owner, &self.namespace.inner.owner) {
                return Err(CatalogError::Conflict("foreign group birth observation"));
            }
            let current = self.bounded(self.head()).await?;
            if current.is_some_and(|(view, _)| view.digest == previous) {
                return Ok(());
            }
        }
        let head = self.current_group_birth(birth).await?;
        if let Ok(mut checked) = checked.0.lock() {
            *checked = Some(head);
        }
        Ok(())
    }

    /// The digest of the head that selects this exact, reread birth.
    async fn current_group_birth(&self, birth: &CellGroupBirth) -> Result<[u8; 32], CatalogError> {
        if !Arc::ptr_eq(&birth.owner, &self.namespace.inner.owner) {
            return Err(CatalogError::Conflict("foreign group birth observation"));
        }
        self.bounded(async {
            // Reservation and birth are immutable, so their exact-byte checks
            // can overlap fresh selection. Keep a fixed two-read window and
            // join both chains before returning, including on validation error.
            // Neither chain alone grants authority; selection errors keep their
            // precedence and the original outer deadline bounds the whole check.
            let records = async {
                self.verify_birth_reservation(birth.route()).await?;
                let bytes = self
                    .namespace
                    .inner
                    .read_versioned_bounded(&self.group_birth_key(birth.route()), wire::LIMIT)
                    .await?
                    .ok_or(CatalogError::Corrupt("missing selected group birth"))?
                    .0;
                if bytes != birth.request.encode() {
                    return Err(CatalogError::Corrupt("selected group birth changed"));
                }
                Ok(())
            };
            let (selected, records) =
                futures_util::join!(self.selected_birth_route(birth.route()), records);
            let head = selected?;
            records?;
            Ok(head)
        })
        .await
    }
}

/// The directory head under which one owner last verified one birth. Use a
/// fresh value for each birth. It grants nothing by itself.
#[derive(Default)]
pub(crate) struct CheckedBirth(std::sync::Mutex<Option<[u8; 32]>>);
