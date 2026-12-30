// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Peak configured destination capacity is checked before irreversible sealing.
use super::{histories::validate_request, managed_transitions::ManagedTransitionPermit, *};
use crate::application::consensus::RaftCells;
use crate::raft::{
    cell_groups::{DirectoryMutation, RangeDirectory, TransitionJournal, TransitionPhase},
    host::RaftPeerNodeObservation,
    inspection::InspectionError,
};
use cellule_logic::{
    consensus::NodeId,
    raft_fleet::{LedgerError, ResourceKind},
};
use std::collections::BTreeMap;

// A split has two RF3 children; a merge has one. This is independent of the
// fleet size and business-cell count. Each owned response has its wire bound.
const MAX_TARGETS: usize = 6;

#[cfg(test)]
#[path = "managed_transition_capacity_tests.rs"]
mod tests;

fn reserve_inventory_collection(
    budget: &std::sync::Arc<crate::raft::budget::Budget>,
) -> Result<crate::raft::budget::Permit> {
    // Preserve the complete model's intrinsic-fit admission, but do not keep
    // nonexistent responses charged while their readers need fresh trust.
    let mut memory = budget
        .acquire((MAX_TARGETS + 1) * crate::raft::physical_inventory::RESPONSE_BYTES)
        .ok_or(FleetCatalogError::Overloaded)?;
    if !memory.shrink_to(crate::raft::physical_inventory::RESPONSE_BYTES) {
        return Err(FleetCatalogError::Corrupt(
            "transition collection reservation",
        ));
    }
    Ok(memory)
}

enum Start {
    Replayed(Box<TransitionJournal>),
    Prepared(Box<Preparation>),
}

struct Preparation {
    snapshot: FleetSnapshot,
    permit: ManagedTransitionPermit,
    targets: BTreeMap<NodeId, (FleetHostAuthorization, FleetCapacityAttestation)>,
}

/// Fixed metadata only: raw storage errors may contain private object keys or
/// credentials. A dropped authorization still has an unknown mutation outcome.
struct SealObservation<'a> {
    domain: &'a crate::asyncrt::DomainToken,
    started: Option<u64>,
    phase: &'static str,
    outcome: &'static str,
}

impl Drop for SealObservation<'_> {
    fn drop(&mut self) {
        if self.outcome == "ok" {
            return;
        }
        let elapsed = self
            .started
            .and_then(|started| self.domain.mono_ms().ok()?.checked_sub(started));
        tracing::warn!(
            target: "cellule::raft::managed_transition",
            event = "seal_authorization_observation",
            phase = self.phase,
            error_class = self.outcome,
            clock_available = elapsed.is_some(),
            elapsed_ms = elapsed.unwrap_or(0),
            "managed seal authorization did not complete"
        );
    }
}

fn seal_error_class(error: &FleetCatalogError) -> &'static str {
    match error {
        FleetCatalogError::Invalid(_) => "invalid",
        FleetCatalogError::Corrupt(_) => "corrupt",
        FleetCatalogError::Conflict => "conflict",
        FleetCatalogError::PayloadConflict => "payload_conflict",
        FleetCatalogError::Refused(_) => "refused",
        FleetCatalogError::MissingRoot => "missing_root",
        FleetCatalogError::InventoryIncomplete => "inventory_incomplete",
        FleetCatalogError::DisruptionInProgress { .. } => "disruption_in_progress",
        FleetCatalogError::SettlementInProgress { .. } => "settlement_in_progress",
        FleetCatalogError::Limit => "limit",
        FleetCatalogError::Overloaded => "overloaded",
        FleetCatalogError::Unconfirmed => "unconfirmed",
        FleetCatalogError::Closed => "closed",
        FleetCatalogError::Storage(_) => "storage",
        FleetCatalogError::Resource(_) => "resource",
        FleetCatalogError::Topology(_) => "topology",
        FleetCatalogError::Observation(InspectionError::Unreachable) => "peer_unreachable",
        FleetCatalogError::Observation(InspectionError::Overloaded) => "peer_overloaded",
        FleetCatalogError::Observation(InspectionError::Unavailable) => "peer_unavailable",
        FleetCatalogError::Observation(InspectionError::Refused) => "peer_refused",
        FleetCatalogError::Observation(InspectionError::StalePeer) => "peer_stale",
    }
}

pub(super) struct Node {
    pub(super) capacity: FleetCapacityAttestation,
    pub(super) physical: RaftPeerNodeObservation,
    pub(super) started: u64,
    pub(super) known: usize,
    pub(super) missing: u32,
}

struct SealInventories {
    nodes: BTreeMap<NodeId, Node>,
    // Fields drop in declaration order: release observations before their bytes.
    _memory: Vec<crate::raft::budget::RetainedBytes>,
}

// A peer can be temporarily unavailable while installing the requested trust
// revision. Only repeat that read, before selection. Never restart the seal,
// renew the deadline, or refresh the ages of previously collected inventories.
async fn read_seal_inventory<T, F>(
    domain: &crate::asyncrt::DomainToken,
    mut remaining: impl FnMut() -> Result<Duration>,
    mut inspect: impl FnMut(Duration) -> F,
) -> Result<T>
where
    F: Future<Output = std::result::Result<T, InspectionError>>,
{
    let mut delays_ms = [10, 25].into_iter();
    loop {
        match inspect(remaining()?).await {
            Err(InspectionError::Unavailable) => {
                let Some(delay_ms) = delays_ms.next() else {
                    return Err(FleetCatalogError::Observation(InspectionError::Unavailable));
                };
                let now = domain.mono_ms().map_err(|_| FleetCatalogError::Closed)?;
                if remaining()? <= Duration::from_millis(delay_ms) {
                    return Err(FleetCatalogError::Observation(InspectionError::Unavailable));
                }
                domain
                    .sleep_until(now.saturating_add(delay_ms))
                    .map_err(|_| FleetCatalogError::Closed)?
                    .await;
            }
            result => return result.map_err(FleetCatalogError::Observation),
        }
    }
}

impl FleetCatalog {
    /// Select the irreversible seal decision only with fresh complete physical
    /// inventories and room for every reserved child alongside retained parents.
    /// The rooted disruption slot prevents new births or membership admissions;
    /// existing reservations remain charged even before their engines initialize.
    /// Replaying a selected authorization requires no new health observation.
    pub fn authorize_managed_transition_seal<'a>(
        &'a self,
        request: &'a FleetRequestIdentity,
        directory: &'a RangeDirectory,
        plan: &'a DirectoryMutation,
        observer: &'a RaftCells,
        timeout: Duration,
    ) -> impl std::future::Future<Output = Result<TransitionJournal>> + 'a {
        // Allocate the bounded inventory/catalog operation before a caller's
        // composite transition future can embed its complete polling frame.
        Box::pin(
            self.authorize_managed_transition_seal_inner(
                request, directory, plan, observer, timeout,
            ),
        )
    }

    async fn authorize_managed_transition_seal_inner(
        &self,
        request: &FleetRequestIdentity,
        directory: &RangeDirectory,
        plan: &DirectoryMutation,
        observer: &RaftCells,
        timeout: Duration,
    ) -> Result<TransitionJournal> {
        let mut observation = SealObservation {
            domain: &self.inner.domain,
            started: self.inner.domain.mono_ms().ok(),
            phase: "request",
            outcome: "cancelled",
        };
        let result = self
            .authorize_managed_transition_seal_observed(
                request,
                directory,
                plan,
                observer,
                timeout,
                &mut observation,
            )
            .await;
        observation.outcome = match &result {
            Ok(_) => "ok",
            Err(error) => seal_error_class(error),
        };
        result
    }

    async fn authorize_managed_transition_seal_observed(
        &self,
        request: &FleetRequestIdentity,
        directory: &RangeDirectory,
        plan: &DirectoryMutation,
        observer: &RaftCells,
        timeout: Duration,
        observation: &mut SealObservation<'_>,
    ) -> Result<TransitionJournal> {
        validate_request(request)?;
        let deadline = deadline::Deadline::new(self, timeout)?;
        observation.phase = "catalog";
        let start = self
            .run(
                deadline.remaining()?,
                Box::pin(async {
                    let snapshot = self.inner.current().await?;
                    observation.phase = "catalog_permit";
                    let permit = self
                        .managed_transition_permit_at(&snapshot, request, directory, plan)
                        .await?;
                    let journal = self
                        .inner
                        .domain
                        .run(Box::pin(directory.managed_transition_status(plan, &permit)))
                        .await
                        .map_err(|_| FleetCatalogError::Closed)?
                        .map_err(histories::catalog_error)?
                        .ok_or(FleetCatalogError::Conflict)?;
                    if journal.phase() != TransitionPhase::Prepared {
                        return self
                            .inner
                            .domain
                            .run(Box::pin(
                                directory.authorize_managed_transition_seal(plan, &permit),
                            ))
                            .await
                            .map_err(|_| FleetCatalogError::Closed)?
                            .map_err(histories::catalog_error)
                            .map(|journal| Start::Replayed(Box::new(journal)));
                    }
                    self.require_transition_membership_idle(&snapshot).await?;
                    observation.phase = "children";
                    let (_, children) = directory
                        .transition_routes(plan)
                        .map_err(histories::catalog_error)?;
                    let mut targets = BTreeMap::new();
                    for route in children {
                        let key = self
                            .binding(&route.history)?
                            .key()
                            .map_err(|_| FleetCatalogError::Invalid("transition child binding"))?;
                        let history = self.history_inner(&snapshot, &key).await?;
                        if history.origin != histories::Origin::Managed
                            || history.state != FleetHistoryState::Reserved
                            || history.operation != request.operation
                            || !history.check_route(directory, &route)
                        {
                            return Err(FleetCatalogError::Conflict);
                        }
                        for voter in history.initial_placement()?.voters {
                            if targets.contains_key(&voter.node) {
                                continue;
                            }
                            if targets.len() >= MAX_TARGETS {
                                return Err(FleetCatalogError::Limit);
                            }
                            let host = self.host_from(&snapshot, voter.node).await?;
                            let capacity = self.capacity_from(&snapshot, voter.node).await?;
                            if !capacity.receive_replicas()
                                || host.boot_binding()? != capacity.attestation().boot
                            {
                                return Err(FleetCatalogError::Conflict);
                            }
                            targets.insert(voter.node, (host, capacity.attestation().clone()));
                        }
                    }
                    Ok(Start::Prepared(Box::new(Preparation {
                        snapshot,
                        permit,
                        targets,
                    })))
                }),
            )
            .await?;
        let Preparation {
            snapshot,
            permit,
            targets,
        } = match start {
            Start::Replayed(journal) => return Ok(*journal),
            Start::Prepared(prepared) => *prepared,
        };
        // This operation retains one decoded catalog page. Each completed
        // inventory transfers its own response bytes below, through selection.
        observation.phase = "retention";
        let _memory = reserve_inventory_collection(observer.control_budget())?;
        // Peer RPCs run outside the catalog turn. Retain at most six complete
        // inventories; never hold a synchronous lock across their awaits.
        let mut inventories = SealInventories {
            nodes: BTreeMap::new(),
            _memory: Vec::with_capacity(MAX_TARGETS),
        };
        for (node, (host, capacity)) in targets {
            observation.phase = "physical_inventory";
            let (physical, memory) = read_seal_inventory(
                &self.inner.domain,
                || deadline.remaining(),
                |timeout| {
                    observer.inspect_peer_physical_inventory_owned(
                        node,
                        snapshot.revision(),
                        timeout,
                    )
                },
            )
            .await?;
            // Delivery has completed. Keep the immutable output charged while
            // returning only its active work slot, not its retained bytes.
            let memory = memory
                .retain_bytes(crate::raft::physical_inventory::RESPONSE_BYTES)
                .ok_or(FleetCatalogError::Corrupt(
                    "transition inventory reservation",
                ))?;
            inventories._memory.push(memory);
            observation.phase = "physical_validation";
            capacity::check_observation(&host, &capacity, &physical)?;
            let inventory = physical
                .inventory
                .as_ref()
                .ok_or(FleetCatalogError::InventoryIncomplete)?;
            if inventory.initializing().is_some() {
                return Err(FleetCatalogError::InventoryIncomplete);
            }
            let started = self
                .resource_now()?
                .checked_sub(physical.sample_age_ms)
                .ok_or(FleetCatalogError::Unconfirmed)?;
            self.require_resource_age(started)?;
            inventories.nodes.insert(
                node,
                Node {
                    capacity,
                    physical,
                    started,
                    known: 0,
                    missing: 0,
                },
            );
        }
        observation.phase = "catalog_revalidate";
        self.run(
            deadline.remaining()?,
            Box::pin(async {
                let nodes = &mut inventories.nodes;
                if self.inner.current().await?.token != snapshot.token {
                    return Err(FleetCatalogError::Conflict);
                }
                self.require_transition_membership_idle(&snapshot).await?;
                observation.phase = "birth_accounting";
                Box::pin(self.charge_transition_births(&snapshot, nodes)).await?;
                observation.phase = "capacity";
                for input in nodes.values() {
                    let inventory = input
                        .physical
                        .inventory
                        .as_ref()
                        .ok_or(FleetCatalogError::InventoryIncomplete)?;
                    if input.known != inventory.histories().len() {
                        return Err(FleetCatalogError::InventoryIncomplete);
                    }
                    let attestation = resource_attestation(&input.capacity);
                    let floor = self.admission_floor(&snapshot, &attestation).await?;
                    require_room(input, floor)?;
                }
                // No sample-age reset after catalog I/O, retry or root refresh. The
                // directory's own CAS still arbitrates cancellation versus sealing.
                for input in nodes.values() {
                    self.require_resource_age(input.started)?;
                }
                if self.inner.current().await?.token != snapshot.token {
                    return Err(FleetCatalogError::Conflict);
                }
                observation.phase = "select";
                self.inner
                    .domain
                    .run(Box::pin(
                        directory.authorize_managed_transition_seal(plan, &permit),
                    ))
                    .await
                    .map_err(|_| FleetCatalogError::Closed)?
                    .map_err(histories::catalog_error)
            }),
        )
        .await
    }

    pub(super) async fn charge_transition_births(
        &self,
        snapshot: &FleetSnapshot,
        nodes: &mut BTreeMap<NodeId, Node>,
    ) -> Result<()> {
        let mut cursor = None;
        let mut seen = 0u64;
        loop {
            let page = self
                .inner
                .scan(
                    snapshot.head.tables[FleetTable::Histories.slot()],
                    cursor.as_ref(),
                    128,
                )
                .await?;
            for entry in page.entries {
                seen = seen
                    .checked_add(1)
                    .filter(|seen| *seen <= HISTORY_LIMIT)
                    .ok_or(FleetCatalogError::Limit)?;
                let history = FleetHistory::decode(&entry.value)?;
                if history
                    .binding()
                    .key()
                    .map_err(|_| FleetCatalogError::Corrupt("transition history key"))?
                    != entry.key
                {
                    return Err(FleetCatalogError::Corrupt("transition history index"));
                }
                let scope = history
                    .binding()
                    .scope()
                    .map_err(|_| FleetCatalogError::Corrupt("transition history scope"))?;
                let future = match history.state() {
                    FleetHistoryState::Reserved | FleetHistoryState::Live => {
                        self.settled_group_voters(snapshot, &history).await?.0
                    }
                    FleetHistoryState::Retired { .. } | FleetHistoryState::Cancelled { .. } => {
                        BTreeMap::new()
                    }
                };
                for (node, input) in nodes.iter_mut() {
                    let inventory = input
                        .physical
                        .inventory
                        .as_ref()
                        .ok_or(FleetCatalogError::InventoryIncomplete)?;
                    if let Some(row) = inventory.group_history(&scope) {
                        // A retained old member still consumes storage. This
                        // identity match grants no serving or release authority.
                        if row.birth_digest() != history.birth_digest()
                            || future
                                .get(node)
                                .is_some_and(|member| *member != row.member())
                        {
                            return Err(FleetCatalogError::Conflict);
                        }
                        input.known = input.known.checked_add(1).ok_or(FleetCatalogError::Limit)?;
                    } else if future.contains_key(node) {
                        input.missing = input
                            .missing
                            .checked_add(1)
                            .ok_or(FleetCatalogError::Limit)?;
                    }
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        if seen != snapshot.head.history_count {
            return Err(FleetCatalogError::Corrupt(
                "transition capacity history count",
            ));
        }
        Ok(())
    }
}

pub(super) fn resource_attestation(
    capacity: &FleetCapacityAttestation,
) -> FleetResourceAttestation {
    FleetResourceAttestation {
        boot: capacity.boot.clone(),
        profile_revision: capacity.profile_revision,
        used: FleetResourceBounds {
            engine_slots: 0,
            durable_bytes: capacity.used_durable_bytes,
            memory_bytes: capacity.used_memory_bytes,
        },
        evidence_digest: capacity.evidence_digest,
        evidence_reference: capacity.evidence_reference.clone(),
    }
}

fn require_room(input: &Node, floor: FleetResourceBounds) -> Result<()> {
    require_projected_room(input, floor, 0)
}

pub(super) fn require_projected_room(
    input: &Node,
    floor: FleetResourceBounds,
    additional: u32,
) -> Result<()> {
    let view = &input.physical.view;
    let qualified = &input.capacity;
    let overflow = || FleetCatalogError::Resource(LedgerError::ArithmeticOverflow);
    let full = |kind| FleetCatalogError::Resource(LedgerError::CapacityExceeded(kind));
    let missing = input.missing.checked_add(additional).ok_or_else(overflow)?;
    let slots = view
        .node
        .groups
        .max(floor.engine_slots)
        .checked_add(missing)
        .ok_or_else(overflow)?;
    let registrations = view
        .registered_histories
        .checked_add(view.unattached_engine_histories)
        .map(|count| count.max(view.node.groups).max(floor.engine_slots))
        .and_then(|count| count.checked_add(missing))
        .ok_or_else(overflow)?;
    let bound = &view.startup_bounds;
    if slots
        > qualified
            .engine_slots
            .min(view.node.profile.group_capacity)
            .min(bound.engine_groups)
            .min(bound.consensus_groups)
        || registrations > bound.host_groups
    {
        return Err(full(ResourceKind::EngineSlots));
    }
    // Placement bytes are a per-group reservation quota. Deployment-used bytes
    // include node-wide storage too; retain them against the platform capacity.
    let reservation_bytes = u64::from(slots)
        .checked_mul(view.node.profile.bytes_per_group)
        .ok_or_else(overflow)?;
    if reservation_bytes > view.node.profile.byte_capacity {
        return Err(full(ResourceKind::DurableBytes));
    }
    let future_bytes = view
        .node
        .profile
        .bytes_per_group
        .checked_mul(u64::from(missing))
        .ok_or_else(overflow)?;
    let bytes = view
        .node
        .reserved_bytes
        .max(qualified.used_durable_bytes)
        .max(floor.durable_bytes)
        .checked_add(future_bytes)
        .ok_or_else(overflow)?;
    if bytes > qualified.durable_bytes {
        return Err(full(ResourceKind::DurableBytes));
    }
    // Installed node-wide pools are bounded already, including unused slots.
    // This does not invent a per-group RSS estimate or a platform measurement.
    if bound
        .bounded_buffer_bytes
        .max(qualified.used_memory_bytes)
        .max(floor.memory_bytes)
        > qualified.memory_bytes
    {
        return Err(full(ResourceKind::MemoryBytes));
    }
    Ok(())
}
