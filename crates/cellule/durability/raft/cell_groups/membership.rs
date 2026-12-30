// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Group-bound configuration entries and deterministic, authority-free replay.
//! Raft progress changes only after the complete configuration/root write syncs.
use super::{CellGroupQuorumMembership, GroupManifest};
use crate::raft::{
    completion::RuntimeError,
    member_state::{GroupMembership, JoiningMember, RepairPlan, RepairStep},
    storage::LogError,
    transport::{RaftTransport, UnmanagedRepairTransport, UnmanagedStandby},
};
use cellule_logic::{
    cell_group::GroupRoute,
    consensus::{LogIndex, Term},
};
use protobuf::Message as _;
use raft::{
    prelude::{ConfChangeV2, ConfState, Entry, EntryType},
    restore_configuration, Changer, ProgressTracker,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(crate) const MAX_CHANGE_BYTES: usize = 40 * 1024;
const MAX_CONTEXT_BYTES: usize = 36 * 1024;

fn invalid() -> LogError {
    LogError::Invalid("cell-group configuration binding or transition".into())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    domain: String,
    route: [u8; 32],
    intent: String,
}

fn binding(route: &GroupRoute) -> Result<[u8; 32], LogError> {
    // Canonical marker-1 genesis projects the complete route, including range,
    // epoch, birth, schema and all history IDs, without a mutable applied cut.
    let genesis = GroupManifest::genesis(route.clone()).map_err(|_| invalid())?;
    Ok(Sha256::digest(serde_json::to_vec(&genesis).map_err(|_| invalid())?).into())
}

/// An explicit proposal bound to one route and observed membership revision.
/// Losing the admission reply requires inspecting committed membership; callers
/// must not manufacture a new revision to blindly repeat an ambiguous change.
#[derive(Clone, Debug)]
pub struct CellGroupMembershipChange {
    pub(super) change: ConfChangeV2,
    pub(super) unmanaged: Option<Box<UnmanagedRepairAppend>>,
    // Local admission only. No handoff request is encoded into the Raft log.
    pub(super) movement_promotion: Option<(Term, u64)>,
}

/// Process-local admission data. Only the canonical membership change is
/// replicated, so followers replay against the applied configuration alone.
#[derive(Clone)]
pub(super) struct UnmanagedRepairAppend {
    term: Term,
    revision: LogIndex,
    deadline: u64,
    // The transport routes lead back to this runtime. Keep only the
    // synchronous registry-lock capability in the queued proposal.
    transport: Arc<dyn UnmanagedRepairTransport>,
    standby: Option<UnmanagedStandby>,
}

impl std::fmt::Debug for UnmanagedRepairAppend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnmanagedRepairAppend")
            .field("term", &self.term)
            .field("revision", &self.revision)
            .field("deadline", &self.deadline)
            .field("standby", &self.standby)
            .finish_non_exhaustive()
    }
}

impl UnmanagedRepairAppend {
    fn for_observation(
        observed: &CellGroupQuorumMembership,
        transport: RaftTransport,
        standby: Option<UnmanagedStandby>,
        deadline: u64,
    ) -> Result<Self, LogError> {
        if !observed.root().is_active() || observed.membership().fleet_status().is_some() {
            return Err(invalid());
        }
        Ok(Self {
            term: observed.barrier().term,
            revision: observed.membership().revision(),
            deadline,
            transport: Arc::new(transport),
            standby,
        })
    }

    pub(super) fn append(
        &self,
        term: Term,
        revision: LogIndex,
        domain: &crate::asyncrt::DomainToken,
        append: impl FnOnce() -> raft::Result<()>,
    ) -> Result<raft::Result<()>, RuntimeError> {
        if term != self.term || revision != self.revision {
            return Err(RuntimeError::StaleCompletion);
        }
        // The synchronous append owns this guard through the deadline check.
        // The append must not call back into transport while it holds the lock.
        let _routing = self
            .transport
            .lock_unmanaged_repair(self.standby.as_ref())?;
        let now = domain.mono_ms().map_err(|_| RuntimeError::Closed)?;
        if now >= self.deadline {
            return Err(RuntimeError::DeadlineExceeded);
        }
        Ok(append())
    }
}

impl CellGroupMembershipChange {
    pub(crate) fn require_retained_leader(&mut self, term: Term, deadline: u64) {
        self.movement_promotion = Some((term, deadline));
    }

    fn wrap(route: &GroupRoute, mut change: ConfChangeV2) -> Result<Self, LogError> {
        let intent = Intent {
            domain: "cellule-cell-group-membership-1".into(),
            route: binding(route)?,
            intent: String::from_utf8(change.context.to_vec()).map_err(|_| invalid())?,
        };
        change.context = serde_json::to_vec(&intent).map_err(|_| invalid())?.into();
        validate(&change, route)?;
        Ok(Self {
            change,
            unmanaged: None,
            movement_promotion: None,
        })
    }

    pub fn new(
        route: &GroupRoute,
        membership: &GroupMembership,
        mut change: ConfChangeV2,
        joins: &[JoiningMember],
    ) -> Result<Self, LogError> {
        if !change.context.is_empty() || change.changes.len() > 32 {
            return Err(invalid());
        }
        membership.bind_change(&mut change, joins)?;
        Self::wrap(route, change)
    }

    /// Enrollment requires the exact catalog capability. A serialized binding
    /// is descriptive and cannot authorize an unmanaged group to join a fleet.
    pub fn fleet_enrollment(
        route: &GroupRoute,
        membership: &GroupMembership,
        conf: &ConfState,
        authorization: &crate::raft::fleet_catalog::FleetGroupAuthorization,
    ) -> Result<Self, LogError> {
        if !authorization.matches_scope(&route.history)
            || authorization.history_digests() != (route.birth_digest, route.schema_digest)
        {
            return Err(invalid());
        }
        let mut change = ConfChangeV2::default();
        membership.bind_fleet_enrollment(&mut change, conf, authorization.binding())?;
        Self::wrap(route, change)
    }

    /// Consume the next catalog-selected permit without changing membership.
    /// Completion must be observed after durable apply; admission is not a fence.
    pub fn fleet_fence(
        route: &GroupRoute,
        membership: &GroupMembership,
        conf: &ConfState,
        authorization: &crate::raft::fleet_catalog::FleetPermitAuthorization,
    ) -> Result<Self, LogError> {
        if !authorization.matches_scope(&route.history) {
            return Err(invalid());
        }
        let mut change = ConfChangeV2::default();
        membership.bind_fleet_fence(&mut change, conf, authorization.permit())?;
        Self::wrap(route, change)
    }

    /// Start one whole-group learner repair under its rooted physical debt.
    /// The owning RawNode additionally checks readiness and actual catch-up.
    pub fn managed_repair_start(
        route: &GroupRoute,
        membership: &GroupMembership,
        conf: &ConfState,
        plan: &crate::raft::member_state::RepairPlan,
        authorization: &crate::raft::fleet_catalog::FleetPermitAuthorization,
    ) -> Result<Self, LogError> {
        if !authorization.matches_scope(&route.history)
            || authorization.target_boot().is_none_or(|boot| {
                boot.node != plan.replacement.node.bytes()
                    || boot.disk != plan.replacement.disk.bytes()
                    || boot.validate().is_err()
            })
        {
            return Err(invalid());
        }
        let mut change = ConfChangeV2::default();
        membership.bind_managed_repair_start(&mut change, conf, plan, authorization.permit())?;
        Self::wrap(route, change)
    }

    /// Continue the same consumed permit through joint consensus or abort.
    pub fn managed_repair_step(
        route: &GroupRoute,
        membership: &GroupMembership,
        conf: &ConfState,
        id: cellule_logic::consensus::ProposalId,
        step: crate::raft::member_state::RepairStep,
        authorization: &crate::raft::fleet_catalog::FleetPermitAuthorization,
    ) -> Result<Self, LogError> {
        if !authorization.matches_scope(&route.history) {
            return Err(invalid());
        }
        let mut change = ConfChangeV2::default();
        membership.bind_managed_repair_step(&mut change, conf, id, step, authorization.permit())?;
        Self::wrap(route, change)
    }

    pub(crate) fn unmanaged_repair_start(
        observed: &CellGroupQuorumMembership,
        plan: &RepairPlan,
        transport: RaftTransport,
        standby: UnmanagedStandby,
        deadline: u64,
    ) -> Result<Self, LogError> {
        if standby.history != observed.replica().scope
            || standby.learner.is_some()
            || standby.identity.node != plan.replacement.node
            || standby.identity.disk != plan.replacement.disk
        {
            return Err(invalid());
        }
        let mut change = ConfChangeV2::default();
        observed
            .membership()
            .bind_repair_start(&mut change, observed.configuration(), plan)?;
        let mut change = Self::wrap(observed.root().route(), change)?;
        change.unmanaged = Some(Box::new(UnmanagedRepairAppend::for_observation(
            observed,
            transport,
            Some(standby),
            deadline,
        )?));
        Ok(change)
    }

    pub(crate) fn unmanaged_repair_step(
        observed: &CellGroupQuorumMembership,
        plan: &RepairPlan,
        started_at: LogIndex,
        step: RepairStep,
        transport: RaftTransport,
        standby: Option<UnmanagedStandby>,
        deadline: u64,
    ) -> Result<Self, LogError> {
        let repair = observed.membership().repair_status()?.ok_or_else(invalid)?;
        if repair.plan != *plan
            || repair.started_at != started_at
            || observed.membership().revision() != repair.changed_at
            || (step == RepairStep::PromoteAndRemove) != standby.is_some()
            || standby.as_ref().is_some_and(|standby| {
                standby.history != observed.replica().scope
                    || standby.learner != Some(plan.replacement.member)
                    || standby.identity.node != plan.replacement.node
                    || standby.identity.disk != plan.replacement.disk
            })
        {
            return Err(invalid());
        }
        let mut change = ConfChangeV2::default();
        observed.membership().bind_repair_step(
            &mut change,
            observed.configuration(),
            plan.id,
            step,
        )?;
        let mut change = Self::wrap(observed.root().route(), change)?;
        change.unmanaged = Some(Box::new(UnmanagedRepairAppend::for_observation(
            observed, transport, standby, deadline,
        )?));
        Ok(change)
    }

    pub(crate) fn bytes(&self) -> usize {
        self.change.compute_size() as usize + 4096
    }
}

/// Bound repeated fields before protobuf allocation. Unknown fields and duplicate
/// singular fields refuse; each nested member change has a fixed small bound.
fn scan(bytes: &[u8]) -> Result<(), LogError> {
    fn varint(bytes: &[u8], at: &mut usize) -> Result<u64, LogError> {
        let mut value = 0;
        for shift in (0..70).step_by(7) {
            let byte = *bytes.get(*at).ok_or_else(invalid)?;
            *at += 1;
            if shift == 63 && byte > 1 {
                return Err(invalid());
            }
            value |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(value);
            }
        }
        Err(invalid())
    }
    if bytes.len() > MAX_CHANGE_BYTES {
        return Err(LogError::Overloaded);
    }
    let (mut at, mut count, mut transition, mut context) = (0, 0, false, false);
    while at < bytes.len() {
        match varint(bytes, &mut at)? {
            8 if !transition => {
                transition = true;
                if varint(bytes, &mut at)? > 2 {
                    return Err(invalid());
                }
            }
            tag @ (18 | 26) => {
                let length = usize::try_from(varint(bytes, &mut at)?).map_err(|_| invalid())?;
                if tag == 18 {
                    count += 1;
                    if count > 32 || length > 32 {
                        return Err(invalid());
                    }
                } else {
                    if context || length > MAX_CONTEXT_BYTES {
                        return Err(invalid());
                    }
                    context = true;
                }
                at = at
                    .checked_add(length)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(invalid)?;
            }
            _ => return Err(invalid()),
        }
    }
    Ok(())
}

fn validate(change: &ConfChangeV2, route: &GroupRoute) -> Result<ConfChangeV2, LogError> {
    if change.compute_size() as usize > MAX_CHANGE_BYTES
        || change.changes.len() > 32
        || change.get_unknown_fields().iter().next().is_some()
        || change
            .changes
            .iter()
            .any(|item| item.get_unknown_fields().iter().next().is_some())
    {
        return Err(invalid());
    }
    let mut decoded = change.clone();
    if change.context.is_empty() {
        if !change.changes.is_empty()
            || change.get_transition() != raft::prelude::ConfChangeTransition::Auto
        {
            return Err(invalid());
        }
        return Ok(decoded); // Only a committed auto-leave is accepted by transition().
    }
    if change.context.len() > MAX_CONTEXT_BYTES {
        return Err(invalid());
    }
    let intent: Intent = serde_json::from_slice(&change.context).map_err(|_| invalid())?;
    if intent.domain != "cellule-cell-group-membership-1"
        || intent.route != binding(route)?
        || serde_json::to_vec(&intent).map_err(|_| invalid())? != change.context
    {
        return Err(invalid());
    }
    decoded.context = intent.intent.into_bytes().into();
    Ok(decoded)
}

pub(crate) fn decode(entry: &Entry, route: &GroupRoute) -> Result<ConfChangeV2, LogError> {
    if entry.get_entry_type() != EntryType::EntryConfChangeV2 {
        return Err(invalid());
    }
    scan(&entry.data)?;
    let change = ConfChangeV2::parse_from_bytes(&entry.data).map_err(|_| invalid())?;
    // Reject duplicate nested fields and noncanonical encodings as well as
    // the outer framing checked before allocation. All local writers use this
    // same protobuf serializer, including Raft's empty automatic leave.
    if change.write_to_bytes().map_err(|_| invalid())? != entry.data {
        return Err(invalid());
    }
    validate(&change, route)
}

pub(crate) struct Transition {
    pub conf: ConfState,
    pub membership: GroupMembership,
    pub unmanaged_repair: bool,
}

impl super::ManifestTree {
    /// Prepare the unchanged cell root and new configuration revision for one
    /// canonical membership entry. This proves data preparation only; the Raft
    /// owner must validate its committed entry/ticket and atomically persist the
    /// matching configuration and membership before acknowledging application.
    pub fn prepare_membership(
        &self,
        pages: &super::ManifestPageStore,
        previous: &super::PreparedGroupManifest,
        entry: &Entry,
        before: &ConfState,
        membership: &GroupMembership,
    ) -> Result<super::PreparedGroupManifest, super::ManifestError> {
        if !previous.marker().is_active() {
            return Err(super::ManifestError::Invalid("recovery is not activated"));
        }
        let mut prepared = self.prepare_unchanged(
            pages,
            previous,
            crate::raft::completion::entry_position(entry),
        )?;
        if previous.marker().membership_revision() != membership.revision().get() {
            return Err(super::ManifestError::Invalid(
                "membership preparation revision",
            ));
        }
        membership
            .validate(before, previous.marker().position().index.get())
            .map_err(|e| super::ManifestError::Io(std::io::Error::other(e)))?;
        transition(entry, self.route(), before, membership)
            .map_err(|e| super::ManifestError::Io(std::io::Error::other(e)))?;
        prepared.marker.membership_revision = entry.index;
        prepared.marker.check()?;
        Ok(prepared)
    }
}

pub(crate) fn transition(
    entry: &Entry,
    route: &GroupRoute,
    before: &ConfState,
    membership: &GroupMembership,
) -> Result<Transition, LogError> {
    let change = decode(entry, route)?;
    if change.context.is_empty() && (before.voters_outgoing.is_empty() || !before.auto_leave) {
        return Err(invalid());
    }
    let unmanaged_repair = membership.admit_group(&change, before, &route.history)?;
    let mut tracker = ProgressTracker::new(1);
    restore_configuration(&mut tracker, 1, before).map_err(|_| invalid())?;
    let mut changer = Changer::new(&tracker);
    let (conf, progress) = if change.leave_joint() {
        changer.leave_joint()
    } else if let Some(auto) = change.enter_joint() {
        changer.enter_joint(auto, &change.changes)
    } else {
        changer.simple(&change.changes)
    }
    .map_err(|_| invalid())?;
    tracker.apply_conf(conf, progress, 1);
    let conf = tracker.conf().to_conf_state();
    let membership = membership.applied(&change, before, &conf, LogIndex::new(entry.index))?;
    Ok(Transition {
        conf,
        membership,
        unmanaged_repair,
    })
}
