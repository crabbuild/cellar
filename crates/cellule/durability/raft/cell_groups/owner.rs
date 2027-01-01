// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One physical group owns one RawNode. The node scheduler executes the emitted
//! effects; this owner performs no image I/O and starts no per-cell tasks.

use super::{
    commit_news::{CommitNews, HOLD_MS},
    hibernate::{
        LocalParkChange, LocalParkRecord, ParkAcknowledgement, ParkPreparation, ParkPrepareRequest,
        MAX_PARK_NEGOTIATION_MS,
    },
    CellGroupBootstrapPermit, GroupManifest, GroupParkCut, ParkCertificate,
    PreparedCellGroupCheckpoint, PreparedGroupManifest, PreparedLocalCellGroupCheckpoint,
};
use crate::application::consensus::group_protocol::{
    CellGroupEntry, GroupCommand, GroupEntryBinding, GroupEntryLimits,
};
use crate::raft::{
    cache::{ConsensusStorage, GroupLog, GroupWrite, SnapshotChange},
    completion::{entry_digest, entry_position, RuntimeError},
    leader_advice::LeaderAdvice,
    options::RaftRuntimeOptions,
    storage::ReplicaLog,
};
use ::raft::{prelude::*, Config, LightReady, RawNode, Ready, StateRole, Storage};
use cellule_logic::{
    cell_group::*,
    cell_group_placement::WriteHeat,
    consensus::{LogIndex, LogPosition, MemberId, OperationId, ReplicaIdentity, Term},
};
use protobuf::Message as _;
use rand::RngCore as _;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering},
        Arc, Weak,
    },
};

struct Lease(Arc<AtomicBool>);

impl Drop for Lease {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// One applied root on its way to the engine. Entries applied meanwhile extend
/// the serving root only; they never change what this one selects.
struct RootSettlement {
    root: PreparedGroupManifest,
    stage: SettlementStage,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SettlementStage {
    /// The runtime writes and syncs the root's files.
    Running,
    /// One pending Ready may carry the root's engine write.
    Ready,
    Standalone,
}

/// The root a new settlement must write and sync, off the owner's turn.
pub(super) struct RootWork {
    pub(super) root: PreparedGroupManifest,
    /// Present when the root exists only in memory so far.
    pub(super) applier: Option<super::CellGroupApplier>,
}

/// Entries applied only in memory since the last root left for the engine.
#[derive(Clone, Copy, Default)]
struct Unwritten {
    entries: u64,
    bytes: usize,
}

impl Unwritten {
    fn full(self) -> bool {
        self.entries >= MAX_UNWRITTEN_ENTRIES || self.bytes >= MAX_UNWRITTEN_BYTES
    }
}

#[derive(Clone)]
pub struct CellGroupTicket {
    lease: Arc<Lease>,
    sequence: u64,
    position: LogPosition,
    digest: [u8; 32],
    // A live owner can prepare an already durable log entry before its
    // commit-only metadata joins the applied-root sync. This is not serving
    // authority and is never restored from disk or accepted from a peer.
    pending_commit: Option<HardState>,
    // Only for preparation of this exact quorum-committed entry while this
    // owner still has its append in flight. Never reconstructed on restart.
    replicated: Option<Arc<Entry>>,
    pub(super) admission: Option<Arc<crate::raft::budget::Permit>>,
    pub(crate) preparation: Option<Arc<crate::raft::budget::Permit>>,
    pub(crate) prepared_image: Option<Arc<crate::raft::execution::CellPreparedImage>>,
    pub(crate) prefetch: Option<Arc<std::sync::OnceLock<CellGroupApplyPrefetch>>>,
}

/// Preparation hint for one exact, already committed successor. It supplies no
/// publication or execution authority; the successor keeps its own apply ticket.
pub(crate) struct CellGroupApplyPrefetch {
    pub(crate) position: LogPosition,
    pub(crate) digest: [u8; 32],
    pub(crate) encoded_bytes: usize,
    pub(crate) pending_commit: Option<HardState>,
    pub(crate) prepared_image: Option<Weak<crate::raft::execution::CellPreparedImage>>,
}

impl CellGroupTicket {
    pub fn position(&self) -> LogPosition {
        self.position
    }

    pub(super) fn waits_for_local_append(&self) -> bool {
        self.replicated.is_some()
    }

    pub fn entry_digest(&self) -> [u8; 32] {
        self.digest
    }

    fn matches(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.lease, &other.lease)
            && self.sequence == other.sequence
            && self.position == other.position
            && self.digest == other.digest
            && self.pending_commit == other.pending_commit
            && self.replicated == other.replicated
            && match (&self.prefetch, &other.prefetch) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
    }

    pub(super) fn covers_committed_entry(
        &self,
        group: &GroupLog<GroupHistory>,
        cache: &crate::raft::cache::CachedGroup,
        entry: &Entry,
    ) -> bool {
        if let Some(replicated) = &self.replicated {
            return Arc::ptr_eq(&self.lease.0, &group.consensus_claimed)
                && self.lease.0.load(Ordering::Acquire)
                && replicated.as_ref() == entry
                && (entry.term == cache.hard_state.term || entry.index <= cache.hard_state.commit)
                && (entry.index > cache.last_index()
                    || cache.entries.get(&entry.index) == Some(entry));
        }
        cache.entries.get(&entry.index) == Some(entry)
            && self.covers_committed_index(
                group,
                cache,
                self.position.index.get(),
                self.pending_commit.as_ref(),
            )
    }

    pub(super) fn covers_prefetch(
        &self,
        group: &GroupLog<GroupHistory>,
        cache: &crate::raft::cache::CachedGroup,
        next: &CellGroupApplyPrefetch,
    ) -> bool {
        self.covers_committed_index(
            group,
            cache,
            next.position.index.get(),
            next.pending_commit.as_ref(),
        )
    }

    fn covers_committed_index(
        &self,
        group: &GroupLog<GroupHistory>,
        cache: &crate::raft::cache::CachedGroup,
        index: u64,
        pending: Option<&HardState>,
    ) -> bool {
        cache.hard_state.commit >= index
            || (Arc::ptr_eq(&self.lease.0, &group.consensus_claimed)
                && self.lease.0.load(Ordering::Acquire)
                && pending.is_some_and(|hard| {
                    hard.term == cache.hard_state.term
                        && hard.vote == cache.hard_state.vote
                        && hard.commit >= index
                        && hard.commit <= cache.last_index()
                }))
    }
}

/// Exact bounded-worker admission, never a sync or output proof.
#[derive(Clone)]
pub(super) struct PersistAdmission {
    queued: Arc<AtomicU64>,
    sequence: u64,
}

impl PersistAdmission {
    pub(super) fn queued(self) {
        self.queued.store(self.sequence, Ordering::Release);
    }
}

/// Physical work retains the owner lease even if its awaiting client is dropped.
/// The engine request also retains that lease until sync/publication finishes.
pub struct CellGroupPersist {
    log: ReplicaLog,
    pub(super) ticket: CellGroupTicket,
    pub(super) write: GroupWrite<GroupHistory>,
    pub(super) admission: Option<PersistAdmission>,
}

pub struct CellGroupPersisted {
    pub(super) ticket: CellGroupTicket,
    pub(super) sequence: u64,
}

impl CellGroupPersist {
    /// Execute through the existing node-wide persistence worker. A lost waiter
    /// cannot advance the owner; its pending work must settle or restart recover.
    pub async fn run(self) -> Result<CellGroupPersisted, RuntimeError> {
        let operation = OperationId::new(self.ticket.sequence);
        let admission = self.admission.clone();
        let receipt = self
            .log
            .persist_cells_with_admission(operation, vec![self.write], move || {
                if let Some(admission) = admission {
                    admission.queued();
                }
            })
            .await?;
        Ok(CellGroupPersisted {
            ticket: self.ticket,
            sequence: receipt.sequence,
        })
    }
}

#[derive(Clone)]
pub struct CellGroupApply {
    pub ticket: CellGroupTicket,
    pub entry: Entry,
    pub base: PreparedGroupManifest,
}

/// Snapshot admission does not establish persistence or serving authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CellGroupSnapshotAdmission {
    /// Raft selected the verified snapshot; persistence is still outstanding.
    Restoring,
    /// Raft retained its log. Any resulting hard state/messages still need sync.
    Ignored,
}

pub enum CellGroupEffect {
    Persist(Box<CellGroupPersist>),
    Message(Message),
    Apply(Box<CellGroupApply>),
    Applied {
        ticket: CellGroupTicket,
        manifest: Box<GroupManifest>,
        /// The engine persists this root. Otherwise a later `RootPersisted`
        /// reports it, or a root above it.
        durable: bool,
    },
    CheckpointInstalled {
        manifest: Box<GroupManifest>,
    },
    CheckpointPublished {
        manifest: Box<GroupManifest>,
    },
    /// The engine now persists this previously applied root. Durable-root
    /// consumers such as archive may advance; serving state is unchanged.
    RootPersisted {
        manifest: Box<GroupManifest>,
    },
    /// A barrier to wait for, not permission to serve a cell. The dispatcher
    /// must recheck owner/term and pin an applied coherent cell view.
    ReadIndex {
        term: Term,
        index: LogIndex,
        context: Vec<u8>,
    },
}

impl CellGroupEffect {
    pub(super) fn bytes(&self) -> usize {
        4096 + match self {
            Self::Persist(work) => work.write.estimated_bytes().unwrap_or(usize::MAX - 4096),
            Self::Message(message) => message.compute_size() as usize,
            Self::Apply(work) => work.entry.compute_size() as usize + work.base.reserved_bytes(),
            Self::ReadIndex { context, .. } => context.len(),
            Self::Applied { .. }
            | Self::CheckpointInstalled { .. }
            | Self::CheckpointPublished { .. }
            | Self::RootPersisted { .. } => 1024,
        }
    }
}

#[derive(Clone, Debug)]
pub struct CellGroupProposal {
    pub group: GroupHistory,
    pub position: LogPosition,
    pub digest: [u8; 32],
}

#[derive(Clone, Debug)]
pub struct CellGroupStatus {
    pub term: Term,
    pub leader: Option<u64>,
    pub applied: LogPosition,
    pub committed: LogIndex,
    pub ready: bool,
    /// Highest Raft log index this replica has compacted into its local
    /// snapshot; it no longer retains entries at or below it. `None` for a
    /// status decoded from a peer, which does not carry it. A local
    /// observation only: it grants no authority and proves no archive coverage.
    pub reclaimed: Option<LogIndex>,
    /// Position of the root this replica has persisted locally; `applied` may
    /// lead it while ordinary mutations await their root write. `None` for a
    /// status decoded from a peer. A local observation only: it grants no
    /// authority and proves no archive coverage.
    pub durable: Option<LogPosition>,
}

/// A historical witness that a pending child committed and durably applied
/// a fresh-term barrier. Only its Raft owner can construct this proof.
#[derive(Clone)]
pub struct TransferChildQuorum {
    marker: GroupManifest,
    leader: super::InstalledTransferVoter,
}

impl TransferChildQuorum {
    pub(crate) fn into_parts(self) -> (GroupManifest, super::InstalledTransferVoter) {
        (self.marker, self.leader)
    }
}

/// Admission is distinct from a seal committed and selected by this owner.
pub enum CellGroupSealOutcome {
    Accepted(CellGroupProposal),
    Applied(super::GroupSourceSeal),
}

/// The exact retirement is either proposed or durably applied.
pub enum CellGroupSourceRetirement {
    Accepted(CellGroupProposal),
    Applied(Box<super::CellGroupSourceRetirementAck>),
}

/// Admission is distinct from activation committed and selected by this owner.
pub enum CellGroupRecoveryActivation {
    Accepted(CellGroupProposal),
    Applied(Box<super::CellGroupRecoveryActivationAck>),
}

/// An admitted activation proposal or its durable applied position.
pub enum CellGroupTransferActivation {
    Accepted(CellGroupProposal),
    Applied(Box<super::CellGroupTransferActivationAck>),
}

/// One bounded run of current-term appends. The physical write covers
/// `through`. Later Ready entries own reservations in `next` until the same
/// persistence worker can take them together. Raft receives the cumulative
/// Ready number only once all the corresponding entries are on this disk.
struct Replication {
    number: u64,
    through: u64,
    next: Option<Box<GroupWrite<GroupHistory>>>,
    needs_written_base: bool,
}

enum Phase {
    Ready(Box<Ready>, Term),
    Replicating(Replication),
    Light(LightReady),
    Apply(CellGroupTicket, Box<PreparedGroupManifest>, bool),
    Checkpoint(
        PreparedLocalCellGroupCheckpoint,
        bool,
        Arc<super::archive_compaction::ArchiveCompactionAdmission>,
    ),
    /// Persist this applied root, then continue with the held phase, if any.
    Root(Box<PreparedGroupManifest>, bool, Option<Box<Phase>>),
}

/// Applied roots that may lead the durable root. This bounds replay after a
/// crash and the committed log suffix a flush must find cached. At 500 ops/s
/// the 32-entry cap made root settlement the next limit (3,898 settlements
/// at 73 ms mean); 64 let the 600 ops/s warmup pass but its measurement
/// still saturated. 128 cut 600 ops/s election timeouts from 45 to 15 and
/// ambiguous commands from 41 to 3; 256 halves the cap-bound frequency
/// again while replay stays bounded by the same cached suffix. A group whose
/// page quota holds fewer unsealed roots flushes earlier: each one keeps its
/// manifest pages from collection, and exhausting the quota fails the group.
const MAX_LAZY_ENTRIES: u64 = 256;

/// How long an in-memory root may wait for its write unless the runtime sets
/// its own seal interval. One write covers every commit in between, and a
/// crashed replica replays at most about this much of its synced log.
const UNWRITTEN_ROOT_MS: u64 = 5000;

/// Entries and change bytes that start a root's write sooner. While that write
/// runs, as much again may apply before the group waits for it.
const MAX_UNWRITTEN_ENTRIES: u64 = 8192;
const MAX_UNWRITTEN_BYTES: usize = 32 * 1024 * 1024;

/// Entries applied in one owner turn, so other groups on this runtime wait
/// at most a few milliseconds.
const MAX_IN_MEMORY_RUN: usize = 64;

/// Ticks for which a refused durable-root consumer keeps every root durable.
const DURABLE_WANTED_TICKS: u8 = 4;

struct ConfigurationFence {
    index: u64,
    announced: bool,
}

/// Local evidence that the leader synced its exact certificate selection.
pub(crate) struct SelectedParkCertificate {
    certificate: Box<ParkCertificate>,
    #[cfg(test)]
    sync_sequence: u64,
}

impl SelectedParkCertificate {
    pub(crate) fn certificate(&self) -> &ParkCertificate {
        &self.certificate
    }

    #[cfg(test)]
    pub(crate) fn sync_sequence(&self) -> u64 {
        self.sync_sequence
    }
}

struct PendingPark {
    request: ParkPrepareRequest,
    preparation: ParkPreparation,
    abort: Option<LogPosition>,
}

struct PendingApply {
    entry: Entry,
    queued_at_ms: u64,
}

pub struct CellGroupOwner {
    log_admission: super::log_admission::LogAdmission,
    // Shared by all groups attached to the same host runtime. A standalone
    // owner has no node drain. This never changes voting membership.
    pub(super) handoffs_closed: Option<Arc<AtomicBool>>,
    leader_term: Arc<AtomicU64>,
    source_epoch: Arc<AtomicU64>,
    source_identity: (u64, u64),
    source_observed: Option<(u64, u64, u64)>,
    lease: Arc<Lease>,
    log: ReplicaLog,
    group: GroupLog<GroupHistory>,
    node: RawNode<ConsensusStorage>,
    current: PreparedGroupManifest,
    /// The root the engine selects. Only this owner writes the group's root, so
    /// checkpoints and archive can take this cut while `current` leads it.
    durable: PreparedGroupManifest,
    deferred_apply: Option<super::DeferredApply>,
    checkpoint: Option<PreparedCellGroupCheckpoint>,
    options: RaftRuntimeOptions,
    phase: Option<Phase>,
    waiting: Option<CellGroupTicket>,
    persistence_admitted: Arc<AtomicU64>,
    // A leader's retained SQL preparation can join commit metadata to its root
    // publication. Follower and administrative acknowledgements keep their
    // existing barriers; term/vote, entries and snapshots always sync first.
    deferred_commit: Option<HardState>,
    effects: VecDeque<CellGroupEffect>,
    commit_news: CommitNews,
    deliveries: Vec<Weak<crate::raft::budget::Permit>>,
    configuration_fence: Option<ConfigurationFence>,
    apply: VecDeque<PendingApply>,
    workload_owner: [u8; 16],
    admitted_writes: u64,
    applied_writes: u64,
    write_heat: WriteHeat,
    apply_bytes: usize,
    applying: Option<CellGroupTicket>,
    next_ticket: u64,
    last_sync: u64,
    failed: Option<RuntimeError>,
    proposals: super::proposal_admission::ProposalAdmission,
    pub(super) proposal_budget: Arc<crate::raft::budget::Budget>,
    prepared_only: bool,
    managed_recovery_fenced: bool,
    activation_proposal: Option<Box<(Term, CellGroupProposal)>>,
    retirement_proposal: Option<Box<(Term, CellGroupProposal)>>,
    pending_seal: Option<Box<(Term, [u8; 32], CellGroupProposal)>>,
    pending_park: Option<Box<PendingPark>>,
    parked: Option<ParkGeneration>,
    waking_after: Option<LogIndex>,
    // One prior self-vote or the unvoted genesis minimum selects a candidate.
    // This is only a bounded hint; campaigning needs PreVote and quorum votes.
    startup_candidate: bool,
    // Readers outside this owner find it through the group's shared state.
    shared_advice: Option<Arc<LeaderAdvice>>,
    // Durable ticks left after a durable-root consumer was refused while the
    // applied root led. Apply persists every root meanwhile, so a retry cannot
    // starve behind later lazy entries.
    durable_wanted: AtomicU8,
    // Applied index an idle tick or a durable-root consumer wants persisted.
    flush_through: u64,
    unwritten: Unwritten,
    // Mono time when the oldest applied entry not yet covered by a settling
    // or durable root was applied. `None` while there is none or its age is
    // unknown. Only the seal interval reads it; every other flush ignores it.
    root_unsealed_since_ms: Option<u64>,
    // Runtime-only file work. While it runs the exact root stays pinned. Raft
    // Ready processing continues, and so does in-memory apply.
    root_settlement: Option<RootSettlement>,
    // A Ready write carrying the applied root, and a persisted root not yet
    // reported to the controller.
    folded_root: Option<Box<PreparedGroupManifest>>,
    persisted_root: Option<Box<GroupManifest>>,
    // Optional time-bounded leader lease for linearizable cell reads.
    read_lease: super::read_lease::ReadLease,
}

impl CellGroupOwner {
    /// Attach a durably claimed member with a completely verified selected
    /// root. The catalog permit is revalidated; serving additionally waits for
    /// the current term's committed/applied Raft barrier. Managed members and
    /// ordinary snapshot messages remain closed; step_checkpoint requires the
    /// exact independently verified destination closure.
    pub async fn start(
        permit: CellGroupBootstrapPermit,
        current: PreparedGroupManifest,
        options: RaftRuntimeOptions,
        seed: [u8; 32],
    ) -> Result<Self, RuntimeError> {
        options.validate(permit.log().limits())?;
        let group = permit.group().clone();
        group
            .consensus_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| RuntimeError::AlreadyAttached)?;
        let lease = Arc::new(Lease(group.consensus_claimed.clone()));
        Box::pin(permit.revalidate())
            .await
            .map_err(|e| RuntimeError::Invalid(e.to_string()))?;
        Box::pin(permit.log().close_retained_park(&group)).await?;
        let cache = group.read()?;
        if current
            .marker()
            .source_seal()
            .and_then(|seal| seal.retirement())
            .is_some()
        {
            return Err(RuntimeError::NotReady);
        }
        if !Arc::ptr_eq(&current.engine_owner, &group.owner)
            || cache.group_manifest.as_ref() != Some(current.marker())
            || current.marker().route() != permit.route()
            || !cache.membership.permits_group(group.identity())
            || cache.conf_state.voters.len() + cache.conf_state.learners.len()
                > options.max_members_per_group
        {
            return Err(RuntimeError::Invalid(
                "cell-group startup closure/member".into(),
            ));
        }
        let waking_after = cache
            .local_park
            .as_ref()
            .and_then(LocalParkRecord::wake_floor)
            .filter(|floor| {
                current.marker().position().index <= *floor
                    || current.marker().position().term.get() != cache.hard_state.term
            });
        let startup_candidate = super::startup::candidate(
            &cache.hard_state,
            &cache.conf_state,
            current.marker().position(),
        ) == Some(group.identity().member);
        // No leader exists at genesis term 1. An acknowledgement is sent only
        // after its leader's term is durable here.
        let acknowledged = cache.hard_state.term > 1;
        tracing::debug!(
            target: "cellule::raft::startup_election",
            group = %hex::encode(&group.identity().scope.group.bytes()[..4]),
            member = group.identity().member.get(),
            term = cache.hard_state.term,
            vote = cache.hard_state.vote,
            commit = cache.hard_state.commit,
            startup_candidate,
            "group owner opened"
        );
        drop(cache);
        current
            .require_checkpoint(&group)
            .map_err(|e| RuntimeError::Invalid(e.to_string()))?;
        let config = raft_config(
            &options,
            group.identity().member,
            current.marker().position().index.get(),
        );
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let node = RawNode::new_with_election_seed(
            &config,
            group.consensus_storage(),
            &logger,
            Some(seed),
        )?;
        let mut workload_owner = [0; 16];
        crate::asyncrt::rng("cell-group-workload-owner").fill_bytes(&mut workload_owner);
        // A reopened member may have acknowledged a lease it no longer knows.
        let read_lease = super::read_lease::ReadLease::new(
            options.lease_reads,
            options.tick_interval_ms,
            permit
                .log()
                .domain()
                .mono_ms()
                .map_err(|_| RuntimeError::Closed)?,
            acknowledged,
        );
        let leader_term = Arc::new(AtomicU64::new(0));
        group.leadership.publish(&leader_term);
        Ok(Self {
            log_admission: Default::default(),
            handoffs_closed: None,
            leader_term,
            source_epoch: Arc::new(AtomicU64::new(1)),
            source_identity: (0, 0),
            source_observed: None,
            lease,
            log: permit.log().clone(),
            group,
            node,
            durable: current.clone(),
            current,
            deferred_apply: None,
            checkpoint: None,
            proposal_budget: crate::raft::budget::Budget::new(
                options.max_request_bytes,
                options.max_requests,
            ),
            options,
            phase: None,
            waiting: None,
            deferred_commit: None,
            persistence_admitted: Arc::new(AtomicU64::new(0)),
            effects: VecDeque::new(),
            commit_news: CommitNews::default(),
            deliveries: Vec::new(),
            configuration_fence: None,
            apply: VecDeque::new(),
            workload_owner,
            admitted_writes: 0,
            applied_writes: 0,
            write_heat: WriteHeat::default(),
            apply_bytes: 0,
            applying: None,
            next_ticket: 0,
            last_sync: 0,
            failed: None,
            proposals: Default::default(),
            prepared_only: false,
            managed_recovery_fenced: permit.managed_recovery_fenced(),
            activation_proposal: None,
            retirement_proposal: None,
            pending_seal: None,
            pending_park: None,
            parked: None,
            waking_after,
            startup_candidate,
            shared_advice: None,
            durable_wanted: AtomicU8::new(0),
            flush_through: 0,
            unwritten: Unwritten::default(),
            root_unsealed_since_ms: None,
            root_settlement: None,
            folded_root: None,
            persisted_root: None,
            read_lease,
        })
    }

    /// Apply ordinary committed entries in memory and leave their files to one
    /// later write through `applier`, which owns this group's stores. A zero
    /// seal interval keeps writing them before each root serves.
    pub(super) fn defer_apply(
        &mut self,
        applier: &super::CellGroupApplier,
    ) -> Result<(), RuntimeError> {
        if self.options.root_seal_interval_ms == Some(0) {
            return Ok(());
        }
        self.deferred_apply = super::DeferredApply::new(applier)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        self.group
            .defers_images
            .store(self.deferred_apply.is_some(), Ordering::Release);
        Ok(())
    }

    fn finish_log_admission(
        &mut self,
        next: super::log_admission::Prospective,
    ) -> Result<(), RuntimeError> {
        if let Err(error) = self.log_admission.finish(&self.group, &self.node, next) {
            self.failed = Some(error.clone());
            self.revoke_execution();
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn revoke_execution(&mut self) {
        self.leader_term.store(0, Ordering::Release);
        self.source_epoch.store(0, Ordering::Release);
        self.shared_advice = None;
        self.proposals.clear();
        self.activation_proposal = None;
        self.retirement_proposal = None;
        self.pending_seal = None;
        self.pending_park = None;
    }

    fn advance_source_epoch(&self) {
        if self
            .source_epoch
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |epoch| {
                (epoch != 0).then(|| epoch.checked_add(1)).flatten()
            })
            .is_err()
        {
            // Exhaustion or revocation never rearms an old read capability.
            self.source_epoch.store(0, Ordering::Release);
        }
    }

    fn incoming_voter(&self) -> bool {
        self.node
            .raft
            .prs()
            .conf()
            .voters()
            .contains_incoming(self.node.raft.id)
    }

    /// End every authority issued so far, even if this term goes on.
    fn renew_leader_fence(&mut self) {
        self.leader_term.store(0, Ordering::Release);
        self.leader_term = Arc::new(AtomicU64::new(0));
        self.group.leadership.publish(&self.leader_term);
        self.source_observed = None;
        self.advance_source_epoch();
    }

    fn refresh_execution_fence(&mut self) {
        // An established outgoing protocol leader can still finish Joint.
        // An outgoing-only follower cannot start a new election.
        if !self.incoming_voter()
            && matches!(
                self.node.raft.state,
                StateRole::Candidate | StateRole::PreCandidate
            )
        {
            self.node.raft.become_follower(self.node.raft.term, 0);
        }
        if self.node.raft.leader_id != 0 || self.node.raft.state != StateRole::Follower {
            self.startup_candidate = false;
        }
        let source = (self.node.raft.term, self.node.raft.leader_id);
        if source != self.source_identity {
            tracing::debug!(
                target: "cellule::raft::startup_election",
                group = %hex::encode(&self.group.identity().scope.group.bytes()[..4]),
                member = self.group.identity().member.get(),
                term = self.node.raft.term,
                leader = self.node.raft.leader_id,
                state = ?self.node.raft.state,
                vote = self.node.raft.vote,
                "group source changed"
            );
            self.source_identity = source;
            self.source_observed = None;
            self.advance_source_epoch();
        }
        if self.pending_seal.as_ref().is_some_and(|pending| {
            pending.0.get() != self.node.raft.term || self.node.raft.state != StateRole::Leader
        }) {
            self.pending_seal = None;
        }
        if self.pending_park.as_ref().is_some_and(|pending| {
            pending.request.term.get() != self.node.raft.term
                || self.node.raft.state != StateRole::Leader
        }) {
            self.pending_park = None;
        }
        let at = self.current.marker().position();
        if self
            .waking_after
            .is_some_and(|floor| at.index > floor && at.term.get() == self.node.raft.term)
        {
            self.waking_after = None;
        }
        let term = if !self.managed_recovery_fenced
            && !self.park_fenced()
            && self.pending_seal.is_none()
            && self.current.marker().source_seal().is_none()
            && self.node.raft.state == StateRole::Leader
            && self.node.raft.lead_transferee.is_none()
            && self.incoming_voter()
        {
            self.node.raft.term
        } else {
            0
        };
        if self.leader_term.swap(term, Ordering::AcqRel) != term {
            self.proposals.clear();
            self.activation_proposal = None;
        }
        if self.node.raft.lead_transferee.is_some() {
            self.read_lease.poison(self.node.raft.term);
        }
    }

    pub fn execution_authority(
        &self,
        cell: &CellHistory,
    ) -> Result<super::CellExecutionAuthority, RuntimeError> {
        self.independent_cell_authority(cell)
    }

    /// Private preparation and an already committed S3 response can progress
    /// while other cells await apply. Every pending entry must be this leader's
    /// exact durably logged mutation for another cell, within the event quantum.
    /// Same-cell, enrollment, control and inherited work still refuse. This is
    /// not a read barrier or permission to skip contiguous root publication;
    /// output must separately retain and check its receipt/archive proofs.
    pub(crate) fn independent_cell_authority(
        &self,
        cell: &CellHistory,
    ) -> Result<super::CellExecutionAuthority, RuntimeError> {
        let status = self.status()?;
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        if !status.ready && !self.pipeline_ready(0) {
            return Err(RuntimeError::NotReady);
        }
        let pending = status
            .committed
            .get()
            .checked_sub(status.applied.index.get())
            .ok_or(RuntimeError::NotReady)?;
        if pending > self.options.max_events as u64 {
            return Err(RuntimeError::NotReady);
        }
        let cache = self.group.read()?;
        if (status.applied.index.get() + 1..=status.committed.get()).any(|index| {
            cache.entries.get(&index).is_none_or(|entry| {
                entry.term != status.term.get()
                    || !self.proposals.independent_mutation(entry, &cell.cell)
            })
        }) {
            return Err(RuntimeError::NotReady);
        }
        drop(cache);
        super::CellExecutionAuthority::new(
            self.group.clone(),
            &self.current,
            cell,
            status.term,
            self.leader_term.clone(),
        )
    }

    pub(crate) fn next_effect(
        &self,
        now: u64,
        after: Option<&CellId>,
    ) -> Result<Option<super::CellExecutionAuthority>, RuntimeError> {
        let status = self.status()?;
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        if !status.ready || status.applied.index != status.committed {
            return Err(RuntimeError::NotReady);
        }
        let Some((leaf, _pin)) = self.current.next_due(now, after) else {
            return Ok(None);
        };
        self.execution_authority(&leaf.version.history).map(Some)
    }

    pub fn manifest(&self) -> &PreparedGroupManifest {
        &self.current
    }

    pub(super) fn require_application_active(&self) -> Result<(), RuntimeError> {
        self.live()?;
        if self.managed_recovery_fenced
            || self.park_fenced()
            || self.pending_seal.is_some()
            || !self.current.marker().is_active()
        {
            return Err(RuntimeError::NotReady);
        }
        Ok(())
    }

    pub(super) fn capture_checkpoint(
        &self,
        pool: &super::CellGroupCheckpointPool,
    ) -> Result<super::CellGroupCheckpoint, super::CellGroupCheckpointError> {
        self.live()
            .map_err(super::CellGroupCheckpointError::Authority)?;
        // An in-memory root leads for long stretches. Its durable predecessor
        // stays a complete cut; the caller asks for a newer one if it needs it.
        if self.deferred_apply.is_none() {
            self.require_durable().map_err(|error| match error {
                RuntimeError::NotReady => super::CellGroupCheckpointError::NotReady,
                error => super::CellGroupCheckpointError::Authority(error),
            })?;
        }
        pool.capture_owner(&self.group, &self.durable)
    }

    /// Advisory readiness only. The subsequent read still needs fresh quorum.
    pub(super) fn require_cell_advanced(
        &self,
        cell: &CellHistory,
        observed: &CellVersion,
    ) -> Result<(), RuntimeError> {
        self.require_application_active()?;
        // The observed version proves that the cell exists. A replica without
        // it has yet to apply its enrollment.
        let (leaf, _) = self
            .current
            .pin_cell(&cell.cell)
            .ok_or(RuntimeError::NotReady)?;
        if &leaf.version.history != cell || &observed.history != cell {
            return Err(RuntimeError::Invalid("cell change history".into()));
        }
        if !leaf
            .version
            .covers(observed)
            .map_err(|_| RuntimeError::Invalid("cell change version".into()))?
            || leaf.version.sequence <= observed.sequence
        {
            return Err(RuntimeError::NotReady);
        }
        Ok(())
    }

    pub(super) fn select_read(
        &self,
        cell: &CellHistory,
        consistency: &super::CellReadConsistency,
        term: Option<Term>,
        barrier: Option<LogIndex>,
    ) -> Result<super::read_authority::ReadSelection, RuntimeError> {
        self.require_application_active()?;
        let status = self.status()?;
        let mut source = None;
        let mut source_deadline = None;
        let leader = if consistency.is_linearizable() {
            if term.is_none() {
                return Err(RuntimeError::NotReady);
            }
            if Some(status.term) != term {
                return Err(RuntimeError::NotLeader);
            }
            let index = barrier.ok_or(RuntimeError::NotReady)?;
            if status.applied.index < index {
                return Err(RuntimeError::NotReady);
            }
            if self.node.raft.state == StateRole::Leader {
                if !status.ready {
                    return Err(RuntimeError::NotReady);
                }
                Some((status.term, self.leader_term.clone()))
            } else if self.node.raft.state == StateRole::Follower && self.membership_read_ready()? {
                source = Some(self.read_source_epoch(status.term)?);
                None
            } else {
                return Err(RuntimeError::NotLeader);
            }
        } else {
            None
        };
        if let super::CellReadConsistency::RecentSource { max_age_ms } = consistency {
            if !(1..=3_600_000).contains(max_age_ms) {
                return Err(RuntimeError::Invalid("stale source age".into()));
            }
            let now = self
                .log
                .domain()
                .mono_ms()
                .map_err(|_| RuntimeError::Closed)?;
            let observed = if self.node.raft.state == StateRole::Leader
                && self.current.marker().position().term == status.term
            {
                Some(now)
            } else {
                self.source_observed
                    .filter(|(member, term, _)| {
                        *member == self.node.raft.leader_id && *term == status.term.get()
                    })
                    .map(|(_, _, at)| at)
            };
            source_deadline = Some(
                crate::raft::query::recent_source_deadline(observed, now, *max_age_ms)
                    .ok_or(RuntimeError::NotReady)?,
            );
            source = Some(self.read_source_epoch(status.term)?);
        }
        let (leaf, image) = self.current.pin_cell(&cell.cell).ok_or(match consistency {
            // A minimum version proves that the cell exists. A replica
            // without it is behind, as with an older version of it.
            super::CellReadConsistency::AtLeast(_)
            | super::CellReadConsistency::LinearizableAfter(_) => RuntimeError::NotReady,
            _ => RuntimeError::NotFound,
        })?;
        if &leaf.version.history != cell {
            return Err(RuntimeError::Invalid("cell read history".into()));
        }
        if let super::CellReadConsistency::AtLeast(minimum)
        | super::CellReadConsistency::LinearizableAfter(minimum) = consistency
        {
            if !leaf
                .version
                .covers(minimum)
                .map_err(|_| RuntimeError::Invalid("cell read version".into()))?
                || matches!(
                    consistency,
                    super::CellReadConsistency::LinearizableAfter(_)
                ) && leaf.version.sequence <= minimum.sequence
            {
                return Err(RuntimeError::NotReady);
            }
        }
        Ok(super::read_authority::ReadSelection {
            group: self.group.clone(),
            route: self.current.marker().route().clone(),
            cell: leaf.clone(),
            image,
            applied: status.applied,
            barrier: term
                .zip(barrier)
                .map(|(term, index)| LogPosition { term, index }),
            leader,
            source,
            source_deadline,
        })
    }

    fn read_source_epoch(&self, term: Term) -> Result<(Term, u64, Arc<AtomicU64>), RuntimeError> {
        let epoch = self.source_epoch.load(Ordering::Acquire);
        if epoch == 0 || self.group.read()?.hard_state.term != term.get() {
            return Err(RuntimeError::NotReady);
        }
        Ok((term, epoch, self.source_epoch.clone()))
    }

    pub(super) fn check_seed_target(
        &self,
        target: &ReplicaIdentity<GroupHistory>,
    ) -> Result<(), RuntimeError> {
        self.live()?;
        super::seed_authority::check_target(&self.group, target).map(|_| ())
    }

    pub(super) fn select_membership(
        &self,
        minimum: LogIndex,
        term: Option<Term>,
        barrier: Option<LogIndex>,
    ) -> Result<super::membership_observation::MembershipSelection, RuntimeError> {
        self.require_application_active()?;
        let status = self.status()?;
        if Some(status.term) != term {
            return Err(RuntimeError::NotLeader);
        }
        let index = barrier.ok_or(RuntimeError::NotReady)?;
        if !self.membership_read_ready()?
            || status.applied.index < index
            || status.applied.index < minimum
        {
            return Err(RuntimeError::NotReady);
        }
        let cache = self.group.read()?;
        let root = self.current.marker();
        if cache.serving_manifest() != Some(root)
            || root.membership_revision() != cache.membership.revision().get()
            || cache.membership.revision() > index
        {
            return Err(RuntimeError::NotReady);
        }
        cache
            .membership
            .validate(&cache.conf_state, root.position().index.get())?;
        cache.membership.validate_scope(&root.route().history)?;
        let bytes = cache
            .membership
            .reserved_bytes()
            .checked_add(cache.conf_state.compute_size() as usize)
            .and_then(|n| n.checked_add(serde_json::to_vec(root).ok()?.len()))
            .and_then(|n| n.checked_add(4096))
            .ok_or(RuntimeError::Overloaded)?;
        if bytes > super::membership_observation::MEMBERSHIP_BYTES {
            return Err(RuntimeError::Overloaded);
        }
        Ok(super::membership_observation::MembershipSelection {
            replica: self.group.identity().clone(),
            engine: self.log.storage_instance()?,
            root: root.clone(),
            barrier: LogPosition {
                term: status.term,
                index,
            },
            membership: cache.membership.clone(),
            configuration: cache.conf_state.clone(),
            status,
        })
    }

    pub(super) fn select_seed(
        &self,
        target: &ReplicaIdentity<GroupHistory>,
        term: Option<Term>,
        barrier: Option<LogIndex>,
    ) -> Result<super::seed_authority::SeedSelection, RuntimeError> {
        self.live()?;
        let status = self.status()?;
        if self.node.raft.state != raft::StateRole::Leader || Some(status.term) != term {
            return Err(RuntimeError::NotLeader);
        }
        let index = barrier.ok_or(RuntimeError::NotReady)?;
        if !status.ready
            || status.applied.index < index
            || self.current.marker().membership_revision() > index.get()
            || super::seed_authority::check_target(&self.group, target)? > index
        {
            return Err(RuntimeError::NotReady);
        }
        // Seeding captures `current` as a durable cut. A leading applied root
        // is not an invalid cut; request the flush and let the retry succeed.
        self.require_durable()?;
        Ok(super::seed_authority::SeedSelection {
            group: self.group.clone(),
            root: self.current.clone(),
            target: target.clone(),
            barrier: LogPosition {
                term: status.term,
                index,
            },
            leader: self.leader_term.clone(),
        })
    }

    pub fn enrollment_state(
        &self,
        cell: CellHistory,
    ) -> Result<super::CellEnrollmentState, RuntimeError> {
        self.live()?;
        if self.managed_recovery_fenced {
            return Err(RuntimeError::NotReady);
        }
        super::CellEnrollmentState::new(self.group.clone(), &self.current, cell)
    }

    pub fn enrollment_authority(
        &self,
        cell: CellHistory,
    ) -> Result<super::CellEnrollmentAuthority, RuntimeError> {
        let status = self.status()?;
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        if !status.ready || status.applied.index != status.committed {
            return Err(RuntimeError::NotReady);
        }
        super::CellEnrollmentAuthority::new(self.enrollment_state(cell)?, self.leader_term.clone())
    }

    pub fn reconciliation_authority(
        &self,
        cell: &CellHistory,
    ) -> Result<super::CellReconciliationAuthority, RuntimeError> {
        self.live()?;
        if self.managed_recovery_fenced {
            return Err(RuntimeError::NotReady);
        }
        super::CellReconciliationAuthority::new(self.group.clone(), &self.current, cell)
    }

    /// Count even a leader awaiting its current-term apply barrier. Headroom
    /// must never mistake a non-serving leader for an unused leadership slot.
    pub(super) fn local_leader(&self) -> Result<bool, RuntimeError> {
        self.live()?;
        Ok(self.node.raft.state == StateRole::Leader)
    }

    /// The authority to reconcile an accepted entry once it applied while its
    /// term still leads here; `None` until then. An error means this owner can
    /// no longer say so, and its submitter must ask again.
    pub(super) fn applied_authority(
        &self,
        position: LogPosition,
        cell: &CellHistory,
    ) -> Result<Option<super::CellReconciliationAuthority>, RuntimeError> {
        self.live()?;
        if self.node.raft.term != position.term.get()
            || self.node.raft.leader_id != self.node.raft.id
        {
            return Err(RuntimeError::StaleCompletion);
        }
        if self.current.marker().position().index < position.index {
            return Ok(None);
        }
        self.reconciliation_authority(cell).map(Some)
    }

    // Sampled only on the owner. This deliberately omits readiness and
    // durable state. A scheduling observation grants no execution authority.
    pub(super) fn apply_progress(&self) -> Result<super::runtime::ApplyProgress, RuntimeError> {
        self.live()?;
        Ok(super::runtime::ApplyProgress {
            term: Term::new(self.node.raft.term),
            leader: self.node.raft.leader_id,
            applied: self.current.marker().position().index,
        })
    }

    pub fn status(&self) -> Result<CellGroupStatus, RuntimeError> {
        self.live()?;
        let cache = self.group.read()?;
        Ok(self.status_at(&cache))
    }

    /// Routing observes the local park fence without waking it or trusting its
    /// retained leader. The caller must obtain a fresh wake barrier before SQL
    /// or mutation transmission; this sample itself grants no authority.
    pub(super) fn routing_status(
        &self,
        include_advice: bool,
    ) -> Result<crate::raft::leader_advice::RoutingObservation, RuntimeError> {
        self.live()?;
        // A sealed source can retain its Raft leader for archive/retirement
        // work, but that leader is no longer an application destination.
        // Refuse this read-only observation before mutation transmission so
        // the original routing session refreshes placement within its budget.
        if self.current.marker().source_seal().is_some() {
            return Err(RuntimeError::NotReady);
        }
        let generation = self
            .parked
            .map(ParkGeneration::get)
            .or_else(|| {
                self.pending_park
                    .as_ref()
                    .map(|pending| pending.preparation.proposal.position.index.get())
            })
            .or_else(|| self.waking_after.map(LogIndex::get))
            .map(ParkGeneration::new)
            .transpose()
            .map_err(|error| RuntimeError::Protocol(error.to_string()))?;
        // Sample term, leader and the applied configuration in one owner turn.
        let cache = self.group.read()?;
        let status = self.status_at(&cache);
        let advice = include_advice
            .then(|| self.leader_advice(&cache))
            .transpose()?
            .flatten();
        Ok(crate::raft::leader_advice::RoutingObservation {
            status,
            park: generation,
            advice,
        })
    }

    /// The leader this replica can advise now. Outgoing-only voters and
    /// learners cannot be advised as write leaders, and neither can anyone
    /// while the group is parked or sealed.
    fn leader_advice(
        &self,
        cache: &crate::raft::cache::CachedGroup,
    ) -> Result<Option<LeaderAdvice>, RuntimeError> {
        let marker = self.current.marker();
        let (term, leader) = (self.node.raft.term, self.node.raft.leader_id);
        // The revision is the position of the last configuration change.
        let membership_revision = marker.membership_revision();
        if self.park_fenced()
            || marker.source_seal().is_some()
            || term == 0
            || cache.membership.revision().get() != membership_revision
            || !cache.conf_state.voters.contains(&leader)
        {
            return Ok(None);
        }
        if let Some(advice) = self.shared_advice.as_deref().filter(|advice| {
            (advice.term, advice.leader.get()) == (term, leader)
                && advice.membership_revision == membership_revision
        }) {
            return Ok(Some(*advice));
        }
        Ok(Some(LeaderAdvice {
            history: marker.route().history,
            membership_revision,
            configuration_digest: crate::raft::host::group_membership_digest(
                &cache.membership,
                &cache.conf_state,
            )
            .map_err(|_| RuntimeError::Protocol("routing configuration digest".into()))?,
            term,
            leader: MemberId::new(leader)
                .map_err(|_| RuntimeError::Protocol("routing leader".into()))?,
        }))
    }

    /// Let a mutation find its destination and its authority without a turn of
    /// this owner. The runtime calls this after each turn, so shared state is as
    /// recent as an answer from the owner would be.
    pub(super) fn share_state(&mut self) {
        let shared = self.live().and_then(|()| {
            let cache = self.group.read()?;
            Ok((self.leader_advice(&cache)?, self.caught_up(&cache)))
        });
        let (advice, caught_up) = shared.unwrap_or_default();
        self.group.leadership.set_caught_up(caught_up);
        if self.shared_advice.as_deref() == advice.as_ref() {
            return;
        }
        self.shared_advice = advice.map(Arc::new);
        if let Some(advice) = &self.shared_advice {
            self.group.leader_advice.publish(advice);
        }
    }

    /// Whether no committed entry waits for its apply. A command that would
    /// overtake one asks this owner, which knows whether it may. The execution
    /// fence covers the rest of this owner's readiness between two phases.
    fn caught_up(&self, cache: &crate::raft::cache::CachedGroup) -> bool {
        let committed = self.node.raft.raft_log.committed;
        self.current.marker().position().index.get() >= committed.max(cache.hard_state.commit)
    }

    fn active_protocol_ready(&self, cache: &crate::raft::cache::CachedGroup) -> bool {
        !self.managed_recovery_fenced
            && !self.park_fenced()
            && self.pending_seal.is_none()
            && self.current.marker().is_active()
            && self.protocol_ready(cache)
    }

    fn status_at(&self, cache: &crate::raft::cache::CachedGroup) -> CellGroupStatus {
        CellGroupStatus {
            term: Term::new(self.node.raft.term),
            leader: (self.node.raft.leader_id != 0).then_some(self.node.raft.leader_id),
            applied: self.current.marker().position(),
            committed: LogIndex::new(
                self.node
                    .raft
                    .raft_log
                    .committed
                    .max(cache.hard_state.commit),
            ),
            // Application readiness, which admits commands, execution authority,
            // leader reads and park preparation, requires incoming membership.
            // An outgoing-only leader may still finish Joint through protocol
            // control, but it is not an application leader meanwhile.
            ready: !self.managed_recovery_fenced
                && !self.park_fenced()
                && self.pending_seal.is_none()
                && self.current.marker().is_active()
                && self.protocol_ready(cache)
                && self.incoming_voter(),
            reclaimed: Some(LogIndex::new(cache.snapshot.get_metadata().index)),
            durable: cache.group_manifest.as_ref().map(GroupManifest::position),
        }
    }

    pub(super) fn observe(
        &self,
        queued_linearizable_reads: usize,
    ) -> Result<super::CellGroupObservation, RuntimeError> {
        use crate::raft::hosting::RaftReplicaRole;
        self.live()?;
        let cache = self.group.read()?;
        let replica = self.group.identity().clone();
        let member = replica.member.get();
        let role = if cache.conf_state.voters.contains(&member)
            || cache.conf_state.voters_outgoing.contains(&member)
        {
            if self.node.raft.state == StateRole::Leader {
                RaftReplicaRole::Leader
            } else {
                RaftReplicaRole::Voter
            }
        } else if cache.conf_state.learners.contains(&member)
            || cache.conf_state.learners_next.contains(&member)
        {
            RaftReplicaRole::Learner
        } else {
            RaftReplicaRole::Removed
        };
        let checkpoint = cache.snapshot.get_metadata();
        let marker = self.current.marker();
        Ok(super::CellGroupObservation {
            replica,
            status: self.status_at(&cache),
            role,
            membership_revision: cache.membership.revision(),
            persisted: LogIndex::new(cache.last_index()),
            checkpoint: LogPosition {
                term: Term::new(checkpoint.term),
                index: LogIndex::new(checkpoint.index),
            },
            retained_entries: cache.entries.len(),
            queued_linearizable_reads,
            cells: marker.root().cells(),
            manifest_position: marker.position(),
            manifest_root: marker.root().digest(),
            archive_required: cache.archive_required,
        })
    }

    pub(super) fn observe_partition(
        &self,
    ) -> Result<super::CellGroupPartitionObservation, RuntimeError> {
        self.live()?;
        let cache = self.group.read()?;
        let marker = self.current.marker();
        if cache.serving_manifest() != Some(marker) {
            return Err(RuntimeError::NotReady);
        }
        let pins = &self.current.images;
        let sampled_at_ms = self
            .log
            .domain()
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)?;
        let cells = marker.root().cells();
        let geometry = |(rank, logical_bytes)| {
            Some(super::CellGroupPartitionCell {
                key: pins.key_at_rank(rank)?.clone(),
                next: pins.key_at_rank(rank + 1).cloned(),
                has_predecessor: rank > 0,
                logical_bytes,
            })
        };
        let membership = MembershipRevision::new(cache.membership.revision().get())
            .map_err(|_| RuntimeError::NotReady)?;
        let status = self.status_at(&cache);
        let hot_writer = self
            .write_heat
            .observed(status.term, membership, sampled_at_ms)
            .and_then(|(started_at_ms, cell, admitted_writes)| {
                let key = crate::application::consensus::cell_routing_key(
                    marker.route().history.namespace,
                    cell,
                );
                let cell = geometry(pins.image_rank(&key)?)?;
                Some(super::CellGroupPartitionWriter {
                    cell,
                    started_at_ms,
                    admitted_writes,
                })
            });
        Ok(super::CellGroupPartitionObservation {
            route: marker.route().clone(),
            membership,
            status,
            stable_leader: !self.managed_recovery_fenced
                && marker.is_active()
                && !self.park_fenced()
                && self.pending_seal.is_none()
                && self.configuration_fence.is_none()
                && cache.conf_state.voters_outgoing.is_empty()
                && self.node.raft.pending_conf_index <= marker.position().index.get()
                && self.selected_leader(&cache),
            workload: super::CellGroupWorkload {
                owner: self.workload_owner,
                sampled_at_ms,
                admitted_writes: self.admitted_writes,
                applied_writes: self.applied_writes,
                queue_age_ms: self.apply.front().map_or(0, |pending| {
                    sampled_at_ms.saturating_sub(pending.queued_at_ms)
                }),
            },
            cells,
            logical_bytes: pins.logical_bytes(),
            last_mutation: marker.root().last_mutation(),
            balanced_pivot: if cells > 1 {
                pins.key_at_rank(cells as usize / 2).cloned()
            } else {
                None
            },
            largest_cell: pins.largest_image_rank().and_then(geometry),
            hot_writer,
            archive_lag_entries: None,
        })
    }

    /// List up to `limit` applied cells from rank `start` of the selected
    /// manifest. Each rank lookup walks the AVL path; no image is opened.
    pub(super) fn list_cells(
        &self,
        start: u32,
        limit: u16,
    ) -> Result<super::CellGroupCellPage, RuntimeError> {
        self.live()?;
        // A leading applied root is not listable until it is durable. Ask for
        // that flush so a retry is not left waiting on an idle tick.
        self.require_durable()?;
        let cache = self.group.read()?;
        let marker = self.current.marker();
        if cache.group_manifest.as_ref() != Some(marker) {
            return Err(RuntimeError::NotReady);
        }
        let pins = &self.current.images;
        let cells = marker.root().cells();
        let end = cells.min(start.saturating_add(u32::from(limit)));
        let entries = (start..end)
            .map(|rank| {
                let (key, leaf) = pins
                    .cell_at_rank(rank as usize)
                    .ok_or_else(|| RuntimeError::Protocol("manifest rank".into()))?;
                Ok(super::CellGroupCellEntry {
                    key: key.clone(),
                    sequence: leaf.version.sequence.get(),
                    logical_bytes: leaf.geometry.length,
                    last_mutation: leaf.last_mutation,
                })
            })
            .collect::<Result<_, RuntimeError>>()?;
        Ok(super::CellGroupCellPage {
            route: marker.route().clone(),
            applied: self.status_at(&cache).applied,
            cells,
            start,
            entries,
        })
    }

    /// Observe the real leader's progress tracker. This is advisory; transfer
    /// admission rechecks the same owner against the caller's term and revision.
    pub fn replication_status(
        &self,
    ) -> Result<crate::raft::completion::ReplicationStatus<GroupHistory>, RuntimeError> {
        use crate::raft::completion::{MemberProgress, ReplicationStatus};
        self.live()?;
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        let cache = self.group.read()?;
        let mut members = self
            .node
            .raft
            .prs()
            .iter()
            .map(|(&id, progress)| {
                Ok(MemberProgress {
                    member: MemberId::new(id).map_err(|e| RuntimeError::Protocol(e.to_string()))?,
                    matched: LogIndex::new(progress.matched),
                    voter: cache.conf_state.voters.contains(&id)
                        || cache.conf_state.voters_outgoing.contains(&id),
                    recent_active: progress.recent_active,
                })
            })
            .collect::<Result<Vec<_>, RuntimeError>>()?;
        members.sort_by_key(|member| member.member);
        Ok(ReplicationStatus {
            replica: self.group.identity().clone(),
            term: Term::new(self.node.raft.term),
            membership_revision: cache.membership.revision(),
            committed: LogIndex::new(self.node.raft.raft_log.committed),
            members,
        })
    }

    fn protocol_ready(&self, cache: &crate::raft::cache::CachedGroup) -> bool {
        self.phase.is_none()
            && self.checkpoint.is_none()
            && self.apply_bytes < self.options.max_group_apply_bytes
            && self.selected_leader(cache)
    }

    fn selected_leader(&self, cache: &crate::raft::cache::CachedGroup) -> bool {
        // Configuration control can finish Joint under its outgoing leader, so
        // this accepts either voter set. Application readiness (`status_at`)
        // and captured authority (`refresh_execution_fence`) also require
        // incoming membership.
        self.node.raft.state == StateRole::Leader
            && self.node.raft.lead_transferee.is_none()
            && self
                .node
                .raft
                .prs()
                .conf()
                .voters()
                .contains(self.node.raft.id)
            && self.current.marker().position().term.get() == self.node.raft.term
            && cache.hard_state.term == self.node.raft.term
            && cache.serving_manifest() == Some(self.current.marker())
    }

    pub(super) fn pending_transfer_quorum(&self) -> Result<TransferChildQuorum, RuntimeError> {
        self.live()?;
        self.require_durable()?;
        let marker = self.current.marker();
        let cache = self.group.read()?;
        if marker.transfer_origin().is_none()
            || marker.transfer_activation().is_some()
            || marker.membership_revision() != 1
            || cache.membership.revision().get() != 1
            || !cache.conf_state.voters_outgoing.is_empty()
            || !cache.conf_state.learners_next.is_empty()
            || cache.conf_state.auto_leave
        {
            return Err(RuntimeError::NotReady);
        }
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        let position = marker.position();
        if !self.protocol_ready(&cache)
            || position.term.get() <= 1
            || position.index.get() <= 1
            || position.index.get() != cache.hard_state.commit
            || !self.apply.is_empty()
            || self.applying.is_some()
        {
            return Err(RuntimeError::NotReady);
        }
        let local = self.group.identity();
        Ok(TransferChildQuorum {
            marker: marker.clone(),
            leader: super::InstalledTransferVoter {
                member: local.member,
                node: local.node,
                disk: local.disk,
                engine: self.log.storage_instance()?,
            },
        })
    }

    /// Admit only the selected recovery's exact activation. Retries in the same
    /// term share one bounded proposal; a new leader must apply its fresh-term
    /// barrier before it can decide whether an inherited activation survived.
    pub fn activate_recovery(
        &mut self,
        permit: super::CellGroupRecoveryActivationPermit,
    ) -> Result<CellGroupRecoveryActivation, RuntimeError> {
        self.live()?;
        permit.check(&self.log, &self.group)?;
        if permit.matches(self.current.marker())? {
            self.activation_proposal = None;
            return Ok(CellGroupRecoveryActivation::Applied(Box::new(
                permit.acknowledgement(&self.group, self.current.marker())?,
            )));
        }
        self.propose_activation(|| permit.entry())
            .map(CellGroupRecoveryActivation::Accepted)
    }

    pub fn activate_transfer(
        &mut self,
        permit: super::CellGroupTransferActivationPermit,
    ) -> Result<CellGroupTransferActivation, RuntimeError> {
        self.live()?;
        permit.check(&self.log, &self.group)?;
        let marker = self.current.marker();
        if let Some(acknowledgement) = permit.acknowledge(&self.group, marker)? {
            self.activation_proposal = None;
            return Ok(CellGroupTransferActivation::Applied(Box::new(
                acknowledgement,
            )));
        }
        self.propose_activation(|| Ok(permit.into_entry()))
            .map(CellGroupTransferActivation::Accepted)
    }

    fn propose_activation(
        &mut self,
        entry: impl FnOnce() -> Result<Vec<u8>, RuntimeError>,
    ) -> Result<CellGroupProposal, RuntimeError> {
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        if let Some(pending) = &self.activation_proposal {
            if pending.0.get() == self.node.raft.term {
                return Ok(pending.1.clone());
            }
        }
        self.require_control_prefix()?;
        let proposal = self.append_control(entry()?, "group activation")?;
        self.activation_proposal =
            Some(Box::new((Term::new(self.node.raft.term), proposal.clone())));
        Ok(proposal)
    }

    pub fn retire_source(
        &mut self,
        permit: super::CellGroupSourceRetirementPermit,
    ) -> Result<CellGroupSourceRetirement, RuntimeError> {
        self.live()?;
        permit.check(&self.log, &self.group)?;
        let marker = self.current.marker();
        if let Some(retirement) = permit.acknowledge(&self.group, marker)? {
            self.retirement_proposal = None;
            return Ok(CellGroupSourceRetirement::Applied(Box::new(retirement)));
        }
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        let term = Term::new(self.node.raft.term);
        if let Some(pending) = &self.retirement_proposal {
            if pending.0 == term {
                return Ok(CellGroupSourceRetirement::Accepted(pending.1.clone()));
            }
        }
        self.require_control_prefix()?;
        let proposal = self.append_control(permit.into_entry(), "source retirement")?;
        self.retirement_proposal = Some(Box::new((term, proposal.clone())));
        Ok(CellGroupSourceRetirement::Accepted(proposal))
    }

    fn require_control_prefix(&self) -> Result<(), RuntimeError> {
        self.require_durable()?;
        let cache = self.group.read()?;
        if self.park_fenced()
            || !self.protocol_ready(&cache)
            || self.current.marker().position().index.get() != cache.hard_state.commit
            || !self.apply.is_empty()
            || self.applying.is_some()
        {
            return Err(RuntimeError::NotReady);
        }
        Ok(())
    }

    /// Drain the selected prefix before appending the irreversible source cut.
    /// Only the rooted transition lane can supply a permit for this entry.
    pub fn seal_source(
        &mut self,
        permit: super::CellGroupSealPermit,
    ) -> Result<CellGroupSealOutcome, RuntimeError> {
        self.live()?;
        permit.check(&self.log, &self.group)?;
        let marker = self.current.marker();
        if let Some(seal) = marker.source_seal() {
            let cache = self.group.read()?;
            if !permit.matches(seal)
                || cache.serving_manifest() != Some(marker)
                || cache.serving_commit() < seal.position().index.get()
            {
                return Err(RuntimeError::StaleCompletion);
            }
            return Ok(CellGroupSealOutcome::Applied(seal.clone()));
        }
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        let term = Term::new(self.node.raft.term);
        let payload = permit.payload();
        if let Some(pending) = &self.pending_seal {
            if pending.0 == term && pending.1 == payload {
                return Ok(CellGroupSealOutcome::Accepted(pending.2.clone()));
            }
            return Err(RuntimeError::StaleCompletion);
        }
        self.require_durable()?;
        let cache = self.group.read()?;
        let index = marker.position().index.get();
        if self.park_fenced()
            || !marker.is_active()
            || !self.protocol_ready(&cache)
            || index != cache.hard_state.commit
            || index != self.node.raft.raft_log.last_index()
            || !cache.conf_state.voters_outgoing.is_empty()
            || !cache.conf_state.learners_next.is_empty()
            || !self.apply.is_empty()
            || self.applying.is_some()
        {
            return Err(RuntimeError::NotReady);
        }
        drop(cache);
        let proposal = self.append_control(permit.into_entry(), "source seal")?;
        self.pending_seal = Some(Box::new((term, payload, proposal.clone())));
        self.leader_term.store(0, Ordering::Release);
        self.advance_source_epoch();
        Ok(CellGroupSealOutcome::Accepted(proposal))
    }

    pub(super) fn prepare_park(
        &mut self,
        request: ParkPrepareRequest,
    ) -> Result<ParkPreparation, RuntimeError> {
        self.live()?;
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        let now = self
            .log
            .domain()
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)?;
        if request.deadline_ms <= now {
            return Err(RuntimeError::DeadlineExceeded);
        }
        let remaining = request.deadline_ms - now;
        if remaining > MAX_PARK_NEGOTIATION_MS {
            return Err(RuntimeError::Invalid("park negotiation deadline".into()));
        }
        if let Some(pending) = &self.pending_park {
            let same = ParkPrepareRequest {
                deadline_ms: request.deadline_ms,
                ..pending.request
            };
            return if same == request
                && pending.abort.is_none()
                && now < pending.request.deadline_ms
            {
                Ok(pending.preparation.clone())
            } else {
                Err(RuntimeError::NotReady)
            };
        }
        self.require_durable()?;
        let cache = self.group.read()?;
        let marker = self.current.marker();
        let at = marker.position();
        let conf = &cache.conf_state;
        let next_due_unix_millis = marker.root().next_due_unix_millis();
        let wall = u64::try_from(crate::asyncrt::wall_ms()).map_err(|_| RuntimeError::NotReady)?;
        if request.term.get() != self.node.raft.term
            || request.membership.get() != cache.membership.revision().get()
            || request.expected_applied != at
        {
            return Err(RuntimeError::StaleCompletion);
        }
        if !self.idle()
            || !self.status_at(&cache).ready
            || cache.hard_state.commit != at.index.get()
            || self.node.raft.raft_log.last_index() != at.index.get()
            || self.node.raft.pending_conf_index > at.index.get()
            || self.configuration_fence.is_some()
            || !conf.voters_outgoing.is_empty()
            || !conf.learners.is_empty()
            || !conf.learners_next.is_empty()
            || conf.auto_leave
            || self.applying.is_some()
            || !self.apply.is_empty()
            || self.node.raft.read_only.pending_read_count() != 0
            // Execution, enrollment and claimed-effect handles pin this fence.
            || Arc::strong_count(&self.leader_term) != 1
            || marker.root().pending_calls() != 0
            || next_due_unix_millis.is_some_and(|due| due <= wall.saturating_add(remaining))
        {
            return Err(RuntimeError::NotReady);
        }
        let route = marker.route();
        let index = at
            .index
            .get()
            .checked_add(1)
            .ok_or(RuntimeError::Overloaded)?;
        let entry = CellGroupEntry {
            binding: GroupEntryBinding {
                group: route.history,
                route_epoch: route.epoch,
                birth_digest: route.birth_digest,
                schema_digest: route.schema_digest,
                proposal: request.proposal,
            },
            command: GroupCommand::PreparePark {
                generation: ParkGeneration::new(index)
                    .map_err(|error| RuntimeError::Invalid(error.to_string()))?,
                term: request.term,
                membership: request.membership,
            },
        }
        .encode(route, GroupEntryLimits::default())
        .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        drop(cache);
        if !self.group.leadership.withdraw(&self.leader_term) {
            return Err(RuntimeError::NotReady);
        }
        let proposal = self
            .append_control(entry, "park preparation")
            .inspect_err(|_| self.group.leadership.publish(&self.leader_term))?;
        let preparation = ParkPreparation {
            proposal,
            #[cfg(test)]
            next_due_unix_millis,
            deadline_ms: request.deadline_ms,
        };
        self.read_lease.poison(self.node.raft.term);
        self.pending_park = Some(Box::new(PendingPark {
            request,
            preparation: preparation.clone(),
            abort: None,
        }));
        // A same-term abort can mint fresh capabilities. Any old handle must
        // remain fenced even if the leader keeps its term.
        self.renew_leader_fence();
        Ok(preparation)
    }

    fn expire_park_preparation(&mut self) -> Result<(), RuntimeError> {
        let Some(pending) = self.pending_park.as_ref() else {
            return Ok(());
        };
        let now = self
            .log
            .domain()
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)?;
        if pending.abort.is_none() && now >= pending.request.deadline_ms {
            match self.abort_park_preparation() {
                // A full log must still tick and let check-quorum run.
                Ok(()) | Err(RuntimeError::Overloaded) => (),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn abort_park_preparation(&mut self) -> Result<(), RuntimeError> {
        // Persistence closes local acknowledgements. Apply proves fresh
        // quorum progress before the same leader can reopen admission.
        let proposal = self.append_control(Vec::new(), "abort park preparation")?;
        if let Some(pending) = self.pending_park.as_mut() {
            pending.abort = Some(proposal.position);
        }
        Ok(())
    }

    pub(super) fn fence_managed_park(
        &mut self,
        generation: ParkGeneration,
        term: Term,
        deadline: u64,
    ) -> Result<(), RuntimeError> {
        self.check_park_wake(generation)?;
        let now = self
            .log
            .domain()
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)?;
        if now >= deadline {
            return Err(RuntimeError::DeadlineExceeded);
        }
        let status = self.status()?;
        let at = status.applied;
        if self.node.raft.state != StateRole::Leader && status.leader.is_some() {
            return Err(RuntimeError::NotLeader);
        }
        if at.term > term || (at.term == term && at.index.get() > generation.get()) {
            return if status.ready {
                Ok(())
            } else {
                Err(RuntimeError::NotReady)
            };
        }
        if self.node.raft.state != StateRole::Leader || status.term != term {
            return Err(RuntimeError::NotReady);
        }
        if let Some(pending) = self.pending_park.as_ref() {
            if pending.preparation.proposal.position.index.get() != generation.get() {
                return Err(RuntimeError::StaleCompletion);
            }
            if pending.abort.is_none() {
                self.abort_park_preparation()?;
            }
        } else if !self.park_fenced()
            && at.term == term
            && at.index.get().saturating_add(1) >= generation.get()
            && self.node.raft.raft_log.last_index() == at.index.get()
            && status.ready
        {
            // A controller can stop after rooting the reservation but before
            // proposing the cut. Occupy the reserved index with a no-op, then
            // advance beyond it so the catalog can settle on durable proof.
            self.append_control(Vec::new(), "fence reserved park cut")?;
        }
        Err(RuntimeError::NotReady)
    }

    fn append_control(
        &mut self,
        data: Vec<u8>,
        kind: &str,
    ) -> Result<CellGroupProposal, RuntimeError> {
        if data.len() > self.options.max_proposal_bytes {
            return Err(RuntimeError::Overloaded);
        }
        let before = self.node.raft.raft_log.last_index();
        let expected = Entry {
            index: before + 1,
            term: self.node.raft.term,
            data: data.clone().into(),
            ..Default::default()
        };
        let admission =
            self.log_admission
                .prepare(&self.group, std::slice::from_ref(&expected), None)?;
        let result = self.node.propose(Vec::new(), data);
        self.finish_log_admission(admission)?;
        if let Err(error) = result {
            let error = RuntimeError::from(error);
            if self.node.raft.raft_log.last_index() != before {
                self.failed = Some(error.clone());
                self.revoke_execution();
            }
            return Err(error);
        }
        let observed = (|| {
            let entry = self
                .node
                .raft
                .raft_log
                .unstable_entries()
                .last()
                .ok_or_else(|| RuntimeError::Protocol(format!("missing {kind}")))?;
            if entry != &expected {
                return Err(RuntimeError::Protocol(format!("changed {kind}")));
            }
            Ok(CellGroupProposal {
                group: self.group.identity().scope,
                position: entry_position(entry),
                digest: entry_digest(entry)?,
            })
        })();
        let proposal = match observed {
            Ok(proposal) => proposal,
            Err(error) => {
                self.failed = Some(error.clone());
                self.revoke_execution();
                return Err(error);
            }
        };
        Ok(proposal)
    }

    /// Flushes a lazily applied root without waiting for an idle tick.
    /// Returns the applied index the flush must reach, if the root leads.
    pub fn persist_root(&mut self) -> Result<Option<u64>, RuntimeError> {
        self.live()?;
        if self.durable_lag() == 0 {
            return Ok(None);
        }
        Ok(Some(self.request_flush()))
    }

    fn request_flush(&mut self) -> u64 {
        let index = self.current.marker().position().index.get();
        self.flush_through = self.flush_through.max(index);
        index
    }

    /// The root write a graceful close issues while an idle owner's applied
    /// root leads, so a clean restart has nothing to replay. `written` is this
    /// root once `closing_work` completed; without it, the entries replay.
    pub(super) fn closing_root(
        &mut self,
        written: Option<PreparedGroupManifest>,
    ) -> Result<Option<Box<CellGroupPersist>>, RuntimeError> {
        if !self.closing_root_due() {
            return Ok(None);
        }
        let root = match written {
            Some(root) if root.marker() == self.current.marker() => root,
            None if self.current.barriers.written() => self.current.clone(),
            _ => return Ok(None),
        };
        let mut write = GroupWrite::new(&self.group);
        write.group_manifest = Some(root.clone());
        self.root_settlement = None;
        self.phase = Some(Phase::Root(Box::new(root), true, None));
        self.prepare_persistence(write).map(Some)
    }

    fn closing_root_due(&self) -> bool {
        self.failed.is_none()
            && self.phase.is_none()
            && self.applying.is_none()
            && self.waiting.is_none()
            && self.durable_lag() != 0
    }

    /// The files a closing root still needs before `closing_root` selects it.
    pub(super) fn closing_work(&self) -> Option<RootWork> {
        (self.closing_root_due() && !self.current.barriers.written())
            .then(|| self.root_work(&self.current))
    }

    fn root_work(&self, root: &PreparedGroupManifest) -> RootWork {
        RootWork {
            root: root.clone(),
            applier: self
                .deferred_apply
                .as_ref()
                .filter(|_| !root.barriers.written())
                .map(|deferred| deferred.applier().clone()),
        }
    }

    /// The applied root this owner last saw the engine select.
    pub(super) fn durable_manifest(&self) -> &PreparedGroupManifest {
        &self.durable
    }

    /// Whether the controller holds an apply ticket that has not completed.
    pub(super) fn apply_outstanding(&self) -> bool {
        self.applying.is_some()
    }

    pub(super) fn durable_index(&self) -> Result<u64, RuntimeError> {
        Ok(self
            .group
            .group_manifest()?
            .map_or(0, |root| root.position().index.get()))
    }

    pub fn campaign(&mut self) -> Result<(), RuntimeError> {
        self.live()?;
        if self.read_lease.enabled() {
            let following = self.node.raft.state == StateRole::Follower
                && self.node.raft.leader_id != 0
                && self.node.raft.election_elapsed < self.node.raft.election_timeout();
            if following || self.read_lease.quiet(self.mono_now()?) {
                // A leader may still hold a lease this member's ack granted.
                return Err(RuntimeError::NotReady);
            }
        }
        if !self.incoming_voter()
            || self.pending_park.is_some()
            || self.parked.is_some()
            || self.phase.is_some()
            || self.checkpoint.is_some()
        {
            return Err(RuntimeError::NotReady);
        }
        let admission = self
            .log_admission
            .election(&self.group, &self.node, Default::default())?;
        let result = self.node.campaign();
        self.refresh_execution_fence();
        self.finish_log_admission(admission)?;
        result?;
        Ok(())
    }

    /// Admit a handoff to a caught-up incoming voter. Completion is observed
    /// through leadership status; admission alone cannot prove an election.
    pub fn transfer_leader(&mut self, member: u64) -> Result<(), RuntimeError> {
        let progress = self.replication_status()?;
        self.transfer_leadership(crate::raft::completion::LeadershipTransfer {
            target: MemberId::new(member).map_err(|e| RuntimeError::Invalid(e.to_string()))?,
            expected_term: progress.term,
            expected_revision: progress.membership_revision,
        })
    }

    /// Recheck whole-group matched progress immediately before restart
    /// handoff/observation. The runtime separately checks the synced stop gate.
    pub(crate) fn restart_leadership(
        &mut self,
        check: crate::raft::completion::RestartLeadershipCheck,
    ) -> Result<(), RuntimeError> {
        let progress = self.replication_status()?;
        let cache = self.group.read()?;
        let transfer = crate::raft::restart_leadership::check_progress(
            &progress,
            &cache.conf_state,
            &check,
            self.node.raft.pending_conf_index > self.node.raft.raft_log.applied,
            self.node.raft.lead_transferee.is_some(),
        )?;
        drop(cache);
        if let Some(transfer) = transfer {
            self.transfer_leadership(transfer)?;
        }
        Ok(())
    }

    pub fn transfer_leadership(
        &mut self,
        transfer: crate::raft::completion::LeadershipTransfer,
    ) -> Result<(), RuntimeError> {
        self.live()?;
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        let status = self.status()?;
        let cache = self.group.read()?;
        let member = transfer.target.get();
        if transfer.expected_term != status.term
            || transfer.expected_revision != cache.membership.revision()
            || member == self.node.raft.id
            || !cache.conf_state.voters.contains(&member)
        {
            return Err(RuntimeError::Invalid(
                "leadership target is not another incoming voter".into(),
            ));
        }
        if !status.ready
            || !cache.conf_state.voters_outgoing.is_empty()
            || self.node.raft.lead_transferee.is_some()
            || cache.membership.repair_status()?.is_some_and(|repair| {
                matches!(
                    repair.phase,
                    crate::raft::member_state::RepairPhase::Seeding
                        | crate::raft::member_state::RepairPhase::Joint
                )
            })
            || status.applied.index != status.committed
            || !self.apply.is_empty()
            || self.applying.is_some()
            || self.node.raft.pending_conf_index > self.node.raft.raft_log.applied
            || self.node.raft.prs().get(member).is_none_or(|p| {
                !p.recent_active || p.matched < self.node.raft.raft_log.last_index()
            })
        {
            return Err(RuntimeError::NotReady);
        }
        drop(cache);
        // The target campaigns without waiting for the vote lease.
        self.read_lease.poison(self.node.raft.term);
        self.node.transfer_leader(member);
        self.refresh_execution_fence();
        Ok(())
    }

    pub fn tick(&mut self) -> Result<(), RuntimeError> {
        use crate::raft::performance::Counter;
        self.live()?;
        if self.parked.is_some() {
            return Ok(());
        }
        // The scheduler coalesces a deferred tick until pending Ready work is
        // drained. In particular, an arbitrarily slow fsync must not accumulate
        // an unbounded vector of heartbeat/election messages inside RawNode.
        if self.phase.is_some() || self.node.has_ready() {
            return Err(RuntimeError::NotReady);
        }
        self.expire_park_preparation()?;
        if self.durable_lag() == 0 {
            self.root_unsealed_since_ms = None;
            let _ =
                self.durable_wanted
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |ticks| {
                        ticks.checked_sub(1)
                    });
        } else if self.apply.is_empty() && self.applying.is_none() && self.idle_root_flush_due()? {
            self.request_flush();
        }
        let incoming = self.incoming_voter();
        let protocol_leader = self.node.raft.state == StateRole::Leader;
        let admission = if protocol_leader || !incoming {
            Default::default()
        } else {
            match self
                .log_admission
                .election(&self.group, &self.node, Default::default())
            {
                Ok(admission) => admission,
                Err(error) => {
                    if matches!(error, RuntimeError::Overloaded) {
                        self.log
                            .performance()
                            .increment(Counter::CellGroupTickAdmissionRefusals, 1);
                    }
                    return Err(error);
                }
            }
        };
        let election_tick = !protocol_leader && incoming;
        let ready = if protocol_leader || incoming {
            self.node.tick()
        } else {
            // Outgoing voters must still expire their voting lease; skipping
            // their clock entirely would prevent eligible incoming elections.
            self.node.raft.tick_passive();
            false
        };
        let performance = self.log.performance();
        performance.increment(Counter::CellGroupTicksExecuted, 1);
        if protocol_leader
            && self.lease_eligible()
            && self.node.raft.read_only.pending_read_count() < self.options.max_pending_reads
        {
            let now = self.mono_now()?;
            let term = self.node.raft.term;
            let member = self.group.identity().member.get();
            if let Some(context) = self.read_lease.probe_due(term, member, now) {
                let configuration = self.lease_configuration();
                self.read_lease.issue(term, configuration, &context, now);
                self.node.read_index(context);
                performance.increment(Counter::CellReadLeaseProbes, 1);
            }
        }
        if election_tick && ready {
            performance.increment(Counter::CellGroupElectionTimeouts, 1);
            tracing::debug!(
                target: "cellule::raft::startup_election",
                group = %hex::encode(&self.group.identity().scope.group.bytes()[..4]),
                member = self.group.identity().member.get(),
                term = self.node.raft.term,
                state = ?self.node.raft.state,
                startup_candidate = self.startup_candidate,
                "election timeout"
            );
        }
        self.refresh_execution_fence();
        self.finish_log_admission(admission)?;
        Ok(())
    }

    pub(super) fn validate_snapshot_member(&self, member: u64) -> Result<(), RuntimeError> {
        self.live()?;
        if member == 0 || self.node.raft.prs().get(member).is_none() {
            return Err(RuntimeError::Protocol("unknown snapshot member".into()));
        }
        Ok(())
    }

    pub(super) fn report_snapshot(
        &mut self,
        member: u64,
        delivered: bool,
    ) -> Result<(), RuntimeError> {
        self.validate_snapshot_member(member)?;
        if self.phase.is_some() || self.checkpoint.is_some() {
            return Err(RuntimeError::NotReady);
        }
        self.node.report_snapshot(
            member,
            if delivered {
                ::raft::SnapshotStatus::Finish
            } else {
                ::raft::SnapshotStatus::Failure
            },
        );
        Ok(())
    }

    pub(super) fn report_unreachable(&mut self, member: u64) -> Result<(), RuntimeError> {
        self.live()?;
        if self.phase.is_some() || self.checkpoint.is_some() {
            return Err(RuntimeError::NotReady);
        }
        if member == 0 || self.node.raft.prs().get(member).is_none() {
            return Err(RuntimeError::Protocol("unknown unreachable member".into()));
        }
        self.node.report_unreachable(member);
        Ok(())
    }

    /// Queue publication of the exact applied cut without changing Raft progress
    /// or the applied view. A later CheckpointPublished event proves persistence.
    pub fn publish_checkpoint(
        &mut self,
        checkpoint: PreparedLocalCellGroupCheckpoint,
    ) -> Result<(), RuntimeError> {
        self.live()?;
        if !self.idle() || self.applying.is_some() {
            return Err(RuntimeError::NotReady);
        }
        self.select_local_checkpoint(checkpoint)
    }

    /// The controller holds this exact successor ticket without starting apply.
    /// Publishing its base cannot race another applied root or snapshot install.
    /// Pending Ready work may persist a later suffix; it cannot change this cut.
    pub(super) fn checkpoint_before_apply(
        &mut self,
        ticket: &CellGroupTicket,
        checkpoint: PreparedLocalCellGroupCheckpoint,
    ) -> Result<(), RuntimeError> {
        self.live()?;
        if self.phase.is_some() || self.checkpoint.is_some() || self.waiting.is_some() {
            return Err(RuntimeError::NotReady);
        }
        if self
            .applying
            .as_ref()
            .is_none_or(|active| !active.matches(ticket))
        {
            return Err(RuntimeError::StaleCompletion);
        }
        self.select_local_checkpoint(checkpoint)
    }

    fn select_local_checkpoint(
        &mut self,
        checkpoint: PreparedLocalCellGroupCheckpoint,
    ) -> Result<(), RuntimeError> {
        let root = checkpoint.root();
        // Refuse an opportunistic prefix without retaining a completion
        // behind a park fence. The successor must be free to make progress.
        if checkpoint.is_prefix() && self.park_fenced() {
            return Err(RuntimeError::Overloaded);
        }
        let valid_cut = if checkpoint.is_prefix() {
            root.marker().is_checkpoint_prefix_of(self.current.marker())
        } else {
            root.marker() == self.durable.marker()
                || root.marker() == self.current.marker() && self.current.barriers.written()
        };
        if !valid_cut
            || !Arc::ptr_eq(&root.engine_owner, &self.group.owner)
            || !Arc::ptr_eq(&root.page_owner, &self.current.page_owner)
            || root.marker().position().index.get() <= 1
            || root.marker().position().index.get() >= u64::MAX - 2
            || root.marker().position().term.get() >= u64::MAX - 2
        {
            return Err(RuntimeError::Invalid("local checkpoint owner/cut".into()));
        }
        if root
            .reserved_bytes()
            .saturating_add(checkpoint.snapshot().compute_size() as usize)
            .saturating_add(4096)
            > self.options.max_ready_bytes
        {
            return Err(RuntimeError::Overloaded);
        }
        let admission = self
            .group
            .archive_compaction
            .admit(root.marker())?
            .ok_or(RuntimeError::Overloaded)?;
        self.phase = Some(Phase::Checkpoint(checkpoint, false, admission));
        Ok(())
    }

    /// Admit an authenticated snapshot envelope only with its exact complete
    /// receiver-local closure. This returns protocol admission, never a durable
    /// acknowledgement. Snapshot messages are emitted after the Ready fence.
    pub fn step_checkpoint(
        &mut self,
        message: Message,
        checkpoint: PreparedCellGroupCheckpoint,
    ) -> Result<CellGroupSnapshotAdmission, RuntimeError> {
        self.live()?;
        if !self.idle() || self.applying.is_some() || !self.apply.is_empty() {
            return Err(RuntimeError::NotReady);
        }
        self.require_durable()?;
        self.validate_peer_message(&message, true)?;
        let root = checkpoint.manifest();
        if message.get_msg_type() != MessageType::MsgSnapshot
            || message.get_snapshot() != checkpoint.snapshot()
            || checkpoint.marker().position().index.get() >= u64::MAX - 2
            || checkpoint.marker().position().term.get() >= u64::MAX - 2
            || message.term < self.node.raft.term
            || message.term < checkpoint.marker().position().term.get()
            || root.base.as_ref() != Some(self.current.marker())
            || root.marker().route() != self.current.marker().route()
            || !Arc::ptr_eq(&root.engine_owner, &self.group.owner)
            || !Arc::ptr_eq(&root.page_owner, &self.current.page_owner)
            || !checkpoint.membership().permits_group(self.group.identity())
            || root.marker().position().index < self.current.marker().position().index
            || root.marker().root().cells() > self.options.max_cells_per_group
            || crate::raft::member_state::members(
                checkpoint.snapshot().get_metadata().get_conf_state(),
            )
            .len()
                > self.options.max_members_per_group
        {
            return Err(RuntimeError::Invalid(
                "checkpoint envelope/owner/base".into(),
            ));
        }
        if root
            .reserved_bytes()
            .saturating_add(message.compute_size() as usize)
            .saturating_add(4096)
            > self.options.max_ready_bytes
        {
            return Err(RuntimeError::Overloaded);
        }
        let result = self.node.step(message);
        self.refresh_execution_fence();
        self.finish_log_admission(Default::default())?;
        result?;
        if let Some(snapshot) = self.node.snap() {
            if snapshot != checkpoint.snapshot() {
                self.failed = Some(RuntimeError::StaleCompletion);
                self.revoke_execution();
                return Err(RuntimeError::StaleCompletion);
            }
            self.checkpoint = Some(checkpoint);
            Ok(CellGroupSnapshotAdmission::Restoring)
        } else {
            Ok(CellGroupSnapshotAdmission::Ignored)
        }
    }

    pub fn step(&mut self, message: Message) -> Result<(), RuntimeError> {
        self.live()?;
        if self.phase.is_some() || self.checkpoint.is_some() {
            return Err(RuntimeError::NotReady);
        }
        if self.apply_bytes >= self.options.max_group_apply_bytes {
            return Err(RuntimeError::NotReady);
        }
        self.validate_message(&message)?;
        // Only the origin may forward its local read to a leader. raft-rs
        // relays peer ReadIndex messages with their original `from`, which
        // would impersonate that member on this node's authenticated transport.
        // A stale destination refuses before RawNode can create such a frame.
        if message.get_msg_type() == MessageType::MsgReadIndex
            && self.node.raft.state != StateRole::Leader
        {
            return Err(RuntimeError::NotLeader);
        }
        if matches!(
            message.get_msg_type(),
            MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
        ) && message.term > self.node.raft.term
            && message.context[..] != *::raft::CAMPAIGN_TRANSFER
            && self.read_lease.quiet(self.mono_now()?)
        {
            // This member may have acknowledged a lease before it opened.
            // Ignore the vote as Raft ignores one inside its vote lease.
            return Ok(());
        }
        let leased = message.get_msg_type() == MessageType::MsgReadIndex
            && self.lease_read_index()?.is_some();
        if message.get_msg_type() == MessageType::MsgReadIndex && !leased {
            if let Some(entry) = message.entries.first() {
                self.issue_lease_read(&entry.data)?;
            }
        }
        let entries = if message.get_msg_type() == MessageType::MsgAppend {
            message.entries.as_slice()
        } else {
            &[]
        };
        let mut admission = self.log_admission.prepare(&self.group, entries, None)?;
        if message.get_msg_type() == MessageType::MsgTimeoutNow
            && (!self.incoming_voter()
                || self
                    .handoffs_closed
                    .as_ref()
                    .is_some_and(|closed| closed.load(Ordering::Acquire)))
        {
            // A peer can request a handoff after our drain has already
            // visited this group. Preserve higher-term evidence without
            // starting a transfer campaign or recording a self-vote.
            // Ordinary voting, replication and local apply remain live.
            if message.term > self.node.raft.term {
                self.node.raft.become_follower(message.term, 0);
            }
            self.refresh_execution_fence();
            self.finish_log_admission(admission)?;
            return Ok(());
        }
        if self.node.raft.state != StateRole::Leader
            && self.incoming_voter()
            && matches!(
                message.get_msg_type(),
                MessageType::MsgRequestVoteResponse
                    | MessageType::MsgRequestPreVoteResponse
                    | MessageType::MsgTimeoutNow
            )
        {
            admission = self
                .log_admission
                .election(&self.group, &self.node, admission)?;
        }
        let (from, term, kind) = (message.from, message.term, message.get_msg_type());
        if leased {
            // Raft answers with its committed index without a heartbeat.
            self.node.raft.read_only.option = ::raft::ReadOnlyOption::LeaseBased;
        }
        let result = self.node.step(message);
        if leased {
            self.node.raft.read_only.option = ::raft::ReadOnlyOption::Safe;
        }
        self.refresh_execution_fence();
        self.finish_log_admission(admission)?;
        result?;
        if matches!(kind, MessageType::MsgAppend | MessageType::MsgHeartbeat)
            && from == self.node.raft.leader_id
            && term == self.node.raft.term
        {
            self.source_observed = Some((
                from,
                term,
                self.log
                    .domain()
                    .mono_ms()
                    .map_err(|_| RuntimeError::Closed)?,
            ));
        }
        self.refresh_prefetch()?;
        Ok(())
    }

    /// Propose a route/revision-bound whole-group configuration. The returned
    /// position is admission only; the persisted applied root proves completion.
    pub fn configure(
        &mut self,
        change: super::CellGroupMembershipChange,
    ) -> Result<CellGroupProposal, RuntimeError> {
        self.live()?;
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        let ready = {
            let cache = self.group.read()?;
            self.active_protocol_ready(&cache)
        };
        // An outgoing protocol leader can finish Joint without regaining
        // application write, enrollment or leader-bound read authority.
        if !ready
            || !self.apply.is_empty()
            || self.applying.is_some()
            || self.node.raft.pending_conf_index > self.node.raft.raft_log.applied
        {
            return Err(RuntimeError::NotReady);
        }
        let before = self.node.raft.raft_log.last_index();
        let entry = Entry {
            entry_type: EntryType::EntryConfChangeV2,
            index: before + 1,
            term: self.node.raft.term,
            data: change
                .change
                .write_to_bytes()
                .map_err(|e| RuntimeError::Invalid(e.to_string()))?
                .into(),
            ..Default::default()
        };
        if entry.data.len() > self.options.max_proposal_bytes {
            return Err(RuntimeError::Overloaded);
        }
        let cache = self.group.read()?;
        let next = super::membership::transition(
            &entry,
            self.current.marker().route(),
            &cache.conf_state,
            &cache.membership,
        )?;
        if next.unmanaged_repair != change.unmanaged.is_some() {
            return Err(RuntimeError::Invalid("unmanaged repair admission".into()));
        }
        if crate::raft::member_state::members(&next.conf).len() > self.options.max_members_per_group
        {
            return Err(RuntimeError::Overloaded);
        }
        let committed = if next.unmanaged_repair {
            // Promotion must cover the actual current committed frontier, even
            // if a commit-only metadata publication is still catching up.
            self.node
                .raft
                .raft_log
                .committed
                .max(cache.hard_state.commit)
        } else {
            cache.hard_state.commit
        };
        for item in &change.change.changes {
            if item.get_change_type() == ConfChangeType::AddNode
                && !cache.conf_state.voters.contains(&item.node_id)
                && self.node.raft.prs().get(item.node_id).is_none_or(|p| {
                    p.matched < committed || (next.unmanaged_repair && !p.recent_active)
                })
            {
                return Err(RuntimeError::NotReady);
            }
        }
        if let Some((term, deadline)) = change.movement_promotion {
            // The canonical transition above already checked the exact permit,
            // route, consumed plan and revision. Never let its outgoing-only
            // leader enter Joint: it could finish configuration but could no
            // longer execute the group's business commands.
            if term.get() != self.node.raft.term
                || next.unmanaged_repair
                || cache.membership.fleet_status().is_none()
                || !cache.conf_state.voters_outgoing.is_empty()
                || next.conf.voters_outgoing.is_empty()
            {
                return Err(RuntimeError::StaleCompletion);
            }
            if self
                .log
                .domain()
                .mono_ms()
                .map_err(|_| RuntimeError::Closed)?
                >= deadline
            {
                return Err(RuntimeError::DeadlineExceeded);
            }
            let local = self.node.raft.id;
            if !next.conf.voters.contains(&local) {
                // Drain existing execution pins, read barriers and proposals.
                // The owner serializes this check with transfer and revocation.
                if !self.status_at(&cache).ready
                    || self.current.marker().position().index.get() != before
                    || self.node.raft.read_only.pending_read_count() != 0
                    || Arc::strong_count(&self.leader_term) != 1
                    || self.configuration_fence.is_some()
                {
                    return Err(RuntimeError::NotReady);
                }
                let target = retained_handoff_target(
                    local,
                    &cache.conf_state.voters,
                    &next.conf.voters,
                    |id| {
                        self.node
                            .raft
                            .prs()
                            .get(id)
                            .is_some_and(|p| p.recent_active && p.matched >= before)
                    },
                )
                .ok_or(RuntimeError::NotReady)?;
                drop(cache);
                if !self.group.leadership.withdraw(&self.leader_term) {
                    return Err(RuntimeError::NotReady);
                }
                self.read_lease.poison(self.node.raft.term);
                self.node.transfer_leader(target);
                self.refresh_execution_fence();
                self.group.leadership.publish(&self.leader_term);
                tracing::info!(
                    local,
                    target,
                    term = term.get(),
                    "requested Raft handoff before fleet promotion"
                );
                // No entry was appended. Admission is not election completion.
                // A later movement turn must prove leadership and catch-up anew.
                return Err(RuntimeError::NotReady);
            }
        }
        let revision = cache.membership.revision();
        drop(cache);
        let expected = entry.data.clone();
        let admission =
            self.log_admission
                .prepare(&self.group, std::slice::from_ref(&entry), None)?;
        let admission = self.log_admission.configuration(
            &self.group,
            admission,
            change.change.enter_joint() == Some(true),
        )?;
        let result = if let Some(unmanaged) = change.unmanaged {
            unmanaged.append(
                Term::new(self.node.raft.term),
                revision,
                &self.log.domain(),
                || self.node.propose_conf_change(Vec::new(), change.change),
            )?
        } else {
            self.node.propose_conf_change(Vec::new(), change.change)
        };
        self.finish_log_admission(admission)?;
        if let Err(error) = result {
            let error = RuntimeError::from(error);
            if self.node.raft.raft_log.last_index() != before {
                self.failed = Some(error.clone());
                self.revoke_execution();
            }
            return Err(error);
        }
        let result = (|| {
            let observed = self
                .node
                .raft
                .raft_log
                .unstable_entries()
                .last()
                .ok_or_else(|| RuntimeError::Protocol("missing configuration proposal".into()))?;
            if observed.index != before + 1
                || observed.get_entry_type() != EntryType::EntryConfChangeV2
                || observed.data != expected
            {
                return Err(RuntimeError::Protocol(
                    "configuration proposal changed".into(),
                ));
            }
            Ok(CellGroupProposal {
                group: self.group.identity().scope,
                position: entry_position(observed),
                digest: entry_digest(observed)?,
            })
        })();
        if let Err(error) = &result {
            self.failed = Some(error.clone());
            self.revoke_execution();
        }
        result
    }

    /// Protocol admission only. The shared cell executor must serialize each
    /// cell's preparation, reserve physical work and retain ambiguous outcomes.
    /// The first prepared submission permanently closes this byte-only entry
    /// point for this owner, including already queued raw retries.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<CellGroupProposal, RuntimeError> {
        if self.prepared_only {
            return Err(RuntimeError::Invalid("prepared submission required".into()));
        }
        self.try_propose(data, None)?
            .ok_or(RuntimeError::Overloaded)
    }

    /// Conservative scheduling allowance, never proposal admission. One more
    /// input broadcasts at most one append/snapshot per current peer. Reserve
    /// their maximum size, existing buffered work and committed-entry Ready
    /// overhead before collecting it; otherwise flush the current Ready.
    pub(super) fn can_batch_input(&self, bytes: usize) -> bool {
        if self.phase.is_some()
            || self.checkpoint.is_some()
            || self.waiting.is_some()
            || !self.effects.is_empty()
        {
            return false;
        }
        let Ok(cache) = self.group.read() else {
            return false;
        };
        let snapshot = cache.snapshot.compute_size() as usize;
        drop(cache);
        self.can_collect_proposal(bytes, snapshot)
    }

    fn can_collect_proposal(&self, bytes: usize, snapshot: usize) -> bool {
        let message_bound = self
            .options
            .max_message_bytes
            .max(snapshot)
            .saturating_add(4096);
        let peers = self.node.raft.prs().iter().count().saturating_sub(1);
        let messages = &self.node.raft.msgs;
        let message_bytes = messages.iter().fold(0usize, |size, message| {
            size.saturating_add(message.compute_size() as usize + 128)
        });
        let message_bytes = message_bytes.saturating_add(peers.saturating_mul(message_bound));
        let entries = self
            .node
            .raft
            .raft_log
            .unstable_entries()
            .iter()
            .fold(bytes.saturating_add(4096), |size, entry| {
                size.saturating_add(entry.compute_size() as usize + 128)
            });
        let reads = self
            .node
            .raft
            .read_states
            .iter()
            .fold(0usize, |size, read| {
                size.saturating_add(read.request_ctx.len() + 128)
            });
        // The committed-entry soft limit also permits one oversize entry.
        let ready = entries
            .saturating_add(message_bytes)
            .saturating_add(reads)
            .saturating_add(self.options.max_message_bytes.saturating_mul(2))
            .saturating_add(4096);
        messages.len().saturating_add(peers) <= self.options.max_events
            && message_bytes <= self.options.max_event_bytes
            && ready <= self.options.max_ready_bytes
    }

    /// Seals a definitively refused preparation against every delayed clone.
    /// Queue admission errors never manufacture a rejection proof.
    pub fn submit(
        &mut self,
        prepared: crate::raft::execution::CellPreparedCommand,
    ) -> Result<crate::raft::execution::CellSubmissionOutcome, RuntimeError> {
        let engine = self.group.owner.clone();
        let group = self.group.identity().scope;
        if !prepared.belongs_to(&engine, group) {
            return Err(RuntimeError::Invalid("prepared submission owner".into()));
        }
        let image = prepared.prepared_image();
        if image
            .upgrade()
            .is_some_and(|image| !image.accepts(&engine, group, prepared.term(), prepared.bytes()))
        {
            return Err(RuntimeError::Invalid(
                "prepared image submission binding".into(),
            ));
        }
        self.prepared_only = true;
        let result = prepared.submit(&engine, group, || {
            self.live()?;
            if prepared.term().get() != self.node.raft.term {
                return Err(RuntimeError::StaleCompletion);
            }
            self.try_propose(prepared.bytes().to_vec(), Some(prepared.log_reservation()?))
        })?;
        if let crate::raft::execution::CellSubmissionOutcome::Accepted(accepted) = &result {
            self.proposals.attach_prepared_image(accepted, image);
        }
        Ok(result)
    }

    fn try_propose(
        &mut self,
        data: Vec<u8>,
        reservation: Option<&Arc<super::log_retention::LogReservation>>,
    ) -> Result<Option<CellGroupProposal>, RuntimeError> {
        let status = self.status()?;
        let pipelined = !status.ready
            && reservation.is_some()
            && CellGroupEntry::is_mutation(&data)
            && self.pipeline_ready(data.len());
        if !status.ready && !pipelined {
            tracing::trace!(target: "cellule::raft::sql_publish", phase = "owner-not-ready",
                group = ?self.group.identity().scope, member = self.node.raft.id,
                ?status, applying = self.phase.is_some(), checkpoint = self.checkpoint.is_some(),
                apply_bytes = self.apply_bytes, apply_limit = self.options.max_group_apply_bytes);
            return Err(RuntimeError::NotReady);
        }
        if data.len() > self.options.max_proposal_bytes {
            return Err(RuntimeError::Overloaded);
        }
        let entry = CellGroupEntry::decode(
            &data,
            self.current.marker().route(),
            GroupEntryLimits::default(),
        )
        .map_err(|e| RuntimeError::Invalid(e.to_string()))?;
        let admission = match self.proposals.check(
            &entry,
            &data,
            &self.current,
            self.options.max_cells_per_group,
            self.options.max_requests,
            &self.proposal_budget,
        ) {
            Ok(admission) => admission,
            Err(RuntimeError::Overloaded) => return Ok(None),
            Err(error) => return Err(error),
        };
        let (candidate, permit) = match admission {
            super::proposal_admission::Admission::Existing(accepted) => return Ok(Some(accepted)),
            super::proposal_admission::Admission::New(candidate, permit) => (candidate, permit),
        };
        let before = self.node.raft.raft_log.last_index();
        let entry = Entry {
            index: before + 1,
            term: self.node.raft.term,
            data: data.clone().into(),
            ..Default::default()
        };
        let admission =
            match self
                .log_admission
                .prepare(&self.group, std::slice::from_ref(&entry), reservation)
            {
                Ok(admission) => admission,
                Err(RuntimeError::Overloaded) => return Ok(None),
                Err(error) => return Err(error),
            };
        let result = self.node.propose(Vec::new(), data);
        self.finish_log_admission(admission)?;
        if let Err(error) = result {
            let error = RuntimeError::from(error);
            if self.node.raft.raft_log.last_index() != before {
                self.failed = Some(error.clone());
                self.revoke_execution();
            }
            return Err(error);
        }
        let observed = (|| {
            let entry = self
                .node
                .raft
                .raft_log
                .unstable_entries()
                .last()
                .ok_or_else(|| RuntimeError::Protocol("missing proposed entry".into()))?;
            if entry.index != before + 1 {
                return Err(RuntimeError::Protocol("proposal append position".into()));
            }
            Ok(CellGroupProposal {
                group: self.group.identity().scope,
                position: entry_position(entry),
                digest: entry_digest(entry)?,
            })
        })();
        let accepted = match observed {
            Ok(accepted) => accepted,
            Err(error) => {
                // Append was attempted. Never turn an uncertain local result
                // into permission to append again or a rejection proof.
                self.failed = Some(error.clone());
                self.revoke_execution();
                return Err(error);
            }
        };
        // Track only newly appended mutations. A duplicate, rejected
        // preparation or enrollment does not contribute to per-cell heat.
        if let (Some(cell), Ok(now_ms), Ok(membership)) = (
            candidate.mutation_cell(),
            self.log.domain().mono_ms(),
            MembershipRevision::new(self.current.marker().membership_revision()),
        ) {
            self.write_heat
                .record(accepted.position.term, membership, now_ms, cell);
        }
        if pipelined {
            if let Err(error) = self.stage_successor(accepted.position) {
                self.failed = Some(error.clone());
                self.revoke_execution();
                return Err(error);
            }
        }
        self.proposals.accept(candidate, accepted.clone(), permit);
        self.admitted_writes = self.admitted_writes.saturating_add(1);
        Ok(Some(accepted))
    }

    /// Check the SQL preparation fence on the actual RawNode owner in the same
    /// turn as proposal admission. A sampled status before queueing is not enough.
    pub fn propose_at_term(
        &mut self,
        term: Term,
        data: Vec<u8>,
    ) -> Result<CellGroupProposal, RuntimeError> {
        self.live()?;
        if term.get() != self.node.raft.term {
            return Err(RuntimeError::StaleCompletion);
        }
        self.propose(data)
    }

    pub fn read_index(&mut self, context: Vec<u8>) -> Result<(), RuntimeError> {
        if super::runtime::reads::reserved_context(&context) {
            return Err(RuntimeError::Invalid("reserved cell read context".into()));
        }
        self.read_cell_index(context)
    }

    pub(super) fn read_cell_index(&mut self, context: Vec<u8>) -> Result<(), RuntimeError> {
        if context.is_empty() || context.len() > 4096 {
            return Err(RuntimeError::Invalid("read context".into()));
        }
        self.begin_startup_election()?;
        if !self.status()?.ready {
            return Err(RuntimeError::NotReady);
        }
        if self.node.raft.read_only.pending_read_count() >= self.options.max_pending_reads {
            return Err(RuntimeError::Overloaded);
        }
        self.issue_lease_read(&context)?;
        self.node.read_index(context);
        Ok(())
    }

    /// Business reads have their own authenticated forwarding context; seed
    /// contexts remain leader-local and cannot enter this path.
    pub(super) fn read_forwarded_cell_index(
        &mut self,
        context: Vec<u8>,
        first_submission: bool,
    ) -> Result<(), RuntimeError> {
        if super::runtime::reads::cell_origin(&context) != Some(self.membership_read_origin()) {
            return Err(RuntimeError::Invalid("cell read origin".into()));
        }
        if !self.membership_read_ready()?
            || (self.node.raft.state == StateRole::Leader && !self.status()?.ready)
        {
            return Err(RuntimeError::NotReady);
        }
        if self.node.raft.read_only.pending_read_count() >= self.options.max_pending_reads {
            return Err(RuntimeError::Overloaded);
        }
        self.issue_lease_read(&context)?;
        self.node.read_index(context);
        use crate::raft::performance::Counter;
        let performance = self.log.performance();
        performance.increment(Counter::CellReadBarriers, 1);
        if first_submission {
            performance.increment(Counter::CellReadCohortsStarted, 1);
        }
        Ok(())
    }

    /// Retransmit an existing safe read's quorum heartbeat. The pending Raft
    /// context supplies retry authority; this creates no new read or admission.
    /// A newer pending context can also confirm its predecessors in Raft order.
    pub(super) fn retry_read_barrier(&mut self, context: &[u8]) -> Result<bool, RuntimeError> {
        self.live()?;
        if self.node.raft.state != StateRole::Leader
            || self.phase.is_some()
            || self.waiting.is_some()
            || self.checkpoint.is_some()
            || !self
                .node
                .raft
                .read_only
                .pending_read_index
                .contains_key(context)
        {
            return Ok(false);
        }
        self.node.raft.bcast_heartbeat();
        Ok(true)
    }

    pub(super) fn membership_read_origin(&self) -> u64 {
        self.group.identity().member.get()
    }

    fn mono_now(&self) -> Result<u64, RuntimeError> {
        self.log
            .domain()
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)
    }

    /// Lease proofs are bound to the configuration their quorum belonged to.
    fn lease_configuration(&self) -> u64 {
        self.current.marker().membership_revision()
    }

    /// A lease also needs this term's committed entry, the execution fence,
    /// and no pending configuration change, handoff or park.
    fn lease_eligible(&self) -> bool {
        self.read_lease.enabled()
            && self.node.raft.state == StateRole::Leader
            && self.node.raft.lead_transferee.is_none()
            && self.node.raft.pending_conf_index <= self.node.raft.raft_log.applied
            && !self.park_fenced()
            && self.leader_term.load(Ordering::Acquire) == self.node.raft.term
            && self.node.raft.commit_to_current_term()
    }

    /// The committed index a valid leader lease proves for a linearizable
    /// read. `None` falls back to a quorum ReadIndex barrier.
    pub(super) fn lease_read_index(&mut self) -> Result<Option<LogIndex>, RuntimeError> {
        if !self.lease_eligible() {
            return Ok(None);
        }
        let now = self.mono_now()?;
        if !self
            .read_lease
            .valid(self.node.raft.term, self.lease_configuration(), now)
        {
            return Ok(None);
        }
        self.read_lease.served(now);
        self.log
            .performance()
            .increment(crate::raft::performance::Counter::CellReadLeaseHits, 1);
        Ok(Some(LogIndex::new(self.node.raft.raft_log.committed)))
    }

    /// Record a quorum ReadIndex this leader submits. Its release renews the
    /// lease from this submission time, before the heartbeat leaves.
    fn issue_lease_read(&mut self, context: &[u8]) -> Result<(), RuntimeError> {
        if self.read_lease.enabled() && self.node.raft.state == StateRole::Leader {
            let now = self.mono_now()?;
            let configuration = self.lease_configuration();
            self.read_lease
                .issue(self.node.raft.term, configuration, context, now);
        }
        Ok(())
    }

    /// An admitted private request can spend the same one-shot restart hint as
    /// a strong read. Route mismatch cannot consume it; this grants no private
    /// execution or enrollment authority before the normal quorum/apply gates.
    pub(super) fn begin_private_startup_election(
        &mut self,
        cell: &CellHistory,
    ) -> Result<bool, RuntimeError> {
        let route = self.current.marker().route();
        if !route.history.same_namespace(cell)
            || !route
                .range
                .contains(&crate::application::consensus::cell_routing_key(
                    cell.namespace,
                    &cell.cell,
                ))
        {
            return Ok(false);
        }
        self.begin_startup_election()
    }

    /// The selected genesis voter or retained self-voter may try one ordinary
    /// election when an admitted request arrives before any leader is known. Waiting
    /// for the full idle election timeout can consume the request deadline.
    /// The hint grants no authority: unchanged PreVote, durable vote admission,
    /// membership fences and the new term's applied barrier remain. Reads still
    /// need their fresh ReadIndex proof; private commands need current authority.
    pub(super) fn begin_startup_election(&mut self) -> Result<bool, RuntimeError> {
        if !self.startup_candidate {
            return Ok(false);
        }
        if self.read_lease.quiet(self.mono_now()?) {
            // Keep the one-shot hint until this member's quiet period ends.
            return Ok(false);
        }
        if self.node.raft.leader_id != 0
            || self.node.raft.state != StateRole::Follower
            || !self.incoming_voter()
            || !self.node.raft.promotable()
        {
            self.startup_candidate = false;
            return Ok(false);
        }
        self.require_application_active()?;
        if self.phase.is_some()
            || self.checkpoint.is_some()
            || self.waiting.is_some()
            || self.applying.is_some()
            || self.node.has_ready()
        {
            return Ok(false);
        }
        // The attachment hint cannot override a later vote for another voter.
        // Recheck the actor's current term/vote after its Ready work has joined;
        // a follower may have granted that vote without learning its leader yet.
        let candidate = {
            let cache = self.group.read()?;
            super::startup::candidate(
                &self.node.raft.hard_state(),
                &cache.conf_state,
                self.current.marker().position(),
            )
        };
        if candidate != Some(self.group.identity().member) {
            self.startup_candidate = false;
            return Ok(false);
        }
        self.startup_candidate = false;
        tracing::debug!(
            target: "cellule::raft::startup_election",
            group = %hex::encode(&self.group.identity().scope.group.bytes()[..4]),
            member = self.group.identity().member.get(),
            term = self.node.raft.term,
            "startup election begun"
        );
        self.campaign()?;
        Ok(true)
    }

    /// Safe forwarding requires an active coherent member and known leader.
    /// This does not change leader-only mutation or seed readiness.
    pub(super) fn membership_read_ready(&self) -> Result<bool, RuntimeError> {
        self.require_application_active()?;
        let cache = self.group.read()?;
        let member = self.group.identity().member.get();
        let conf = &cache.conf_state;
        // Retained history still binds its old identity. A replica removed
        // from the durable configuration cannot complete a quorum read.
        if !conf.voters.contains(&member)
            && !conf.voters_outgoing.contains(&member)
            && !conf.learners.contains(&member)
            && !conf.learners_next.contains(&member)
        {
            return Err(RuntimeError::NotFound);
        }
        // Leaders drop ReadIndex before committing their first entry in the
        // current term. Local durable apply proves that point on followers too.
        Ok(matches!(
            self.node.raft.state,
            StateRole::Leader | StateRole::Follower
        ) && self.node.raft.leader_id != 0
            && self.node.raft.term > 0
            && self.phase.is_none()
            && self.checkpoint.is_none()
            && cache.hard_state.term == self.node.raft.term
            && self.current.marker().position().term.get() == self.node.raft.term
            && cache.serving_manifest() == Some(self.current.marker())
            && cache.membership.permits_group(self.group.identity()))
    }

    pub(super) fn read_membership_index(&mut self, context: Vec<u8>) -> Result<(), RuntimeError> {
        if super::runtime::reads::membership_origin(&context) != Some(self.membership_read_origin())
        {
            return Err(RuntimeError::Invalid("membership read origin".into()));
        }
        if !self.membership_read_ready()? {
            return Err(RuntimeError::NotReady);
        }
        if self.node.raft.read_only.pending_read_count() >= self.options.max_pending_reads {
            return Err(RuntimeError::Overloaded);
        }
        self.node.read_index(context);
        Ok(())
    }

    pub(super) fn park_fenced(&self) -> bool {
        self.pending_park.is_some() || self.parked.is_some() || self.waking_after.is_some()
    }

    pub(super) fn check_park_wake(&self, generation: ParkGeneration) -> Result<(), RuntimeError> {
        self.live()?;
        let marker = self.current.marker();
        if !marker.is_active()
            || self.parked.is_some_and(|current| current != generation)
            || marker
                .park_cut()
                .is_some_and(|cut| cut.generation() > generation.get())
            || self.pending_park.as_ref().is_some_and(|pending| {
                pending.preparation.proposal.position.index.get() > generation.get()
            })
        {
            return Err(RuntimeError::StaleCompletion);
        }
        Ok(())
    }

    pub(super) fn is_parked(&self) -> bool {
        self.parked.is_some()
    }

    pub(super) fn parked_term(&self) -> Option<u64> {
        self.parked.map(|_| self.node.raft.term)
    }

    pub(super) fn parked_effect_deadline(&self) -> Option<u64> {
        self.parked?;
        self.current.marker().root().next_due_unix_millis()
    }

    pub(super) fn begin_park(
        &mut self,
        certificate: &ParkCertificate,
    ) -> Result<(Box<CellGroupPersist>, usize), RuntimeError> {
        if self.parked.is_none() {
            self.require_park_acknowledgement(certificate.leader()?, certificate.cut())?;
            if Arc::strong_count(&self.leader_term) != 1
                || self
                    .deliveries
                    .iter()
                    .any(|delivery| delivery.strong_count() != 0)
            {
                return Err(RuntimeError::NotReady);
            }
        } else if !self.idle() {
            return Err(RuntimeError::NotReady);
        }
        let voter = self.group.identity();
        self.group
            .read()?
            .admit_park(certificate, voter.member, voter.node_identity())?;
        self.persist_park_change(LocalParkChange::Park(Box::new(certificate.clone())))
    }

    pub(super) fn finish_park(
        &mut self,
        certificate: &ParkCertificate,
    ) -> Result<(), RuntimeError> {
        let cache = self.group.read()?;
        if !cache
            .local_park
            .as_ref()
            .is_some_and(|park| park.parked() && park.certificate() == Some(certificate))
        {
            return Err(RuntimeError::StaleCompletion);
        }
        drop(cache);
        let generation = ParkGeneration::new(certificate.cut().generation())
            .map_err(|_| RuntimeError::StaleCompletion)?;
        self.parked = Some(generation);
        self.pending_park = None;
        self.renew_leader_fence();
        Ok(())
    }

    pub(super) fn begin_wake(&mut self) -> Result<(Box<CellGroupPersist>, usize), RuntimeError> {
        self.live()?;
        if !self.idle() {
            return Err(RuntimeError::NotReady);
        }
        let generation = self.parked.ok_or(RuntimeError::NotReady)?;
        self.persist_park_change(LocalParkChange::Close(generation))
    }

    pub(super) fn finish_wake(
        &mut self,
        generation: ParkGeneration,
        campaign: bool,
    ) -> Result<(), RuntimeError> {
        let floor = LogIndex::new(generation.get());
        if self.parked != Some(generation)
            || self
                .group
                .read()?
                .local_park
                .as_ref()
                .and_then(LocalParkRecord::wake_floor)
                != Some(floor)
        {
            return Err(RuntimeError::StaleCompletion);
        }
        self.waking_after = Some(floor);
        self.parked = None;
        // Clear soft leadership without changing the retained term or vote.
        // The next election, or a live leader's later entry, supplies authority.
        self.node.raft.become_follower(self.node.raft.term, 0);
        self.refresh_execution_fence();
        if campaign {
            match self.campaign() {
                Ok(()) | Err(RuntimeError::NotReady | RuntimeError::Overloaded) => (),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn require_park_acknowledgement(
        &self,
        leader: MemberId,
        cut: &GroupParkCut,
    ) -> Result<(), RuntimeError> {
        self.live()?;
        let position = cut.position();
        if self.node.raft.state == StateRole::Leader {
            let now = self
                .log
                .domain()
                .mono_ms()
                .map_err(|_| RuntimeError::Closed)?;
            if self.pending_park.as_ref().is_none_or(|pending| {
                pending.preparation.proposal.position != position
                    || pending.abort.is_some()
                    || now >= pending.request.deadline_ms
            }) {
                return Err(RuntimeError::NotReady);
            }
        }
        if !self.idle()
            || self.parked.is_some()
            || self.waking_after.is_some()
            || self.pending_seal.is_some()
            || self.node.raft.leader_id != leader.get()
            || self.node.raft.term != position.term.get()
            || self.node.raft.raft_log.last_index() != position.index.get()
            || self.node.raft.raft_log.committed != position.index.get()
            || self.node.raft.raft_log.applied != position.index.get()
            || self.current.marker().park_cut() != Some(cut)
            || self.applying.is_some()
            || !self.apply.is_empty()
            || self.node.raft.read_only.pending_read_count() != 0
        {
            return Err(RuntimeError::NotReady);
        }
        self.require_durable()?;
        let cache = self.group.read()?;
        let voter = self.group.identity();
        if cache.group_manifest.as_ref() != Some(self.current.marker())
            || !cache.conf_state.voters.contains(&leader.get())
        {
            return Err(RuntimeError::NotReady);
        }
        cache.admit_park_acknowledgement(cut, voter.member, voter.process)?;
        Ok(())
    }

    pub(super) fn begin_park_acknowledgement(
        &mut self,
        leader: MemberId,
        cut: &GroupParkCut,
    ) -> Result<(Box<CellGroupPersist>, usize), RuntimeError> {
        self.require_park_acknowledgement(leader, cut)?;
        self.persist_park_change(LocalParkChange::Acknowledge(cut.clone()))
    }

    pub(super) fn begin_park_certificate(
        &mut self,
        certificate: &ParkCertificate,
    ) -> Result<(Box<CellGroupPersist>, usize), RuntimeError> {
        self.require_park_certificate(certificate)?;
        self.persist_park_change(LocalParkChange::Certify(Box::new(certificate.clone())))
    }

    fn persist_park_change(
        &mut self,
        change: LocalParkChange,
    ) -> Result<(Box<CellGroupPersist>, usize), RuntimeError> {
        let mut write = GroupWrite::new(&self.group);
        write.local_park = Some(change);
        let bytes = write.estimated_bytes()?;
        let work = self.prepare_persistence(write)?;
        Ok((work, bytes))
    }

    fn require_park_certificate(&self, certificate: &ParkCertificate) -> Result<(), RuntimeError> {
        if self.node.raft.state != StateRole::Leader {
            return Err(RuntimeError::NotLeader);
        }
        self.require_park_acknowledgement(certificate.leader()?, certificate.cut())?;
        let voter = self.group.identity();
        self.group.read()?.admit_park_certificate(
            certificate,
            voter.member,
            voter.node_identity(),
        )?;
        Ok(())
    }

    pub(super) fn finish_park_certificate(
        &self,
        certificate: &ParkCertificate,
    ) -> Result<SelectedParkCertificate, RuntimeError> {
        if self.is_parked() {
            self.live()?;
            if self.last_sync == 0 {
                return Err(RuntimeError::StaleCompletion);
            }
        } else {
            self.require_park_certificate(certificate)?;
        }
        if self
            .group
            .read()?
            .local_park
            .as_ref()
            .and_then(|park| park.certificate())
            != Some(certificate)
        {
            return Err(RuntimeError::StaleCompletion);
        }
        Ok(SelectedParkCertificate {
            certificate: Box::new(certificate.clone()),
            #[cfg(test)]
            sync_sequence: self.last_sync,
        })
    }

    pub(super) fn finish_park_acknowledgement(
        &self,
        leader: MemberId,
        cut: GroupParkCut,
    ) -> Result<ParkAcknowledgement, RuntimeError> {
        self.require_park_acknowledgement(leader, &cut)?;
        let voter = self.group.identity().clone();
        let cache = self.group.read()?;
        if !cache
            .local_park
            .as_ref()
            .is_some_and(|park| park.matches_acknowledgement(&cut, voter.process))
        {
            return Err(RuntimeError::StaleCompletion);
        }
        Ok(ParkAcknowledgement {
            voter,
            leader,
            cut,
            sync_sequence: self.last_sync,
        })
    }

    pub fn complete_persist(&mut self, completed: CellGroupPersisted) -> Result<(), RuntimeError> {
        self.live()?;
        if self
            .waiting
            .as_ref()
            .is_none_or(|t| !t.matches(&completed.ticket))
            || completed.sequence <= self.last_sync
        {
            return Err(RuntimeError::StaleCompletion);
        }
        self.last_sync = completed.sequence;
        self.waiting = None;
        if let Some(commit) = &self.deferred_commit {
            if self.group.initial_state()?.hard_state.commit >= commit.commit {
                self.deferred_commit = None;
            }
        }
        self.refresh_prefetch()?;
        Ok(())
    }

    pub fn complete_apply(
        &mut self,
        ticket: CellGroupTicket,
        next: PreparedGroupManifest,
    ) -> Result<(), RuntimeError> {
        self.live()?;
        let early = self.replicated_apply() && ticket.replicated.is_some();
        if (self.phase.is_some() && !early) || self.checkpoint.is_some() {
            return Err(RuntimeError::NotReady);
        }
        if self.applying.as_ref().is_none_or(|t| !t.matches(&ticket))
            || next.marker().position() != ticket.position
            || next.base.as_ref() != Some(self.current.marker())
            || next.marker().route() != self.current.marker().route()
            || !Arc::ptr_eq(&next.engine_owner, &self.group.owner)
            || !Arc::ptr_eq(&next.page_owner, &self.current.page_owner)
        {
            return Err(RuntimeError::StaleCompletion);
        }
        let pending = self.apply.front().ok_or(RuntimeError::StaleCompletion)?;
        self.validate_apply(&pending.entry, &next)?;
        if early {
            if !self.lazy_entry(&pending.entry) {
                return Err(RuntimeError::NotReady);
            }
            if self.seal_interval().is_some() && self.root_unsealed_since_ms.is_none() {
                self.root_unsealed_since_ms = Some(self.mono_now()?);
            }
            self.group.publish_applied(
                self.current.marker(),
                &next,
                self.node.raft.raft_log.committed,
                self.node.store().appending.as_ref(),
            )?;
            self.applying = None;
            self.finish_apply(next, 1)?;
            let mut ticket = ticket;
            ticket.admission = None;
            ticket.replicated = None;
            self.effects.push_back(CellGroupEffect::Applied {
                ticket,
                manifest: Box::new(self.current.marker().clone()),
                durable: false,
            });
        } else {
            self.phase = Some(Phase::Apply(ticket, Box::new(next), false));
        }
        Ok(())
    }

    /// Return one bounded effect. Replication may overlap a physically admitted
    /// write. Each successor reserves log space before sending its append.
    /// Only a committed voter majority permits publication ahead of local sync.
    pub fn poll(&mut self) -> Result<Option<CellGroupEffect>, RuntimeError> {
        self.poll_effect(true, true, false)
    }

    pub(super) fn poll_budget(
        &mut self,
        collect: bool,
        emit: bool,
    ) -> Result<(Option<CellGroupEffect>, Option<RootWork>), RuntimeError> {
        let was_settling = self.settling_root();
        let effect = self.poll_effect(collect, emit, true)?;
        let work = self
            .root_settlement
            .as_ref()
            .filter(|settlement| !was_settling && settlement.stage == SettlementStage::Running)
            .map(|settlement| self.root_work(&settlement.root));
        Ok((effect, work))
    }

    fn poll_effect(
        &mut self,
        collect: bool,
        emit: bool,
        settle_in_background: bool,
    ) -> Result<Option<CellGroupEffect>, RuntimeError> {
        self.live()?;
        let result = self.poll_inner(collect, emit, settle_in_background);
        if let Err(error) = &result {
            self.failed = Some(error.clone());
            self.revoke_execution();
        }
        result
    }

    pub(super) fn idle(&self) -> bool {
        self.phase.is_none()
            && self.checkpoint.is_none()
            && self.waiting.is_none()
            && self.effects.is_empty()
            && !self.node.has_ready()
    }

    fn settlement_stage(&self) -> Option<SettlementStage> {
        self.root_settlement
            .as_ref()
            .map(|settlement| settlement.stage)
    }

    pub(super) fn settling_root(&self) -> bool {
        self.settlement_stage() == Some(SettlementStage::Running)
    }

    pub(super) fn has_root_settlement(&self) -> bool {
        self.root_settlement.is_some()
    }

    /// Whether requests that need the applied root to stand still must wait. An
    /// in-memory root keeps advancing beside its predecessor's settlement.
    pub(super) fn settlement_blocks_requests(&self) -> bool {
        self.has_root_settlement() && self.deferred_apply.is_none()
    }

    /// Accept the settled files of the exact root this owner handed out.
    pub(super) fn complete_root_settlement(
        &mut self,
        root: PreparedGroupManifest,
    ) -> Result<(), RuntimeError> {
        let settlement = self
            .root_settlement
            .as_mut()
            .filter(|settlement| settlement.stage == SettlementStage::Running)
            .ok_or(RuntimeError::StaleCompletion)?;
        if settlement.root.marker() != root.marker() || !root.barriers.settled() {
            return Err(RuntimeError::StaleCompletion);
        }
        settlement.root = root;
        settlement.stage = SettlementStage::Ready;
        Ok(())
    }

    pub(super) fn retirement_idle(&self) -> bool {
        self.idle() && self.apply.is_empty() && self.applying.is_none() && self.durable_lag() == 0
    }

    /// Applied entries whose roots the engine does not yet persist.
    fn durable_lag(&self) -> u64 {
        let index = |root: &PreparedGroupManifest| root.marker().position().index.get();
        index(&self.current).saturating_sub(index(&self.durable))
    }

    /// Adopt the root of a completed engine write.
    fn persisted(&mut self, root: PreparedGroupManifest) -> Result<(), RuntimeError> {
        if self.group.group_manifest()?.as_ref() != Some(root.marker()) {
            return Err(RuntimeError::StaleCompletion);
        }
        if self.current.marker() == root.marker() {
            // Its pages and images are written now, whoever wrote them.
            self.current = root.clone();
        }
        self.durable = root;
        Ok(())
    }

    /// Refuse a durable-root consumer while the applied root leads. Apply then
    /// persists every root for a few ticks, so a retry finds both roots equal.
    fn require_durable(&self) -> Result<(), RuntimeError> {
        if self.durable_lag() == 0 {
            return Ok(());
        }
        self.durable_wanted
            .store(DURABLE_WANTED_TICKS, Ordering::Release);
        Err(RuntimeError::NotReady)
    }

    /// How long the oldest unsealed applied entry may wait for its root.
    fn seal_interval(&self) -> Option<u64> {
        self.options
            .root_seal_interval_ms
            .or_else(|| self.deferred_apply.as_ref().map(|_| UNWRITTEN_ROOT_MS))
    }

    /// Whether an idle tick may arm the applied root's flush. Without an
    /// interval it always may, preserving the original immediate seal. With
    /// one, the tick waits until the oldest unsealed applied entry is that
    /// old; an unknown age flushes instead of deferring unknown debt. Every
    /// other flush trigger bypasses this check.
    fn idle_root_flush_due(&self) -> Result<bool, RuntimeError> {
        let Some(interval) = self.seal_interval() else {
            return Ok(true);
        };
        let Some(since) = self.root_unsealed_since_ms else {
            return Ok(true);
        };
        Ok(self.mono_now()?.saturating_sub(since) >= interval)
    }

    fn root_flush_due(&self, lag: u64) -> bool {
        self.flush_through > self.durable.marker().position().index.get()
            || self.durable_wanted.load(Ordering::Acquire) != 0
            || self.unwritten.full()
            || self.apply.front().is_some_and(|pending| {
                lag >= MAX_LAZY_ENTRIES
                    // Complete apply reads its base's pages and images back.
                    || !self.current.barriers.written()
                    || self.current.barriers.crowded()
                    || !self.lazy_entry(&pending.entry)
            })
    }

    /// A refused durable-root consumer normally forces the next flush. During
    /// an admitted replication run the disk cannot flush a root yet. Keep the
    /// demand latched for catch-up without stranding a prepared successor.
    /// Protocol fences always require the exact applied cut.
    fn lazy_roots(&self) -> bool {
        (self.durable_wanted.load(Ordering::Acquire) == 0
            || matches!(self.phase, Some(Phase::Replicating(_))))
            && self.root_protocol_clear()
    }

    fn root_protocol_clear(&self) -> bool {
        self.pending_park.is_none()
            && self.pending_seal.is_none()
            && self.waking_after.is_none()
            && self.configuration_fence.is_none()
            && self.checkpoint.is_none()
    }

    /// Apply a bounded run of ordinary committed entries without I/O, and
    /// report its last position. A synced majority retains the entries even
    /// when the local log is still catching up.
    fn apply_in_memory(&mut self) -> Result<Option<CellGroupEffect>, RuntimeError> {
        if self.apply.is_empty() || self.applying.is_some() || !self.lazy_roots() {
            return Ok(None);
        }
        let Some(deferred) = &self.deferred_apply else {
            return Ok(None);
        };
        let mut unwritten = self.unwritten;
        let mut next: Option<PreparedGroupManifest> = None;
        let mut entries = 0;
        let mut writes = 0;
        for PendingApply { entry, .. } in self.apply.iter().take(MAX_IN_MEMORY_RUN) {
            // A running settlement is the only way to make more room.
            if unwritten.full() {
                break;
            }
            let base = next.as_ref().unwrap_or(&self.current);
            let Some(root) = deferred.advance(base, entry) else {
                break;
            };
            unwritten.entries += 1;
            unwritten.bytes = unwritten.bytes.saturating_add(entry.data.len());
            entries += 1;
            writes += u64::from(!entry.data.is_empty());
            next = Some(root);
        }
        let Some(next) = next else {
            return Ok(None);
        };
        let digest = entry_digest(&self.apply[entries - 1].entry)?;
        self.group.publish_applied(
            self.current.marker(),
            &next,
            self.node.raft.raft_log.committed,
            self.node.store().appending.as_ref(),
        )?;
        self.log.performance().increment(
            crate::raft::performance::Counter::CellMemoryApplies,
            entries as u64,
        );
        let now = self.mono_now()?;
        let since = *self.root_unsealed_since_ms.get_or_insert(now);
        self.unwritten = unwritten;
        let position = next.marker().position();
        self.finish_apply(next, writes)?;
        if self
            .seal_interval()
            .is_some_and(|interval| now.saturating_sub(since) >= interval)
        {
            self.request_flush();
        }
        Ok(Some(CellGroupEffect::Applied {
            ticket: self.ticket(position, digest)?,
            manifest: Box::new(self.current.marker().clone()),
            durable: false,
        }))
    }

    /// Advance Raft and this owner through `next`, whose entries are applied
    /// and served. Nothing here proves that the engine persists it.
    fn finish_apply(
        &mut self,
        next: PreparedGroupManifest,
        writes: u64,
    ) -> Result<(), RuntimeError> {
        let index = next.marker().position().index.get();
        // Raft caps its applied cursor at the local persisted index. The
        // published application root can lead it only until finish_replication.
        if !matches!(self.phase, Some(Phase::Replicating(_))) {
            let last = self.node.raft.raft_log.last_index();
            let automatic = self.node.raft.state == StateRole::Leader
                && *self.node.raft.prs().conf().auto_leave()
                && self.node.raft.raft_log.applied <= self.node.raft.pending_conf_index
                && index >= self.node.raft.pending_conf_index;
            let admission = self.log_admission.applying(automatic)?;
            self.node.advance_apply_to(index);
            self.finish_log_admission(admission)?;
            if self.node.raft.raft_log.last_index() > last {
                // Raft appended an automatic joint-leave entry. Drive replication
                // without waiting for a later write/tick; Ready still fences
                // messages behind its log sync.
                self.node.raft.bcast_append();
            }
        }
        let first = self.current.marker().position().index.get() + 1;
        self.applied_writes = self.applied_writes.saturating_add(writes);
        self.current = next;
        for expected in first..=index {
            let PendingApply { entry, .. } = self
                .apply
                .pop_front()
                .filter(|pending| pending.entry.index == expected)
                .ok_or(RuntimeError::StaleCompletion)?;
            self.apply_bytes -= entry.compute_size() as usize + 128;
            let position = entry_position(&entry);
            if self
                .pending_park
                .as_ref()
                .is_some_and(|pending| pending.abort == Some(position))
            {
                self.pending_park = None;
                self.refresh_execution_fence();
            }
            self.proposals.applied(position);
        }
        if self.waking_after.is_some() {
            self.refresh_execution_fence();
        }
        Ok(())
    }

    /// An ordinary cell mutation whose root may serve before its engine write.
    /// Configuration, control, enrollment and topology entries keep their
    /// synchronous root, as do entries applied under a pending protocol fence.
    fn lazy_entry(&self, entry: &Entry) -> bool {
        self.lazy_roots()
            && entry.get_entry_type() == EntryType::EntryNormal
            && !entry.data.is_empty()
            && matches!(
                CellGroupEntry::decode(
                    &entry.data,
                    self.current.marker().route(),
                    GroupEntryLimits::default(),
                ),
                Ok(CellGroupEntry {
                    command: GroupCommand::Mutation(_),
                    ..
                })
            )
    }

    pub(super) fn waiting(&self) -> bool {
        self.waiting.is_some()
    }

    pub(super) fn replication_admitted(&self) -> bool {
        matches!(&self.phase, Some(Phase::Ready(..) | Phase::Replicating(_)))
            && self.waiting.as_ref().is_some_and(|ticket| {
                self.persistence_admitted.load(Ordering::Acquire) == ticket.sequence
            })
    }

    pub(super) fn replication_pending(&self) -> bool {
        self.replication_admitted()
            && (!self.effects.is_empty()
                || (self.replicated_apply() && self.applying.is_none())
                || matches!(&self.phase, Some(Phase::Ready(ready, _)) if !ready.messages().is_empty()))
    }

    pub(super) fn control_pending(&self) -> bool {
        self.phase.is_some()
    }

    pub(super) fn has_work(&self) -> bool {
        !self.effects.is_empty()
            || self.phase.is_some()
            || self.node.has_ready()
            || (self.applying.is_none() && !self.apply.is_empty())
    }

    pub(super) fn usage(&self) -> (usize, usize, usize) {
        let entries = |entries: &[Entry]| {
            entries
                .iter()
                .map(|e| e.compute_size() as usize + 128)
                .sum::<usize>()
        };
        let messages = |messages: &[Message]| {
            messages
                .iter()
                .map(|m| m.compute_size() as usize + 128)
                .sum::<usize>()
        };
        let ready = match &self.phase {
            Some(Phase::Ready(ready, _)) => {
                entries(ready.entries())
                    + entries(ready.committed_entries())
                    + messages(ready.messages())
                    + messages(ready.persisted_messages())
                    + ready
                        .read_states()
                        .iter()
                        .map(|r| r.request_ctx.len() + 128)
                        .sum::<usize>()
            }
            Some(Phase::Replicating(run)) => {
                self.node
                    .store()
                    .appending
                    .as_ref()
                    .map_or(0, |log| log.bytes())
                    + run.next.as_ref().map_or(0, |write| entries(&write.entries))
                    + messages(&self.node.raft.msgs)
            }
            Some(Phase::Light(light)) => {
                entries(light.committed_entries()) + messages(light.messages())
            }
            Some(Phase::Apply(_, next, _)) => next.reserved_bytes() + 4096,
            Some(Phase::Root(root, ..)) => root.reserved_bytes() + 4096,
            Some(Phase::Checkpoint(checkpoint, _, _)) => {
                checkpoint.root().reserved_bytes()
                    + checkpoint.snapshot().compute_size() as usize
                    + 4096
            }
            None => 0,
        };
        (
            ready
                + self.checkpoint.as_ref().map_or(0, |c| {
                    c.manifest().reserved_bytes() + c.snapshot().compute_size() as usize
                })
                + self
                    .effects
                    .iter()
                    .map(CellGroupEffect::bytes)
                    .sum::<usize>(),
            self.apply_bytes,
            self.node.raft.read_only.pending_read_count(),
        )
    }

    fn live(&self) -> Result<(), RuntimeError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        if self.group.closed.load(Ordering::Acquire) {
            return Err(RuntimeError::Closed);
        }
        if self.node.raft.term >= u64::MAX - 2
            || self.node.raft.raft_log.last_index() >= u64::MAX - 2
        {
            return Err(RuntimeError::Overloaded);
        }
        Ok(())
    }

    fn ticket(
        &mut self,
        position: LogPosition,
        digest: [u8; 32],
    ) -> Result<CellGroupTicket, RuntimeError> {
        self.next_ticket = self
            .next_ticket
            .checked_add(1)
            .ok_or(RuntimeError::Overloaded)?;
        Ok(CellGroupTicket {
            lease: self.lease.clone(),
            sequence: self.next_ticket,
            position,
            digest,
            pending_commit: None,
            replicated: None,
            admission: None,
            preparation: None,
            prepared_image: None,
            prefetch: None,
        })
    }

    fn persistence(
        &mut self,
        write: GroupWrite<GroupHistory>,
    ) -> Result<CellGroupEffect, RuntimeError> {
        self.prepare_persistence(write)
            .map(CellGroupEffect::Persist)
    }

    fn prepare_persistence(
        &mut self,
        mut write: GroupWrite<GroupHistory>,
    ) -> Result<Box<CellGroupPersist>, RuntimeError> {
        // A local checkpoint compacts an already durable applied cut. Keep its
        // write independent of later commit metadata, which remains deferred
        // until an ordinary persistence write can publish it.
        if let Some(commit) = self.deferred_commit.as_ref().filter(|_| {
            !matches!(
                &write.snapshot,
                Some(SnapshotChange::CellGroupCheckpoint(_))
            )
        }) {
            match &write.hard_state {
                Some(hard) if hard.commit < commit.commit => {
                    return Err(RuntimeError::Protocol("deferred commit regression".into()));
                }
                Some(_) => (),
                None => write.hard_state = Some(commit.clone()),
            }
        }
        let ticket = self.ticket(LogPosition::default(), [0; 32])?;
        // Pipelined entries brought their exact reservations with them.
        if write.log_reservations.is_empty() {
            write.log_reservations = self.log_admission.persistence(&write.entries)?;
        }
        write.consensus_pin = Some(self.lease.clone());
        let durable = self.group.initial_state()?.hard_state;
        let election_stable = write.snapshot.is_none()
            && write
                .hard_state
                .as_ref()
                .is_none_or(|hard| hard.term == durable.term && hard.vote == durable.vote);
        let admission = match &self.phase {
            Some(Phase::Replicating(_)) if election_stable => Some(PersistAdmission {
                queued: self.persistence_admitted.clone(),
                sequence: ticket.sequence,
            }),
            Some(Phase::Ready(ready, _))
                if election_stable
                    && !ready.messages().is_empty()
                    && ready
                        .messages()
                        .iter()
                        .all(|message| message.get_msg_type() == MessageType::MsgAppend) =>
            {
                Some(PersistAdmission {
                    queued: self.persistence_admitted.clone(),
                    sequence: ticket.sequence,
                })
            }
            _ => None,
        };
        self.waiting = Some(ticket.clone());
        Ok(Box::new(CellGroupPersist {
            log: self.log.clone(),
            ticket,
            write,
            admission,
        }))
    }

    fn enqueue(&mut self, entries: Vec<Entry>) -> Result<(), RuntimeError> {
        if entries.is_empty() {
            return Ok(());
        }
        let queued_at_ms = self
            .log
            .domain()
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)?;
        let mut previous = self
            .apply
            .back()
            .map_or(self.current.marker().position().index.get(), |pending| {
                pending.entry.index
            });
        let committed = self.node.raft.raft_log.committed;
        for entry in entries {
            if entry.index != previous + 1 || entry.index > committed {
                return Err(RuntimeError::Protocol(
                    "noncontiguous/uncommitted group apply".into(),
                ));
            }
            previous = entry.index;
            self.apply_bytes = self
                .apply_bytes
                .checked_add(entry.compute_size() as usize + 128)
                .ok_or(RuntimeError::Overloaded)?;
            // Ready and its LightReady can each retain one oversize entry.
            // Collection stops at the soft allowance; these two bounded
            // in-flight batches must be drained, not treated as data failure.
            if self.apply_bytes
                > self.options.max_group_apply_bytes + 2 * self.options.max_message_bytes + 256
            {
                return Err(RuntimeError::Overloaded);
            }
            self.apply.push_back(PendingApply {
                entry,
                queued_at_ms,
            });
        }
        self.refresh_prefetch()?;
        Ok(())
    }

    fn defer_commit(&mut self, hard: HardState) -> Result<bool, RuntimeError> {
        let cache = self.group.read()?;
        if hard.term != cache.hard_state.term
            || hard.vote != cache.hard_state.vote
            || hard.commit < cache.hard_state.commit
            || hard.commit > cache.last_index()
            || hard.commit > self.node.raft.raft_log.committed
            || self
                .deferred_commit
                .as_ref()
                .is_some_and(|prior| hard.commit < prior.commit)
        {
            return Err(RuntimeError::Protocol(
                "commit-only publication binding".into(),
            ));
        }
        if hard.commit == cache.hard_state.commit {
            return Ok(true);
        }
        // Bound owner-thread inspection by the existing event/Ready quantum.
        // Retain the immutable entry map, not the cache lock, while validating
        // follower payloads. These log bytes already passed their append sync.
        if hard.commit - cache.hard_state.commit > self.options.max_events as u64 {
            return Ok(false);
        }
        let first = cache.hard_state.commit + 1;
        let entries = cache.entries.clone();
        drop(cache);
        if self.deferred_apply.is_some() {
            // In-memory apply takes ordinary entries from the volatile commit,
            // and the root write that later covers them carries it. Only the
            // entry kind matters here: apply verifies the entry itself.
            let ordinary = (first..=hard.commit).all(|index| {
                entries.get(&index).is_some_and(|entry| {
                    entry.get_entry_type() == EntryType::EntryNormal
                        && (entry.data.is_empty() || CellGroupEntry::is_mutation(&entry.data))
                })
            });
            if ordinary {
                self.deferred_commit = Some(hard);
            }
            return Ok(ordinary);
        }
        let mut bytes = 0usize;
        for index in first..=hard.commit {
            let Some(entry) = entries.get(&index) else {
                return Ok(false);
            };
            if entry.get_entry_type() != EntryType::EntryNormal || entry.data.is_empty() {
                return Ok(false);
            }
            match self.node.raft.state {
                StateRole::Leader => {
                    if self
                        .proposals
                        .prepared_image(entry_position(entry), &entry.data)
                        .is_none()
                    {
                        return Ok(false);
                    }
                }
                StateRole::Follower => {
                    bytes = bytes.saturating_add(entry.data.len());
                    if bytes > self.options.max_ready_bytes
                        || !matches!(
                            CellGroupEntry::decode(
                                &entry.data,
                                self.current.marker().route(),
                                GroupEntryLimits::default(),
                            ),
                            Ok(CellGroupEntry {
                                command: GroupCommand::Mutation(_),
                                ..
                            })
                        )
                    {
                        return Ok(false);
                    }
                }
                _ => return Ok(false),
            }
        }
        // Followers need no producer preparation: their live, engine-bound
        // apply ticket carries this volatile commit to the same atomic root
        // fence. Enrollment, configuration and topology work keep their sync.
        self.deferred_commit = Some(hard);
        self.refresh_prefetch()?;
        Ok(true)
    }

    fn messages(&mut self, messages: Vec<Message>) -> Result<(), RuntimeError> {
        let messages = self.hold_commit_news(messages)?;
        self.queue_messages(messages)
    }

    /// Let the next write announce an ordinary commit. A follower that has not
    /// caught up, and any change of members, route or lifecycle, hears at once.
    fn hold_commit_news(&mut self, messages: Vec<Message>) -> Result<Vec<Message>, RuntimeError> {
        let Some(interval) = self.options.tick_interval_ms else {
            return Ok(messages);
        };
        if messages.is_empty() || self.node.raft.state != StateRole::Leader {
            return Ok(messages);
        }
        let due = self.mono_now()?.saturating_add(HOLD_MS.min(interval));
        let ordinary = self.lazy_roots();
        let raft = &self.node.raft;
        let ordinary = ordinary && !raft.has_pending_conf();
        Ok(self.commit_news.hold(messages, due, |message| {
            let peer = raft.prs().get(message.to);
            ordinary && peer.is_some_and(|peer| peer.state == ::raft::ProgressState::Replicate)
        }))
    }

    pub(super) fn commit_news_due(&self) -> Option<u64> {
        self.commit_news.due()
    }

    /// Send the commits that have waited long enough. Returns whether any left.
    pub(super) fn announce_commits(&mut self, now: u64) -> bool {
        let mut messages = self.commit_news.take_due(now);
        let raft = &self.node.raft;
        if raft.state != StateRole::Leader || self.is_parked() {
            return false;
        }
        messages
            .retain(|message| message.term == raft.term && raft.prs().get(message.to).is_some());
        // A full queue loses this news. The next heartbeat brings it again.
        !messages.is_empty() && self.queue_messages(messages).is_ok()
    }

    fn queue_messages(&mut self, messages: Vec<Message>) -> Result<(), RuntimeError> {
        if self.effects.len() + messages.len() > self.options.max_events {
            return Err(RuntimeError::Overloaded);
        }
        let existing: usize = self
            .effects
            .iter()
            .map(|event| match event {
                CellGroupEffect::Message(message) => message.compute_size() as usize + 128,
                CellGroupEffect::ReadIndex { context, .. } => context.len() + 128,
                _ => 4096,
            })
            .sum();
        let added: usize = messages
            .iter()
            .map(|m| m.compute_size() as usize + 128)
            .sum();
        if existing.saturating_add(added) > self.options.max_event_bytes {
            return Err(RuntimeError::Overloaded);
        }
        if self.read_lease.enabled() {
            let configuration = self.lease_configuration();
            for message in &messages {
                if message.get_msg_type() == MessageType::MsgReadIndexResp {
                    if let Some(entry) = message.entries.first() {
                        self.read_lease
                            .confirm(message.term, configuration, &entry.data);
                    }
                }
            }
        }
        self.effects
            .extend(messages.into_iter().map(CellGroupEffect::Message));
        Ok(())
    }

    /// Register the exact output admission before exposing a Message. A physical
    /// sender retains it independently of its caller's response waiter.
    pub(super) fn track_delivery(&mut self, permit: &Arc<crate::raft::budget::Permit>) {
        self.deliveries
            .retain(|delivery| delivery.strong_count() != 0);
        self.deliveries.push(Arc::downgrade(permit));
    }

    fn announce_configuration(&mut self, index: u64) -> Result<(), RuntimeError> {
        if self
            .configuration_fence
            .as_ref()
            .is_some_and(|f| f.index == index && f.announced)
        {
            return Ok(());
        }
        self.configuration_fence = Some(ConfigurationFence {
            index,
            announced: true,
        });
        if self.node.raft.state != StateRole::Leader {
            return Ok(());
        }
        let hard = self.group.initial_state()?.hard_state;
        if hard.term != self.node.raft.term || hard.vote != self.node.raft.vote {
            return Ok(());
        }
        let entry = self
            .apply
            .front()
            .map(|pending| &pending.entry)
            .filter(|e| e.index == index)
            .ok_or_else(|| RuntimeError::Protocol("missing configuration apply".into()))?;
        let messages = self
            .node
            .raft
            .prs()
            .iter()
            .filter(|(member, _)| **member != self.node.raft.id)
            .map(|(&member, _)| Message {
                msg_type: MessageType::MsgAppend,
                from: self.node.raft.id,
                to: member,
                term: self.node.raft.term,
                index,
                log_term: entry.term,
                commit: index,
                ..Default::default()
            })
            .collect();
        // Paused peers may miss the normal commit broadcast. Announce this exact
        // committed index/term before removing their old route. Acceptance is
        // advisory; the catalog still requires actual physical closure.
        self.messages(messages)
    }

    fn finish_folded_root(&mut self) -> Result<(), RuntimeError> {
        if let Some(root) = self.folded_root.take() {
            self.persisted_root = Some(Box::new(root.marker().clone()));
            self.persisted(*root)?;
        }
        Ok(())
    }

    /// Private SQL and submission can use an already applied quorum cut
    /// without advertising readiness for reads, control work or raw proposals.
    /// At most one proposal can await a quorum. The same backlog bounds
    /// span all physical writes until this run catches up.
    pub(super) fn pipeline_ready(&self, bytes: usize) -> bool {
        let Some(Phase::Replicating(run)) = &self.phase else {
            return false;
        };
        let Some(suffix) = &self.node.store().appending else {
            return false;
        };
        let raft = &self.node.raft;
        let log = &raft.raft_log;
        if !self.replication_admitted()
            || self.require_application_active().is_err()
            || !self.lazy_roots()
            || self.settlement_blocks_requests()
            || self.applying.is_some()
            || !self.apply.is_empty()
            || !self.effects.is_empty()
            || self.unwritten.full()
            || self.current.barriers.crowded()
            || self.durable_lag() >= MAX_LAZY_ENTRIES
            || self.current.marker().position().index.get() != log.committed
            || log.committed != log.last_index()
            || log.committed <= log.persisted
            || raft.has_pending_conf()
            || raft.read_only.pending_read_count() != 0
            || !raft.read_states.is_empty()
            || raft
                .msgs
                .iter()
                .any(|m| m.get_msg_type() != MessageType::MsgAppend)
            || raft.prs().iter().any(|(&id, peer)| {
                id != raft.id
                    && (peer.matched != log.committed
                        || peer.pending_request_snapshot != 0
                        || peer.is_paused())
            })
            || suffix.len() >= MAX_IN_MEMORY_RUN
        {
            return false;
        }
        let Ok(cache) = self.group.read() else {
            return false;
        };
        let bound = suffix.bytes().saturating_add(bytes).saturating_add(4096);
        // Leave room for metadata, the atomic engine fence and Raft framing.
        self.selected_leader(&cache)
            && self.incoming_voter()
            && cache.conf_state.voters_outgoing.is_empty()
            && cache.conf_state.voters.len() == 3
            && cache.conf_state.learners.is_empty()
            // The engine can finish a prefix before the owner sees its
            // completion. RawNode still withholds the entire local vote.
            && (log.persisted..=run.through).contains(&cache.last_index())
            && suffix.range(0, cache.last_index() + 1)
                .all(|entry| cache.entries.get(&entry.index) == Some(entry))
            && log.committed.saturating_sub(log.persisted) < self.options.max_events as u64
            && cache.entries.len() + suffix.len() < self.log.limits().max_entries_per_group
            && bound <= self.options.max_group_apply_bytes
            && bound.saturating_add(self.group.metadata_bytes.load(Ordering::Acquire))
                <= self.log.limits().max_batch_bytes
            && self.can_collect_proposal(bytes, cache.snapshot.compute_size() as usize)
    }

    /// Take the successor Ready in full before accepting another response.
    /// Commit-only HardState here covers an earlier quorum cut and travels
    /// with the catch-up write. No vote, term or snapshot may be deferred.
    fn stage_successor(&mut self, position: LogPosition) -> Result<(), RuntimeError> {
        let mut ready = self.node.ready();
        let Some(Phase::Replicating(run)) = &mut self.phase else {
            return Err(RuntimeError::StaleCompletion);
        };
        let durable = self.group.initial_state()?.hard_state;
        if ready.entries().len() != 1
            || entry_position(&ready.entries()[0]) != position
            || !ready.snapshot().is_empty()
            || !ready.committed_entries().is_empty()
            || !ready.read_states().is_empty()
            || !ready.persisted_messages().is_empty()
            || ready
                .messages()
                .iter()
                .any(|m| m.get_msg_type() != MessageType::MsgAppend)
            || ready.hs().is_some_and(|hs| {
                hs.term != durable.term
                    || hs.vote != durable.vote
                    || hs.commit != self.node.raft.raft_log.committed
            })
        {
            return Err(RuntimeError::Protocol("unexpected pipelined Ready".into()));
        }
        let leases = self.log_admission.persistence(ready.entries())?;
        if !leases.contains_key(&position.index.get()) {
            return Err(RuntimeError::Protocol(
                "missing pipelined log reservation".into(),
            ));
        }
        let write = run
            .next
            .get_or_insert_with(|| Box::new(GroupWrite::new(&self.group)));
        self.node
            .mut_store()
            .appending
            .as_mut()
            .ok_or(RuntimeError::StaleCompletion)?
            .append(ready.entries())?;
        write.log_reservations.extend(leases);
        write.entries.extend(ready.take_entries());
        run.number = ready.number();
        tracing::trace!(target: "cellule::raft::pipeline", ?position,
            messages = ready.messages().len(), "staged successor");
        self.messages(ready.take_messages())?;
        self.node.advance_append_async(ready);
        Ok(())
    }

    /// While a stable leader syncs ordinary entries, only accept successful
    /// responses covering that exact tail. Never step a RawNode with an
    /// outstanding Ready: first make the entries readable by its private
    /// Storage and advance asynchronously. Raft still counts the leader only
    /// when the original persistence ticket completes.
    pub(super) fn can_step_append_response(&self, message: &Message) -> bool {
        let raft = &self.node.raft;
        if message.get_msg_type() != MessageType::MsgAppendResponse
            || message.reject
            || message.term != raft.term
            || !self.replication_admitted()
            || message.index != raft.raft_log.last_index()
            || message.index <= raft.raft_log.committed
            || message.request_snapshot != 0
            || message.from == raft.id
            || self.options.root_seal_interval_ms == Some(0)
            || self.settlement_blocks_requests()
            // A durable consumer can leave a retry hint for several ticks
            // after its cut has settled. It still forces the next flush, but
            // there is no outstanding root to wait for at the start here.
            || !(self.lazy_roots() || (self.durable_lag() == 0 && self.root_protocol_clear()))
            || self.require_application_active().is_err()
            || !self.apply.is_empty()
            || self.applying.is_some()
            || raft.has_pending_conf()
            || !raft.prs().conf().voters().contains_incoming(message.from)
            || raft
                .prs()
                .get(message.from)
                .is_none_or(|p| p.matched >= message.index)
        {
            return false;
        }
        let Ok(cache) = self.group.read() else {
            return false;
        };
        if !self.selected_leader(&cache)
            || !cache.conf_state.voters_outgoing.is_empty()
            || !self.incoming_voter()
            || message.index.saturating_sub(cache.hard_state.commit)
                > self.options.max_events as u64
        {
            return false;
        }
        match &self.phase {
            Some(Phase::Replicating(_)) => true,
            Some(Phase::Ready(ready, _)) => {
                let applied = self.current.marker().position().index.get();
                let entries = ready.entries();
                applied == raft.raft_log.applied
                    && applied == raft.raft_log.persisted
                    && applied == raft.raft_log.committed
                    && entries
                        .first()
                        .is_some_and(|entry| entry.index == applied + 1)
                    && entries
                        .last()
                        .is_some_and(|entry| entry.index == message.index)
                    && entries.len() <= MAX_IN_MEMORY_RUN
                    && entries
                        .iter()
                        .map(|entry| entry.compute_size() as usize + 128)
                        .sum::<usize>()
                        <= self.options.max_group_apply_bytes
                    && self.durable_lag() + entries.len() as u64 <= MAX_LAZY_ENTRIES
                    && ready.snapshot().is_empty()
                    && ready.committed_entries().is_empty()
                    && ready.read_states().is_empty()
                    && ready.messages().is_empty()
                    && ready.persisted_messages().is_empty()
                    && entries.iter().all(|entry| {
                        entry.term == raft.term
                            && entry.get_entry_type() == EntryType::EntryNormal
                            && CellGroupEntry::is_mutation(&entry.data)
                    })
            }
            _ => false,
        }
    }

    pub(super) fn step_append_response(&mut self, message: Message) -> Result<(), RuntimeError> {
        if let Some(Phase::Ready(ready, _)) = &self.phase {
            let mut suffix = crate::raft::entry_log::EntryLog::default();
            suffix.append(ready.entries())?;
            let Some(Phase::Ready(ready, _)) =
                self.phase.replace(Phase::Replicating(Replication {
                    number: ready.number(),
                    through: message.index,
                    next: None,
                    needs_written_base: false,
                }))
            else {
                return Err(RuntimeError::StaleCompletion);
            };
            self.node.mut_store().appending = Some(suffix);
            self.node.advance_append_async(*ready);
        }
        tracing::trace!(target: "cellule::raft::pipeline", from = message.from,
            index = message.index, "stepping durable response");
        self.node.step(message)?;
        let log = &self.node.raft.raft_log;
        if log.committed == log.last_index() && log.committed > log.persisted {
            let suffix = self
                .node
                .store()
                .appending
                .as_ref()
                .ok_or(RuntimeError::StaleCompletion)?;
            let first = self.current.marker().position().index.get() + 1;
            self.enqueue(suffix.range(first, log.committed + 1).cloned().collect())?;
        }
        Ok(())
    }

    /// Only the committed prefix of the pending run can apply before local
    /// sync. Barrier reads still wait for the persistence phase to finish.
    pub(super) fn replicated_apply(&self) -> bool {
        matches!(&self.phase, Some(Phase::Replicating(run)) if !run.needs_written_base)
            && self.waiting.is_some()
            && !self.apply.is_empty()
            && self.lazy_roots()
            && !self.unwritten.full()
            && !self.current.barriers.crowded()
    }

    fn start_apply(&mut self, entry: Entry) -> Result<CellGroupEffect, RuntimeError> {
        let mut ticket = self.ticket(entry_position(&entry), entry_digest(&entry)?)?;
        if let Some(log) = &self.node.store().appending {
            if log.get(&entry.index) != Some(&entry)
                || entry.index > self.node.raft.raft_log.committed
            {
                return Err(RuntimeError::StaleCompletion);
            }
            ticket.replicated = Some(Arc::new(entry.clone()));
        } else {
            if self.group.initial_state()?.hard_state.commit < entry.index {
                ticket.pending_commit = Some(self.deferred_commit.clone().ok_or_else(|| {
                    RuntimeError::Protocol("missing deferred commit ticket".into())
                })?);
            }
            ticket.prefetch = self.prefetch_slot(&entry);
        }
        ticket.prepared_image = self.proposals.prepared_image(ticket.position, &entry.data);
        self.applying = Some(ticket.clone());
        self.refresh_prefetch()?;
        Ok(CellGroupEffect::Apply(Box::new(CellGroupApply {
            ticket,
            entry,
            base: self.current.clone(),
        })))
    }

    /// Verify the completed prefix before submitting its successors. During
    /// catch-up the original leader vote can safely lag, since each preceding
    /// entry already has an independent majority.
    fn finish_replication(
        &mut self,
        mut run: Replication,
    ) -> Result<Option<CellGroupEffect>, RuntimeError> {
        let suffix = self
            .node
            .store()
            .appending
            .as_ref()
            .ok_or(RuntimeError::StaleCompletion)?;
        {
            let cache = self.group.read()?;
            if cache.last_index() != run.through
                || suffix
                    .range(0, run.through + 1)
                    .any(|entry| cache.entries.get(&entry.index) != Some(entry))
            {
                return Err(RuntimeError::StaleCompletion);
            }
        }
        let last = self.node.raft.raft_log.last_index();
        if let Some(mut write) = run.next.take() {
            if write
                .entries
                .first()
                .is_none_or(|entry| entry.index != run.through + 1)
                || write.entries.last().is_none_or(|entry| entry.index != last)
                || write.entries.len() != write.log_reservations.len()
            {
                return Err(RuntimeError::StaleCompletion);
            }
            write.hard_state = Some(self.node.raft.hard_state());
            run.through = last;
            self.phase = Some(Phase::Replicating(run));
            return self.persistence(*write).map(Some);
        }
        if run.through != last {
            return Err(RuntimeError::StaleCompletion);
        }
        let suffix = self
            .node
            .mut_store()
            .appending
            .take()
            .ok_or(RuntimeError::StaleCompletion)?;
        let queued = self.node.raft.raft_log.committed;
        let had_quorum = queued > self.node.raft.raft_log.persisted;
        self.node.on_persist_ready(run.number);
        self.finish_log_admission(Default::default())?;
        let applied = self.current.marker().position().index.get();
        if !had_quorum {
            return Ok(None);
        }
        // Local sync may itself supply the decisive vote for the last
        // entry. Only that newly committed tail still needs enqueueing.
        let mut index = self.node.raft.raft_log.applied;
        while index < self.node.raft.raft_log.committed {
            let mut ready = self.node.ready();
            if ready.must_sync()
                || !ready.read_states().is_empty()
                || !ready.persisted_messages().is_empty()
                || ready.committed_entries().is_empty()
            {
                return Err(RuntimeError::StaleCompletion);
            }
            for entry in ready.take_committed_entries() {
                index += 1;
                if suffix.get(&index) != Some(&entry) {
                    return Err(RuntimeError::StaleCompletion);
                }
                if index > queued {
                    self.enqueue(vec![entry])?;
                }
            }
            if let Some(hard) = ready.hs() {
                let durable = self.group.initial_state()?.hard_state;
                if hard.term != durable.term
                    || hard.vote != durable.vote
                    || hard.commit > self.node.raft.raft_log.persisted
                    || hard.commit != self.node.raft.raft_log.committed
                {
                    return Err(RuntimeError::StaleCompletion);
                }
                // The pending append carried the previous deferred commit.
                // Every newly covered entry matched the exact mutation run
                // above. Its producer may already have left on early apply.
                self.deferred_commit = Some(hard.clone());
            }
            self.messages(ready.take_messages())?;
            let delivered = ready.number();
            self.node.advance_append_async(ready);
            self.node.on_persist_ready(delivered);
        }
        if applied > self.node.raft.raft_log.applied {
            self.node.advance_apply_to(applied);
        }
        Ok(None)
    }

    fn poll_inner(
        &mut self,
        collect: bool,
        emit: bool,
        settle_in_background: bool,
    ) -> Result<Option<CellGroupEffect>, RuntimeError> {
        loop {
            if let Some(ticket) = &self.waiting {
                if emit && self.persistence_admitted.load(Ordering::Acquire) == ticket.sequence {
                    let messages = match &mut self.phase {
                        Some(Phase::Ready(ready, _))
                            if ready.messages().iter().all(|message| {
                                message.get_msg_type() == MessageType::MsgAppend
                            }) =>
                        {
                            ready.take_messages()
                        }
                        _ => Vec::new(),
                    };
                    if !messages.is_empty() {
                        self.messages(messages)?;
                    }
                }
                if emit
                    && self.effects.is_empty()
                    && self.replicated_apply()
                    && self.applying.is_none()
                {
                    if let Some(effect) = self.apply_in_memory()? {
                        return Ok(Some(effect));
                    }
                    if self.current.barriers.written() {
                        let entry = self
                            .apply
                            .front()
                            .ok_or(RuntimeError::StaleCompletion)?
                            .entry
                            .clone();
                        return self.start_apply(entry).map(Some);
                    }
                    // Only a failed in-memory advance needs a written base.
                    // A concurrent flush request alone cannot tell us that.
                    if let Some(Phase::Replicating(run)) = &mut self.phase {
                        run.needs_written_base = true;
                    }
                    self.request_flush();
                }
                return Ok(if emit { self.effects.pop_front() } else { None });
            }
            match self.phase.take() {
                Some(Phase::Replicating(run)) => {
                    self.finish_folded_root()?;
                    if let Some(work) = self.finish_replication(run)? {
                        return Ok(Some(work));
                    }
                }
                Some(Phase::Ready(mut ready, term)) => {
                    self.finish_folded_root()?;
                    let installed = if !ready.snapshot().is_empty() {
                        let checkpoint = self
                            .checkpoint
                            .take()
                            .ok_or(RuntimeError::StaleCompletion)?;
                        if checkpoint.snapshot() != ready.snapshot()
                            || self.group.group_manifest()?.as_ref() != Some(checkpoint.marker())
                            || self.group.checkpoint_manifest()?.as_ref()
                                != Some(checkpoint.marker())
                        {
                            return Err(RuntimeError::StaleCompletion);
                        }
                        checkpoint
                            .manifest()
                            .require_checkpoint(&self.group)
                            .map_err(|e| RuntimeError::Invalid(e.to_string()))?;
                        self.current = checkpoint.manifest().clone();
                        self.durable = self.current.clone();
                        self.unwritten = Unwritten::default();
                        self.root_unsealed_since_ms = None;
                        if self.waking_after.is_some() {
                            self.refresh_execution_fence();
                        }
                        self.configuration_fence = None;
                        Some(self.current.marker().position().index.get())
                    } else {
                        None
                    };
                    self.messages(ready.take_messages())?;
                    self.messages(ready.take_persisted_messages())?;
                    let reads = ready.take_read_states();
                    let queued: usize = self
                        .effects
                        .iter()
                        .map(|event| match event {
                            CellGroupEffect::Message(message) => {
                                message.compute_size() as usize + 128
                            }
                            _ => 4096,
                        })
                        .sum();
                    let read_bytes: usize = reads.iter().map(|r| r.request_ctx.len() + 128).sum();
                    if self.effects.len() + reads.len() > self.options.max_events
                        || queued.saturating_add(read_bytes) > self.options.max_event_bytes
                    {
                        return Err(RuntimeError::Overloaded);
                    }
                    let configuration = self.lease_configuration();
                    for read in reads {
                        if self
                            .read_lease
                            .confirm(term.get(), configuration, &read.request_ctx)
                            == super::read_lease::Confirmation::Probe
                        {
                            continue;
                        }
                        self.effects.push_back(CellGroupEffect::ReadIndex {
                            term,
                            index: LogIndex::new(read.index),
                            context: read.request_ctx.to_vec(),
                        });
                    }
                    self.enqueue(ready.take_committed_entries())?;
                    let light = self.node.advance_append(*ready);
                    self.finish_log_admission(Default::default())?;
                    if let Some(index) = installed {
                        self.node.advance_apply_to(index);
                        self.proposals.clear();
                        if self.effects.len() >= self.options.max_events
                            || self
                                .effects
                                .iter()
                                .map(CellGroupEffect::bytes)
                                .sum::<usize>()
                                .saturating_add(5120)
                                > self.options.max_event_bytes
                        {
                            return Err(RuntimeError::Overloaded);
                        }
                        self.effects
                            .push_back(CellGroupEffect::CheckpointInstalled {
                                manifest: Box::new(self.current.marker().clone()),
                            });
                    }
                    let commit = light.commit_index();
                    self.phase = Some(Phase::Light(light));
                    if let Some(commit) = commit {
                        let mut hard = self.group.initial_state()?.hard_state;
                        hard.commit = commit;
                        if !self.defer_commit(hard.clone())? {
                            let mut write = GroupWrite::new(&self.group);
                            write.hard_state = Some(hard);
                            return self.persistence(write).map(Some);
                        }
                    }
                }
                Some(Phase::Light(mut light)) => {
                    self.messages(light.take_messages())?;
                    self.enqueue(light.take_committed_entries())?;
                }
                Some(Phase::Root(root, submitted, then)) => {
                    if !submitted {
                        if root.marker().position().index <= self.durable.marker().position().index
                        {
                            self.phase = then.map(|phase| *phase);
                            continue;
                        }
                        let mut write = GroupWrite::new(&self.group);
                        write.group_manifest = Some((*root).clone());
                        self.phase = Some(Phase::Root(root, true, then));
                        return self.persistence(write).map(Some);
                    }
                    self.persisted_root = Some(Box::new(root.marker().clone()));
                    self.persisted(*root)?;
                    self.phase = then.map(|phase| *phase);
                }
                Some(Phase::Checkpoint(checkpoint, false, admission))
                    if checkpoint.marker().position().index
                        > self.durable.marker().position().index =>
                {
                    // Admission took this cut from a written applied root.
                    self.phase = Some(Phase::Root(
                        Box::new(self.current.clone()),
                        false,
                        Some(Box::new(Phase::Checkpoint(checkpoint, false, admission))),
                    ));
                }
                Some(Phase::Checkpoint(checkpoint, submitted, admission)) => {
                    if !submitted {
                        let mut write = GroupWrite::new(&self.group);
                        write.snapshot =
                            Some(SnapshotChange::CellGroupCheckpoint(checkpoint.clone()));
                        write.checkpoint_admission = Some(admission.clone());
                        self.phase = Some(Phase::Checkpoint(checkpoint, true, admission));
                        return self.persistence(write).map(Some);
                    }
                    let cache = self.group.read()?;
                    if cache.snapshot != *checkpoint.snapshot()
                        || cache.checkpoint_manifest.as_ref() != Some(checkpoint.marker())
                        || cache.group_manifest.as_ref() != Some(self.durable.marker())
                    {
                        return Err(RuntimeError::StaleCompletion);
                    }
                    drop(cache);
                    self.durable
                        .require_checkpoint(&self.group)
                        .map_err(|e| RuntimeError::Invalid(e.to_string()))?;
                    return Ok(Some(CellGroupEffect::CheckpointPublished {
                        manifest: Box::new(checkpoint.marker().clone()),
                    }));
                }
                Some(Phase::Apply(mut ticket, next, submitted)) => {
                    let lag = if submitted { 0 } else { self.durable_lag() };
                    let lazy = !submitted && lag < MAX_LAZY_ENTRIES && {
                        let entry = &self
                            .apply
                            .front()
                            .ok_or(RuntimeError::StaleCompletion)?
                            .entry;
                        self.lazy_entry(entry)
                    };
                    if !submitted && !lazy && lag != 0 {
                        // A synchronous root needs the durable root as its base.
                        self.phase = Some(Phase::Root(
                            Box::new(self.current.clone()),
                            false,
                            Some(Box::new(Phase::Apply(ticket, next, false))),
                        ));
                        continue;
                    }
                    if lazy {
                        if self.seal_interval().is_some()
                            && (lag == 0 || self.root_unsealed_since_ms.is_none())
                        {
                            // The oldest entry of this unsealed run sets the
                            // optional interval deadline.
                            self.root_unsealed_since_ms = Some(self.mono_now()?);
                        }
                        self.group.publish_applied(
                            self.current.marker(),
                            &next,
                            self.node.raft.raft_log.committed,
                            None,
                        )?;
                    } else if !submitted {
                        let mut write = GroupWrite::new(&self.group);
                        write.group_manifest = Some((*next).clone());
                        let entry = &self
                            .apply
                            .front()
                            .ok_or(RuntimeError::StaleCompletion)?
                            .entry;
                        if entry.get_entry_type() == EntryType::EntryConfChangeV2 {
                            let cache = self.group.read()?;
                            let transition = super::membership::transition(
                                entry,
                                self.current.marker().route(),
                                &cache.conf_state,
                                &cache.membership,
                            )?;
                            write.conf_state = Some(transition.conf);
                            write.membership = Some(transition.membership);
                        }
                        self.phase = Some(Phase::Apply(ticket, next, true));
                        return self.persistence(write).map(Some);
                    }
                    if self.group.read()?.serving_manifest() != Some(next.marker()) {
                        return Err(RuntimeError::StaleCompletion);
                    }
                    let entry = &self
                        .apply
                        .front()
                        .ok_or(RuntimeError::StaleCompletion)?
                        .entry;
                    if entry.get_entry_type() == EntryType::EntryConfChangeV2 {
                        let change =
                            super::membership::decode(entry, self.current.marker().route())?;
                        let conf = self.node.apply_conf_change(&change)?;
                        // RawNode retains its historical insertion order while
                        // pure replay restores the persisted configuration first.
                        // Compare validated sets, including joint/auto-leave
                        // state, rather than hash iteration order after a move.
                        let durable = self.group.initial_state()?.conf_state;
                        if crate::raft::manifest::encode_conf(&conf)
                            .map_err(|e| RuntimeError::Invalid(e.to_string()))?
                            != crate::raft::manifest::encode_conf(&durable)
                                .map_err(|e| RuntimeError::Invalid(e.to_string()))?
                        {
                            return Err(RuntimeError::StaleCompletion);
                        }
                        self.refresh_execution_fence();
                        self.configuration_fence = None;
                    }
                    // A fresh installed leaf has this exact local Raft
                    // position. Metadata entries and snapshots do not.
                    let write = next.marker().root().last_mutation() == Some(ticket.position);
                    self.applying = None;
                    self.finish_apply((*next).clone(), u64::from(write))?;
                    if submitted {
                        self.persisted(*next)?;
                        self.unwritten = Unwritten::default();
                    }
                    // Physical preparation and publication have settled. Its
                    // reservation must not deadlock admission of Applied.
                    ticket.admission = None;
                    ticket.replicated = None;
                    ticket.prefetch = None;
                    return Ok(Some(CellGroupEffect::Applied {
                        ticket,
                        manifest: Box::new(self.current.marker().clone()),
                        durable: !lazy,
                    }));
                }
                None => {
                    // Complete already-persisted protocol phases even when
                    // output admission is full. Otherwise held Apply events
                    // can prevent the completion which releases their quota.
                    if emit {
                        if let Some(event) = self.effects.pop_front() {
                            return Ok(Some(event));
                        }
                        if let Some(manifest) = self.persisted_root.take() {
                            return Ok(Some(CellGroupEffect::RootPersisted { manifest }));
                        }
                    } else {
                        return Ok(None);
                    }
                    // Commit first, whatever Ready work follows: this needs no
                    // I/O, and callers wait for exactly this.
                    if settle_in_background {
                        if let Some(applied) = self.apply_in_memory()? {
                            return Ok(Some(applied));
                        }
                    }
                    if let Some(settlement) = self
                        .root_settlement
                        .take_if(|settlement| settlement.stage == SettlementStage::Standalone)
                    {
                        self.phase = Some(Phase::Root(Box::new(settlement.root), false, None));
                        continue;
                    }
                    if settle_in_background
                        && self.root_settlement.is_none()
                        && self.applying.is_none()
                        && self.checkpoint.is_none()
                    {
                        let lag = self.durable_lag();
                        if lag != 0 && self.root_flush_due(lag) {
                            // Begin even when RawNode already has more work.
                            // A sustained append stream must not delay release
                            // of the retained log or a durable-root waiter.
                            let settled = self.current.barriers.settled();
                            self.group.settle_applied(self.current.marker())?;
                            self.root_settlement = Some(RootSettlement {
                                root: self.current.clone(),
                                stage: if settled {
                                    SettlementStage::Ready
                                } else {
                                    SettlementStage::Running
                                },
                            });
                            self.unwritten = Unwritten::default();
                            self.root_unsealed_since_ms = None;
                            if !settled {
                                return Ok(None);
                            }
                        }
                    }
                    // Include one already-pending Ready, then freeze the finite
                    // send boundary. Later heartbeat work cannot starve Apply.
                    // An admitted snapshot keeps its existing priority.
                    let configuration_index = self
                        .apply
                        .front()
                        .map(|pending| &pending.entry)
                        .filter(|e| e.get_entry_type() == EntryType::EntryConfChangeV2)
                        .filter(|_| self.node.raft.raft_log.unstable_snapshot().is_none())
                        .map(|e| e.index);
                    let fenced = self
                        .configuration_fence
                        .as_ref()
                        .is_some_and(|f| configuration_index == Some(f.index));
                    if !fenced
                        && collect
                        && self.node.has_ready()
                        && self.apply_bytes < self.options.max_group_apply_bytes
                    {
                        if let Some(index) = configuration_index {
                            self.configuration_fence = Some(ConfigurationFence {
                                index,
                                announced: false,
                            });
                        }
                        if let Some(settlement) = self
                            .root_settlement
                            .as_mut()
                            .filter(|settlement| settlement.stage == SettlementStage::Ready)
                        {
                            // Offer the settled root to one pending Ready. Even
                            // continuous ineligible Ready work cannot defer it.
                            settlement.stage = SettlementStage::Standalone;
                        }
                        let ready = self.node.ready();
                        if !ready.snapshot().is_empty()
                            && self
                                .checkpoint
                                .as_ref()
                                .is_none_or(|c| c.snapshot() != ready.snapshot())
                        {
                            return Err(RuntimeError::Invalid(
                                "group snapshot is not attached".into(),
                            ));
                        }
                        let size: usize = ready
                            .entries()
                            .iter()
                            .chain(ready.committed_entries())
                            .map(|e| e.compute_size() as usize + 128)
                            .sum::<usize>()
                            + ready
                                .messages()
                                .iter()
                                .chain(ready.persisted_messages())
                                .map(|m| m.compute_size() as usize + 128)
                                .sum::<usize>()
                            + ready
                                .read_states()
                                .iter()
                                .map(|r| r.request_ctx.len() + 128)
                                .sum::<usize>()
                            + ready.snapshot().compute_size() as usize
                            + self
                                .checkpoint
                                .as_ref()
                                .map_or(0, |c| c.manifest().reserved_bytes());
                        if size > self.options.max_ready_bytes {
                            return Err(RuntimeError::Overloaded);
                        }
                        let must_sync = ready.must_sync();
                        let changed = !ready.entries().is_empty()
                            || ready.hs().is_some()
                            || !ready.snapshot().is_empty();
                        let mut write = GroupWrite::new(&self.group);
                        write.entries = ready.entries().clone();
                        write.hard_state = ready.hs().cloned();
                        if !ready.snapshot().is_empty() {
                            write.snapshot = Some(SnapshotChange::CellGroup(
                                self.checkpoint
                                    .as_ref()
                                    .ok_or(RuntimeError::StaleCompletion)?
                                    .clone(),
                            ));
                        }
                        self.phase = Some(Phase::Ready(
                            Box::new(ready),
                            Term::new(self.node.raft.term),
                        ));
                        if changed {
                            if !must_sync {
                                if !write.entries.is_empty() || write.snapshot.is_some() {
                                    return Err(RuntimeError::Protocol(
                                        "unsynced Raft payload".into(),
                                    ));
                                }
                                let hard = write.hard_state.take().ok_or_else(|| {
                                    RuntimeError::Protocol("missing commit-only hard state".into())
                                })?;
                                if self.defer_commit(hard.clone())? {
                                    continue;
                                }
                                write.hard_state = Some(hard);
                            }
                            let durable = self.group.initial_state()?.hard_state;
                            if write.snapshot.is_none()
                                && write.hard_state.as_ref().is_none_or(|hard| {
                                    hard.term == durable.term && hard.vote == durable.vote
                                })
                                // Settling deferred syncs would delay this Ready's log sync.
                                && !self.settling_root()
                            {
                                let root = match self.root_settlement.take() {
                                    Some(settlement) => Some(settlement.root),
                                    None => (self.durable_lag() != 0
                                        && self.current.barriers.settled())
                                    .then(|| self.current.clone()),
                                };
                                if let Some(root) = root {
                                    write.group_manifest = Some(root.clone());
                                    self.folded_root = Some(Box::new(root));
                                }
                            }
                            return self.persistence(write).map(Some);
                        }
                        continue;
                    }
                    if self.applying.is_some() {
                        return Ok(None);
                    }
                    if self.settling_root() {
                        return Ok(None);
                    }
                    let lag = self.durable_lag();
                    let root = match self.root_settlement.take() {
                        Some(settlement) => Some(settlement.root),
                        None => {
                            (lag != 0 && self.root_flush_due(lag)).then(|| self.current.clone())
                        }
                    };
                    if let Some(root) = root {
                        if !root.barriers.written() {
                            // Only a settlement writes an in-memory root, and
                            // the runtime is the only caller that runs one.
                            return Err(RuntimeError::Protocol("unwritten root flush".into()));
                        }
                        self.phase = Some(Phase::Root(Box::new(root), false, None));
                        continue;
                    }
                    if let Some(index) = configuration_index {
                        if self
                            .configuration_fence
                            .as_ref()
                            .is_none_or(|f| f.index != index)
                        {
                            self.configuration_fence = Some(ConfigurationFence {
                                index,
                                announced: false,
                            });
                        }
                        self.deliveries
                            .retain(|delivery| delivery.strong_count() != 0);
                        if !self.deliveries.is_empty() {
                            return Ok(None);
                        }
                        self.announce_configuration(index)?;
                        if !self.effects.is_empty() {
                            continue;
                        }
                    }
                    let Some(entry) = self.apply.front().map(|pending| pending.entry.clone())
                    else {
                        return Ok(None);
                    };
                    return self.start_apply(entry).map(Some);
                }
            }
        }
    }

    fn prefetch_slot(
        &self,
        entry: &Entry,
    ) -> Option<Arc<std::sync::OnceLock<CellGroupApplyPrefetch>>> {
        // In-memory apply takes an ordinary successor without any files.
        if self.deferred_apply.is_some()
            || self.options.max_events < 2
            || self.current.marker().root().depth() > 14
            || entry.get_entry_type() != EntryType::EntryNormal
            || entry.data.is_empty()
        {
            return None;
        }
        // Fixed metadata only, inside the existing ticket envelope. No entry
        // bytes or image pin can attach after transfer without apply admission.
        Some(Arc::new(std::sync::OnceLock::new()))
    }

    fn refresh_prefetch(&self) -> Result<(), RuntimeError> {
        let Some(ticket) = &self.applying else {
            return Ok(());
        };
        let Some(slot) = ticket.prefetch.as_ref().filter(|slot| slot.get().is_none()) else {
            return Ok(());
        };
        let Some(first) = self.apply.front().map(|pending| &pending.entry) else {
            return Ok(());
        };
        if entry_position(first) != ticket.position {
            return Err(RuntimeError::StaleCompletion);
        }
        let Some(index) = first.index.checked_add(1) else {
            return Ok(());
        };
        if index > self.node.raft.raft_log.committed {
            return Ok(());
        }
        let cache = self.group.read()?;
        let Some(next) = cache.entries.get(&index) else {
            return Ok(());
        };
        if next.get_entry_type() != EntryType::EntryNormal || next.data.is_empty() {
            return Ok(());
        }
        if let Some(queued) = self.apply.get(1) {
            if &queued.entry != next {
                return Ok(());
            }
        }
        let pending_commit = if cache.hard_state.commit >= index {
            None
        } else {
            let mut hard = self.node.raft.hard_state();
            if hard.term != cache.hard_state.term
                || hard.vote != cache.hard_state.vote
                || hard.commit < index
            {
                return Ok(());
            }
            // This is preparation-only evidence of a real committed, locally
            // durable prefix. It never changes the current publication ticket.
            hard.commit = index;
            Some(hard)
        };
        let hint = CellGroupApplyPrefetch {
            position: entry_position(next),
            digest: entry_digest(next)?,
            encoded_bytes: next.compute_size() as usize,
            pending_commit,
            prepared_image: self
                .proposals
                .prepared_image(entry_position(next), &next.data)
                .map(|image| Arc::downgrade(&image)),
        };
        drop(cache);
        let _ = slot.set(hint);
        Ok(())
    }

    fn validate_apply(
        &self,
        entry: &Entry,
        next: &PreparedGroupManifest,
    ) -> Result<(), RuntimeError> {
        let invalid = || RuntimeError::Invalid("group apply does not match committed entry".into());
        if !next.marker().preserves_transfer(self.current.marker()) {
            return Err(invalid());
        }
        let same_transfer =
            next.marker().transfer_origin() == self.current.marker().transfer_origin();
        let same_recovery = next.marker().recovery == self.current.marker().recovery;
        let same_seal = next.marker().source_seal() == self.current.marker().source_seal();
        let same_park = next.marker().park_cut() == self.current.marker().park_cut();
        if entry.get_entry_type() == EntryType::EntryConfChangeV2 {
            if !self.current.marker().is_active()
                || !same_recovery
                || !same_seal
                || !same_transfer
                || !same_park
            {
                return Err(invalid());
            }
            let cache = self.group.read()?;
            super::membership::transition(
                entry,
                self.current.marker().route(),
                &cache.conf_state,
                &cache.membership,
            )?;
            return if next.marker().root() == self.current.marker().root()
                && next.marker().membership_revision() == entry.index
            {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        if entry.get_entry_type() != EntryType::EntryNormal
            || next.marker().membership_revision() != self.current.marker().membership_revision()
        {
            return Err(invalid());
        }
        if entry.data.is_empty() {
            return if next.marker().root() == self.current.marker().root()
                && same_recovery
                && same_seal
                && same_transfer
                && same_park
            {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        let decoded = CellGroupEntry::decode(
            &entry.data,
            self.current.marker().route(),
            GroupEntryLimits::default(),
        )
        .map_err(|_| invalid())?;
        let retirement = matches!(&decoded.command, GroupCommand::Retire { .. });
        if !matches!(&decoded.command, GroupCommand::PreparePark { .. }) && !same_park {
            return Err(invalid());
        }
        if !matches!(&decoded.command, GroupCommand::Activate { .. })
            && ((!self.current.marker().is_active() && !retirement)
                || !same_recovery
                || !same_transfer)
        {
            return Err(invalid());
        }
        if !matches!(&decoded.command, GroupCommand::Seal { .. }) && !retirement && !same_seal {
            return Err(invalid());
        }
        let witness = cellule_logic::cell_group::CommitWitness {
            group: self.current.marker().route().history,
            position: entry_position(entry),
            proposal: decoded.binding.proposal,
        };
        match decoded.command {
            GroupCommand::PreparePark {
                generation,
                term,
                membership,
            } => {
                let mut expected = self.current.marker().clone();
                expected.position = entry_position(entry);
                expected
                    .prepare_park(generation, term, membership)
                    .map_err(|_| invalid())?;
                if next.marker() != &expected {
                    return Err(invalid());
                }
            }
            GroupCommand::Activate {
                transition,
                publication,
                manifest,
            } => {
                if decoded.binding.proposal.bytes() != transition.bytes() {
                    return Err(invalid());
                }
                let mut expected = self.current.marker().clone();
                expected.position = entry_position(entry);
                expected
                    .activate(transition, publication, manifest)
                    .map_err(|_| invalid())?;
                if next.marker() != &expected {
                    return Err(invalid());
                }
            }
            GroupCommand::Seal {
                transition,
                authorization,
                ..
            } => {
                if decoded.binding.proposal.bytes() != transition.bytes() {
                    return Err(invalid());
                }
                use sha2::{Digest, Sha256};
                let mut expected = self.current.marker().clone();
                expected.position = entry_position(entry);
                expected
                    .seal_source(
                        transition,
                        authorization,
                        Sha256::digest(&entry.data).into(),
                    )
                    .map_err(|_| invalid())?;
                if next.marker() != &expected {
                    return Err(invalid());
                }
            }
            GroupCommand::Retire {
                transition,
                publication,
            } => {
                if decoded.binding.proposal.bytes() != transition.bytes() {
                    return Err(invalid());
                }
                let mut expected = self.current.marker().clone();
                expected.position = entry_position(entry);
                expected
                    .retire_source(transition, publication)
                    .map_err(|_| invalid())?;
                if next.marker() != &expected {
                    return Err(invalid());
                }
            }
            GroupCommand::Enroll { ref cell, .. } => {
                let old = self.current.pin_cell(&cell.cell);
                let decision = super::decide_enrollment(
                    self.current.marker().route(),
                    super::EnrollmentPhase::Active,
                    &entry.data,
                    old.as_ref().map(|(leaf, _)| &leaf.enrollment),
                    GroupEntryLimits::default(),
                );
                match decision {
                    Ok(super::EnrollmentDecision::Propose(record)) => {
                        let (leaf, _) = next.pin_cell(&cell.cell).ok_or_else(invalid)?;
                        if leaf.enrollment != record
                            || leaf.version.sequence.get() != 1
                            || leaf.version.image != record.initial()
                            || leaf.last_mutation != entry_position(entry)
                            || leaf.witness != witness
                        {
                            return Err(invalid());
                        }
                    }
                    Ok(super::EnrollmentDecision::Existing(_))
                    | Err(super::EnrollmentError::Conflict) => {
                        if next.marker().root() != self.current.marker().root() {
                            return Err(invalid());
                        }
                    }
                    Err(_) => return Err(invalid()),
                }
            }
            GroupCommand::Mutation(mutation) => {
                let (old, _) = self
                    .current
                    .pin_cell(&mutation.cell.cell)
                    .ok_or_else(invalid)?;
                mutation.check_base(&old.version).map_err(|_| invalid())?;
                let (new, _) = next.pin_cell(&mutation.cell.cell).ok_or_else(invalid)?;
                if new.version.history != mutation.cell
                    || new.version.sequence != mutation.sequence
                    || new.version.image != mutation.result.into()
                    || new.enrollment != old.enrollment
                    || new.last_mutation != entry_position(entry)
                    || new.witness != witness
                {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }

    pub(super) fn validate_message(&self, message: &Message) -> Result<(), RuntimeError> {
        self.validate_peer_message(message, false)
    }

    fn validate_peer_message(
        &self,
        message: &Message,
        checkpoint: bool,
    ) -> Result<(), RuntimeError> {
        let invalid = || RuntimeError::Invalid("cell-group peer message".into());
        let kind = message.get_msg_type();
        if message.to != self.group.identity().member.get()
            || message.from == message.to
            || message.from == 0
            || self.node.raft.prs().get(message.from).is_none()
            || ::raft::raw_node::is_local_msg(kind)
            || matches!(
                kind,
                MessageType::MsgPropose | MessageType::MsgTransferLeader
            )
            || (!checkpoint
                && (kind == MessageType::MsgSnapshot || !message.get_snapshot().is_empty()))
            || message.entries.len() > 65_536
            || message.compute_size() as usize > self.options.max_message_bytes
            || [
                message.term,
                message.log_term,
                message.index,
                message.commit,
                message.reject_hint,
                message.commit_term,
                message.request_snapshot,
            ]
            .iter()
            .any(|&n| n >= u64::MAX - 2)
        {
            return Err(invalid());
        }
        match kind {
            MessageType::MsgAppend => {
                let mut index = message.index;
                let mut term = message.log_term;
                if (index == 0) != (term == 0) {
                    return Err(invalid());
                }
                for entry in &message.entries {
                    index = index.checked_add(1).ok_or_else(invalid)?;
                    if entry.index != index
                        || entry.index >= u64::MAX - 2
                        || entry.term == 0
                        || entry.term < term
                        || entry.term > message.term
                        || !matches!(
                            entry.get_entry_type(),
                            EntryType::EntryNormal | EntryType::EntryConfChangeV2
                        )
                        || entry.data.len() > self.options.max_proposal_bytes
                    {
                        return Err(invalid());
                    }
                    if entry.get_entry_type() == EntryType::EntryConfChangeV2 {
                        super::membership::decode(entry, self.current.marker().route())?;
                    }
                    term = entry.term;
                }
            }
            MessageType::MsgReadIndex | MessageType::MsgReadIndexResp => {
                if message.entries.len() != 1 {
                    return Err(invalid());
                }
                let entry = &message.entries[0];
                if entry.data.is_empty()
                    || entry.data.len() > 4096
                    || entry.index != 0
                    || entry.term != 0
                    || !entry.context.is_empty()
                    || entry.get_entry_type() != EntryType::EntryNormal
                {
                    return Err(invalid());
                }
                if super::runtime::reads::reserved_context(&entry.data) {
                    let origin = super::runtime::reads::membership_origin(&entry.data)
                        .or_else(|| super::runtime::reads::cell_origin(&entry.data))
                        .ok_or_else(invalid)?;
                    // Seed/private execution contexts remain local. Forwarded
                    // cell/metadata requests bind their authenticated origin;
                    // replies come only from this follower's current leader.
                    if (kind == MessageType::MsgReadIndex && origin != message.from)
                        || (kind == MessageType::MsgReadIndexResp
                            && (origin != self.group.identity().member.get()
                                || message.from != self.node.raft.leader_id))
                    {
                        return Err(invalid());
                    }
                }
                if kind == MessageType::MsgReadIndex {
                    if !self.is_parked() {
                        self.require_application_active()?;
                    }
                    if self.node.raft.read_only.pending_read_count()
                        >= self.options.max_pending_reads
                    {
                        return Err(RuntimeError::Overloaded);
                    }
                }
            }
            _ if !message.entries.is_empty() => return Err(invalid()),
            _ => (),
        }
        Ok(())
    }
}

impl Drop for CellGroupOwner {
    fn drop(&mut self) {
        self.leader_term.store(0, Ordering::Release);
        self.source_epoch.store(0, Ordering::Release);
    }
}

/// Protocol settings of one group replica. Members check what they accept from
/// each other, so the size limits have to suit a peer with the same options.
fn raft_config(options: &RaftRuntimeOptions, member: MemberId, applied: u64) -> Config {
    Config {
        id: member.get(),
        applied,
        election_tick: super::read_lease::ELECTION_TICKS as usize,
        heartbeat_tick: 2,
        check_quorum: true,
        pre_vote: true,
        read_only_option: ::raft::ReadOnlyOption::Safe,
        // This counts entries alone, while a peer bounds the encoded message.
        // Framing adds at most half to the smallest entry.
        max_size_per_msg: (options.max_message_bytes / 2) as u64,
        max_inflight_msgs: 8,
        max_uncommitted_size: options.max_group_apply_bytes as u64,
        // A valid entry has at least four encoded bytes (term/index). Its
        // retained accounting adds 128 bytes. Budget for those small
        // entries as well as payloads; raft-rs may still return one entry
        // larger than this soft byte cap to guarantee progress.
        max_committed_size_per_ready: (options.max_message_bytes / 66).max(1) as u64,
        // Proposals collected for one Ready travel as one append.
        batch_append: true,
        // Under load the next append carries a commit to the followers. The
        // last commit in flight is still announced: followers serve reads too,
        // and those wait for it. `CommitNews` gives the next write a moment to
        // do that. Fixtures with manual ticks count messages.
        skip_bcast_commit: options.tick_interval_ms.is_some(),
        ..Default::default()
    }
}

/// Only an existing voter that remains a voter can lead across both cuts.
/// In particular a caught-up learner is still ineligible before promotion.
fn retained_handoff_target(
    local: u64,
    current: &[u64],
    incoming: &[u64],
    mut caught_up: impl FnMut(u64) -> bool,
) -> Option<u64> {
    current
        .iter()
        .copied()
        .filter(|&member| member != local && incoming.contains(&member) && caught_up(member))
        .min()
}

#[cfg(test)]
#[test]
fn retained_handoff_requires_a_caught_up_voter_on_both_sides() {
    // The new learner is fully caught up, but still cannot lead. Neither
    // the outgoing leader nor an outgoing-only peer may be selected.
    let current = [4, 2, 3, 1];
    let incoming = [1, 3, 5];
    assert_eq!(
        retained_handoff_target(2, &current, &incoming, |_| true),
        Some(1)
    );
    assert_eq!(
        retained_handoff_target(2, &current, &incoming, |id| id != 1),
        Some(3)
    );
    assert_eq!(
        retained_handoff_target(2, &current, &incoming, |id| matches!(id, 2 | 4 | 5)),
        None
    );
    assert_eq!(retained_handoff_target(2, &[2], &[2], |_| true), None);
}

#[cfg(test)]
#[path = "owner_tests.rs"]
mod tests;
