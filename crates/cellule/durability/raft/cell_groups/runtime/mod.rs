// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One execution-domain worker multiplexes physical cell-group owners per node.

mod deadlines;
mod leadership;
mod names;
mod read_cohort;
pub(super) mod reads;
mod retirement;
mod settle;
mod worker;
use leadership::LeadershipBatch;
pub(in crate::raft::cell_groups) use settle::Settled;

use super::{
    hibernate::{ParkAcknowledgement, ParkPreparation, ParkPrepareRequest},
    owner::SelectedParkCertificate,
    *,
};
use crate::raft::{
    budget::{Budget, Permit},
    completion::RuntimeError,
    mailbox,
    options::RaftRuntimeOptions,
    runtime::Terminal,
    storage::ReplicaLog,
};
use ::raft::prelude::Message;
use cellule_logic::{
    cell_group::{CellHistory, GroupHistory, ParkGeneration},
    consensus::{MemberId, Term},
};
use protobuf::Message as _;
use sha2::{Digest, Sha256};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock,
};
use tokio::sync::{mpsc, oneshot, Notify};

const COMPLETION_SLOTS: usize = 8;
const SNAPSHOT_HINT_SLOTS: usize = 256;

/// Advisory admission counters. Different lanes may be observed at different
/// moments; these values neither reserve capacity nor establish durability or
/// serving authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct CellGroupAdmissionUsage {
    pub items: usize,
    pub bytes: usize,
    pub max_items: usize,
    pub max_bytes: usize,
}

impl CellGroupAdmissionUsage {
    pub(crate) fn read(budget: &Budget) -> Self {
        let (bytes, items) = budget.usage();
        let (max_bytes, max_items) = budget.capacity();
        Self {
            items,
            bytes,
            max_items,
            max_bytes,
        }
    }
}

/// Node-wide request/pin admission, retained through each lane's owned work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct CellGroupRuntimeUsage {
    pub ordinary: CellGroupAdmissionUsage,
    /// Eight slots and max_ready_bytes of request metadata, independently of
    /// the worker's Ready/persistence accounting. Refunded at owner admission;
    /// physical work retains its other source, root and storage owners.
    pub completions: CellGroupAdmissionUsage,
    pub snapshot_feedback: CellGroupAdmissionUsage,
    pub read_pins: CellGroupAdmissionUsage,
}

pub struct CellGroupRuntimeEvent {
    group: GroupHistory,
    effect: Result<CellGroupEffect, RuntimeError>,
    _permit: Arc<Permit>,
}

impl CellGroupRuntimeEvent {
    pub(crate) fn delivery_admission(&self) -> Arc<Permit> {
        self._permit.clone()
    }

    pub fn group(&self) -> GroupHistory {
        self.group
    }

    pub fn effect(&self) -> Result<&CellGroupEffect, &RuntimeError> {
        self.effect.as_ref()
    }

    /// The cloned ticket retains event admission through physical preparation
    /// and publication, even if the receiving task drops this event.
    pub fn retain_apply(&self) -> Option<CellGroupApply> {
        match &self.effect {
            Ok(CellGroupEffect::Apply(work)) => Some((**work).clone()),
            _ => None,
        }
    }
}

/// Carries messages to a group's peers from the consensus worker's own turn, so
/// that an append or its acknowledgement waits for no other task.
pub(crate) trait PeerSender: Send + Sync {
    /// Takes the message, or leaves it to the consumer of the runtime's events.
    /// This runs on the worker that drives every group, so it must not block.
    fn send(&self, event: &CellGroupRuntimeEvent) -> bool;
}

type PeerSenderSlot = Arc<OnceLock<Box<dyn PeerSender>>>;

/// Takes over a submitted entry when it applies under the same leadership.
/// Dropped once that can no longer happen, so that the submitter asks for itself.
pub(crate) trait OnApplied: Send {
    /// Whether nobody waits for this entry any more.
    fn is_closed(&self) -> bool;

    /// Receives the authority that a reconciliation request would then return.
    /// This runs in the group's own turn, so it must not block.
    fn applied(self: Box<Self>, authority: CellReconciliationAuthority);
}

struct AppliedNotice {
    cell: CellHistory,
    then: Box<dyn OnApplied>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ApplyProgress {
    pub(super) term: Term,
    pub(super) leader: u64,
    pub(super) applied: cellule_logic::consensus::LogIndex,
}

impl ApplyProgress {
    fn publish(self, tx: &tokio::sync::watch::Sender<Self>) {
        tx.send_if_modified(|previous| {
            let changed = *previous != self;
            *previous = self;
            changed
        });
    }
}

#[test]
fn apply_watch_only_wakes_for_the_observed_groups_position_or_leadership() {
    use cellule_logic::consensus::LogIndex;
    let mut status = ApplyProgress {
        term: Term::new(2),
        leader: 1,
        applied: LogIndex::new(7),
    };
    let (sender, mut first) = tokio::sync::watch::channel(status);
    let mut second = sender.subscribe();
    status.publish(&sender);
    assert!(!first.has_changed().unwrap());
    status.applied = LogIndex::new(8);
    status.publish(&sender);
    assert_eq!(*first.borrow_and_update(), status);
    assert_eq!(*second.borrow_and_update(), status);
    status.leader = 0;
    status.publish(&sender);
    assert!(first.has_changed().unwrap());
    assert_eq!(*first.borrow_and_update(), status);
    status.term = Term::new(3);
    status.publish(&sender);
    assert!(first.has_changed().unwrap());
    drop(sender);
    assert!(second.has_changed().is_err());
}

pub struct CellGroupRuntimeEvents {
    receiver: mpsc::Receiver<CellGroupRuntimeEvent>,
    owner: std::sync::Weak<Handle>,
}

impl CellGroupRuntimeEvents {
    pub(crate) fn belongs_to(&self, runtime: &CellGroupRuntime) -> bool {
        self.owner.ptr_eq(&Arc::downgrade(&runtime.inner))
    }

    pub async fn recv(&mut self) -> Option<CellGroupRuntimeEvent> {
        self.receiver.recv().await
    }

    pub fn try_recv(&mut self) -> Result<CellGroupRuntimeEvent, mpsc::error::TryRecvError> {
        self.receiver.try_recv()
    }
}

#[derive(Clone)]
pub struct CellGroupRuntime {
    inner: Arc<Handle>,
}

/// A live scheduling hint. An opening retains no runtime owner, authority
/// or SQL resources through this handle.
pub(in crate::raft) struct SettlementForecast {
    estimates: Arc<settle::Estimates>,
    group: GroupHistory,
}

impl SettlementForecast {
    pub(in crate::raft) fn latest_entry(&self, now: u64, deadline: u64) -> u64 {
        deadline.saturating_sub(
            self.estimates
                .bound_ms(&self.group, now)
                .unwrap_or_default(),
        )
    }
}

struct Handle {
    log: ReplicaLog,
    domain: crate::asyncrt::DomainToken,
    options: RaftRuntimeOptions,
    requests: mailbox::Sender<Request>,
    budget: Arc<Budget>,
    completions: Arc<Budget>,
    snapshot_hints: Arc<Budget>,
    read_pins: Arc<Budget>,
    transport_claimed: AtomicBool,
    handoffs_closed: Arc<AtomicBool>,
    peers: PeerSenderSlot,
    closing: Arc<AtomicBool>,
    terminal: Arc<Terminal>,
    stop: Arc<Notify>,
    /// Leader-local settle estimates for deadline-aware write admission.
    settles: Arc<settle::Estimates>,
}

enum Command {
    Attach(Box<CellGroupOwner>),
    Quarantine,
    QuiesceRetired(Box<super::controller::RetiredSource>),
    Campaign,
    PersistRoot,
    TransferLeader(u64),
    TransferLeadership(crate::raft::completion::LeadershipTransfer),
    TransferLeadershipBefore(crate::raft::completion::LeadershipTransfer, u64),
    RestartLeadership(Box<crate::raft::completion::RestartLeadershipCheck>),
    Configure(CellGroupMembershipChange),
    ActivateRecovery(Box<CellGroupRecoveryActivationPermit>),
    ActivateTransfer(Box<CellGroupTransferActivationPermit>),
    SealSource(Box<CellGroupSealPermit>),
    PreparePark(ParkPrepareRequest),
    FencePark {
        generation: ParkGeneration,
        term: Term,
        deadline: u64,
    },
    CertifyPark(Box<ParkCertificate>),
    EnterPark(Box<ParkCertificate>),
    AcknowledgePark {
        leader: MemberId,
        cut: GroupParkCut,
    },
    RetireSource(Box<CellGroupSourceRetirementPermit>),
    Execution(cellule_logic::cell_group::CellHistory),
    IndependentCell(cellule_logic::cell_group::CellHistory),
    NextEffect {
        now: u64,
        after: Option<cellule_logic::cell_group::CellId>,
    },
    Enrollment(cellule_logic::cell_group::CellHistory),
    EnrollmentState(cellule_logic::cell_group::CellHistory),
    Reconciliation(cellule_logic::cell_group::CellHistory),
    Step(Message),
    Checkpoint(Message, PreparedCellGroupCheckpoint),
    PublishCheckpoint(PreparedLocalCellGroupCheckpoint),
    PublishCoveredCheckpoint(PreparedLocalCellGroupCheckpoint),
    CheckpointBeforeApply(CellGroupTicket, PreparedLocalCellGroupCheckpoint),
    AdmitStep(Message),
    Propose(Vec<u8>),
    ProposeAtTerm(cellule_logic::consensus::Term, Vec<u8>),
    Submit(
        crate::raft::execution::CellPreparedCommand,
        Option<Arc<dyn Send + Sync>>,
        Option<AppliedNotice>,
    ),
    ReadIndex(Vec<u8>),
    Unreachable(u64),
    SnapshotStatus(u64, bool),
    Read(Box<reads::ReadRequest>),
    Apply(CellGroupTicket, Box<PreparedGroupManifest>),
    CaptureCheckpoint(CellGroupCheckpointPool),
    WrittenRoot,
    Status,
    WatchApply,
    RoutingStatus {
        advice: bool,
        activity: bool,
    },
    PendingTransferQuorum,
    Observe,
    ObservePartition,
    ListCells {
        start: u32,
        limit: u16,
    },
    LeadershipBatch(Option<GroupHistory>),
    ReplicationStatus,
    Tick,
}

enum Response {
    Unit,
    Checkpoint(CellGroupSnapshotAdmission),
    Proposal(CellGroupProposal),
    RecoveryActivation(Box<CellGroupRecoveryActivation>),
    TransferActivation(CellGroupTransferActivation),
    SourceSeal(Box<CellGroupSealOutcome>),
    ParkPrepared(ParkPreparation),
    ParkCertified(SelectedParkCertificate),
    ParkAcknowledgement(ParkAcknowledgement),
    SourceRetirement(CellGroupSourceRetirement),
    Submission(crate::raft::execution::CellSubmissionOutcome),
    Execution(Box<CellExecutionAuthority>),
    NextEffect(Option<Box<CellExecutionAuthority>>),
    Enrollment(Box<CellEnrollmentAuthority>),
    EnrollmentState(Box<CellEnrollmentState>),
    Reconciliation(Box<CellReconciliationAuthority>),
    Status(CellGroupStatus),
    ApplyProgress(tokio::sync::watch::Receiver<ApplyProgress>),
    RoutingStatus(crate::raft::leader_advice::RoutingObservation),
    PendingTransferQuorum(Box<TransferChildQuorum>),
    Observation(Box<CellGroupObservation>),
    PartitionObservation(Box<CellGroupPartitionObservation>),
    CellPage(Box<super::CellGroupCellPage>),
    LeadershipBatch(LeadershipBatch),
    ReplicationStatus(crate::raft::completion::ReplicationStatus<GroupHistory>),
    Read(Box<CellReadAuthority>),
    Seed(Box<CellGroupSeedAuthority>),
    Membership(Box<CellGroupQuorumMembership>),
    CheckpointSource(Box<Result<CellGroupCheckpoint, CellGroupCheckpointError>>),
    WrittenRoot(Box<PreparedGroupManifest>),
}

struct Request {
    group: Option<GroupHistory>,
    command: Command,
    reply: oneshot::Sender<Result<Response, RuntimeError>>,
    bytes: usize,
    _permit: Permit,
    inbound: Option<Permit>,
}

pub(crate) struct TransportClaim(Arc<Handle>);

impl Drop for TransportClaim {
    fn drop(&mut self) {
        self.0.transport_claimed.store(false, Ordering::Release);
    }
}

impl CellGroupRuntime {
    /// Observe admission without requiring a free request slot. These gauges
    /// may include work whose response waiter has disconnected.
    pub fn usage(&self) -> CellGroupRuntimeUsage {
        CellGroupRuntimeUsage {
            ordinary: CellGroupAdmissionUsage::read(&self.inner.budget),
            completions: CellGroupAdmissionUsage::read(&self.inner.completions),
            snapshot_feedback: CellGroupAdmissionUsage::read(&self.inner.snapshot_hints),
            read_pins: CellGroupAdmissionUsage::read(&self.inner.read_pins),
        }
    }

    pub(crate) fn same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn log(&self) -> &ReplicaLog {
        &self.inner.log
    }

    pub(crate) fn limits(&self) -> &RaftRuntimeOptions {
        &self.inner.options
    }

    pub(crate) fn claim_transport(&self) -> Result<TransportClaim, RuntimeError> {
        self.admit()?;
        self.inner
            .transport_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| RuntimeError::AlreadyAttached)?;
        Ok(TransportClaim(self.inner.clone()))
    }

    /// Send ordinary messages through `peers` from now on. The events still
    /// carry the messages that it leaves, snapshots and everything else.
    pub(crate) fn send_through(&self, peers: Box<dyn PeerSender>) -> Result<(), RuntimeError> {
        self.inner
            .peers
            .set(peers)
            .map_err(|_| RuntimeError::AlreadyAttached)
    }

    pub(crate) fn uses_domain(&self, domain: &crate::asyncrt::DomainToken) -> bool {
        self.inner.domain.same_owner(domain)
    }

    pub async fn submit(
        &self,
        prepared: crate::raft::execution::CellPreparedCommand,
    ) -> Result<crate::raft::execution::CellSubmissionOutcome, RuntimeError> {
        self.submit_retained(prepared, None).await
    }

    pub(crate) async fn submit_retained(
        &self,
        prepared: crate::raft::execution::CellPreparedCommand,
        retained: Option<Arc<dyn Send + Sync>>,
    ) -> Result<crate::raft::execution::CellSubmissionOutcome, RuntimeError> {
        self.submit_with(prepared, retained, None).await
    }

    /// Submit, and hand the accepted entry to `then` once it applies.
    pub(crate) async fn submit_observed(
        &self,
        prepared: crate::raft::execution::CellPreparedCommand,
        retained: Option<Arc<dyn Send + Sync>>,
        cell: CellHistory,
        then: Box<dyn OnApplied>,
    ) -> Result<crate::raft::execution::CellSubmissionOutcome, RuntimeError> {
        self.submit_with(prepared, retained, Some(AppliedNotice { cell, then }))
            .await
    }

    async fn submit_with(
        &self,
        prepared: crate::raft::execution::CellPreparedCommand,
        retained: Option<Arc<dyn Send + Sync>>,
        notice: Option<AppliedNotice>,
    ) -> Result<crate::raft::execution::CellSubmissionOutcome, RuntimeError> {
        let bytes = prepared.bytes().len();
        if bytes > self.inner.options.max_proposal_bytes {
            return Err(RuntimeError::Overloaded);
        }
        let group = prepared.group();
        match self
            .call(
                Some(group),
                Command::Submit(prepared, retained, notice),
                bytes + 4096,
            )
            .await?
        {
            Response::Submission(outcome) => Ok(outcome),
            _ => Err(RuntimeError::Protocol("prepared submission reply".into())),
        }
    }

    /// Start parked: no recovered group is attached without its verified root
    /// and catalog/member permit. The engine admits only one node runtime.
    pub async fn start(
        log: ReplicaLog,
        options: RaftRuntimeOptions,
    ) -> Result<(Self, CellGroupRuntimeEvents), RuntimeError> {
        options.validate(log.limits())?;
        // Reject an engine containing the superseded application family.
        log.cell_groups()?;
        let lease = log.claim_runtime()?;
        let domain = log.domain();
        let (sender, requests) =
            mailbox::channel(options.max_requests + COMPLETION_SLOTS + SNAPSHOT_HINT_SLOTS);
        let (events, receiver) = mpsc::channel(options.max_events);
        let closing = Arc::new(AtomicBool::new(false));
        let terminal = Arc::new(Terminal::new());
        let stop = Arc::new(Notify::new());
        let peers = PeerSenderSlot::default();
        let (ready, wait) = oneshot::channel();
        let handle = Self {
            inner: Arc::new(Handle {
                log: log.clone(),
                domain: domain.clone(),
                budget: Budget::new(options.max_request_bytes, options.max_requests),
                completions: Budget::new(options.max_ready_bytes, COMPLETION_SLOTS),
                snapshot_hints: Budget::new(SNAPSHOT_HINT_SLOTS * 4096, SNAPSHOT_HINT_SLOTS),
                read_pins: Budget::new(options.max_read_pin_bytes, options.max_pending_reads),
                options: options.clone(),
                requests: sender,
                transport_claimed: AtomicBool::new(false),
                handoffs_closed: Arc::default(),
                peers: peers.clone(),
                closing: closing.clone(),
                terminal: terminal.clone(),
                stop: stop.clone(),
                settles: Arc::default(),
            }),
        };
        let worker_domain = domain.clone();
        domain
            .spawn_detached("cell-group-consensus", async move {
                struct Closed(Arc<AtomicBool>, Arc<Terminal>);

                impl Drop for Closed {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::Release);
                        self.1.complete(Err(RuntimeError::Closed));
                    }
                }
                let _closed = Closed(closing.clone(), terminal.clone());
                let mut worker = worker::Worker::new(log, options, worker_domain, events, peers);
                if ready.send(()).is_err() {
                    lease.release();
                    return;
                }
                let result = worker.run(requests, &closing, &stop).await;
                if let Err(error) = &result {
                    tracing::error!(%error, "cell group consensus worker failed");
                }
                closing.store(true, Ordering::Release);
                let fence = worker.finish().await;
                if let Err(error) = &fence {
                    tracing::error!(%error, "cell group consensus shutdown fence failed");
                }
                let result = result.and(fence);
                drop(worker);
                if result.is_ok() {
                    lease.release();
                }
                terminal.complete(result);
            })
            .map_err(|_| RuntimeError::Closed)?;
        wait.await.map_err(|_| RuntimeError::Closed)?;
        handle.admit()?;
        let owner = Arc::downgrade(&handle.inner);
        Ok((handle, CellGroupRuntimeEvents { receiver, owner }))
    }

    pub(crate) fn admit(&self) -> Result<(), RuntimeError> {
        if self.inner.closing.load(Ordering::Acquire) || self.inner.domain.mono_ms().is_err() {
            return Err(RuntimeError::Closed);
        }
        Ok(())
    }

    async fn call(
        &self,
        group: Option<GroupHistory>,
        command: Command,
        bytes: usize,
    ) -> Result<Response, RuntimeError> {
        self.admit()?;
        let completion = matches!(
            command,
            Command::Apply(..) | Command::CheckpointBeforeApply(..) | Command::Quarantine
        );
        let snapshot_hint = matches!(command, Command::SnapshotStatus(..));
        // A cell read already carries its own deadline timer (`select_authority`)
        // and holds no credit while waiting, so it waits for a request slot
        // instead of refusing a transiently full bank. Others still refuse.
        let read = matches!(command, Command::Read(..));
        let budget = if snapshot_hint {
            &self.inner.snapshot_hints
        } else if completion {
            &self.inner.completions
        } else {
            &self.inner.budget
        };
        if bytes > budget.capacity().0 {
            return Err(RuntimeError::Overloaded);
        }
        let permit = loop {
            let wake = budget.wake.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            self.admit()?;
            if let Some(permit) = budget.acquire(bytes) {
                break permit;
            }
            if !completion && !snapshot_hint && !read {
                self.inner
                    .log
                    .performance()
                    .increment(crate::raft::performance::Counter::RuntimeRequestRefusals, 1);
                return Err(RuntimeError::Overloaded);
            }
            if read {
                self.inner
                    .log
                    .performance()
                    .increment(crate::raft::performance::Counter::CellReadCapacityWaits, 1);
            }
            crate::asyncrt::select! {
                _ = wake => (),
                _ = self.inner.terminal.wait() => return Err(RuntimeError::Closed),
            }
        };
        self.send_reserved(group, command, bytes, permit).await
    }

    async fn send_reserved(
        &self,
        group: Option<GroupHistory>,
        command: Command,
        bytes: usize,
        permit: Permit,
    ) -> Result<Response, RuntimeError> {
        self.admit()?;
        let (reply, wait) = oneshot::channel();
        self.inner
            .requests
            .try_send(Request {
                group,
                command,
                reply,
                bytes,
                _permit: permit,
                inbound: None,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => {
                    self.inner
                        .log
                        .performance()
                        .increment(crate::raft::performance::Counter::RuntimeQueueRefusals, 1);
                    RuntimeError::Overloaded
                }
                mpsc::error::TrySendError::Closed(_) => RuntimeError::Closed,
            })?;
        let result = wait.await.map_err(|_| RuntimeError::Closed)?;
        self.admit()?;
        result
    }

    /// Revoke this group's authority without retiring its physical owners. This
    /// control request bypasses the waiting apply/ordinary queues and shares the
    /// reserved completion lane. Only joined node shutdown releases the claim.
    pub(crate) async fn quarantine(&self, group: GroupHistory) -> Result<(), RuntimeError> {
        match self.call(Some(group), Command::Quarantine, 4096).await? {
            Response::Unit => Ok(()),
            _ => Err(RuntimeError::Protocol("quarantine reply".into())),
        }
    }

    /// Stop accepting new inbound leadership transfers for this boot.
    /// The Raft owner checks at execution, including messages queued before
    /// shutdown and groups attaching concurrently with the admission seal.
    pub(crate) fn close_inbound_handoffs(&self) {
        self.inner.handoffs_closed.store(true, Ordering::Release);
    }

    /// Attach a member whose committed entries each reach its files before
    /// they serve. The embedding prepares every apply this runtime issues.
    pub async fn attach(
        &self,
        permit: CellGroupBootstrapPermit,
        current: PreparedGroupManifest,
    ) -> Result<(), RuntimeError> {
        self.attach_member(permit, current, None).await
    }

    /// Attach a member that serves ordinary committed entries from memory and
    /// writes their files later through `applier`, the owner of its stores.
    pub(crate) async fn attach_deferred(
        &self,
        permit: CellGroupBootstrapPermit,
        current: PreparedGroupManifest,
        applier: &super::CellGroupApplier,
    ) -> Result<(), RuntimeError> {
        self.attach_member(permit, current, Some(applier)).await
    }

    async fn attach_member(
        &self,
        permit: CellGroupBootstrapPermit,
        current: PreparedGroupManifest,
        applier: Option<&super::CellGroupApplier>,
    ) -> Result<(), RuntimeError> {
        self.admit()?;
        // Reserve before catalog revalidation and RawNode construction, keeping
        // concurrent attachment work inside the node's ordinary admission cap.
        let bytes = current.reserved_bytes() + 4096;
        let admission = self
            .inner
            .budget
            .acquire(bytes)
            .ok_or(RuntimeError::Overloaded)?;
        let history = permit.route().history;
        let local = self.inner.log.cell_group(&history)?;
        if !Arc::ptr_eq(&local.owner, &permit.group().owner) {
            return Err(RuntimeError::StaleCompletion);
        }
        let mut seed = Sha256::new();
        let election_seed = self
            .inner
            .domain
            .run(async {
                self.inner.options.election_seed.unwrap_or_else(|| {
                    use rand::RngCore as _;
                    let mut seed = [0; 32];
                    crate::asyncrt::rng("cell-group-election").fill_bytes(&mut seed);
                    seed
                })
            })
            .await
            .map_err(|_| RuntimeError::Closed)?;
        seed.update(election_seed);
        seed.update(history.group.bytes());
        seed.update(history.incarnation.bytes());
        seed.update(local.identity().member.get().to_be_bytes());
        seed.update(local.identity().node.bytes());
        let mut owner = self
            .inner
            .domain
            // Retained attachment can revalidate through S3 on the caller's
            // stack. Keep the nested owner startup future in one allocation.
            .run(Box::pin(CellGroupOwner::start(
                permit,
                current,
                self.inner.options.clone(),
                seed.finalize().into(),
            )))
            .await
            .map_err(|_| RuntimeError::Closed)??;
        owner.handoffs_closed = Some(self.inner.handoffs_closed.clone());
        if let Some(applier) = applier {
            owner.defer_apply(applier)?;
        }
        self.send_reserved(
            Some(history),
            Command::Attach(Box::new(owner)),
            bytes,
            admission,
        )
        .await
        .map(|_| ())
    }

    /// Select one coherent image for this invocation. The deadline uses the
    /// owning execution domain's monotonic clock and includes queue/barrier wait.
    /// Returned pins retain separate node/group read admission until dropped.
    pub async fn read_authority(
        &self,
        history: GroupHistory,
        cell: cellule_logic::cell_group::CellHistory,
        consistency: CellReadConsistency,
        deadline: u64,
    ) -> Result<CellReadAuthority, RuntimeError> {
        match self
            .inner
            .log
            .performance()
            .measure(
                crate::raft::performance::Operation::CellReadAuthority,
                self.select_authority(history, reads::ReadKind::Cell(cell, consistency), deadline),
            )
            .await?
        {
            Response::Read(authority) => {
                authority.check(
                    self.inner
                        .domain
                        .mono_ms()
                        .map_err(|_| RuntimeError::Closed)?,
                )?;
                Ok(*authority)
            }
            _ => Err(RuntimeError::Protocol("cell read authority reply".into())),
        }
    }

    /// Authorize one complete-group seed from a fresh quorum ReadIndex. Only a
    /// committed, node/disk-bound new learner is eligible. This source authority
    /// does not admit the destination, authenticate a peer, or grant a vote.
    pub async fn seed_authority(
        &self,
        target: cellule_logic::consensus::ReplicaIdentity<GroupHistory>,
        deadline: u64,
    ) -> Result<CellGroupSeedAuthority, RuntimeError> {
        match self
            .select_authority(target.scope, reads::ReadKind::Seed(target), deadline)
            .await?
        {
            Response::Seed(authority) => {
                authority.check()?;
                Ok(*authority)
            }
            _ => Err(RuntimeError::Protocol("group seed authority reply".into())),
        }
    }

    async fn select_authority(
        &self,
        history: GroupHistory,
        kind: reads::ReadKind,
        deadline: u64,
    ) -> Result<Response, RuntimeError> {
        self.admit()?;
        if self
            .inner
            .domain
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)?
            >= deadline
        {
            return Err(RuntimeError::DeadlineExceeded);
        }
        let bytes = kind.reservation_bytes();
        let mut timer = std::pin::pin!(self
            .inner
            .domain
            .sleep_until(deadline)
            .map_err(|_| RuntimeError::Closed)?);
        if bytes > self.inner.read_pins.capacity().0 {
            self.inner
                .log
                .performance()
                .increment(crate::raft::performance::Counter::CellReadPinRefusals, 1);
            return Err(RuntimeError::Overloaded);
        }
        // A fitting read waits for a released pin within its own deadline; it
        // holds no pin while waiting and the read barrier is unchanged.
        let reservation = loop {
            let wake = self.inner.read_pins.wake.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            self.admit()?;
            if let Some(reservation) = self.inner.read_pins.acquire(bytes) {
                break reservation;
            }
            self.inner
                .log
                .performance()
                .increment(crate::raft::performance::Counter::CellReadCapacityWaits, 1);
            crate::asyncrt::select! {
                _ = wake => (),
                _ = timer.as_mut() => return Err(RuntimeError::DeadlineExceeded),
                _ = self.inner.terminal.wait() => return Err(RuntimeError::Closed),
            }
        };
        let request = reads::ReadRequest {
            kind,
            deadline,
            reservation,
        };
        crate::asyncrt::select! {
            result = self.call(Some(history), Command::Read(Box::new(request)), bytes) => {
                result
            }
            _ = timer => Err(RuntimeError::DeadlineExceeded),
        }
    }

    /// Observe one actual physical configuration after a fresh safe ReadIndex
    /// and contiguous durable apply, without selecting an application cell.
    /// A follower forwards the metadata request to its current leader and waits
    /// for its own durable apply. No leader/execution authority is returned.
    pub async fn quorum_membership(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<CellGroupQuorumMembership, RuntimeError> {
        self.quorum_membership_after(
            history,
            cellule_logic::consensus::LogIndex::new(0),
            deadline,
        )
        .await
    }

    /// Wait for this durable apply floor before issuing the fresh safe ReadIndex.
    /// Admission of a configuration proposal alone cannot satisfy this read.
    pub async fn quorum_membership_after(
        &self,
        history: GroupHistory,
        minimum: cellule_logic::consensus::LogIndex,
        deadline: u64,
    ) -> Result<CellGroupQuorumMembership, RuntimeError> {
        self.membership_for(history, minimum, reads::MembershipRead::Ordinary, deadline)
            .await
    }

    pub(crate) async fn park_admission(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<CellGroupQuorumMembership, RuntimeError> {
        self.membership_for(
            history,
            cellule_logic::consensus::LogIndex::new(0),
            reads::MembershipRead::ParkAdmission,
            deadline,
        )
        .await
    }

    pub(crate) async fn wake_park(
        &self,
        history: GroupHistory,
        generation: ParkGeneration,
        deadline: u64,
    ) -> Result<CellGroupQuorumMembership, RuntimeError> {
        self.membership_for(
            history,
            cellule_logic::consensus::LogIndex::new(generation.get()),
            reads::MembershipRead::Wake(generation),
            deadline,
        )
        .await
    }

    async fn membership_for(
        &self,
        history: GroupHistory,
        minimum: cellule_logic::consensus::LogIndex,
        mode: reads::MembershipRead,
        deadline: u64,
    ) -> Result<CellGroupQuorumMembership, RuntimeError> {
        let response = self
            .select_authority(
                history,
                reads::ReadKind::Membership { minimum, mode },
                deadline,
            )
            .await?;
        if self
            .inner
            .domain
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)?
            >= deadline
        {
            return Err(RuntimeError::DeadlineExceeded);
        }
        match response {
            Response::Membership(observation) => Ok(*observation),
            _ => Err(RuntimeError::Protocol(
                "group quorum membership reply".into(),
            )),
        }
    }

    pub async fn execution_authority(
        &self,
        history: GroupHistory,
        cell: cellule_logic::cell_group::CellHistory,
    ) -> Result<CellExecutionAuthority, RuntimeError> {
        let bytes = cell.cell.as_str().len() + 4096;
        match self
            .call(Some(history), Command::Execution(cell), bytes)
            .await?
        {
            Response::Execution(authority) => Ok(*authority),
            _ => Err(RuntimeError::Protocol("execution authority reply".into())),
        }
    }

    /// The authority that a command prepares under. The group's shared state
    /// can issue it in most cases; the worker decides, and explains, the rest.
    pub(crate) async fn command_authority(
        &self,
        history: GroupHistory,
        cell: cellule_logic::cell_group::CellHistory,
    ) -> Result<CellExecutionAuthority, RuntimeError> {
        self.admit()?;
        let observed = self
            .inner
            .log
            .cell_group(&history)
            .ok()
            .and_then(|group| CellExecutionAuthority::observe(group, &cell));
        match observed {
            Some(authority) => Ok(authority),
            None => self.independent_cell_authority(history, cell).await,
        }
    }

    pub(crate) async fn independent_cell_authority(
        &self,
        history: GroupHistory,
        cell: cellule_logic::cell_group::CellHistory,
    ) -> Result<CellExecutionAuthority, RuntimeError> {
        let bytes = cell.cell.as_str().len() + 4096;
        match self
            .call(Some(history), Command::IndependentCell(cell), bytes)
            .await?
        {
            Response::Execution(authority) => Ok(*authority),
            _ => Err(RuntimeError::Protocol(
                "independent cell authority reply".into(),
            )),
        }
    }

    pub(crate) async fn next_effect(
        &self,
        history: GroupHistory,
        now: u64,
        after: Option<cellule_logic::cell_group::CellId>,
    ) -> Result<Option<CellExecutionAuthority>, RuntimeError> {
        let bytes = after.as_ref().map_or(0, |cell| cell.as_str().len()) + 4096;
        match self
            .call(Some(history), Command::NextEffect { now, after }, bytes)
            .await?
        {
            Response::NextEffect(authority) => Ok(authority.map(|authority| *authority)),
            _ => Err(RuntimeError::Protocol("effect discovery reply".into())),
        }
    }

    pub async fn reconciliation_authority(
        &self,
        history: GroupHistory,
        cell: cellule_logic::cell_group::CellHistory,
    ) -> Result<CellReconciliationAuthority, RuntimeError> {
        let bytes = cell.cell.as_str().len() + 4096;
        match self
            .call(Some(history), Command::Reconciliation(cell), bytes)
            .await?
        {
            Response::Reconciliation(authority) => Ok(*authority),
            _ => Err(RuntimeError::Protocol(
                "reconciliation authority reply".into(),
            )),
        }
    }

    pub async fn enrollment_authority(
        &self,
        history: GroupHistory,
        cell: cellule_logic::cell_group::CellHistory,
    ) -> Result<CellEnrollmentAuthority, RuntimeError> {
        let bytes = cell.cell.as_str().len() + 4096;
        match self
            .call(Some(history), Command::Enrollment(cell), bytes)
            .await?
        {
            Response::Enrollment(authority) => Ok(*authority),
            _ => Err(RuntimeError::Protocol("enrollment authority reply".into())),
        }
    }

    pub async fn enrollment_state(
        &self,
        history: GroupHistory,
        cell: cellule_logic::cell_group::CellHistory,
    ) -> Result<CellEnrollmentState, RuntimeError> {
        let bytes = cell.cell.as_str().len() + 4096;
        match self
            .call(Some(history), Command::EnrollmentState(cell), bytes)
            .await?
        {
            Response::EnrollmentState(state) => Ok(*state),
            _ => Err(RuntimeError::Protocol("enrollment state reply".into())),
        }
    }

    pub async fn configure(
        &self,
        history: GroupHistory,
        change: CellGroupMembershipChange,
    ) -> Result<CellGroupProposal, RuntimeError> {
        let bytes = change.bytes();
        match self
            .call(Some(history), Command::Configure(change), bytes)
            .await?
        {
            Response::Proposal(proposal) => Ok(proposal),
            _ => Err(RuntimeError::Protocol("configuration reply".into())),
        }
    }

    /// Admit whole-group leadership handoff; observe status for completion.
    /// Admit the catalog-bound activation on the multiplexed physical owner.
    pub async fn activate_transfer(
        &self,
        permit: CellGroupTransferActivationPermit,
    ) -> Result<CellGroupTransferActivation, RuntimeError> {
        let history = permit.history();
        match self
            .call(
                Some(history),
                Command::ActivateTransfer(Box::new(permit)),
                4096,
            )
            .await?
        {
            Response::TransferActivation(result) => Ok(result),
            _ => Err(RuntimeError::Protocol("transfer activation reply".into())),
        }
    }

    pub async fn activate_recovery(
        &self,
        permit: CellGroupRecoveryActivationPermit,
    ) -> Result<CellGroupRecoveryActivation, RuntimeError> {
        let history = permit.history();
        match self
            .call(
                Some(history),
                Command::ActivateRecovery(Box::new(permit)),
                4096,
            )
            .await?
        {
            Response::RecoveryActivation(result) => Ok(*result),
            _ => Err(RuntimeError::Protocol(
                "recovery activation response".into(),
            )),
        }
    }

    /// Submit the exact local source seal to the physical Raft owner.
    pub async fn retire_source(
        &self,
        permit: CellGroupSourceRetirementPermit,
    ) -> Result<CellGroupSourceRetirement, RuntimeError> {
        let history = permit.history();
        match self
            .call(Some(history), Command::RetireSource(Box::new(permit)), 4096)
            .await?
        {
            Response::SourceRetirement(result) => Ok(result),
            _ => Err(RuntimeError::Protocol("source retirement reply".into())),
        }
    }

    pub(crate) async fn prepare_park(
        &self,
        history: GroupHistory,
        request: ParkPrepareRequest,
    ) -> Result<ParkPreparation, RuntimeError> {
        match self
            .call(Some(history), Command::PreparePark(request), 4096)
            .await?
        {
            Response::ParkPrepared(preparation) => Ok(preparation),
            _ => Err(RuntimeError::Protocol("park preparation reply".into())),
        }
    }

    pub(crate) async fn fence_managed_park(
        &self,
        history: GroupHistory,
        generation: ParkGeneration,
        term: Term,
        deadline: u64,
    ) -> Result<(), RuntimeError> {
        match self
            .call(
                Some(history),
                Command::FencePark {
                    generation,
                    term,
                    deadline,
                },
                4096,
            )
            .await?
        {
            Response::Unit => Ok(()),
            _ => Err(RuntimeError::Protocol("park fence reply".into())),
        }
    }

    pub(crate) async fn certify_park(
        &self,
        history: GroupHistory,
        certificate: ParkCertificate,
    ) -> Result<SelectedParkCertificate, RuntimeError> {
        let bytes = certificate.reserved_bytes() + 4096;
        match self
            .call(
                Some(history),
                Command::CertifyPark(Box::new(certificate)),
                bytes,
            )
            .await?
        {
            Response::ParkCertified(certificate) => Ok(certificate),
            _ => Err(RuntimeError::Protocol("park certificate reply".into())),
        }
    }

    pub(crate) async fn enter_park(
        &self,
        history: GroupHistory,
        certificate: ParkCertificate,
    ) -> Result<(), RuntimeError> {
        let bytes = certificate.reserved_bytes() + 4096;
        self.call(
            Some(history),
            Command::EnterPark(Box::new(certificate)),
            bytes,
        )
        .await
        .map(|_| ())
    }

    /// Ask the local RawNode owner to sync its voter acknowledgement. The
    /// caller still owns peer authentication and certificate assembly.
    pub(crate) async fn acknowledge_park(
        &self,
        history: GroupHistory,
        leader: MemberId,
        cut: GroupParkCut,
    ) -> Result<ParkAcknowledgement, RuntimeError> {
        match self
            .call(
                Some(history),
                Command::AcknowledgePark { leader, cut },
                4096,
            )
            .await?
        {
            Response::ParkAcknowledgement(acknowledgement) => Ok(acknowledgement),
            _ => Err(RuntimeError::Protocol("park acknowledgement reply".into())),
        }
    }

    pub async fn seal_source(
        &self,
        permit: CellGroupSealPermit,
    ) -> Result<CellGroupSealOutcome, RuntimeError> {
        let history = permit.history();
        let bytes = permit.entry_bytes().saturating_add(4096);
        match self
            .call(Some(history), Command::SealSource(Box::new(permit)), bytes)
            .await?
        {
            Response::SourceSeal(result) => Ok(*result),
            _ => Err(RuntimeError::Protocol("source seal response".into())),
        }
    }

    pub async fn transfer_leader(
        &self,
        history: GroupHistory,
        member: u64,
    ) -> Result<(), RuntimeError> {
        self.call(Some(history), Command::TransferLeader(member), 4096)
            .await
            .map(|_| ())
    }

    /// Flushes the group's lazily applied root and waits until the root
    /// applied at the request is durable.
    pub async fn persist_root(&self, history: GroupHistory) -> Result<(), RuntimeError> {
        self.call(Some(history), Command::PersistRoot, 4096)
            .await
            .map(|_| ())
    }

    pub async fn campaign(&self, history: GroupHistory) -> Result<(), RuntimeError> {
        self.call(Some(history), Command::Campaign, 4096)
            .await
            .map(|_| ())
    }

    pub async fn step(&self, history: GroupHistory, message: Message) -> Result<(), RuntimeError> {
        let bytes = message.compute_size() as usize;
        if bytes > self.inner.options.max_message_bytes {
            return Err(RuntimeError::Overloaded);
        }
        self.call(Some(history), Command::Step(message), bytes + 4096)
            .await
            .map(|_| ())
    }

    /// Admit local checkpoint publication. Completion is delivered through the
    /// CheckpointPublished event after engine persistence, not this return value.
    pub async fn publish_checkpoint(
        &self,
        history: GroupHistory,
        checkpoint: PreparedLocalCellGroupCheckpoint,
    ) -> Result<(), RuntimeError> {
        self.publish_local(history, checkpoint, false).await
    }

    // A covered cut has no successor ticket. Use ordinary admission and let
    // the owner reject a race with apply, parking or a snapshot installation.
    pub(super) async fn checkpoint_covered(
        &self,
        history: GroupHistory,
        index: u64,
        pool: CellGroupCheckpointPool,
    ) -> Result<(), CellGroupCheckpointError> {
        // Compact the exact written cut the controller selected. Asking for
        // the latest applied root can force a newer seal on busy groups.
        let written = self
            .written_root(history)
            .await
            .map_err(CellGroupCheckpointError::Authority)?;
        if written.marker().position().index.get() != index {
            return Err(CellGroupCheckpointError::Authority(
                RuntimeError::StaleCompletion,
            ));
        }
        let group = self.log().cell_group(&history)?;
        let source = pool.capture_owner(&group, &written)?;
        self.publish_covered(history, source.prepare_publication()?)
            .await
            .map_err(CellGroupCheckpointError::Authority)
    }

    /// Admit a cut that the archive covers. It waits for the owner's current
    /// turn to settle, and refuses while an apply ticket is outstanding.
    pub(super) async fn publish_covered(
        &self,
        history: GroupHistory,
        checkpoint: PreparedLocalCellGroupCheckpoint,
    ) -> Result<(), RuntimeError> {
        self.publish_local(history, checkpoint, true).await
    }

    /// The newest root this replica wrote and synced. Later applied entries
    /// may already be served from memory.
    pub(super) async fn written_root(
        &self,
        history: GroupHistory,
    ) -> Result<PreparedGroupManifest, RuntimeError> {
        match self.call(Some(history), Command::WrittenRoot, 4096).await? {
            Response::WrittenRoot(root) => Ok(*root),
            _ => Err(RuntimeError::Protocol("written root reply".into())),
        }
    }

    async fn publish_local(
        &self,
        history: GroupHistory,
        checkpoint: PreparedLocalCellGroupCheckpoint,
        covered: bool,
    ) -> Result<(), RuntimeError> {
        let bytes = checkpoint
            .root()
            .reserved_bytes()
            .saturating_add(checkpoint.snapshot().compute_size() as usize)
            .saturating_add(4096);
        let command = if covered {
            Command::PublishCoveredCheckpoint(checkpoint)
        } else {
            Command::PublishCheckpoint(checkpoint)
        };
        self.call(Some(history), command, bytes).await.map(|_| ())
    }

    /// Admit publication of the exact captured base of a runtime-issued apply
    /// ticket, while its owner retains the successor without preparing it.
    /// Uses reserved completion admission, waiting with its source/pins when
    /// capacity is occupied. Success proves admission; CheckpointPublished or
    /// selected engine recovery proves persistence. The same ticket must then
    /// complete its successor. Cancelling before admission publishes no work;
    /// admitted work stays owned by the runtime through joined shutdown.
    pub async fn checkpoint_before_apply(
        &self,
        history: GroupHistory,
        ticket: CellGroupTicket,
        checkpoint: PreparedLocalCellGroupCheckpoint,
    ) -> Result<(), RuntimeError> {
        let bytes = checkpoint
            .root()
            .reserved_bytes()
            .saturating_add(checkpoint.snapshot().compute_size() as usize)
            .saturating_add(4096);
        self.call(
            Some(history),
            Command::CheckpointBeforeApply(ticket, checkpoint),
            bytes,
        )
        .await
        .map(|_| ())
    }

    /// Queue a verified snapshot on this group owner. Admission is not a
    /// persistence receipt; only its post-fence Raft response acknowledges it.
    pub async fn step_checkpoint(
        &self,
        history: GroupHistory,
        message: Message,
        checkpoint: PreparedCellGroupCheckpoint,
    ) -> Result<CellGroupSnapshotAdmission, RuntimeError> {
        let size = message.compute_size() as usize;
        if size > self.inner.options.max_message_bytes {
            return Err(RuntimeError::Overloaded);
        }
        let bytes = checkpoint
            .manifest()
            .reserved_bytes()
            .saturating_add(size)
            .saturating_add(4096);
        match self
            .call(
                Some(history),
                Command::Checkpoint(message, checkpoint),
                bytes,
            )
            .await?
        {
            Response::Checkpoint(outcome) => Ok(outcome),
            _ => Err(RuntimeError::Protocol("checkpoint admission reply".into())),
        }
    }

    pub async fn propose(
        &self,
        history: GroupHistory,
        data: Vec<u8>,
    ) -> Result<CellGroupProposal, RuntimeError> {
        let bytes = data.len();
        if bytes > self.inner.options.max_proposal_bytes {
            return Err(RuntimeError::Overloaded);
        }
        match self
            .call(Some(history), Command::Propose(data), bytes + 4096)
            .await?
        {
            Response::Proposal(proposal) => Ok(proposal),
            _ => Err(RuntimeError::Protocol("proposal reply".into())),
        }
    }

    pub async fn propose_at_term(
        &self,
        history: GroupHistory,
        term: cellule_logic::consensus::Term,
        data: Vec<u8>,
    ) -> Result<CellGroupProposal, RuntimeError> {
        let bytes = data.len();
        if bytes > self.inner.options.max_proposal_bytes {
            return Err(RuntimeError::Overloaded);
        }
        match self
            .call(
                Some(history),
                Command::ProposeAtTerm(term, data),
                bytes + 4096,
            )
            .await?
        {
            Response::Proposal(proposal) => Ok(proposal),
            _ => Err(RuntimeError::Protocol("fenced proposal reply".into())),
        }
    }

    /// Queue an authenticated peer frame without waiting for protocol work.
    /// Node/group admission remains owned until execution or discard. Success
    /// is neither a Raft acknowledgement nor persistence/application proof.
    pub async fn admit_step(
        &self,
        history: GroupHistory,
        message: Message,
    ) -> Result<(), RuntimeError> {
        let bytes = message.compute_size() as usize;
        if bytes > self.inner.options.max_message_bytes {
            return Err(RuntimeError::Overloaded);
        }
        self.call(Some(history), Command::AdmitStep(message), bytes + 4096)
            .await
            .map(|_| ())
    }

    pub(crate) async fn report_snapshot(
        &self,
        history: GroupHistory,
        member: u64,
        delivered: bool,
    ) -> Result<(), RuntimeError> {
        self.call(
            Some(history),
            Command::SnapshotStatus(member, delivered),
            4096,
        )
        .await
        .map(|_| ())
    }

    /// Admit advisory feedback without waiting for the owner to reach an idle
    /// turn. The sender can still own later frames whose delivery fences the
    /// configuration apply that would make the owner idle.
    pub(crate) async fn admit_unreachable(
        &self,
        history: GroupHistory,
        member: u64,
    ) -> Result<(), RuntimeError> {
        self.call(Some(history), Command::Unreachable(member), 4096)
            .await
            .map(|_| ())
    }

    pub async fn read_index(
        &self,
        history: GroupHistory,
        context: Vec<u8>,
    ) -> Result<(), RuntimeError> {
        let bytes = context.len();
        if bytes > 4096 {
            return Err(RuntimeError::Overloaded);
        }
        self.call(Some(history), Command::ReadIndex(context), bytes + 4096)
            .await
            .map(|_| ())
    }

    /// Track one submitted write of this node until it settles. The guard only
    /// feeds [`Self::settle_bound_ms`]; it grants no authority and proves nothing.
    pub(in crate::raft::cell_groups) fn start_settle(
        &self,
        history: GroupHistory,
        now_ms: u64,
    ) -> settle::Settling {
        self.inner.settles.start(history, now_ms)
    }

    pub(in crate::raft::cell_groups) fn settlement_forecast(
        &self,
        group: GroupHistory,
    ) -> SettlementForecast {
        SettlementForecast {
            estimates: self.inner.settles.clone(),
            group,
        }
    }

    /// Predicted settle time under group or shared node contention.
    pub(in crate::raft::cell_groups) fn settle_bound_ms(
        &self,
        history: &GroupHistory,
    ) -> Option<u64> {
        self.inner
            .settles
            .bound_ms(history, self.inner.domain.mono_ms().ok()?)
    }

    pub async fn complete_apply(
        &self,
        history: GroupHistory,
        work: CellGroupApply,
        next: PreparedGroupManifest,
    ) -> Result<(), RuntimeError> {
        let bytes = next.reserved_bytes() + 4096;
        self.call(
            Some(history),
            Command::Apply(work.ticket, Box::new(next)),
            bytes,
        )
        .await
        .map(|_| ())
    }

    pub(super) async fn watch_apply(
        &self,
        history: GroupHistory,
    ) -> Result<tokio::sync::watch::Receiver<ApplyProgress>, RuntimeError> {
        match self.call(Some(history), Command::WatchApply, 4096).await? {
            Response::ApplyProgress(progress) => Ok(progress),
            _ => Err(RuntimeError::Protocol("apply progress reply".into())),
        }
    }

    pub async fn status(&self, history: GroupHistory) -> Result<CellGroupStatus, RuntimeError> {
        match self.call(Some(history), Command::Status, 4096).await? {
            Response::Status(status) => Ok(status),
            _ => Err(RuntimeError::Protocol("status reply".into())),
        }
    }

    /// Observe a destination only after closing its local park generation and
    /// obtaining fresh quorum authority. Admitted activity may start one retained
    /// election; the observation itself grants no authority. The original caller
    /// deadline also bounds wake admission.
    pub(crate) async fn routing_status(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<CellGroupStatus, RuntimeError> {
        self.routing_observation_in(history, deadline, false, true)
            .await
            .map(|(status, _)| status)
    }

    pub(crate) async fn routing_observation(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<
        (
            CellGroupStatus,
            Option<crate::raft::leader_advice::LeaderAdvice>,
        ),
        RuntimeError,
    > {
        self.routing_observation_in(history, deadline, true, true)
            .await
    }

    /// The leader that a mutation should go to, with its advice. The group's
    /// owner answers only when it shares none, since it may then have to wake a
    /// parked group or start a retained election.
    pub(crate) async fn mutation_leader(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<
        (
            Option<u64>,
            Option<crate::raft::leader_advice::LeaderAdvice>,
        ),
        RuntimeError,
    > {
        self.admit()?;
        let shared = self
            .inner
            .log
            .cell_group(&history)
            .ok()
            .and_then(|group| group.leader_advice.current());
        if let Some(advice) = shared {
            return Ok((Some(advice.leader.get()), Some(advice)));
        }
        let (status, advice) = self.routing_observation(history, deadline).await?;
        Ok((status.leader, advice))
    }

    /// Explicitly stale advice must not wake a parked group or start a retained
    /// election.
    pub(crate) async fn query_observation(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<
        (
            CellGroupStatus,
            Option<crate::raft::leader_advice::LeaderAdvice>,
        ),
        RuntimeError,
    > {
        self.routing_observation_in(history, deadline, true, false)
            .await
    }

    async fn routing_observation_in(
        &self,
        history: GroupHistory,
        deadline: u64,
        advice: bool,
        wake: bool,
    ) -> Result<
        (
            CellGroupStatus,
            Option<crate::raft::leader_advice::LeaderAdvice>,
        ),
        RuntimeError,
    > {
        let domain = &self.inner.domain;
        if domain.mono_ms().map_err(|_| RuntimeError::Closed)? >= deadline {
            return Err(RuntimeError::DeadlineExceeded);
        }
        let timer = domain
            .sleep_until(deadline)
            .map_err(|_| RuntimeError::Closed)?;
        // Digest construction serializes the same bounded ledger as a quorum
        // membership observation. Reserve that scratch in the existing bank;
        // ordinary local status selection still needs only its small record.
        let bytes = if advice {
            super::membership_observation::MEMBERSHIP_BYTES
        } else {
            4096
        };
        let observation = async {
            let observation = match self
                .call(
                    Some(history),
                    Command::RoutingStatus {
                        advice,
                        activity: wake,
                    },
                    bytes,
                )
                .await?
            {
                Response::RoutingStatus(observation) => observation,
                _ => return Err(RuntimeError::Protocol("routing status reply".into())),
            };
            if let Some(generation) = observation.park {
                if !wake {
                    return Ok((observation.status, None));
                }
                let fresh = self.wake_park(history, generation, deadline).await?;
                if !advice {
                    return Ok((fresh.status().clone(), None));
                }
                // A pre-wake sample never supplies reusable advice. Resample
                // the same owner after the fresh wake barrier has completed.
                return match self
                    .call(
                        Some(history),
                        Command::RoutingStatus {
                            advice,
                            activity: wake,
                        },
                        bytes,
                    )
                    .await?
                {
                    Response::RoutingStatus(fresh) if fresh.park.is_none() => {
                        Ok((fresh.status, fresh.advice))
                    }
                    Response::RoutingStatus(_) => Err(RuntimeError::NotReady),
                    _ => Err(RuntimeError::Protocol("routing status reply".into())),
                };
            }
            Ok((observation.status, observation.advice))
        };
        let result = crate::asyncrt::select! {
            status = observation => status,
            _ = timer => Err(RuntimeError::DeadlineExceeded),
        };
        if domain.mono_ms().map_err(|_| RuntimeError::Closed)? >= deadline {
            return Err(RuntimeError::DeadlineExceeded);
        }
        result
    }

    /// Observe the pending child's durable fresh-term commit. The witness can
    /// record installation and never grants serving authority.
    pub async fn pending_transfer_quorum(
        &self,
        history: GroupHistory,
    ) -> Result<TransferChildQuorum, RuntimeError> {
        match self
            .call(Some(history), Command::PendingTransferQuorum, 4096)
            .await?
        {
            Response::PendingTransferQuorum(proof) => Ok(*proof),
            _ => Err(RuntimeError::Protocol("pending child quorum reply".into())),
        }
    }

    pub async fn replication_status(
        &self,
        history: GroupHistory,
    ) -> Result<crate::raft::completion::ReplicationStatus<GroupHistory>, RuntimeError> {
        match self
            .call(Some(history), Command::ReplicationStatus, 4096)
            .await?
        {
            Response::ReplicationStatus(status) => Ok(status),
            _ => Err(RuntimeError::Protocol(
                "group replication status reply".into(),
            )),
        }
    }

    pub(crate) async fn observe(
        &self,
        history: GroupHistory,
    ) -> Result<CellGroupObservation, RuntimeError> {
        match self.call(Some(history), Command::Observe, 4096).await? {
            Response::Observation(observation) => Ok(*observation),
            _ => Err(RuntimeError::Protocol("group observation reply".into())),
        }
    }

    pub(crate) async fn observe_partition(
        &self,
        history: GroupHistory,
    ) -> Result<CellGroupPartitionObservation, RuntimeError> {
        match self
            .call(Some(history), Command::ObservePartition, 12 * 1024)
            .await?
        {
            Response::PartitionObservation(observation) => Ok(*observation),
            _ => Err(RuntimeError::Protocol("partition observation reply".into())),
        }
    }

    /// The reply is charged at its largest page: `limit` maximal cell keys.
    pub(crate) async fn list_cells(
        &self,
        history: GroupHistory,
        start: u32,
        limit: u16,
    ) -> Result<super::CellGroupCellPage, RuntimeError> {
        let charge =
            4096 + usize::from(limit) * (cellule_logic::cell_group::MAX_CELL_ID_BYTES + 128);
        match self
            .call(Some(history), Command::ListCells { start, limit }, charge)
            .await?
        {
            Response::CellPage(page) => Ok(*page),
            _ => Err(RuntimeError::Protocol("cell page reply".into())),
        }
    }

    /// The deadline is absolute in this runtime's execution domain. The owner
    /// checks it after its serialized queue, before admitting the handoff.
    pub async fn transfer_leadership_before(
        &self,
        history: GroupHistory,
        transfer: crate::raft::completion::LeadershipTransfer,
        deadline: u64,
    ) -> Result<(), RuntimeError> {
        self.call(
            Some(history),
            Command::TransferLeadershipBefore(transfer, deadline),
            4096,
        )
        .await
        .map(|_| ())
    }

    pub async fn transfer_leadership(
        &self,
        history: GroupHistory,
        transfer: crate::raft::completion::LeadershipTransfer,
    ) -> Result<(), RuntimeError> {
        self.call(Some(history), Command::TransferLeadership(transfer), 4096)
            .await
            .map(|_| ())
    }

    pub(crate) async fn restart_leadership(
        &self,
        history: GroupHistory,
        check: crate::raft::completion::RestartLeadershipCheck,
    ) -> Result<(), RuntimeError> {
        self.call(
            Some(history),
            Command::RestartLeadership(Box::new(check)),
            4096,
        )
        .await
        .map(|_| ())
    }

    /// Capture the owner's exact durable applied cut on the existing worker.
    /// This performs bounded metadata work only; streaming and archive I/O run
    /// outside the worker. Concurrent persistence may transiently invalidate a
    /// cut, which the archive producer can retry after the next apply event.
    pub async fn capture_checkpoint(
        &self,
        history: GroupHistory,
        pool: &CellGroupCheckpointPool,
    ) -> Result<CellGroupCheckpoint, CellGroupCheckpointError> {
        match self
            .call(
                Some(history),
                Command::CaptureCheckpoint(pool.clone()),
                4096,
            )
            .await
            .map_err(CellGroupCheckpointError::Authority)?
        {
            Response::CheckpointSource(source) => *source,
            _ => Err(CellGroupCheckpointError::Authority(RuntimeError::Protocol(
                "checkpoint source reply".into(),
            ))),
        }
    }

    pub async fn tick(&self) -> Result<(), RuntimeError> {
        self.call(None, Command::Tick, 4096).await.map(|_| ())
    }

    /// Close admission, join submitted persistence and release runtime ownership
    /// only after a final engine fence. Cancelling this waiter does not cancel closure.
    pub async fn close(&self) -> Result<(), RuntimeError> {
        self.inner.closing.store(true, Ordering::Release);
        self.inner.stop.notify_one();
        self.wait_closed().await
    }

    pub(super) async fn wait_closed(&self) -> Result<(), RuntimeError> {
        self.inner.terminal.wait().await
    }
}
