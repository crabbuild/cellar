// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fair group turns, node-wide persistence batches and joined shutdown.

use super::{deadlines::GroupDeadlines, *};
use crate::raft::cell_groups::{
    owner::RootWork,
    root::{PreparedGroupManifest, RootBarriers},
};
use crate::raft::execution::{CellPreparedCommand, CellSubmissionOutcome};
use crate::raft::performance::{Operation, Timer};
use crate::raft::storage::{LogError, SyncReceipt};
use cellule_logic::consensus::{LogPosition, OperationId};
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt as _};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const PARK_WAKE_BATCH: usize = 32;
const GROUP_REQUEST_BATCH: usize = 32;

fn next_tick(now: u64, deadline: u64, interval: u64) -> Option<u64> {
    (now >= deadline).then(|| now.saturating_add(interval))
}

#[test]
fn delayed_turn_coalesces_ticks_without_advancing_election_time_in_a_burst() {
    assert_eq!(next_tick(99, 100, 100), None);
    assert_eq!(next_tick(100, 100, 100), Some(200));
    let due = next_tick(3520, 200, 100).unwrap();
    assert_eq!(due, 3620);
    assert_eq!(next_tick(3520, due, 100), None);
}

fn wakes_parked_peer(message: &::raft::prelude::Message, term: u64) -> bool {
    use ::raft::prelude::MessageType::*;
    message.term > term
        || matches!(
            message.get_msg_type(),
            MsgAppend
                | MsgHeartbeat
                | MsgRequestVote
                | MsgRequestPreVote
                | MsgReadIndex
                | MsgTimeoutNow
        )
}

fn wakes_parked_group(command: &Command, term: u64) -> bool {
    match command {
        Command::Step(message) | Command::AdmitStep(message) => wakes_parked_peer(message, term),
        Command::SnapshotStatus(..) | Command::Unreachable(_) => false,
        _ => true,
    }
}

/// Send a message without a hand-over. A snapshot stays with the consumer of
/// the events, which streams the checkpoint behind it.
fn sent_to_peer(peers: &PeerSenderSlot, event: &CellGroupRuntimeEvent) -> bool {
    matches!(&event.effect, Ok(CellGroupEffect::Message(message))
        if message.get_msg_type() != ::raft::prelude::MessageType::MsgSnapshot)
        && peers.get().is_some_and(|peers| peers.send(event))
}

fn append_demand(command: &Command) -> bool {
    match command {
        Command::Submit(..) | Command::Propose(_) | Command::ProposeAtTerm(..) => true,
        Command::Step(message) => {
            message.get_msg_type() == ::raft::prelude::MessageType::MsgAppend
                && !message.entries.is_empty()
        }
        _ => false,
    }
}

fn admits_during_root_settlement(command: &Command) -> bool {
    matches!(
        command,
        Command::Step(_)
            | Command::Submit(..)
            | Command::Propose(_)
            | Command::ProposeAtTerm(..)
            | Command::Execution(_)
            | Command::IndependentCell(_)
            | Command::Read(_)
            | Command::ReadIndex(_)
            | Command::Unreachable(_)
    )
}

/// The bytes a request may add to the next Ready, if it can share a Raft
/// cycle: appends and acknowledgements from peers, submissions, and the
/// authority check that precedes one.
fn cycle_bytes(command: &Command) -> Option<usize> {
    use ::raft::prelude::MessageType::*;
    match command {
        Command::Step(message) => matches!(
            message.get_msg_type(),
            MsgAppend | MsgAppendResponse | MsgHeartbeat | MsgHeartbeatResponse
        )
        .then(|| protobuf::Message::compute_size(message) as usize),
        Command::Submit(prepared, ..) => Some(prepared.bytes().len()),
        Command::IndependentCell(_) => Some(0),
        _ => None,
    }
}

// When Ready persistence stalls, a heartbeat already in the FIFO can
// race the deferred election tick. Give one peer contact at the head of
// the queue a turn first. Never skip the tick, overtake another request,
// or treat admission itself as evidence of a live leader.
fn tick_first(yielded: &mut bool, front: Option<&Command>) -> bool {
    use ::raft::prelude::MessageType::*;
    if !*yielded
        && matches!(front, Some(Command::Step(message))
        if matches!(message.get_msg_type(), MsgHeartbeat | MsgAppend | MsgHeartbeatResponse | MsgAppendResponse))
    {
        *yielded = true;
        return false;
    }
    true
}

#[test]
fn queued_contact_gets_one_turn_before_a_delayed_tick() {
    use ::raft::prelude::MessageType::*;
    for kind in [
        MsgHeartbeat,
        MsgAppend,
        MsgHeartbeatResponse,
        MsgAppendResponse,
    ] {
        let mut message = Message::default();
        message.set_msg_type(kind);
        let peer = Command::Step(message);
        let mut yielded = false;
        assert!(!tick_first(&mut yielded, Some(&peer)));
        assert!(tick_first(&mut yielded, Some(&peer)));
    }
    let mut yielded = false;
    assert!(tick_first(&mut yielded, None));
    assert!(tick_first(&mut yielded, Some(&Command::Status)));
    let mut vote = Message::default();
    vote.set_msg_type(MsgRequestVote);
    assert!(tick_first(&mut yielded, Some(&Command::Step(vote))));
    assert!(!yielded);
}

struct RootSettlement {
    settle: Timer,
    append_wait: Option<Timer>,
}

struct Group {
    owner: Box<CellGroupOwner>,
    queued: bool,
    retiring: bool,
    deferred: VecDeque<Request>,
    // Requests through the last cell read present when collection began.
    // Later arrivals cannot extend this prefix.
    read_collection_remaining: usize,
    completion: Option<Request>,
    // One covered checkpoint that waits for this owner's turn to settle.
    covered: Option<Request>,
    park_write: Option<Request>,
    // Root persistence requests and the applied index each must see durable.
    root_waiters: Vec<(u64, Request)>,
    // One lazy subscription per group, shared by its accepted proposals.
    apply_progress: Option<tokio::sync::watch::Sender<ApplyProgress>>,
    // Submitters waiting for their accepted entry to apply.
    applied: Vec<(LogPosition, AppliedNotice)>,
    // One status per current peer, retaining node-wide hint item/byte admission.
    snapshot_hints: BTreeMap<u64, (bool, Permit)>,
    inbound: Arc<Budget>,
    tick: bool,
    tick_yielded: bool,
    // Active read retries share one heartbeat per physical group/interval.
    read_heartbeat_at: u64,
    wake_due: bool,
    write: Option<Box<CellGroupPersist>>,
    write_bytes: usize,
    root_settlement: Option<RootSettlement>,
    pending: Option<Result<CellGroupEffect, RuntimeError>>,
    settled: Option<CellGroupEffect>,
    failed: Option<RuntimeError>,
    usage: (usize, usize, usize),
}

impl Group {
    fn push_deferred(&mut self, request: Request, log: &ReplicaLog) {
        if matches!(
            request.command,
            Command::IndependentCell(_) | Command::Submit(..)
        ) && self.owner.replication_admitted()
        {
            tracing::trace!(target: "cellule::raft::pipeline",
                submit = matches!(request.command, Command::Submit(..)),
                queued = self.deferred.len(), eligible = self.owner.pipeline_ready(0),
                "producer queued during append");
        }
        self.deferred.push_back(request);
        self.observe_settlement_wait(log);
    }

    fn can_admit_front(&self) -> bool {
        self.deferred.front().is_some_and(|request| {
            !self.owner.settlement_blocks_requests()
                || admits_during_root_settlement(&request.command)
        })
    }

    fn observe_settlement_wait(&mut self, log: &ReplicaLog) {
        if self.root_settlement.is_none() || self.can_admit_front() {
            return;
        }
        if let Some(settlement) = self.root_settlement.as_mut() {
            if settlement.append_wait.is_none()
                && self
                    .deferred
                    .iter()
                    .any(|request| append_demand(&request.command))
            {
                settlement.append_wait =
                    Some(log.performance().timer(Operation::CellRootSettleAppendWait));
            }
        }
    }

    fn pop_deferred(&mut self) -> Option<Request> {
        self.take_deferred(0)
    }

    fn take_deferred(&mut self, index: usize) -> Option<Request> {
        let request = self.deferred.remove(index)?;
        if index < self.read_collection_remaining {
            self.read_collection_remaining -= 1;
        }
        Some(request)
    }

    fn collect_queued_reads(&mut self) {
        self.read_collection_remaining = self
            .deferred
            .iter()
            .rposition(|request| {
                matches!(&request.command, Command::Read(read) if read.kind.cell_linearizable())
            })
            .map_or(0, |position| position + 1);
    }

    fn submit_queued(
        &mut self,
        prepared: CellPreparedCommand,
        notice: Option<AppliedNotice>,
    ) -> Result<Response, RuntimeError> {
        let result = self.owner.submit(prepared).map(Response::Submission);
        if !matches!(
            &result,
            Ok(Response::Submission(CellSubmissionOutcome::Accepted(_)))
        ) {
            return result;
        }
        self.await_applied(&result, notice);
        // Collect only the already admitted adjacent prefix, within the same
        // item/byte envelope as reads. Do not wait for arrivals or cross a read,
        // peer step or control request. Every producer still enters the owner
        // independently, retaining its identity, capacity and refusal checks.
        for _ in 1..GROUP_REQUEST_BATCH {
            if !self.deferred.front().is_some_and(|request| {
                matches!(&request.command, Command::Submit(prepared, ..)
                        if self.owner.can_batch_input(prepared.bytes().len()))
            }) {
                break;
            }
            let Request {
                command: Command::Submit(prepared, retained, notice),
                reply,
                _permit,
                inbound,
                ..
            } = self.pop_deferred().expect("queued submission")
            else {
                unreachable!("checked queued submission");
            };
            let submitted = self.owner.submit(prepared).map(Response::Submission);
            let accepted = matches!(
                &submitted,
                Ok(Response::Submission(CellSubmissionOutcome::Accepted(_)))
            );
            self.await_applied(&submitted, notice);
            drop(retained);
            drop(_permit);
            drop(inbound);
            let _ = reply.send(submitted);
            if !accepted {
                break;
            }
        }
        result
    }

    fn higher_term_queued(&self, term: u64) -> bool {
        self.deferred.iter().any(|request| {
            matches!(
                &request.command,
                Command::Step(peer) | Command::Checkpoint(peer, _) if peer.term > term
            )
        })
    }

    // Responses to a staged append may arrive between two persistence
    // tickets. Recheck them once on admission with the same fences as live
    // traffic. No other deferred command may run on this path.
    fn resume_append_responses(&mut self) {
        let Ok(progress) = self.owner.apply_progress() else {
            return;
        };
        if self.higher_term_queued(progress.term.get()) {
            return;
        }
        let mut index = 0;
        while let Some(request) = self.deferred.get(index) {
            if !matches!(&request.command, Command::Step(peer)
                if self.owner.can_step_append_response(peer))
            {
                index += 1;
                continue;
            }
            let request = self.take_deferred(index).expect("queued response");
            self.step_response(request);
            if self.failed.is_some() {
                break;
            }
        }
    }

    fn step_response(&mut self, mut request: Request) {
        let (Command::AdmitStep(message) | Command::Step(message)) = &mut request.command else {
            unreachable!("checked append response")
        };
        if let Err(error) = self.owner.validate_message(message) {
            reply(request, Err(error));
            return;
        }
        let result = self.owner.step_append_response(std::mem::take(message));
        if let Err(error) = &result {
            self.fail(error.clone());
        }
        reply(request, result.map(|()| Response::Unit));
    }

    /// Keep FIFO order among requests. A previous append can leave redundant
    /// responses in front of the next producer. Leave those responses queued
    /// without passing any read, control request or higher-term evidence.
    fn pipeline_request(&self) -> Option<usize> {
        use crate::application::consensus::group_protocol::CellGroupEntry;
        use ::raft::prelude::MessageType::{MsgAppendResponse, MsgHeartbeatResponse};
        if self.retiring
            || self.pending.is_some()
            || self.settled.is_some()
            || self.covered.is_some()
            || self.park_write.is_some()
            || !self.owner.replication_admitted()
        {
            return None;
        }
        let index = self.deferred.iter().position(|request| {
            !matches!(
                &request.command,
                Command::Step(peer) if !peer.reject &&
                    matches!(peer.get_msg_type(), MsgAppendResponse | MsgHeartbeatResponse)
            )
        })?;
        let bytes = match &self.deferred[index].command {
            Command::IndependentCell(_) => 0,
            Command::Submit(prepared, ..) if CellGroupEntry::is_mutation(prepared.bytes()) => {
                prepared.bytes().len()
            }
            _ => return None,
        };
        let term = self.owner.apply_progress().ok()?.term.get();
        if self.higher_term_queued(term) {
            return None;
        }
        self.owner.pipeline_ready(bytes).then_some(index)
    }

    /// Keep an accepted submission's notice until its entry applies.
    fn await_applied(
        &mut self,
        submitted: &Result<Response, RuntimeError>,
        notice: Option<AppliedNotice>,
    ) {
        if let (Ok(Response::Submission(CellSubmissionOutcome::Accepted(accepted))), Some(notice)) =
            (submitted, notice)
        {
            self.applied.push((accepted.position, notice));
        }
    }

    /// Answer each submitter whose entry applied, and drop each one this group
    /// can no longer answer, so that it asks for itself.
    fn answer_applied(&mut self) {
        let parked = self.owner.park_fenced() || self.park_write.is_some();
        let mut index = 0;
        while index < self.applied.len() {
            let (position, notice) = &self.applied[index];
            let authority = if parked || notice.then.is_closed() {
                Err(RuntimeError::StaleCompletion)
            } else {
                self.owner.applied_authority(*position, &notice.cell)
            };
            if matches!(authority, Ok(None)) {
                index += 1;
                continue;
            }
            let (_, notice) = self.applied.swap_remove(index);
            if let Ok(Some(authority)) = authority {
                notice.then.applied(authority);
            }
        }
    }

    fn wake(&mut self, history: GroupHistory, order: &mut VecDeque<GroupHistory>) {
        if !self.queued
            && (!self.owner.waiting()
                || self.failed.is_some()
                || self.owner.replication_pending()
                || self.pipeline_request().is_some()
                || (self.completion.is_some() && self.owner.replicated_apply())
                || (self.pending.is_some() || self.settled.is_some())
                    && self.owner.replication_admitted())
        {
            self.queued = true;
            order.push_back(history);
        }
    }

    fn usage(&self) -> (usize, usize, usize) {
        let (ready, apply, reads) = self.owner.usage();
        let pending = self
            .pending
            .as_ref()
            .map_or(0, |e| e.as_ref().map_or(4096, CellGroupEffect::bytes));
        (
            ready
                .saturating_add(pending)
                .saturating_add(self.write_bytes)
                .saturating_add(self.settled.as_ref().map_or(0, CellGroupEffect::bytes)),
            apply,
            reads,
        )
    }

    fn fail(&mut self, error: RuntimeError) {
        self.owner.revoke_execution();
        self.apply_progress = None;
        self.applied.clear();
        self.failed = Some(error.clone());
        self.pending = Some(Err(error.clone()));
        self.settled = None;
        self.write = None;
        self.write_bytes = 0;
        self.root_settlement = None;
        self.tick = false;
        self.wake_due = false;
        self.snapshot_hints.clear();
        self.read_collection_remaining = 0;
        for request in self.deferred.drain(..) {
            reply(request, Err(error.clone()));
        }
        if let Some(request) = self.park_write.take() {
            reply(request, Err(error.clone()));
        }
        for (_, request) in self.root_waiters.drain(..) {
            reply(request, Err(error.clone()));
        }
        for request in [self.completion.take(), self.covered.take()]
            .into_iter()
            .flatten()
        {
            reply(request, Err(error.clone()));
        }
    }

    /// Publish a waiting covered cut between two owner turns. The controller
    /// holds a successor apply back while it owns the cut, so an outstanding
    /// ticket refuses instead of waiting.
    fn publish_covered(&mut self) -> bool {
        let Some(request) = self.covered.take() else {
            return false;
        };
        let Command::PublishCoveredCheckpoint(checkpoint) = &request.command else {
            unreachable!("only covered checkpoints wait here");
        };
        let result = if self.owner.park_fenced()
            || self.park_write.is_some()
            || !checkpoint.is_prefix()
                && self.owner.durable_manifest().marker() != checkpoint.marker()
        {
            Err(RuntimeError::StaleCompletion)
        } else if self.owner.apply_outstanding() || self.owner.settlement_blocks_requests() {
            Err(RuntimeError::NotReady)
        } else if self.owner.idle() && self.pending.is_none() && self.write.is_none() {
            self.owner.publish_checkpoint(checkpoint.clone())
        } else {
            self.covered = Some(request);
            return false;
        };
        reply(request, result.map(|()| Response::Unit));
        true
    }

    fn answer_root_waiters(&mut self) -> Result<(), RuntimeError> {
        if self.root_waiters.is_empty() {
            return Ok(());
        }
        let durable = self.owner.durable_index()?;
        let (done, waiting) = std::mem::take(&mut self.root_waiters)
            .into_iter()
            .partition(|(index, _)| *index <= durable);
        self.root_waiters = waiting;
        for (_, request) in done {
            reply(request, Ok(Response::Unit));
        }
        Ok(())
    }
}

fn reply(request: Request, result: Result<Response, RuntimeError>) {
    let Request {
        reply,
        command,
        _permit,
        inbound,
        ..
    } = request;
    drop(command);
    drop(_permit);
    drop(inbound);
    let _ = reply.send(result);
}

struct Job {
    history: GroupHistory,
    work: Box<CellGroupPersist>,
    bytes: usize,
}

type Batch = (
    Vec<Job>,
    OperationId,
    Result<SyncReceipt<GroupHistory>, LogError>,
);

#[derive(Clone, Copy)]
enum SettleKind {
    QueuedWrite,
    AppliedRoot,
}

/// An applied root returns with its files written and synced.
type SettlementOutcome = (
    GroupHistory,
    SettleKind,
    Result<Option<Box<PreparedGroupManifest>>, RuntimeError>,
);

/// Write an in-memory root's files on the domain's blocking owner. The result
/// still owes their syncs.
async fn write_root(
    domain: crate::asyncrt::DomainToken,
    performance: Arc<crate::raft::performance::Registry>,
    lane: Arc<tokio::sync::Semaphore>,
    work: RootWork,
) -> Result<PreparedGroupManifest, RuntimeError> {
    let RootWork {
        root,
        applier: Some(applier),
    } = work
    else {
        return Ok(work.root);
    };
    let timer = performance.timer(Operation::CellRootWrite);
    let slot = lane
        .acquire_owned()
        .await
        .map_err(|_| RuntimeError::Closed)?;
    let task = domain
        .blocking(move || {
            let _slot = slot;
            applier.write(root)
        })
        .map_err(|_| RuntimeError::Closed)?;
    let result = task
        .await
        .map_err(|error| RuntimeError::Invalid(format!("applied root write: {error:?}")))?
        .map_err(|error| RuntimeError::Invalid(format!("applied root write: {error}")));
    timer.finish(result.is_ok());
    result
}

/// Runs the syncs that a root's deferred files still owe.
struct Settler {
    performance: Arc<crate::raft::performance::Registry>,
    domain: crate::asyncrt::DomainToken,
    images: Arc<tokio::sync::Semaphore>,
    pages: Arc<tokio::sync::Semaphore>,
}

impl Settler {
    async fn settle(&self, mut barriers: RootBarriers) -> Result<(), RuntimeError> {
        // Split before admission. A slow image turn must not reserve a
        // page lane or prevent a log-only group from driving its Ready.
        match barriers.split_pending_pages() {
            // Join both owners on every outcome, including shutdown.
            Some(pages) => {
                let (image, page) =
                    futures_util::future::join(self.run(barriers), self.run(pages)).await;
                image.and(page)
            }
            None => self.run(barriers).await,
        }
    }

    async fn run(&self, part: RootBarriers) -> Result<(), RuntimeError> {
        if part.settled() {
            return Ok(());
        }
        let (lane, operation) = if part.pages_pending() {
            (&self.pages, Operation::CellRootPageSync)
        } else {
            (&self.images, Operation::CellRootImageSync)
        };
        // Measure from admission through joined completion. A generation
        // covered while queued still paid the wait.
        let timer = self.performance.timer(operation);
        let slot = lane
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| RuntimeError::Closed)?;
        // Another owner may have covered our generation while we waited. Only
        // the published frontier can discharge the debt.
        if part.settled() {
            timer.finish(true);
            return Ok(());
        }
        let performance = self.performance.clone();
        let task = self
            .domain
            .blocking(move || {
                let _slot = slot;
                part.settle_observed(Some(&performance))
            })
            .map_err(|_| RuntimeError::Closed)?;
        let result = task
            .await
            .map_err(|error| RuntimeError::Invalid(format!("deferred apply sync: {error:?}")))?
            .map_err(|error| RuntimeError::Invalid(format!("deferred apply sync: {error}")));
        timer.finish(result.is_ok());
        result
    }
}

pub(super) struct Worker {
    log: ReplicaLog,
    options: RaftRuntimeOptions,
    domain: crate::asyncrt::DomainToken,
    groups: BTreeMap<GroupHistory, Group>,
    ticking: BTreeSet<GroupHistory>,
    /// Wall time when a parked group's next effect is due.
    park_deadlines: GroupDeadlines,
    /// Monotonic time when a group must announce its last commit.
    commit_deadlines: GroupDeadlines,
    // Every physical roster insertion changes the scan token. Future detach
    // paths must also advance it, so an ABA roster cannot validate a sample.
    roster_revision: u64,
    order: VecDeque<GroupHistory>,
    writes: VecDeque<GroupHistory>,
    peers: PeerSenderSlot,
    events: mpsc::Sender<CellGroupRuntimeEvent>,
    outbox: VecDeque<CellGroupRuntimeEvent>,
    output: Arc<Budget>,
    proposals: Arc<Budget>,
    inflight: Option<BoxFuture<'static, Batch>>,
    inflight_bytes: usize,
    // Deferred apply syncs run outside the shared log batch. A standalone
    // applied root can settle without owning its group's log write slot.
    settles: FuturesUnordered<BoxFuture<'static, SettlementOutcome>>,
    settling: BTreeSet<GroupHistory>,
    // Image syncs share four extent owners. Page stores are per group,
    // so allow more independent packs to make progress. Each store still
    // serializes its generations. Excess work waits off the blocking pool.
    image_helpers: Arc<tokio::sync::Semaphore>,
    page_helpers: Arc<tokio::sync::Semaphore>,
    // Writing an in-memory root is CPU and disk work that no caller waits
    // for. One group at a time leaves the cores to commits.
    root_writer: Arc<tokio::sync::Semaphore>,
    replication_admissions: Vec<GroupHistory>,
    sequence: u64,
    retry_at: u64,
    ready: usize,
    apply: usize,
    reads: usize,
    cell_reads: reads::Reads,
}

impl Worker {
    pub(super) fn new(
        log: ReplicaLog,
        options: RaftRuntimeOptions,
        domain: crate::asyncrt::DomainToken,
        events: mpsc::Sender<CellGroupRuntimeEvent>,
        peers: PeerSenderSlot,
    ) -> Self {
        let performance = log.performance();
        Self {
            log,
            output: Budget::new(options.max_event_bytes, options.max_events),
            proposals: Budget::new(options.max_request_bytes, options.max_requests),
            cell_reads: reads::Reads::new(&options, performance),
            options,
            domain,
            groups: BTreeMap::new(),
            ticking: BTreeSet::new(),
            park_deadlines: GroupDeadlines::default(),
            commit_deadlines: GroupDeadlines::default(),
            roster_revision: 0,
            order: VecDeque::new(),
            writes: VecDeque::new(),
            peers,
            events,
            outbox: VecDeque::new(),
            inflight: None,
            inflight_bytes: 0,
            settles: FuturesUnordered::new(),
            settling: BTreeSet::new(),
            image_helpers: Arc::new(tokio::sync::Semaphore::new(4)),
            page_helpers: Arc::new(tokio::sync::Semaphore::new(16)),
            root_writer: Arc::new(tokio::sync::Semaphore::new(1)),
            replication_admissions: Vec::new(),
            sequence: 0,
            retry_at: 0,
            ready: 0,
            apply: 0,
            reads: 0,
        }
    }

    fn refresh(&mut self, history: GroupHistory) {
        let group = self
            .groups
            .get_mut(&history)
            .expect("scheduled group exists");
        if group.failed.is_some() {
            self.ticking.remove(&history);
            self.park_deadlines.remove(&history);
            self.commit_deadlines.remove(&history);
        } else {
            if let Some(due) = group.owner.commit_news_due() {
                // A deadline stays when a later write has announced the commit.
                self.commit_deadlines.set(history, Some(due));
            }
            // A retiring group refuses new work, including to route it.
            if !group.retiring {
                group.owner.share_state();
            }
        }
        if let Some(tx) = &group.apply_progress {
            match group.owner.apply_progress() {
                Ok(next) if !tx.is_closed() => next.publish(tx),
                _ => group.apply_progress = None,
            }
        }
        if !group.applied.is_empty() {
            group.answer_applied();
        }
        let usage = group.usage();
        self.ready = self.ready - group.usage.0 + usage.0;
        self.apply = self.apply - group.usage.1 + usage.1;
        self.reads = self.reads - group.usage.2 + usage.2;
        group.usage = usage;
    }

    fn leadership_batch(
        &self,
        after: Option<GroupHistory>,
    ) -> Result<LeadershipBatch, RuntimeError> {
        leadership::capture(&self.groups, self.roster_revision, after, |group| {
            if let Some(error) = &group.failed {
                return Err(error.clone());
            }
            group.owner.local_leader()
        })
    }

    fn dispatch(&mut self, mut request: Request) {
        if matches!(request.command, Command::Tick) {
            if self.options.lease_reads {
                // A lease bounds elections by the scheduled tick interval.
                reply(
                    request,
                    Err(RuntimeError::Invalid(
                        "lease reads use the runtime's own clock".into(),
                    )),
                );
                return;
            }
            self.tick();
            reply(request, Ok(Response::Unit));
            return;
        }
        if let Command::LeadershipBatch(after) = &request.command {
            let result = self.leadership_batch(*after).map(Response::LeadershipBatch);
            reply(request, result);
            return;
        }
        let Some(history) = request.group else {
            reply(request, Err(RuntimeError::NotFound));
            return;
        };
        if matches!(request.command, Command::Attach(_)) {
            if self.groups.contains_key(&history) {
                reply(request, Err(RuntimeError::AlreadyAttached));
                return;
            }
            if self.groups.len() >= self.options.max_groups {
                reply(request, Err(RuntimeError::Overloaded));
                return;
            }
            let Some(revision) = self.roster_revision.checked_add(1) else {
                reply(
                    request,
                    Err(RuntimeError::Invalid(
                        "runtime roster revision overflow".into(),
                    )),
                );
                return;
            };
            let Request {
                command: Command::Attach(mut owner),
                reply: answer,
                _permit,
                ..
            } = request
            else {
                unreachable!()
            };
            // attach constructs a fresh follower; it has no accepted proposals.
            // All owners retain acceptance against the same node-wide budget.
            owner.proposal_budget = self.proposals.clone();
            let mut group = Group {
                owner,
                queued: false,
                retiring: false,
                deferred: VecDeque::new(),
                read_collection_remaining: 0,
                completion: None,
                covered: None,
                park_write: None,
                root_waiters: Vec::new(),
                apply_progress: None,
                applied: Vec::new(),
                snapshot_hints: BTreeMap::new(),
                inbound: Budget::new(
                    (self.options.max_request_bytes / 4).max(self.options.max_message_bytes + 4096),
                    (self.options.max_requests / 8).clamp(1, GROUP_REQUEST_BATCH),
                ),
                tick: false,
                tick_yielded: false,
                read_heartbeat_at: 0,
                wake_due: false,
                write: None,
                write_bytes: 0,
                root_settlement: None,
                pending: None,
                settled: None,
                failed: None,
                usage: (0, 0, 0),
            };
            group.wake(history, &mut self.order);
            self.groups.insert(history, group);
            self.ticking.insert(history);
            self.roster_revision = revision;
            self.refresh(history);
            drop(_permit);
            let _ = answer.send(Ok(Response::Unit));
            return;
        }
        if let Command::QuiesceRetired(source) = &request.command {
            let result = source.check(&self.log).and_then(|()| self.retire(history));
            reply(request, result.map(|()| Response::Unit));
            return;
        }
        let Some(group) = self.groups.get_mut(&history) else {
            reply(request, Err(RuntimeError::NotFound));
            return;
        };
        if matches!(request.command, Command::Quarantine) {
            if group.failed.is_none() {
                group.fail(RuntimeError::GroupQuarantined);
                group.wake(history, &mut self.order);
            }
            reply(request, Ok(Response::Unit));
            self.refresh(history);
            return;
        }
        if let Some(error) = &group.failed {
            reply(request, Err(error.clone()));
            return;
        }
        if matches!(request.command, Command::PersistRoot) {
            match group.owner.persist_root() {
                Ok(Some(index)) => {
                    group.root_waiters.push((index, request));
                    group.wake(history, &mut self.order);
                }
                result => reply(request, result.map(|_| Response::Unit)),
            }
            return;
        }
        if group.retiring
            && !matches!(
                request.command,
                Command::Apply(..)
                    | Command::CheckpointBeforeApply(..)
                    | Command::Status
                    | Command::Observe
            )
        {
            reply(request, Err(RuntimeError::NotReady));
            return;
        }
        // Prepare is a park-only operation. A retry may race certificate
        // delivery and must never enter the deferred work that wakes a voter.
        if matches!(request.command, Command::PreparePark(_))
            && (group.owner.is_parked() || group.park_write.is_some())
        {
            reply(request, Err(RuntimeError::NotReady));
            return;
        }
        let wake = match &request.command {
            Command::FencePark { generation, .. } => reads::MembershipRead::Wake(*generation),
            Command::Read(read) => read.kind.membership_mode(),
            _ => reads::MembershipRead::Ordinary,
        };
        let check = match wake {
            reads::MembershipRead::Wake(generation) => group.owner.check_park_wake(generation),
            reads::MembershipRead::ParkAdmission
                if group.owner.is_parked() || group.park_write.is_some() =>
            {
                Err(RuntimeError::NotReady)
            }
            _ => Ok(()),
        };
        if let Err(error) = check {
            reply(request, Err(error));
            return;
        }
        if let Command::CertifyPark(certificate) = &request.command {
            if group.owner.is_parked() {
                let selected = group
                    .owner
                    .finish_park_certificate(certificate)
                    .map(Response::ParkCertified);
                reply(request, selected);
                return;
            }
        }
        if matches!(
            &request.command,
            Command::AcknowledgePark { .. } | Command::CertifyPark(_) | Command::EnterPark(_)
        ) {
            // A metadata write can share the physical batch, but must never
            // overtake an already admitted Raft turn or application completion.
            if group.tick
                || !group.deferred.is_empty()
                || group.completion.is_some()
                || group.covered.is_some()
                || !group.snapshot_hints.is_empty()
                || group.pending.is_some()
                || group.settled.is_some()
                || group.write.is_some()
                || group.owner.has_root_settlement()
                || self.cell_reads.busy(history)
            {
                reply(request, Err(RuntimeError::NotReady));
                return;
            }
            let preparation = match &request.command {
                Command::AcknowledgePark { leader, cut } => {
                    group.owner.begin_park_acknowledgement(*leader, cut)
                }
                Command::CertifyPark(certificate) => {
                    group.owner.begin_park_certificate(certificate)
                }
                Command::EnterPark(certificate) => group.owner.begin_park(certificate),
                _ => Err(RuntimeError::Protocol("park write queue".into())),
            };
            match preparation {
                Ok((work, bytes)) => {
                    group.write = Some(work);
                    group.write_bytes = bytes;
                    group.park_write = Some(request);
                    self.writes.push_back(history);
                    self.refresh(history);
                }
                Err(error) => reply(request, Err(error)),
            }
            return;
        }
        if matches!(request.command, Command::WatchApply) {
            // Subscribe and sample on the same owner turn. No apply can fall
            // between the status check and registering a new waiter.
            let result = group.owner.apply_progress().map(|current| {
                let tx = group
                    .apply_progress
                    .get_or_insert_with(|| tokio::sync::watch::Sender::new(current));
                current.publish(tx);
                Response::ApplyProgress(tx.subscribe())
            });
            reply(request, result);
            return;
        }
        if matches!(request.command, Command::Status) {
            reply(request, group.owner.status().map(Response::Status));
            return;
        }
        if !group.owner.park_fenced() && group.park_write.is_none() {
            // These proofs select only the current applied root and recheck
            // its term, membership and exact leaf. They neither grant private
            // execution nor initialize a cell, so unrelated Ready persistence
            // need not delay them. Keep park/wake requests on their existing
            // ordered path; node request admission still bounds every reply.
            let observation = match &request.command {
                Command::Reconciliation(cell) => Some(
                    group
                        .owner
                        .reconciliation_authority(cell)
                        .map(|authority| Response::Reconciliation(Box::new(authority))),
                ),
                Command::EnrollmentState(cell) => Some(
                    group
                        .owner
                        .enrollment_state(cell.clone())
                        .map(|state| Response::EnrollmentState(Box::new(state))),
                ),
                _ => None,
            };
            if let Some(observation) = observation {
                reply(request, observation);
                return;
            }
        }
        if let Command::RoutingStatus { advice, activity } = request.command {
            let observation = group.owner.routing_status(advice).and_then(|observation| {
                // An authenticated mutation probe reaches this before its
                // controller can admit execution. Start only ordinary Ready
                // election work; the returned status still grants no authority.
                // Explicitly stale advice and parked groups never spend it.
                if activity && observation.park.is_none() && group.owner.begin_startup_election()? {
                    group.wake(history, &mut self.order);
                }
                Ok(Response::RoutingStatus(observation))
            });
            reply(request, observation);
            return;
        }
        if matches!(request.command, Command::PendingTransferQuorum) {
            let proof = group.owner.pending_transfer_quorum();
            if matches!(proof, Err(RuntimeError::NotReady)) {
                group.wake(history, &mut self.order);
            }
            reply(
                request,
                proof.map(|proof| Response::PendingTransferQuorum(Box::new(proof))),
            );
            return;
        }
        if matches!(request.command, Command::Observe) {
            let queued_linearizable_reads = group
                .deferred
                .iter()
                .filter(|request| {
                    matches!(&request.command, Command::Read(read) if read.kind.cell_linearizable())
                })
                .count();
            reply(
                request,
                group
                    .owner
                    .observe(queued_linearizable_reads)
                    .map(|value| Response::Observation(Box::new(value))),
            );
            return;
        }
        if matches!(request.command, Command::ObservePartition) {
            reply(
                request,
                group
                    .owner
                    .observe_partition()
                    .map(|value| Response::PartitionObservation(Box::new(value))),
            );
            return;
        }
        if let Command::ListCells { start, limit } = request.command {
            // These fast paths bypass the ordinary queue. A refused durable
            // consumer can arm a flush even when the group has no Ready work
            // and the embedding drives ticks manually.
            let page = group.owner.list_cells(start, limit);
            if matches!(page, Err(RuntimeError::NotReady)) {
                group.wake(history, &mut self.order);
            }
            reply(
                request,
                page.map(|value| Response::CellPage(Box::new(value))),
            );
            return;
        }
        if matches!(request.command, Command::ReplicationStatus) {
            reply(
                request,
                group
                    .owner
                    .replication_status()
                    .map(Response::ReplicationStatus),
            );
            return;
        }
        if let Command::CaptureCheckpoint(pool) = &request.command {
            let source = group.owner.capture_checkpoint(pool);
            if matches!(source, Err(CellGroupCheckpointError::NotReady)) {
                group.wake(history, &mut self.order);
            }
            reply(request, Ok(Response::CheckpointSource(Box::new(source))));
            return;
        }
        if matches!(request.command, Command::WrittenRoot) {
            let root = group.owner.durable_manifest().clone();
            reply(request, Ok(Response::WrittenRoot(Box::new(root))));
            return;
        }
        if matches!(request.command, Command::PublishCoveredCheckpoint(_)) {
            // Do not enter the ordinary deferred queue and wake a parked
            // replica or wait behind an apply whose ticket is at the controller.
            if group.covered.is_some() {
                reply(request, Err(RuntimeError::Overloaded));
                return;
            }
            group.covered = Some(request);
            group.publish_covered();
            group.wake(history, &mut self.order);
            return;
        }
        if let Some(term) = group.owner.parked_term() {
            match &request.command {
                Command::Step(message) | Command::AdmitStep(message)
                    if !wakes_parked_peer(message, term) =>
                {
                    // A delayed reply to the last active term carries no new
                    // protocol work. It must not undo completed parking.
                    let result = group
                        .owner
                        .validate_message(message)
                        .map(|()| Response::Unit);
                    reply(request, result);
                    return;
                }
                Command::SnapshotStatus(..) | Command::Unreachable(_) => {
                    reply(request, Ok(Response::Unit));
                    return;
                }
                _ => (),
            }
        }
        if let Command::SnapshotStatus(member, delivered) = request.command {
            if let Err(error) = group.owner.validate_snapshot_member(member) {
                reply(request, Err(error));
                return;
            }
            let Request {
                reply: answer,
                _permit,
                ..
            } = request;
            group.snapshot_hints.insert(member, (delivered, _permit));
            group.wake(history, &mut self.order);
            let _ = answer.send(Ok(Response::Unit));
            return;
        }
        // Resolve same-term replication while the leader's own append waits
        // for disk. Keep every other protocol change on the ordered path.
        if let Command::AdmitStep(message) | Command::Step(message) = &request.command {
            if group.owner.can_step_append_response(message)
                && !group.higher_term_queued(message.term)
            {
                group.step_response(request);
                group.wake(history, &mut self.order);
                self.refresh(history);
                return;
            }
        }
        let admission_only = match &request.command {
            Command::AdmitStep(message) => {
                if let Err(error) = group.owner.validate_message(message) {
                    reply(request, Err(error));
                    return;
                }
                true
            }
            Command::Unreachable(_) => true,
            _ => false,
        };
        if admission_only {
            let Some(inbound) = group.inbound.acquire(request.bytes) else {
                reply(request, Err(RuntimeError::Overloaded));
                return;
            };
            let Request {
                command,
                reply: answer,
                bytes,
                _permit,
                ..
            } = request;
            let command = match command {
                Command::AdmitStep(message) => Command::Step(message),
                hint => hint,
            };
            let (reply, _) = oneshot::channel();
            group.push_deferred(
                Request {
                    group: Some(history),
                    command,
                    reply,
                    bytes,
                    _permit,
                    inbound: Some(inbound),
                },
                &self.log,
            );
            group.wake(history, &mut self.order);
            let _ = answer.send(Ok(Response::Unit));
            return;
        }
        if matches!(
            request.command,
            Command::Apply(..) | Command::CheckpointBeforeApply(..)
        ) {
            if group.owner.is_parked() {
                reply(request, Err(RuntimeError::StaleCompletion));
                return;
            }
            if group.completion.is_some() {
                reply(request, Err(RuntimeError::Overloaded));
                return;
            }
            group.completion = Some(request);
        } else {
            let Some(permit) = group.inbound.acquire(request.bytes) else {
                reply(request, Err(RuntimeError::Overloaded));
                return;
            };
            request.inbound = Some(permit);
            // AtLeast reads need only a verified applied version. Register
            // them with the bounded read owner without waiting for unrelated
            // Ready I/O. Selection still checks the exact version, history,
            // application fences and deadline on every turn. Keep ordered
            // work, park transitions and quorum reads on their normal path.
            if group.deferred.is_empty()
                && group.park_write.is_none()
                && !group.owner.park_fenced()
                && matches!(&request.command, Command::Read(read)
                    if matches!(&read.kind, reads::ReadKind::Cell(_, CellReadConsistency::AtLeast(_))))
            {
                let now = match self.domain.mono_ms() {
                    Ok(now) => now,
                    Err(_) => {
                        reply(request, Err(RuntimeError::Closed));
                        return;
                    }
                };
                if let Command::Read(read) = request.command {
                    self.cell_reads
                        .start(history, &mut group.owner, *read, request.reply, now);
                    return;
                }
            }
            group.push_deferred(request, &self.log);
        }
        group.wake(history, &mut self.order);
    }

    fn retire(&mut self, history: GroupHistory) -> Result<(), RuntimeError> {
        let Some(group) = self.groups.get_mut(&history) else {
            return Ok(());
        };
        if let Some(error) = &group.failed {
            return Err(error.clone());
        }
        group.retiring = true;
        group.apply_progress = None;
        group.owner.revoke_execution();
        group.tick = false;
        group.wake_due = false;
        group.snapshot_hints.clear();
        self.ticking.remove(&history);
        self.park_deadlines.remove(&history);
        self.commit_deadlines.remove(&history);
        if let Some(request) = group.covered.take() {
            reply(request, Err(RuntimeError::NotReady));
        }
        while let Some(request) = group.pop_deferred() {
            reply(request, Err(RuntimeError::NotReady));
        }
        // Retirement removed the group from the tick set. Request the flush
        // here so a retry can observe a durable root. Propagate owner failures
        // instead of retrying a flush that could never be scheduled.
        group.owner.persist_root()?;
        if group.write.is_some()
            || group.pending.is_some()
            || group.settled.is_some()
            || group.completion.is_some()
            || group.park_write.is_some()
            || self.cell_reads.busy(history)
            || !group.owner.retirement_idle()
        {
            group.wake(history, &mut self.order);
            return Err(RuntimeError::NotReady);
        }
        let revision = self
            .roster_revision
            .checked_add(1)
            .ok_or(RuntimeError::Overloaded)?;
        let group = self.groups.remove(&history).ok_or(RuntimeError::NotFound)?;
        self.ready -= group.usage.0;
        self.apply -= group.usage.1;
        self.reads -= group.usage.2;
        self.order.retain(|queued| *queued != history);
        self.writes.retain(|queued| *queued != history);
        self.outbox.retain(|event| event.group != history);
        self.roster_revision = revision;
        drop(group);
        Ok(())
    }

    fn tick(&mut self) {
        use crate::raft::performance::Counter;
        let performance = self.log.performance();
        performance.increment(Counter::CellGroupTickRounds, 1);
        for history in &self.ticking {
            if let Some(group) = self.groups.get_mut(history) {
                performance.increment(Counter::CellGroupTicksRequested, 1);
                if group.tick {
                    performance.increment(Counter::CellGroupTicksCoalesced, 1);
                } else {
                    group.tick_yielded = false;
                }
                group.tick = true;
                group.wake(*history, &mut self.order);
            }
        }
    }

    fn schedule_park_wakes(&mut self) -> Result<Option<u64>, RuntimeError> {
        if self.park_deadlines.next().is_none() {
            return Ok(None);
        }
        let now = self.domain.mono_ms().map_err(|_| RuntimeError::Closed)?;
        let wall = crate::asyncrt::wall_ms().max(0) as u64;
        for _ in 0..PARK_WAKE_BATCH {
            let Some(history) = self.park_deadlines.pop_due(wall) else {
                break;
            };
            if let Some(group) = self.groups.get_mut(&history) {
                if group.failed.is_none() && group.owner.is_parked() {
                    group.wake_due = true;
                    group.wake(history, &mut self.order);
                }
            }
        }
        // Convert the next wall deadline at each scheduler turn. The periodic
        // monotonic timer also resamples the wall clock after a clock change.
        Ok(self
            .park_deadlines
            .next()
            .map(|deadline| now.saturating_add(deadline.saturating_sub(wall))))
    }

    /// Announce each commit that no later write has announced in time.
    fn announce_commits(&mut self) -> Result<(), RuntimeError> {
        if self.commit_deadlines.next().is_none() {
            return Ok(());
        }
        let now = self.domain.mono_ms().map_err(|_| RuntimeError::Closed)?;
        while let Some(history) = self.commit_deadlines.pop_due(now) {
            let Some(group) = self.groups.get_mut(&history) else {
                continue;
            };
            if group.failed.is_some() || group.retiring {
                continue;
            }
            if group.owner.announce_commits(now) {
                group.wake(history, &mut self.order);
            }
            if let Some(due) = group.owner.commit_news_due() {
                self.commit_deadlines.set(history, Some(due));
            }
        }
        Ok(())
    }

    /// Schedule only eligible histories in the current physical batch, once
    /// their exact tickets are admitted. Empty waiting groups stay asleep.
    fn wake_admitted_replication(&mut self) -> Result<(), RuntimeError> {
        let groups = &mut self.groups;
        let order = &mut self.order;
        let mut missing = false;
        self.replication_admissions
            .retain(|history| match groups.get_mut(history) {
                Some(group) if group.failed.is_some() || group.owner.replication_admitted() => {
                    if group.failed.is_none() && !group.deferred.is_empty() {
                        group.resume_append_responses();
                    }
                    group.wake(*history, order);
                    false
                }
                Some(_) => true,
                None => {
                    missing = true;
                    false
                }
            });
        if missing {
            return Err(RuntimeError::NotFound);
        }
        Ok(())
    }

    fn progress(&mut self) -> Result<bool, RuntimeError> {
        let mut made = false;
        for _ in 0..self.order.len() {
            let Some(history) = self.order.pop_front() else {
                break;
            };
            let collect = self.ready.saturating_add(self.inflight_bytes)
                < self.options.max_ready_bytes
                && self.apply < self.options.max_apply_bytes;
            let mut settle_root = None;
            let group = self
                .groups
                .get_mut(&history)
                .ok_or(RuntimeError::NotFound)?;
            group.queued = false;
            if let Some(term) = group.owner.parked_term().filter(|_| group.failed.is_none()) {
                // Responses can arrive during the park fsync, before dispatch
                // knows the voter is parked. They carry no new work.
                group.snapshot_hints.clear();
                while group
                    .deferred
                    .front()
                    .is_some_and(|request| !wakes_parked_group(&request.command, term))
                {
                    let Some(request) = group.pop_deferred() else {
                        break;
                    };
                    reply(request, Ok(Response::Unit));
                    made = true;
                }
                if !group.owner.waiting()
                    && (group.wake_due
                        || !group.deferred.is_empty()
                        || !group.snapshot_hints.is_empty())
                {
                    match group.owner.begin_wake() {
                        Ok((work, bytes)) => {
                            self.park_deadlines.remove(&history);
                            group.write = Some(work);
                            group.write_bytes = bytes;
                            self.writes.push_back(history);
                            made = true;
                        }
                        Err(error) => group.fail(error),
                    }
                }
            } else if group.failed.is_none() {
                if let Some(request) = group.completion.take() {
                    let result = match &request.command {
                        Command::Apply(ticket, next) => {
                            group.owner.complete_apply(ticket.clone(), (**next).clone())
                        }
                        Command::CheckpointBeforeApply(ticket, checkpoint) => group
                            .owner
                            .checkpoint_before_apply(ticket, checkpoint.clone()),
                        _ => return Err(RuntimeError::Protocol("completion queue".into())),
                    };
                    if matches!(result, Err(RuntimeError::NotReady)) {
                        group.completion = Some(request);
                    } else {
                        reply(request, result.map(|()| Response::Unit));
                        made = true;
                    }
                }
                made |= group.publish_covered();
                // Hints never wait behind ordinary admission or consume an
                // apply-completion slot. Their protocol mutation still waits
                // until the exact in-flight Ready/persistence phase has settled.
                if group.owner.idle() {
                    if let Some((member, (delivered, _permit))) = group.snapshot_hints.pop_first() {
                        // A committed membership change may have removed this
                        // peer while the hint was queued; it then has no progress.
                        if group.owner.validate_snapshot_member(member).is_ok() {
                            group.owner.report_snapshot(member, delivered)?;
                        }
                        made = true;
                    }
                }
                let pipeline = group.pipeline_request();
                if collect && (group.owner.idle() || pipeline.is_some()) && group.pending.is_none()
                {
                    let collecting_reads = group.read_collection_remaining != 0;
                    if pipeline.is_none()
                        && group.tick
                        && tick_first(
                            &mut group.tick_yielded,
                            group.deferred.front().map(|request| &request.command),
                        )
                    {
                        match group.owner.tick() {
                            Ok(()) => {
                                group.tick = false;
                                made = true;
                            }
                            Err(RuntimeError::NotReady) => (),
                            Err(RuntimeError::Overloaded) => {
                                group.tick = false;
                                made = true;
                            }
                            Err(error) => group.fail(error),
                        }
                    } else {
                        // Peer traffic, submissions and authority checks queued
                        // before this group's next Raft cycle join it, so one
                        // log write carries them instead of each waiting out a
                        // write of its own. The Ready they share stays within
                        // the same allowance as adjacent submissions.
                        let mut admitted = 0;
                        while admitted < GROUP_REQUEST_BATCH
                            && (admitted == 0 || pipeline.is_none())
                            && group.can_admit_front()
                            && (admitted == 0
                                || group.deferred.front().is_some_and(|request| {
                                    cycle_bytes(&request.command)
                                        .is_some_and(|bytes| group.owner.can_batch_input(bytes))
                                }))
                        {
                            admitted += 1;
                            let request = group
                                .take_deferred(pipeline.unwrap_or(0))
                                .expect("admissible deferred request");
                            let Request {
                                command,
                                reply: answer,
                                _permit,
                                inbound,
                                ..
                            } = request;
                            let mut answer = Some(answer);
                            let new_read = matches!(command, Command::ReadIndex(_))
                                || matches!(&command, Command::Read(request) if request.kind.linearizable())
                                || matches!(&command, Command::Step(m) if m.get_msg_type()==::raft::prelude::MessageType::MsgReadIndex);
                            let result = if new_read && self.reads >= self.options.max_pending_reads
                            {
                                Err(RuntimeError::Overloaded)
                            } else {
                                match command {
                                    Command::Read(request) => {
                                        let coalescible = request.kind.cell_linearizable();
                                        let now = self
                                            .domain
                                            .mono_ms()
                                            .map_err(|_| RuntimeError::Closed)?;
                                        self.cell_reads.start(
                                            history,
                                            &mut group.owner,
                                            *request,
                                            answer.take().expect("read reply"),
                                            now,
                                        );
                                        if coalescible {
                                            if !collecting_reads {
                                                group.collect_queued_reads();
                                            }
                                            // Preserve queue order and the existing
                                            // 32-item group envelope. Adjacent reads
                                            // can be collected in the same turn.
                                            for _ in 1..GROUP_REQUEST_BATCH {
                                                if !group.deferred.front().is_some_and(|request| {
                                                    matches!(&request.command, Command::Read(read) if read.kind.cell_linearizable())
                                                }) {
                                                    break;
                                                }
                                                let Request {
                                                    command: Command::Read(read),
                                                    reply,
                                                    ..
                                                } = group
                                                    .pop_deferred()
                                                    .expect("queued cohort read")
                                                else {
                                                    unreachable!("checked cohort read");
                                                };
                                                self.cell_reads.start(
                                                    history,
                                                    &mut group.owner,
                                                    *read,
                                                    reply,
                                                    now,
                                                );
                                            }
                                        }
                                        Ok(Response::Unit)
                                    }
                                    Command::Execution(cell) => group
                                        .owner
                                        .begin_private_startup_election(&cell)
                                        .and_then(|_| group.owner.execution_authority(&cell))
                                        .map(|authority| Response::Execution(Box::new(authority))),
                                    Command::IndependentCell(cell) => group
                                        .owner
                                        .independent_cell_authority(&cell)
                                        .map(|authority| Response::Execution(Box::new(authority))),
                                    Command::NextEffect { now, after } => group
                                        .owner
                                        .next_effect(now, after.as_ref())
                                        .map(|authority| {
                                            Response::NextEffect(authority.map(Box::new))
                                        }),
                                    Command::Enrollment(cell) => group
                                        .owner
                                        .begin_private_startup_election(&cell)
                                        .and_then(|_| group.owner.enrollment_authority(cell))
                                        .map(|authority| Response::Enrollment(Box::new(authority))),
                                    Command::EnrollmentState(cell) => group
                                        .owner
                                        .enrollment_state(cell)
                                        .map(|state| Response::EnrollmentState(Box::new(state))),
                                    Command::Reconciliation(cell) => group
                                        .owner
                                        .reconciliation_authority(&cell)
                                        .map(|authority| {
                                            Response::Reconciliation(Box::new(authority))
                                        }),
                                    Command::ActivateRecovery(permit) => {
                                        group.owner.activate_recovery(*permit).map(|result| {
                                            Response::RecoveryActivation(Box::new(result))
                                        })
                                    }
                                    Command::ActivateTransfer(permit) => group
                                        .owner
                                        .activate_transfer(*permit)
                                        .map(Response::TransferActivation),
                                    Command::RetireSource(permit) => group
                                        .owner
                                        .retire_source(*permit)
                                        .map(Response::SourceRetirement),
                                    Command::PreparePark(request) => {
                                        if self.cell_reads.busy(history)
                                            || group.completion.is_some()
                                        {
                                            Err(RuntimeError::NotReady)
                                        } else {
                                            group
                                                .owner
                                                .prepare_park(request)
                                                .map(Response::ParkPrepared)
                                        }
                                    }
                                    Command::FencePark {
                                        generation,
                                        term,
                                        deadline,
                                    } => group
                                        .owner
                                        .fence_managed_park(generation, term, deadline)
                                        .map(|()| Response::Unit),
                                    Command::SealSource(permit) => group
                                        .owner
                                        .seal_source(*permit)
                                        .map(|result| Response::SourceSeal(Box::new(result))),
                                    Command::Configure(change) => {
                                        group.owner.configure(change).map(Response::Proposal)
                                    }
                                    Command::TransferLeader(member) => {
                                        group.owner.transfer_leader(member).map(|()| Response::Unit)
                                    }
                                    Command::TransferLeadership(transfer) => group
                                        .owner
                                        .transfer_leadership(transfer)
                                        .map(|()| Response::Unit),
                                    Command::TransferLeadershipBefore(transfer, deadline) => self
                                        .domain
                                        .mono_ms()
                                        .map_err(|_| RuntimeError::Closed)
                                        .and_then(|now| {
                                            if now >= deadline {
                                                return Err(RuntimeError::DeadlineExceeded);
                                            }
                                            group.owner.transfer_leadership(transfer)
                                        })
                                        .map(|()| Response::Unit),
                                    Command::RestartLeadership(check) => self
                                        .domain
                                        .mono_ms()
                                        .map_err(|_| RuntimeError::Closed)
                                        .and_then(|now| {
                                            crate::raft::restart_leadership::check_gate(
                                                &self.log, now, &check,
                                            )
                                        })
                                        .and_then(|()| group.owner.restart_leadership(*check))
                                        .map(|()| Response::Unit),
                                    Command::Campaign => {
                                        group.owner.campaign().map(|()| Response::Unit)
                                    }
                                    Command::PublishCheckpoint(checkpoint) => group
                                        .owner
                                        .publish_checkpoint(checkpoint)
                                        .map(|()| Response::Unit),
                                    Command::Checkpoint(message, checkpoint) => group
                                        .owner
                                        .step_checkpoint(message, checkpoint)
                                        .map(Response::Checkpoint),
                                    Command::Step(message) => {
                                        group.owner.step(message).map(|()| Response::Unit)
                                    }
                                    Command::Propose(data) => {
                                        group.owner.propose(data).map(Response::Proposal)
                                    }
                                    Command::ProposeAtTerm(term, data) => group
                                        .owner
                                        .propose_at_term(term, data)
                                        .map(Response::Proposal),
                                    Command::Submit(prepared, _retained, notice) => {
                                        group.submit_queued(prepared, notice)
                                    }
                                    Command::Unreachable(member) => group
                                        .owner
                                        .report_unreachable(member)
                                        .map(|_| Response::Unit),
                                    Command::ReadIndex(context) => {
                                        group.owner.read_index(context).map(|()| Response::Unit)
                                    }
                                    _ => Err(RuntimeError::Protocol("ordinary queue".into())),
                                }
                            };
                            drop(_permit);
                            drop(inbound);
                            if let Some(answer) = answer {
                                let _ = answer.send(result);
                            }
                            made = true;
                        }
                    }
                }
                if group.write.is_none()
                    && (group.pending.is_none() && group.settled.is_none()
                        || group.owner.control_pending())
                {
                    let emit = group.pending.is_none() && group.settled.is_none();
                    let control = group.owner.control_pending();
                    match group.owner.poll_budget(collect && emit, emit) {
                        Ok((None, Some(work))) => {
                            group.root_settlement = Some(RootSettlement {
                                settle: self.log.performance().timer(Operation::CellRootSettle),
                                append_wait: None,
                            });
                            settle_root = Some(work);
                            made = true;
                        }
                        Ok((_, Some(_))) => {
                            return Err(RuntimeError::Protocol(
                                "root settlement with another effect".into(),
                            ));
                        }
                        Ok((Some(CellGroupEffect::Persist(work)), None)) => {
                            group.write_bytes = work.write.estimated_bytes()?;
                            group.write = Some(work);
                            self.writes.push_back(history);
                            made = true;
                        }
                        Ok((
                            Some(CellGroupEffect::ReadIndex {
                                term,
                                index,
                                context,
                            }),
                            None,
                        )) if reads::reserved_context(&context) => {
                            self.cell_reads.observe(history, term, index, &context);
                            made = true;
                        }
                        Ok((Some(effect), None)) => {
                            if group.pending.is_none() {
                                group.pending = Some(Ok(effect));
                            } else {
                                if !matches!(
                                    effect,
                                    CellGroupEffect::Applied { .. }
                                        | CellGroupEffect::CheckpointInstalled { .. }
                                        | CellGroupEffect::CheckpointPublished { .. }
                                ) || group.settled.is_some()
                                {
                                    return Err(RuntimeError::Protocol(
                                        "reserved physical completion output".into(),
                                    ));
                                }
                                group.settled = Some(effect);
                            }
                            made = true;
                        }
                        Ok((None, None)) => (),
                        Err(RuntimeError::Closed) => return Err(RuntimeError::Closed),
                        Err(error) => group.fail(error),
                    }
                    made |= control && !group.owner.control_pending();
                }
            }
            if group.pending.is_none() {
                group.pending = group.settled.take().map(Ok);
            }
            if let Some(mut pending) = group.pending.take() {
                let bytes = pending.as_ref().map_or(4096, CellGroupEffect::bytes);
                if bytes > self.options.max_event_bytes {
                    group.fail(RuntimeError::Overloaded);
                } else if let Some(permit) = self.output.acquire(bytes) {
                    let permit = Arc::new(permit);
                    if let Ok(CellGroupEffect::Message(_)) = &pending {
                        group.owner.track_delivery(&permit);
                    }
                    if let Ok(CellGroupEffect::Apply(work)) = &mut pending {
                        work.ticket.admission = Some(permit.clone());
                    }
                    let event = CellGroupRuntimeEvent {
                        group: history,
                        effect: pending,
                        _permit: permit,
                    };
                    // The consumer of the events tells Raft about a message
                    // that could not be sent, so it gets every refused one.
                    if !sent_to_peer(&self.peers, &event) {
                        self.outbox.push_back(event);
                    }
                    made = true;
                } else {
                    group.pending = Some(pending);
                }
            }
            if group.pending.is_some()
                || group.settled.is_some()
                || (group.failed.is_none()
                    && (group.tick
                        || group.wake_due
                        || !group.snapshot_hints.is_empty()
                        || !group.deferred.is_empty()
                        || group.completion.is_some()
                        || group.covered.is_some()
                        || group.owner.has_work()))
            {
                group.wake(history, &mut self.order);
            }
            group.observe_settlement_wait(&self.log);
            if let Some(work) = settle_root {
                self.settle_root(history, work)?;
            }
            self.refresh(history);
        }
        Ok(made)
    }

    fn operation(&mut self) -> Result<OperationId, RuntimeError> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or(RuntimeError::Overloaded)?;
        Ok(OperationId::new(self.sequence))
    }

    /// Move every queued root write that still owes deferred apply syncs to
    /// its own blocking settle; it rejoins the write queue when that finishes.
    fn settle_writes(&mut self) -> Result<bool, RuntimeError> {
        let mut made = false;
        let mut index = 0;
        while index < self.writes.len() {
            let history = self.writes[index];
            let barriers = self
                .groups
                .get(&history)
                .and_then(|group| group.write.as_ref())
                .and_then(|work| work.write.prepared_group_manifest())
                .map(|root| root.barriers.clone())
                .filter(|barriers| !barriers.settled());
            let Some(barriers) = barriers else {
                index += 1;
                continue;
            };
            self.writes.remove(index);
            made = true;
            self.admit_settle(history)?;
            let settler = self.settler();
            self.settles.push(Box::pin(async move {
                let result = settler.settle(barriers).await.map(|()| None);
                (history, SettleKind::QueuedWrite, result)
            }));
        }
        Ok(made)
    }

    fn admit_settle(&mut self, history: GroupHistory) -> Result<(), RuntimeError> {
        if !self.settling.insert(history) {
            return Err(RuntimeError::Protocol("duplicate root settlement".into()));
        }
        Ok(())
    }

    /// Make one applied root ready for its engine write, away from the owner's
    /// turn: write what exists only in memory, then sync all it references.
    fn settle_root(&mut self, history: GroupHistory, work: RootWork) -> Result<(), RuntimeError> {
        self.admit_settle(history)?;
        let write = write_root(
            self.domain.clone(),
            self.log.performance(),
            self.root_writer.clone(),
            work,
        );
        let settler = self.settler();
        self.settles.push(Box::pin(async move {
            let result = async {
                let root = write.await?;
                settler.settle(root.barriers.clone()).await?;
                Ok(Some(Box::new(root)))
            }
            .await;
            (history, SettleKind::AppliedRoot, result)
        }));
        Ok(())
    }

    fn settler(&self) -> Settler {
        Settler {
            performance: self.log.performance(),
            domain: self.domain.clone(),
            images: self.image_helpers.clone(),
            pages: self.page_helpers.clone(),
        }
    }

    fn finish_settle(&mut self, (history, kind, result): SettlementOutcome) {
        self.settling.remove(&history);
        let Some(group) = self.groups.get_mut(&history) else {
            return;
        };
        if let Some(settlement) = group.root_settlement.take() {
            settlement.settle.finish(result.is_ok());
            if let Some(wait) = settlement.append_wait {
                wait.finish(result.is_ok());
            }
        }
        if group.failed.is_some() {
            return;
        }
        let result = result.and_then(|root| match (kind, root) {
            (SettleKind::QueuedWrite, _) => {
                if group.write.is_some() {
                    self.writes.push_back(history);
                }
                Ok(())
            }
            (SettleKind::AppliedRoot, Some(root)) => group.owner.complete_root_settlement(*root),
            (SettleKind::AppliedRoot, None) => Err(RuntimeError::StaleCompletion),
        });
        if let Err(error) = result {
            group.fail(error);
        }
        group.wake(history, &mut self.order);
        self.refresh(history);
    }

    fn start_batch(&mut self) -> Result<bool, RuntimeError> {
        if self.inflight.is_some()
            || self.domain.mono_ms().map_err(|_| RuntimeError::Closed)? < self.retry_at
        {
            return Ok(false);
        }
        let mut jobs = Vec::new();
        let mut bytes = 1024;
        for _ in 0..self.writes.len() {
            let Some(history) = self.writes.pop_front() else {
                break;
            };
            let group = self
                .groups
                .get_mut(&history)
                .ok_or(RuntimeError::NotFound)?;
            let Some(work) = group.write.take() else {
                continue;
            };
            let size = std::mem::take(&mut group.write_bytes);
            if size + 1024 > self.log.limits().max_batch_bytes {
                group.fail(RuntimeError::Overloaded);
                // The unsubmitted write is discarded; release its waiting ticket
                // only by retiring this failed owner at node shutdown.
                group.queued = true;
                self.order.push_back(history);
            } else if size + bytes <= self.log.limits().max_batch_bytes {
                bytes += size;
                jobs.push(Job {
                    history,
                    work,
                    bytes: size,
                });
            } else {
                group.write = Some(work);
                group.write_bytes = size;
                self.writes.push_front(history);
                break;
            }
            self.refresh(history);
            if jobs.len() >= self.options.max_batch_groups {
                break;
            }
        }
        if jobs.is_empty() {
            return Ok(false);
        }
        let operation = self.operation()?;
        let log = self.log.clone();
        // Notices fit the existing per-job metadata allowance and retain no
        // authority or extra physical work. Wake the existing node loop once
        // after enqueue, so eligible replication need not wait for a tick.
        let admissions: Vec<_> = jobs
            .iter()
            .filter_map(|job| job.work.admission.clone())
            .collect();
        self.replication_admissions.clear();
        self.replication_admissions.extend(
            jobs.iter()
                .filter(|job| job.work.admission.is_some())
                .map(|job| job.history),
        );
        let output = self.output.clone();
        self.inflight_bytes = bytes;
        self.inflight = Some(Box::pin(async move {
            let writes = jobs.iter().map(|job| job.work.write.clone()).collect();
            let result = log
                .persist_cells_with_admission(operation, writes, move || {
                    if !admissions.is_empty() {
                        for admission in admissions {
                            admission.queued();
                        }
                        output.wake.notify_one();
                    }
                })
                .await;
            (jobs, operation, result)
        }));
        Ok(true)
    }

    fn finish_batch(&mut self, batch: Batch) -> Result<(), RuntimeError> {
        self.inflight = None;
        self.inflight_bytes = 0;
        self.replication_admissions.clear();
        let (jobs, operation, result) = batch;
        match result {
            Ok(receipt) => {
                if receipt.operation != operation
                    || receipt.groups
                        != jobs
                            .iter()
                            .map(|j| j.work.write.group.identity().clone())
                            .collect::<Vec<_>>()
                {
                    return Err(RuntimeError::StaleCompletion);
                }
                for job in jobs {
                    let group = self
                        .groups
                        .get_mut(&job.history)
                        .ok_or(RuntimeError::NotFound)?;
                    // The physical batch must join even after quarantine. Its
                    // successful sync cannot restore the revoked execution fence.
                    if group.failed.is_some() {
                        continue;
                    }
                    group.owner.complete_persist(CellGroupPersisted {
                        ticket: job.work.ticket,
                        sequence: receipt.sequence,
                    })?;
                    group.answer_root_waiters()?;
                    if let Some(LocalParkChange::Close(generation)) = job.work.write.local_park {
                        let campaign = std::mem::take(&mut group.wake_due)
                            || group.deferred.front().is_some_and(|request| {
                                !matches!(
                                    request.command,
                                    Command::Step(_) | Command::Checkpoint(..)
                                )
                            });
                        group.owner.finish_wake(generation, campaign)?;
                        self.ticking.insert(job.history);
                    }
                    if let Some(request) = group.park_write.take() {
                        let result = match &request.command {
                            Command::AcknowledgePark { leader, cut } => group
                                .owner
                                .finish_park_acknowledgement(*leader, cut.clone())
                                .map(Response::ParkAcknowledgement),
                            Command::CertifyPark(certificate) => group
                                .owner
                                .finish_park_certificate(certificate)
                                .map(Response::ParkCertified),
                            Command::EnterPark(certificate) => {
                                match group.owner.finish_park(certificate) {
                                    Ok(()) => {
                                        group.tick = false;
                                        self.ticking.remove(&job.history);
                                        self.park_deadlines
                                            .set(job.history, group.owner.parked_effect_deadline());
                                        Ok(Response::Unit)
                                    }
                                    Err(error) => {
                                        group.fail(error.clone());
                                        Err(error)
                                    }
                                }
                            }
                            _ => Err(RuntimeError::Protocol("park write queue".into())),
                        };
                        reply(request, result);
                    }
                    group.wake(job.history, &mut self.order);
                    self.refresh(job.history);
                }
            }
            Err(LogError::Overloaded) => {
                self.retry_at = self
                    .domain
                    .mono_ms()
                    .map_err(|_| RuntimeError::Closed)?
                    .saturating_add(10);
                for job in jobs.into_iter().rev() {
                    let group = self
                        .groups
                        .get_mut(&job.history)
                        .ok_or(RuntimeError::NotFound)?;
                    if group.failed.is_some() {
                        continue;
                    }
                    group.write = Some(job.work);
                    group.write_bytes = job.bytes;
                    self.writes.push_front(job.history);
                    self.refresh(job.history);
                }
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    fn flush(&mut self) -> bool {
        let mut made = false;
        while let Some(event) = self.outbox.pop_front() {
            match self.events.try_send(event) {
                Ok(()) => made = true,
                Err(error) => {
                    self.outbox.push_front(error.into_inner());
                    break;
                }
            }
        }
        made
    }

    pub(super) async fn run(
        &mut self,
        mut requests: mailbox::Receiver<Request>,
        closing: &AtomicBool,
        stop: &Notify,
    ) -> Result<(), RuntimeError> {
        let mut tick_at = self
            .domain
            .mono_ms()
            .map_err(|_| RuntimeError::Closed)?
            .saturating_add(self.options.tick_interval_ms.unwrap_or(1000));
        loop {
            if closing.load(Ordering::Acquire) {
                return Ok(());
            }
            // An always-ready mailbox or disk completion must not starve
            // heartbeats. Check the clock once per bounded turn, coalescing
            // missed intervals instead of replaying a burst of stale ticks.
            if let Some(interval) = self.options.tick_interval_ms {
                let now = self.domain.mono_ms().map_err(|_| RuntimeError::Closed)?;
                if let Some(next) = next_tick(now, tick_at, interval) {
                    self.tick();
                    tick_at = next;
                }
            }
            let wake_at = self.schedule_park_wakes()?;
            self.announce_commits()?;
            self.wake_admitted_replication()?;
            let mut made = self.progress()?;
            made |= self.settle_writes()? | self.start_batch()? | self.flush();
            let now = self.domain.mono_ms().map_err(|_| RuntimeError::Closed)?;
            made |= self.cell_reads.progress(
                now,
                &self.domain,
                |history, request, term, barrier, context, retry, cohort| {
                    let group = self
                        .groups
                        .get_mut(&history)
                        .ok_or(RuntimeError::NotFound)?;
                    if let Some(error) = &group.failed {
                        return Err(error.clone());
                    }
                    if request.kind.linearizable() && group.owner.begin_startup_election()? {
                        // Campaign messages are ordinary owned Ready work.
                        // Drive them without waiting for another idle tick;
                        // this read still needs its original fresh barrier.
                        group.wake(history, &mut self.order);
                    }
                    if let Some(expected) = cohort {
                        let status = group.owner.status()?;
                        if expected.history != history
                            || expected.term != status.term
                            || expected.configuration
                                != group.owner.manifest().marker().membership_revision()
                        {
                            return Err(RuntimeError::NotLeader);
                        }
                    }
                    if retry
                        && barrier.is_none()
                        && term.is_some()
                        && now >= group.read_heartbeat_at
                        && group.owner.retry_read_barrier(context)?
                    {
                        group.read_heartbeat_at = now.saturating_add(reads::READ_RETRY_MS);
                        // Lost delivery may leave no further Ready work and an
                        // embedding may drive election ticks manually. Drive
                        // this original barrier without waiting for a write,
                        // clock tick or another inbound packet.
                        group.wake(history, &mut self.order);
                    }
                    match &request.kind {
                        reads::ReadKind::Cell(cell, consistency) => {
                            if term.is_none() {
                                if let CellReadConsistency::LinearizableAfter(observed) =
                                    consistency
                                {
                                    // Park before ReadIndex and physical SQL/image admission.
                                    // An unrelated cell cannot release this wait. Delayed
                                    // change reads do not occupy a normal read cohort.
                                    group.owner.require_cell_advanced(cell, observed)?;
                                }
                            }
                            if consistency.is_linearizable() && (term.is_none() || retry) {
                                let status = group.owner.status()?;
                                if term.is_some_and(|observed| observed != status.term) {
                                    return Err(RuntimeError::NotLeader);
                                }
                                if term.is_none() && group.read_collection_remaining != 0 {
                                    return Err(RuntimeError::NotReady);
                                }
                                // Leaders retry the existing quorum heartbeat
                                // above. Followers resend their original
                                // forwarded ReadIndex request instead.
                                if term.is_none()
                                    || status.leader != Some(group.owner.membership_read_origin())
                                {
                                    let leased = if term.is_none() {
                                        group.owner.lease_read_index()?
                                    } else {
                                        None
                                    };
                                    if let Some(index) = leased {
                                        // A valid leader lease proves this
                                        // committed index without a heartbeat.
                                        *term = Some(status.term);
                                        *barrier = Some(index);
                                    } else {
                                        if term.is_none()
                                            && self.reads >= self.options.max_pending_reads
                                        {
                                            return Err(RuntimeError::Overloaded);
                                        }
                                        group.owner.read_forwarded_cell_index(
                                            context.to_vec(),
                                            term.is_none(),
                                        )?;
                                        // Cohorts initiate after the ordinary group
                                        // turn. Account the actual RawNode entry
                                        // before another group's cohort can enter.
                                        let reads = group.owner.usage().2;
                                        self.reads = self.reads - group.usage.2 + reads;
                                        group.usage.2 = reads;
                                        group.wake(history, &mut self.order);
                                        *term = Some(status.term);
                                    }
                                }
                            }
                            group
                                .owner
                                .select_read(cell, consistency, *term, *barrier)
                                .map(reads::Selection::Cell)
                        }
                        reads::ReadKind::Seed(target) => {
                            let selection = group.owner.select_seed(target, *term, *barrier);
                            // Selection runs after the group turn. ReadIndex
                            // may have consumed its last outstanding effect.
                            if barrier.is_some() && matches!(selection, Err(RuntimeError::NotReady))
                            {
                                group.wake(history, &mut self.order);
                            }
                            selection.map(reads::Selection::Seed)
                        }
                        reads::ReadKind::Membership { minimum, mode } => {
                            if let reads::MembershipRead::Wake(generation) = mode {
                                group.owner.check_park_wake(*generation)?;
                            }
                            let status = group.owner.status()?;
                            if term.is_some_and(|observed| observed != status.term) {
                                return Err(RuntimeError::NotLeader);
                            }
                            if status.applied.index < *minimum
                                || !group.owner.membership_read_ready()?
                            {
                                return Err(RuntimeError::NotReady);
                            }
                            if barrier.is_some_and(|index| {
                                group.owner.manifest().marker().membership_revision() > index.get()
                            }) {
                                // A configuration overtook this read's barrier.
                                // Re-arm within the same invocation, reservation
                                // and original deadline; never spin a new call.
                                *term = None;
                                *barrier = None;
                            }
                            if term.is_none()
                                || retry
                                    && status.leader != Some(group.owner.membership_read_origin())
                            {
                                if term.is_none() && self.reads >= self.options.max_pending_reads {
                                    return Err(RuntimeError::Overloaded);
                                }
                                group.owner.read_membership_index(context.to_vec())?;
                                // Deferred discovery and forwarded retries run
                                // after the group's ordinary turn, just like
                                // cell read cohorts. Account and schedule their
                                // new RawNode work without waiting for a tick,
                                // unrelated write or another inbound packet.
                                let reads = group.owner.usage().2;
                                self.reads = self.reads - group.usage.2 + reads;
                                group.usage.2 = reads;
                                group.wake(history, &mut self.order);
                                *term = Some(status.term);
                                return Err(RuntimeError::NotReady);
                            }
                            group
                                .owner
                                .select_membership(*minimum, *term, *barrier)
                                .map(reads::Selection::Membership)
                        }
                    }
                },
            );
            let deadline = if self.retry_at > now {
                tick_at.min(self.retry_at)
            } else {
                tick_at
            };
            let deadline = self
                .cell_reads
                .deadline()
                .map_or(deadline, |read| deadline.min(read));
            let deadline = wake_at.map_or(deadline, |wake| deadline.min(wake));
            let deadline = self
                .commit_deadlines
                .next()
                .map_or(deadline, |due| deadline.min(due));
            let timer = self
                .domain
                .sleep_until(deadline)
                .map_err(|_| RuntimeError::Closed)?;
            let events = self.events.clone();
            let output = self.output.clone();
            let io = async {
                match self.inflight.as_mut() {
                    Some(io) => io.await,
                    None => std::future::pending().await,
                }
            };
            crate::asyncrt::select! {
                request = requests.recv() => {
                    let Some(request) = request else { return Ok(()); }; self.dispatch(request);
                }
                _ = stop.notified() => return Ok(()),
                result = io => self.finish_batch(result)?,
                Some(outcome) = self.settles.next(), if !self.settles.is_empty() => self.finish_settle(outcome),
                _ = timer => {
                    if self.options.tick_interval_ms.is_none() {
                        tick_at = self.domain.mono_ms().map_err(|_| RuntimeError::Closed)?.saturating_add(1000);
                    }
                }
                _ = events.closed() => return Ok(()),
                capacity = events.reserve(), if !self.outbox.is_empty() => { if capacity.is_err() { return Ok(()); } }
                _ = output.wake.notified() => (),
                _ = std::future::ready(()), if made => (),
            }
            // When disk completion wins the select, already queued commands
            // can join the next Ready and cross-group persistence batch too.
            // Keep the 64-request turn bound and never wait to fill a batch.
            for _ in 1..64 {
                if closing.load(Ordering::Acquire) {
                    return Ok(());
                }
                let Ok(request) = requests.try_recv() else {
                    break;
                };
                self.dispatch(request);
            }
        }
    }

    pub(super) async fn finish(&mut self) -> Result<(), RuntimeError> {
        for group in self.groups.values_mut() {
            if let Some(request) = group.park_write.take() {
                reply(request, Err(RuntimeError::Closed));
            }
        }
        if let Some(io) = self.inflight.take() {
            let batch = io.await;
            batch.2.as_ref().map_err(Clone::clone)?;
            self.finish_batch(batch)?;
        }
        while let Some(outcome) = self.settles.next().await {
            self.finish_settle(outcome);
        }
        // A closing root that cannot be written leaves its entries to replay;
        // the final fence below still reports a failed log.
        for group in self.groups.values_mut() {
            if group.write.is_some() || group.failed.is_some() {
                continue;
            }
            let written = match group.owner.closing_work() {
                Some(work) => {
                    let lane = self.root_writer.clone();
                    write_root(self.domain.clone(), self.log.performance(), lane, work)
                        .await
                        .ok()
                }
                None => None,
            };
            let Ok(Some(work)) = group.owner.closing_root(written) else {
                continue;
            };
            if let Ok(done) = work.run().await {
                let _ = group.owner.complete_persist(done);
            }
        }
        let operation = self.operation()?;
        self.log.persist_cells(operation, Vec::new()).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ::raft::prelude::{Message, MessageType};
    use cellule_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};

    struct Peers;

    impl PeerSender for Peers {
        fn send(&self, _: &CellGroupRuntimeEvent) -> bool {
            true
        }
    }

    #[test]
    fn a_snapshot_and_a_failure_stay_with_the_events() {
        let budget = Budget::new(1, 1);
        let permit = Arc::new(budget.acquire(1).unwrap());
        let event = |effect| CellGroupRuntimeEvent {
            group: GroupHistory {
                cluster: ClusterId::new([1; 16]).unwrap(),
                namespace: NamespaceId::new([2; 16]).unwrap(),
                group: GroupId::new([3; 16]).unwrap(),
                incarnation: IncarnationId::new([4; 16]).unwrap(),
            },
            effect,
            _permit: permit.clone(),
        };
        let message = |kind| {
            let mut message = Message::default();
            message.set_msg_type(kind);
            event(Ok(CellGroupEffect::Message(message)))
        };
        let peers = PeerSenderSlot::default();
        assert!(!sent_to_peer(&peers, &message(MessageType::MsgAppend)));
        assert!(peers.set(Box::new(Peers)).is_ok());
        assert!(sent_to_peer(&peers, &message(MessageType::MsgAppend)));
        assert!(!sent_to_peer(&peers, &message(MessageType::MsgSnapshot)));
        assert!(!sent_to_peer(&peers, &event(Err(RuntimeError::Closed))));
    }
}
