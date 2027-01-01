// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded publication, retained-proof and quiet-retirement lanes on the node
//! controller. Published markers never supply S3 settlement or serving authority.
pub(super) mod foreground;
mod job;
mod journal;
pub(super) mod late;
mod maintenance;
mod provision;
#[cfg(test)]
#[path = "publication_lane_tests.rs"]
mod publication_lane_tests;
mod queue;
#[cfg(test)]
mod retry_tests;
mod reuse;
mod reuse_index;
pub(in crate::raft::cell_groups::controller) mod seed;
pub(super) mod source_read;
pub(crate) use provision::Provisioning;
pub(crate) use seed::{Client as ArchiveSeedClient, Descriptor as ArchiveSeedDescriptor};
pub(in crate::raft::cell_groups::controller) mod settlement;

use super::calls::Delivery;
use super::*;
use crate::raft::cell_groups::archive::capacity::{
    Capture as CapacityCapture, Wait as CapacityWait,
};
use crate::raft::cell_groups::archive_compaction::ArchiveActivation;
use crate::raft::cell_groups::log_retention::GroupLogRetention;
use crate::raft::cell_groups::{
    archive::{ControllerExecution, CoverageIdentity},
    *,
};
use cellule_logic::{cell_group::GroupHistory, consensus::LogIndex};
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt};
use queue::{Eligibility, PublicationQueue};
use std::collections::{BTreeSet, VecDeque};
use tokio::sync::oneshot;

#[derive(Debug)]
pub enum CellGroupArchiveControlError {
    Invalid(&'static str),
    Runtime(RuntimeError),
    Archive(CellGroupArchiveError),
    Binding(CellGroupArchiveBindingError),
    Journal(std::io::Error),
    Worker(crate::asyncrt::TaskPanic),
    Stopped,
}

impl std::fmt::Display for CellGroupArchiveControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "group archive controller: {self:?}")
    }
}

impl std::error::Error for CellGroupArchiveControlError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(error) => Some(error),
            Self::Archive(error) => Some(error),
            Self::Binding(error) => Some(error),
            Self::Journal(error) => Some(error),
            Self::Worker(error) => Some(error),
            _ => None,
        }
    }
}

impl From<CellGroupArchiveError> for CellGroupArchiveControlError {
    fn from(error: CellGroupArchiveError) -> Self {
        Self::Archive(error)
    }
}

impl From<CellGroupArchiveBindingError> for CellGroupArchiveControlError {
    fn from(error: CellGroupArchiveBindingError) -> Self {
        Self::Binding(error)
    }
}

impl From<std::io::Error> for CellGroupArchiveControlError {
    fn from(error: std::io::Error) -> Self {
        Self::Journal(error)
    }
}

impl From<crate::asyncrt::DomainClosed> for CellGroupArchiveControlError {
    fn from(_: crate::asyncrt::DomainClosed) -> Self {
        Self::Stopped
    }
}

type Error = CellGroupArchiveControlError;
type Result<T> = std::result::Result<T, Error>;

/// Selects who produces new cuts; existing journal intents always reconcile.
/// This scheduling choice grants no serving or archive authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CellGroupArchivePublisher {
    /// Managed groups configure archiving on every leader-eligible voter.
    /// Followers independently acquire and verify published prefixes.
    /// Any configured replica may bootstrap an absent published prefix or
    /// publish a sealed source's final cut through the ordinary fenced registry.
    GroupLeader {
        /// Minimum shared-timer interval for blocked/background archive work.
        /// A newly waiting S3 request may initiate one immediate attempt.
        retry_interval_ms: u64,
    },
    /// An explicitly registered archiver publishes regardless of Raft role.
    /// Use when only a selected replica owns archive publication.
    LocalReplica,
}

impl CellGroupArchivePublisher {
    fn validate(self) -> bool {
        match self {
            Self::GroupLeader { retry_interval_ms } => (10..=60_000).contains(&retry_interval_ms),
            Self::LocalReplica => true,
        }
    }

    fn retry_interval_ms(self, ordinary: u64) -> u64 {
        match self {
            Self::GroupLeader { retry_interval_ms } => ordinary.max(retry_interval_ms),
            Self::LocalReplica => ordinary,
        }
    }
}

/// Share all admission pools across this node's registrations. The binding must
/// already be initialized in the namespace catalog. The controller owns and
/// closes the private verifier store after joining archive work. Use fresh stores
/// on restart. No application callback is needed for background publication.
#[derive(Clone)]
pub struct CellGroupArchiveRegistration {
    pub publisher: CellGroupArchivePublisher,
    pub directory: RangeDirectory,
    pub birth: CellGroupBirth,
    pub io: CellGroupArchivePool,
    pub owners: CellGroupArchiveUploadPool,
    pub tails: CellGroupArchiveTailPool,
    pub checkpoints: CellGroupCheckpointPool,
    pub store: CellGroupArchiveStore,
    pub scratch: cellule_ltx::stream_snapshot::ScratchPool,
    pub scratch_directory: std::path::PathBuf,
}

#[derive(Clone, Default)]
pub struct CellGroupArchiveStatus {
    /// Last complete cut verified/published by this owner. Advisory historical
    /// metadata only; a consumer still needs a retained physical coverage proof.
    pub published: Option<GroupManifest>,
    pub attempts: u64,
    pub error: Option<Arc<CellGroupArchiveControlError>>,
    pub stopped: bool,
}

pub struct CellGroupArchiveCall {
    reply: oneshot::Receiver<Delivery<(), CellGroupArchiveControlError>>,
}

impl CellGroupArchiveCall {
    /// Caller cancellation does not cancel the admitted archive owner.
    pub async fn response(self) -> std::result::Result<(), Arc<CellGroupArchiveControlError>> {
        self.reply
            .await
            .map_err(|_| Arc::new(Error::Stopped))?
            .result
    }
}

pub(super) struct Request {
    registration: CellGroupArchiveRegistration,
    activation: Arc<ArchiveActivation>,
    reply: RegistrationReply,
}

struct RegistrationReply {
    sender: oneshot::Sender<Delivery<(), CellGroupArchiveControlError>>,
    permit: Arc<crate::raft::budget::Permit>,
}

impl RegistrationReply {
    fn send(self, result: std::result::Result<(), Arc<CellGroupArchiveControlError>>) {
        let _ = self.sender.send(Delivery {
            result,
            _permit: self.permit,
        });
    }
}

impl CellGroupController {
    /// Install background archival for an already attached group. Admission is
    /// node-bounded and survives response cancellation. This never enables S3
    /// acknowledgements or authorizes local log reclamation.
    pub fn archive(
        &self,
        registration: CellGroupArchiveRegistration,
    ) -> Result<CellGroupArchiveCall> {
        let shared = &self.handle.0;
        if !registration.publisher.validate() {
            return Err(Error::Invalid("archive publisher retry interval"));
        }
        if shared.closing.load(Ordering::Acquire) {
            return Err(Error::Stopped);
        }
        let group = registration.birth.route().history;
        if !shared.groups.contains(&group).map_err(Error::Runtime)? {
            return Err(Error::Runtime(RuntimeError::NotFound));
        }
        let local = shared
            .runtime
            .log()
            .cell_group(&group)
            .map_err(|error| Error::Runtime(error.into()))?;
        if local
            .group_manifest()
            .map_err(|error| Error::Runtime(error.into()))?
            .as_ref()
            .is_none_or(|marker| marker.route() != registration.birth.route())
        {
            return Err(Error::Invalid("archive registration local group birth"));
        }
        if registration.store.route() != registration.birth.route()
            || !registration.scratch_directory.is_absolute()
            || registration.scratch_directory.as_os_str().len() > 4096
        {
            return Err(Error::Invalid("archive registration binding/path"));
        }
        let permit = shared
            .commands
            .acquire(8192)
            .ok_or(Error::Runtime(RuntimeError::Overloaded))?;
        let activation = local
            .archive_compaction
            .begin_activation()
            .map_err(|error| Error::Runtime(error.into()))?;
        let (reply, receiver) = oneshot::channel();
        shared
            .requests
            .try_send(requests::Request::Archive(Box::new(Request {
                registration,
                activation,
                reply: RegistrationReply {
                    sender: reply,
                    permit: Arc::new(permit),
                },
            })))
            .map_err(|error| match error {
                tokio::sync::mpsc::error::TrySendError::Closed(_) => Error::Stopped,
                tokio::sync::mpsc::error::TrySendError::Full(_) => {
                    Error::Runtime(RuntimeError::Overloaded)
                }
            })?;
        Ok(CellGroupArchiveCall { reply: receiver })
    }

    pub fn archive_status(
        &self,
        group: GroupHistory,
    ) -> std::result::Result<Option<CellGroupArchiveStatus>, RuntimeError> {
        Ok(self
            .handle
            .0
            .archives
            .lock()
            .map_err(|_| RuntimeError::Closed)?
            .get(&group)
            .cloned())
    }
}

// A scheduling hint scoped to one registered history. It grants no proof.
fn coalesces_persistence(
    applied: Option<LogIndex>,
    published: Option<LogIndex>,
    persisted: LogIndex,
) -> bool {
    applied
        .zip(published)
        .is_some_and(|(seen, covered)| persisted <= seen && seen <= covered)
}

/// Part of a log bank that brings the next background publication of a leader
/// forward. A follower releases a cut only after the leader archived a later
/// one, so its log grows across two publications and needs room for both. It
/// asks early for the leader's newest archive only when half of the bank is
/// full, because most such requests would find nothing new.
const LEADER_LOG_SHARE: usize = 4;
const FOLLOWER_LOG_SHARE: usize = 2;

/// Shortest time between two background publications of one group.
const HURRY_MS: u64 = 1000;

/// Give the next background cut a chance to release its predecessor under
/// the same fresh directory check. Never change the publication interval.
const RETIRE_COALESCE_MS: u64 = 2_000;

fn defer_quiet_release(now: u64, deadline: u64, quiet: bool, filling: bool) -> bool {
    quiet && !filling && now < deadline
}

/// A follower that has caught up does not need to race the publisher
/// for the registry on the first ordinary apply. Arm once per burst so
/// sustained writes cannot keep moving the deadline. This is a scheduling
/// hint only. No authority, reservation or verification is shared.
#[derive(Default)]
struct Adoption {
    after: u64,
}

impl Adoption {
    fn applied(&mut self, now: u64, first: bool, urgent: bool, spread: impl FnOnce() -> u64) {
        if urgent {
            self.after = 0;
        } else if first {
            self.after = now.saturating_add(spread());
        }
    }

    fn waits(&self, now: u64, filling: bool) -> bool {
        !filling && now < self.after
    }
}

struct Entry {
    execution: ControllerExecution,
    registration: CellGroupArchiveRegistration,
    activation: Option<Arc<ArchiveActivation>>,
    context: Option<job::Context>,
    reply: Option<RegistrationReply>,
    queued: bool,
    latest_applied: Option<LogIndex>,
    published_index: Option<LogIndex>,
    maintenance_pending: bool,
    retire_after: u64,
    adoption: Adoption,
    // Only independent work (open, apply, maintenance or reconciliation).
    // A proof waiter can leave for the proof lane without creating new debt.
    dirty: bool,
    fatal: bool,
    stopping: bool,
    retry_at: u64,
    // This replica's retained entries, and whether they last filled enough of
    // their bank to bring the next background publication forward.
    log: Option<Arc<GroupLogRetention>>,
    filling: bool,
    // Role sampled by the last attempt. It schedules work and proves nothing.
    leads: bool,
    // Earliest such publication, so a log that stays full is not a busy loop.
    hurry_at: u64,
    capacity_wait: Option<CapacityWait>,
    // Armed only by a new foreground batch, consumed by publication launch.
    // Returned proof work must not renew an immediate retry.
    foreground_wake: bool,
    waiters: Vec<settlement::Request>,
    proof_queued: bool,
    proof_retry_at: u64,
    // Weak identity is only a progress notification, never a retained proof.
    proof_progress: Option<CoverageIdentity>,
}

impl Entry {
    fn new(
        registration: CellGroupArchiveRegistration,
        activation: Arc<ArchiveActivation>,
        reply: Option<RegistrationReply>,
        shared: &Shared,
    ) -> Self {
        let group = registration.birth.route().history;
        Self {
            execution: ControllerExecution::new(shared.domain.clone()),
            log: shared
                .runtime
                .log()
                .cell_group(&group)
                .ok()
                .and_then(|group| group.log_retention().cloned()),
            registration,
            activation: Some(activation),
            context: None,
            reply,
            queued: true,
            latest_applied: None,
            published_index: None,
            maintenance_pending: false,
            retire_after: 0,
            adoption: Adoption::default(),
            dirty: true,
            fatal: false,
            stopping: false,
            retry_at: 0,
            filling: false,
            leads: false,
            hurry_at: 0,
            capacity_wait: None,
            foreground_wake: false,
            waiters: Vec::new(),
            proof_queued: false,
            proof_retry_at: 0,
            proof_progress: None,
        }
    }

    fn quiet(&self) -> bool {
        self.latest_applied
            .zip(self.published_index)
            .is_some_and(|(applied, published)| applied <= published)
    }

    fn defers_release(&self, now: u64) -> bool {
        self.maintenance_pending
            && defer_quiet_release(now, self.retire_after, self.quiet(), self.filling)
    }

    fn needs_turn(&self) -> bool {
        self.dirty || !self.waiters.is_empty()
    }

    fn observe_log(&mut self) {
        let share = if self.leads {
            LEADER_LOG_SHARE
        } else {
            FOLLOWER_LOG_SHARE
        };
        self.filling = self
            .log
            .as_ref()
            .is_some_and(|log| log.filled(share).unwrap_or(false));
    }

    /// Whether this entry still waits for its next attempt. The log can only
    /// shrink after the archive covers it, so one that fills does not wait for
    /// the whole background interval. A checkpoint may have released it since
    /// it was last observed.
    fn waits(&mut self, now: u64) -> bool {
        if self.retry_at <= now {
            return false;
        }
        if self.filling && self.hurry_at <= now {
            self.observe_log();
        }
        !self.filling || self.hurry_at > now
    }

    /// Schedule the next attempt `delay` from now, or sooner for a full log.
    fn delay(&mut self, now: u64, delay: u64) {
        self.retry_at = now.saturating_add(delay);
        self.hurry_at = now.saturating_add(delay.min(HURRY_MS));
    }

    // Both selectors share one queue. Prune before classifying, including
    // when every waiter was taken by a separately joined proof attempt.
    fn keep_queued(&mut self, now: u64) -> bool {
        settlement::prune(&mut self.waiters, now);
        if self.fatal || self.stopping || !self.needs_turn() {
            self.queued = false;
            self.foreground_wake = false;
            return false;
        }
        true
    }
}

/// What a replica reports after an attempt.
struct Observed {
    applied: LogIndex,
    leads: bool,
}

pub(super) struct PublicationCompleted {
    group: GroupHistory,
    context: Option<job::Context>,
    result: Result<GroupManifest>,
    maintenance_pending: bool,
    defer_release: bool,
    observation: std::result::Result<Observed, RuntimeError>,
    waiters: Vec<settlement::Request>,
    coverage: Option<CellGroupArchiveCoverage>,
    capacity_wait: Option<CapacityWait>,
}

pub(super) struct ProofCompleted {
    group: GroupHistory,
    waiters: Vec<settlement::Request>,
    progress: Option<CoverageIdentity>,
}

pub(super) enum Completed {
    Publication(Box<PublicationCompleted>),
    Proof(ProofCompleted),
    Maintenance(Box<maintenance::Completed>),
}

impl Completed {
    /// The group whose coverage this completion verified. Only a physically
    /// verified cut can wake local compaction. An older retained proof may
    /// differ from the advisory head of the same job.
    pub(super) fn confirmed(&self) -> Option<GroupHistory> {
        match self {
            Self::Publication(done) if done.coverage.is_some() => Some(done.group),
            _ => None,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
enum PublicationLane {
    Primary,
    Foreground,
}

#[derive(Default)]
pub(super) struct Manager {
    // Private request order seals a verification's cohort independently of
    // caller deadlines and without granting authority from a published marker.
    admissions: reuse::Admissions,
    entries: BTreeMap<GroupHistory, Entry>,
    queue: PublicationQueue,
    job: Option<BoxFuture<'static, PublicationCompleted>>,
    active_group: Option<GroupHistory>,
    // The second slot can serve a waiting output for another group while the
    // first publication is entered. Both use the existing physical budgets
    // and each group still has one journal writer.
    foreground_job: Option<BoxFuture<'static, PublicationCompleted>>,
    foreground_group: Option<GroupHistory>,
    proof_job: Option<BoxFuture<'static, ProofCompleted>>,
    proof_group: Option<GroupHistory>,
    maintenance_job: Option<BoxFuture<'static, maintenance::Completed>>,
    maintenance_group: Option<GroupHistory>,
    proof_queue: VecDeque<GroupHistory>,
    capacity_waits: BTreeSet<GroupHistory>,
    // One node-wide completed verification lets covered observations share the
    // actual admitted proof across idle gaps and predecessor cleanup. It stays
    // charged to its original physical bank. A publication launch takes it and
    // drops it before new verification; retirement and shutdown also clear it.
    handoff: Option<(
        GroupHistory,
        Arc<crate::raft::cell_groups::archive::CachedCoverage>,
    )>,
}

impl Manager {
    pub(super) fn contains(&self, group: &GroupHistory) -> bool {
        self.entries.contains_key(group)
    }

    pub fn request(&mut self, request: Request, shared: &Shared) {
        let group = request.registration.birth.route().history;
        match shared.groups.contains(&group) {
            Ok(true) => (),
            result => {
                request.reply.send(Err(Arc::new(Error::Runtime(
                    result.err().unwrap_or(RuntimeError::NotFound),
                ))));
                return;
            }
        }
        if self.entries.contains_key(&group) || self.entries.len() >= shared.limits.max_groups {
            request.reply.send(Err(Arc::new(Error::Invalid(
                "duplicate/full archive roster",
            ))));
            return;
        }
        {
            let mut statuses = shared.archives.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(error) = shared.foregrounds.register(group) {
                request.reply.send(Err(Arc::new(Error::Runtime(error))));
                return;
            }
            statuses.insert(group, CellGroupArchiveStatus::default());
        }
        self.entries.insert(
            group,
            Entry::new(
                request.registration,
                request.activation,
                Some(request.reply),
                shared,
            ),
        );
        self.queue.enqueue(group);
    }

    pub fn provision(
        &mut self,
        registration: CellGroupArchiveRegistration,
        shared: &Shared,
    ) -> std::result::Result<(), CellGroupControllerError> {
        let group = registration.birth.route().history;
        if self.entries.contains_key(&group) || self.entries.len() >= shared.limits.max_groups {
            return Err(CellGroupControllerError::Invalid(
                "duplicate/full provisioned archive roster",
            ));
        }
        let local = shared
            .runtime
            .log()
            .cell_group(&group)
            .map_err(RuntimeError::from)?;
        let activation = local
            .archive_compaction
            .begin_activation()
            .map_err(RuntimeError::from)?;
        {
            let mut statuses = shared
                .archives
                .lock()
                .map_err(|_| CellGroupControllerError::Closed)?;
            shared.foregrounds.register(group)?;
            statuses.insert(group, CellGroupArchiveStatus::default());
        }
        // The physical group/preparation already holds bounded admission. This
        // internal handoff consumes no second ordinary command slot or waiter.
        self.entries
            .insert(group, Entry::new(registration, activation, None, shared));
        self.queue.enqueue(group);
        Ok(())
    }

    pub fn root_persisted(&mut self, group: GroupHistory, manifest: &GroupManifest, now: u64) {
        let index = manifest.position().index;
        // An archive drive can itself flush a lazy root. Its notification
        // can arrive after publication has already observed that application.
        // Leave existing work, including proofs and retirement, untouched.
        let Some(entry) = self.entries.get(&group) else {
            return;
        };
        if !coalesces_persistence(entry.latest_applied, entry.published_index, index) {
            self.applied(group, manifest, now);
        }
    }

    pub fn applied(&mut self, group: GroupHistory, manifest: &GroupManifest, now: u64) {
        use rand::Rng as _;
        let index = manifest.position().index;
        if let Some(entry) = self.entries.get_mut(&group) {
            let first =
                entry.quiet() && entry.published_index.is_some_and(|covered| index > covered);
            let urgent = entry.leads
                || entry.registration.publisher == CellGroupArchivePublisher::LocalReplica
                || manifest.source_seal().is_some()
                || manifest.membership_revision() == index.get();
            entry.adoption.applied(now, first, urgent, || {
                crate::asyncrt::rng("archive-follower-adoption").gen_range(250..=750)
            });
            entry.latest_applied = Some(
                entry
                    .latest_applied
                    .map_or(index, |previous| previous.max(index)),
            );
            if !entry.fatal {
                entry.dirty = true;
                entry.observe_log();
                if !entry.queued {
                    entry.queued = true;
                    self.queue.enqueue(group);
                }
            }
        }
    }

    pub fn settle(&mut self, mut request: settlement::Request, now: u64) {
        let group = request.route.history;
        let Some(entry) = self.entries.get_mut(&group) else {
            request.fail(Arc::new(Error::Runtime(RuntimeError::NotReady)));
            return;
        };
        if entry.fatal || entry.stopping || entry.registration.birth.route() != &request.route {
            request.fail(Arc::new(Error::Invalid(
                "S3 archive registration unavailable/changed",
            )));
            return;
        }
        let Some(admission) = self.admissions.admit() else {
            request.fail(Arc::new(Error::Runtime(RuntimeError::Overloaded)));
            return;
        };
        request.admit(admission);
        // One newly waiting foreground proof bypasses background coalescing.
        // Further waiters share that attempt and its bounded retry schedule.
        // An expired/cancelled predecessor is no longer part of this cohort;
        // its leftover queue row must not suppress a fresh request's wake.
        settlement::prune(&mut entry.waiters, now);
        if entry.waiters.is_empty() {
            entry.retry_at = 0;
            entry.proof_retry_at = 0;
            entry.foreground_wake = true;
        }
        entry.waiters.push(request);
        if !entry.proof_queued {
            entry.proof_queued = true;
            self.proof_queue.push_back(group);
        }
        if !entry.queued {
            entry.queued = true;
            self.queue.enqueue(group);
        }
    }

    /// Only actual failed foreground admissions wait here. Background work,
    /// store locks, remote conflicts and cleanup retain their timer cadence.
    pub fn capacity_released(&self) -> Option<BoxFuture<'static, GroupHistory>> {
        if self.capacity_waits.is_empty() {
            return None;
        }
        let waits: FuturesUnordered<BoxFuture<'static, GroupHistory>> = self
            .capacity_waits
            .iter()
            .filter_map(|group| {
                let entry = self.entries.get(group)?;
                let wait = entry.capacity_wait.clone()?;
                let group = *group;
                Some(Box::pin(async move {
                    wait.released().await;
                    group
                }) as BoxFuture<'static, GroupHistory>)
            })
            .collect();
        Some(Box::pin(async move {
            let mut waits = waits;
            match waits.next().await {
                Some(group) => group,
                None => std::future::pending().await,
            }
        }))
    }

    pub fn wake_capacity(&mut self, group: GroupHistory, now: u64) {
        self.capacity_waits.remove(&group);
        let Some(entry) = self.entries.get_mut(&group) else {
            return;
        };
        let released = entry.capacity_wait.take().is_some();
        settlement::prune(&mut entry.waiters, now);
        if released && !entry.waiters.is_empty() && !entry.fatal && !entry.stopping {
            // Advisory progress only. Launch still acquires real credit and
            // checks current authority, closure, receipt and original deadline.
            entry.retry_at = 0;
            if !entry.queued {
                entry.queued = true;
                self.queue.enqueue(group);
            }
        }
    }

    pub fn running(&self) -> bool {
        self.job.is_some()
            || self.foreground_job.is_some()
            || self.proof_job.is_some()
            || self.maintenance_job.is_some()
    }

    pub async fn next(&mut self) -> Completed {
        let (publication, foreground, proof, maintenance) = (
            self.job.as_mut(),
            self.foreground_job.as_mut(),
            self.proof_job.as_mut(),
            self.maintenance_job.as_mut(),
        );
        let publication = async {
            match publication {
                Some(job) => job.await,
                None => std::future::pending().await,
            }
        };
        let proof = async {
            match proof {
                Some(job) => job.await,
                None => std::future::pending().await,
            }
        };
        let foreground = async {
            match foreground {
                Some(job) => job.await,
                None => std::future::pending().await,
            }
        };
        let maintenance = async {
            match maintenance {
                Some(job) => job.await,
                None => std::future::pending().await,
            }
        };
        crate::asyncrt::select! {
            completed = publication => Completed::Publication(Box::new(completed)),
            completed = foreground => Completed::Publication(Box::new(completed)),
            completed = proof => Completed::Proof(completed),
            completed = maintenance => Completed::Maintenance(Box::new(completed)),
        }
    }

    fn launch_proof(&mut self, now: u64) {
        if self.proof_job.is_some() {
            return;
        }
        for _ in 0..self.proof_queue.len() {
            let group = self.proof_queue.pop_front().expect("archive proof queue");
            let entry = self.entries.get_mut(&group).expect("archive proof owner");
            entry.proof_queued = false;
            settlement::prune(&mut entry.waiters, now);
            if entry.waiters.is_empty() || entry.fatal || entry.stopping {
                continue;
            }
            if now < entry.proof_retry_at {
                entry.proof_queued = true;
                self.proof_queue.push_back(group);
                continue;
            }
            let coverage = entry
                .context
                .as_ref()
                .map(|context| {
                    settlement::oldest_admission(&entry.waiters)
                        .and_then(|admission| job::live(context, admission))
                })
                .transpose();
            let coverage = match coverage {
                Ok(Some(Some(coverage))) => coverage,
                Ok(_) => {
                    entry.proof_queued = true;
                    self.proof_queue.push_back(group);
                    continue;
                }
                Err(error) => {
                    let error = Arc::new(error);
                    for request in entry.waiters.drain(..) {
                        request.fail(error.clone());
                    }
                    continue;
                }
            };
            let mut selected = Vec::new();
            let mut waiting = Vec::new();
            for request in entry.waiters.drain(..) {
                let allowed = request.admission().and_then(|admission| {
                    entry
                        .context
                        .as_ref()
                        .expect("live archive context")
                        .uses
                        .allows(&coverage, admission)
                });
                let allowed = match allowed {
                    Ok(allowed) => allowed,
                    Err(error) => {
                        request.fail(Arc::new(error));
                        continue;
                    }
                };
                if selected.len() < 32
                    && allowed
                    && request.may_reuse(coverage.marker().position().index)
                {
                    selected.push(request);
                } else {
                    waiting.push(request);
                }
            }
            entry.waiters = waiting;
            if !entry.waiters.is_empty() {
                entry.proof_queued = true;
                self.proof_queue.push_back(group);
            }
            if selected.is_empty() {
                continue;
            }
            let context = entry.context.clone().expect("live archive context");
            let registration = entry.registration.clone();
            let execution = entry.execution.clone();
            // One node-wide batch reuses an already admitted physical cut. It
            // does not allocate verification capacity or wait behind remote
            // predecessor cleanup on the publication lane. Retain its joined
            // ownership before the controller can observe group retirement.
            let work = execution.retain();
            let progress = entry.proof_progress.clone();
            self.proof_group = Some(group);
            self.proof_job = Some(Box::pin(async move {
                let _work = work;
                let mut waiters = selected;
                let result = std::panic::AssertUnwindSafe(async {
                    let retained = job::verify_retained(&context, &execution, coverage).await?;
                    waiters = settlement::prove(
                        std::mem::take(&mut waiters),
                        &context,
                        &registration,
                        &retained.coverage,
                        &execution,
                        None,
                    )
                    .await;
                    Ok::<_, Error>(())
                })
                .catch_unwind()
                .await
                .unwrap_or(Err(Error::Invalid("archive proof job panicked")));
                if let Err(error) = result {
                    if !retryable(&error) {
                        let error = Arc::new(error);
                        for request in waiters.drain(..) {
                            request.fail(error.clone());
                        }
                    }
                }
                ProofCompleted {
                    group,
                    waiters,
                    progress,
                }
            }));
            break;
        }
    }

    fn complete_proof(
        &mut self,
        completed: ProofCompleted,
        shared: &Shared,
        now: u64,
        closing: bool,
    ) {
        self.proof_job = None;
        self.proof_group = None;
        let entry = self
            .entries
            .get_mut(&completed.group)
            .expect("completed archive proof owner");
        if closing || entry.stopping || entry.fatal {
            for request in completed.waiters {
                request.fail(Arc::new(Error::Stopped));
            }
            return;
        }
        let uncovered = !completed.waiters.is_empty();
        entry.waiters.extend(completed.waiters);
        settlement::prune(&mut entry.waiters, now);
        if !entry.waiters.is_empty() {
            if !entry.queued {
                entry.queued = true;
                self.queue.enqueue(completed.group);
            }
            if !entry.proof_queued {
                entry.proof_queued = true;
                self.proof_queue.push_back(completed.group);
            }
        }
        // Busy reads may retry the same cut, but never spin independently of
        // the existing shared controller timer. Uncovered outputs remember the
        // cut they inspected and require a newer one for another proof batch.
        // A late batch must not restore backoff after a new physical
        // verification completed. Repeated handoffs of the same snapshot do
        // not renew this notification, and another group's delay is unrelated.
        let progressed = match (&entry.proof_progress, &completed.progress) {
            (Some(current), Some(previous)) => !current.same_snapshot(previous),
            (Some(_), None) => true,
            _ => false,
        };
        entry.proof_retry_at = if uncovered && !progressed {
            now.saturating_add(shared.limits.retry_interval_ms)
        } else {
            now
        };
    }

    fn publication_lane(&self) -> Option<PublicationLane> {
        match (self.job.is_some(), self.foreground_job.is_some()) {
            (false, _) => Some(PublicationLane::Primary),
            (true, false) => Some(PublicationLane::Foreground),
            (true, true) => None,
        }
    }

    pub fn launch(&mut self, runtime: &CellGroupRuntime, shared: &Shared, now: u64) {
        self.launch_proof(now);
        self.launch_maintenance(runtime, shared, now);
        let Some(lane) = self.publication_lane() else {
            return;
        };
        // A proof batch temporarily owns its requests outside the entry. That
        // group remains foreground while the independent proof lane is active.
        let proof_group = self.proof_group;
        let maintenance_group = self.maintenance_group;
        let active_group = self.active_group;
        let foreground_group = self.foreground_group;
        let entries = &mut self.entries;
        let Some(group) = self.queue.next(|group| {
            let Some(entry) = entries.get_mut(&group) else {
                return Eligibility::Remove;
            };
            if !entry.keep_queued(now) {
                return Eligibility::Remove;
            }
            if entry.waits(now)
                || maintenance_group == Some(group)
                || active_group == Some(group)
                || foreground_group == Some(group)
            {
                Eligibility::Blocked
            } else if entry.waiters.is_empty() && proof_group != Some(group) {
                if lane == PublicationLane::Foreground
                    || entry.adoption.waits(now, entry.filling)
                    || entry.defers_release(now)
                    || shared.foregrounds.blocks(group, now)
                {
                    Eligibility::Blocked
                } else {
                    Eligibility::Background
                }
            } else {
                Eligibility::Foreground
            }
        }) else {
            return;
        };
        let entry = self.entries.get_mut(&group).expect("archive roster entry");
        let background = entry.waiters.is_empty() && proof_group != Some(group);
        if background {
            shared.foregrounds.background_started(group);
        }
        entry.queued = false;
        entry.foreground_wake = false;
        entry.dirty = false;
        entry.adoption = Adoption::default();
        let observed_head = shared
            .archives
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get_mut(&group)
            .and_then(|status| {
                status.attempts = status.attempts.saturating_add(1);
                status.published.clone()
            })
            .filter(|_| entry.context.is_some());
        entry.capacity_wait = None;
        self.capacity_waits.remove(&group);
        let mut registration = entry.registration.clone();
        let activation = entry.activation.clone();
        let mut context = entry.context.clone();
        let execution = entry.execution.clone();
        let runtime = runtime.clone();
        let member = runtime
            .log()
            .cell_group(&group)
            .ok()
            .map(|local| local.identity().member.get());
        // Bound receipt SQL work per fair group turn, independently of the
        // node's potentially larger total command admission.
        let count = entry.waiters.len().min(32);
        let mut waiters: Vec<settlement::Request> = entry.waiters.drain(..count).collect();
        let capacity = if waiters.is_empty() {
            CapacityCapture::default()
        } else {
            CapacityCapture::new()
        };
        registration.tails.capture_capacity(capacity.clone());
        registration.checkpoints.capture_capacity(capacity.clone());
        let admitted_through = self.admissions.current();
        let handoff = self
            .handoff
            .take()
            .filter(|(selected, _)| *selected == group)
            .and_then(|(_, coverage)| coverage.take());
        tracing::debug!(target: "cellule::raft::group_archive", node = ?runtime.log().limits().node,
                group = ?group.group, stage = "launch", waiters = count);
        settlement::prune(&mut waiters, now);
        let work = async move {
            // Jobs cover only persisted roots. A refused request leaves the
            // lazily applied root to the owner's idle tick flush; failures
            // surface through the job's own runtime reads.
            let _ = runtime.persist_root(group).await;
            let mut maintenance_pending = false;
            let mut defer_release = false;
            let mut completed_coverage = None;
            let result = std::panic::AssertUnwindSafe(async {
                    if context.is_none() {
                        context = Some(
                            job::open(
                                &registration,
                                &runtime,
                                &execution,
                                activation.ok_or(Error::Invalid("missing archive activation"))?,
                            )
                            .await?,
                        );
                    }
                    // A reused registry already owns its bound payload pool.
                    // Refresh only this job's clone, including the default
                    // no-capture state for background publication.
                    context
                        .as_mut()
                        .expect("opened archive context")
                        .registry
                        .capture_payload_capacity(capacity.clone());
                    // `prove` indexed this live verification before completion.
                    // Reject known-old prefixes before remote birth/journal
                    // validation. Eligibility cannot settle a response; retained
                    // cuts still need that validation and the exact receipt.
                    let retained = if !waiters.is_empty() {
                        job::live(
                            context.as_ref().expect("opened archive context"),
                            settlement::oldest_admission(&waiters)?,
                        )?.filter(
                            |coverage| {
                                waiters.iter().any(|request| {
                                    request.may_reuse(coverage.marker().position().index)
                                })
                            },
                        )
                    } else {
                        None
                    };
                    if let Some(coverage) = retained {
                        let retained = job::verify_retained(
                            context.as_ref().expect("opened archive context"),
                            &execution,
                            coverage,
                        )
                        .await?;
                        confirm_coverage(&runtime, group, &retained.coverage)?;
                        tracing::debug!(target: "cellule::raft::group_archive", node = ?runtime.log().limits().node,
                            group = ?group.group, stage = "reuse", index = retained.coverage.marker().position().index.get(), waiters = waiters.len());
                        waiters = settlement::prove(
                            std::mem::take(&mut waiters),
                            context.as_ref().expect("opened archive context"),
                            &registration,
                            &retained.coverage,
                            &execution,
                            None,
                        )
                        .await;
                        if waiters.is_empty() {
                            maintenance_pending = retained.maintenance_pending;
                            completed_coverage = Some(retained.coverage);
                            return Ok(retained.published);
                        }
                        // Release this temporary reuse before asking for a new
                        // verification. Only real output owners may continue
                        // occupying the original pool admission.
                    }
                    // Keep the cut producer out of the enclosing controller's
                    // poll frame. It includes checkpoint decoding and several
                    // independently bounded upload and verification futures.
                    let driven = runtime
                        .log()
                        .performance()
                        .measure(
                            crate::raft::performance::Operation::ArchiveJob,
                            Box::pin(job::drive(
                                context.as_ref().expect("opened archive context"),
                                &registration,
                                &runtime,
                                &execution,
                                job::Demand {
                                    outputs: !waiters.is_empty(),
                                    required_prefix: settlement::required_prefix(&waiters),
                                    observed_head,
                                },
                                handoff,
                                admitted_through,
                            )),
                        )
                        .await?;
                    let driven = match driven {
                        job::Outcome::Verified(driven) => driven,
                        // This advisory completion cannot settle a waiter or
                        // advance compaction; it owns no physical coverage.
                        job::Outcome::Maintenance(published) => return Ok(published),
                    };
                    maintenance_pending = driven.maintenance_pending;
                    defer_release = background && driven.selected_predecessor && maintenance_pending;
                    let coverage = driven.coverage;
                    confirm_coverage(&runtime, group, &coverage)?;
                    tracing::debug!(target: "cellule::raft::group_archive", node = ?runtime.log().limits().node,
                        group = ?group.group, stage = "coverage", index = coverage.marker().position().index.get());
                    waiters = settlement::prove(
                        std::mem::take(&mut waiters),
                        context.as_ref().expect("opened archive context"),
                        &registration,
                        &coverage,
                        &execution,
                        driven.eligibility,
                    )
                    .await;
                    tracing::debug!(target: "cellule::raft::group_archive", node = ?runtime.log().limits().node,
                        group = ?group.group, stage = "settled", remaining = waiters.len());
                    completed_coverage = Some(coverage);
                    Ok(driven.published)
                })
                .catch_unwind()
                .await
                .unwrap_or(Err(Error::Invalid("archive job panicked")));
            // Reconciliation may have recovered an older head while all
            // newer apply events were already consumed before this job.
            // Observe the owner after the attempt so an idle final tail
            // cannot disappear when the dirty flag was cleared at launch.
            let observation = runtime.status(group).await.map(|status| Observed {
                applied: status.applied.index,
                leads: member.is_some() && status.leader == member,
            });
            PublicationCompleted {
                group,
                context,
                result,
                maintenance_pending,
                defer_release,
                observation,
                waiters,
                coverage: completed_coverage,
                capacity_wait: capacity.take(),
            }
        };
        let publication: BoxFuture<'static, PublicationCompleted> = Box::pin(
            crate::raft::object_attribution::publication(background, work),
        );
        if lane == PublicationLane::Foreground {
            self.foreground_group = Some(group);
            self.foreground_job = Some(publication);
        } else {
            self.active_group = Some(group);
            self.job = Some(publication);
        }
    }

    pub fn complete(&mut self, completed: Completed, shared: &Shared, now: u64, closing: bool) {
        match completed {
            Completed::Publication(completed) => {
                self.complete_publication(*completed, shared, now, closing)
            }
            Completed::Proof(completed) => self.complete_proof(completed, shared, now, closing),
            Completed::Maintenance(completed) => {
                self.complete_maintenance(*completed, shared, now, closing)
            }
        }
    }

    fn complete_publication(
        &mut self,
        completed: PublicationCompleted,
        shared: &Shared,
        now: u64,
        closing: bool,
    ) {
        if self.foreground_group == Some(completed.group) {
            self.foreground_job = None;
            self.foreground_group = None;
        } else {
            assert_eq!(self.active_group, Some(completed.group));
            self.job = None;
            self.active_group = None;
        }
        self.handoff = None;
        self.capacity_waits.remove(&completed.group);
        let admitted_through = self.admissions.current();
        let entry = self
            .entries
            .get_mut(&completed.group)
            .expect("completed archive owner");
        entry.context = completed.context;
        entry.capacity_wait = None;
        entry.maintenance_pending = completed.maintenance_pending;
        entry.retire_after = 0;
        let retry_interval = entry
            .registration
            .publisher
            .retry_interval_ms(shared.limits.retry_interval_ms);
        settlement::prune(&mut entry.waiters, now);
        entry.waiters.extend(completed.waiters);
        settlement::prune(&mut entry.waiters, now);
        let result = completed.result.and_then(|marker| {
            if let Some(coverage) = &completed.coverage {
                entry
                    .context
                    .as_ref()
                    .ok_or(Error::Invalid("missing archive completion context"))?
                    .uses
                    .seal(coverage, admitted_through)?;
            }
            Ok(marker)
        });
        let mut statuses = shared
            .archives
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let status = statuses.get_mut(&completed.group).expect("archive status");
        match result {
            Ok(marker) => {
                // Defer only quiet, journaled cleanup after a successful
                // background selection. Waiters, proof work and a newer cut
                // bypass this grace period. Recovery never inherits it.
                if completed.defer_release
                    && matches!(
                        entry.registration.publisher,
                        CellGroupArchivePublisher::GroupLeader { .. }
                    )
                {
                    entry.retire_after = now.saturating_add(RETIRE_COALESCE_MS);
                }
                let covered = marker.position().index;
                entry.published_index = Some(covered);
                status.published = Some(marker);
                status.error = None;
                if let Some(coverage) = &completed.coverage {
                    let progress = coverage.identity();
                    if !entry
                        .proof_progress
                        .as_ref()
                        .is_some_and(|previous| previous.same_snapshot(&progress))
                    {
                        // Wake only this owner. Actual proof selection still
                        // checks admission, authority and each exact receipt.
                        entry.proof_retry_at = now;
                        entry.proof_progress = Some(progress);
                    }
                }
                if completed.maintenance_pending {
                    // Cached output does not complete durable publication or
                    // retirement work. Keep its bounded retry cadence even
                    // when no further commands or apply events arrive.
                    entry.delay(now, retry_interval);
                }
                match completed.observation {
                    Ok(Observed { applied, leads }) => {
                        entry.leads = leads;
                        let latest = entry
                            .latest_applied
                            .map_or(applied, |seen| seen.max(applied));
                        entry.latest_applied = Some(latest);
                        entry.dirty = latest > covered || completed.maintenance_pending;
                    }
                    Err(error) => {
                        let error = Error::Runtime(error);
                        entry.fatal = !retryable(&error);
                        status.stopped = entry.fatal;
                        entry.dirty = true;
                        let delay = if entry.waiters.is_empty() {
                            retry_interval
                        } else {
                            shared.limits.retry_interval_ms
                        };
                        entry.delay(now, delay);
                        status.error = Some(Arc::new(error));
                    }
                }
            }
            Err(error) => {
                entry.maintenance_pending = false;
                entry.fatal = !retryable(&error);
                if !entry.fatal && !entry.waiters.is_empty() {
                    entry.capacity_wait = completed.capacity_wait;
                    if entry.capacity_wait.is_some() {
                        self.capacity_waits.insert(completed.group);
                    }
                }
                status.stopped = entry.fatal;
                entry.dirty = true;
                let delay = if entry.waiters.is_empty() {
                    retry_interval
                } else {
                    shared.limits.retry_interval_ms
                };
                entry.delay(now, delay);
                status.error = Some(Arc::new(error));
            }
        }
        if entry.foreground_wake && !entry.fatal {
            // A new batch arrived after this publication consumed its wake.
            // The older completion must not overwrite that immediate attempt.
            // Proof-lane requeues never arm this one-shot wakeup.
            entry.retry_at = 0;
        }
        if entry.context.is_some() || entry.fatal {
            entry.activation.take();
        }
        if entry.fatal {
            let error = status
                .error
                .clone()
                .unwrap_or_else(|| Arc::new(Error::Stopped));
            for request in entry.waiters.drain(..) {
                request.fail(error.clone());
            }
        }
        if !closing && !entry.fatal && !entry.stopping {
            self.handoff = completed.coverage.map(|coverage| {
                let cache = crate::raft::cell_groups::archive::CachedCoverage::new(coverage);
                entry.registration.tails.remember_idle(&cache);
                entry.registration.checkpoints.remember_archive_idle(&cache);
                (completed.group, cache)
            });
        }
        if !entry.waiters.is_empty() && !entry.proof_queued {
            entry.proof_queued = true;
            self.proof_queue.push_back(completed.group);
        }
        if !entry.fatal
            && entry.waiters.is_empty()
            && matches!(
                entry.registration.publisher,
                CellGroupArchivePublisher::GroupLeader { .. }
            )
        {
            // Preserve the interval even after a quiet completion: a later
            // apply must not restart background verification immediately.
            // New foreground arrivals still clear retry_at in settle(). This
            // uses the shared timer, never a task/timer per group.
            entry.retry_at = entry.retry_at.max(now.saturating_add(retry_interval));
            entry.hurry_at = entry
                .hurry_at
                .max(now.saturating_add(retry_interval.min(HURRY_MS)));
            // Entries may be refused already, so do not wait for the next one.
            entry.observe_log();
        }
        if entry.needs_turn() && !entry.fatal && !entry.queued {
            entry.queued = true;
            self.queue.enqueue(completed.group);
        }
        if closing || entry.context.is_some() || entry.fatal {
            if let Some(reply) = entry.reply.take() {
                let result = if closing {
                    Err(Arc::new(Error::Stopped))
                } else if entry.context.is_some() {
                    Ok(())
                } else {
                    Err(status.error.clone().expect("failed archive initialization"))
                };
                reply.send(result);
            }
        }
    }

    pub(super) fn retire(&mut self, group: GroupHistory, shared: &Shared) -> bool {
        shared.foregrounds.forget(group);
        if self
            .handoff
            .as_ref()
            .is_some_and(|(selected, _)| *selected == group)
        {
            self.handoff = None;
        }
        self.capacity_waits.remove(&group);
        if let Some(entry) = self.entries.get_mut(&group) {
            entry.stopping = true;
            entry.capacity_wait = None;
        }
        if self.active_group == Some(group)
            || self.foreground_group == Some(group)
            || self.proof_group == Some(group)
            || self.maintenance_group == Some(group)
            || self
                .entries
                .get(&group)
                .is_some_and(|entry| !entry.execution.is_idle())
        {
            return false;
        }
        self.queue.remove(group);
        self.proof_queue.retain(|queued| *queued != group);
        if let Some(mut entry) = self.entries.remove(&group) {
            for request in entry.waiters.drain(..) {
                request.fail(Arc::new(Error::Stopped));
            }
            if let Some(reply) = entry.reply.take() {
                reply.send(Err(Arc::new(Error::Stopped)));
            }
            entry.registration.store.close();
        }
        if let Some(status) = shared
            .archives
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&group)
        {
            status.stopped = true;
        }
        true
    }

    pub async fn finish(&mut self, shared: &Shared) {
        self.capacity_waits.clear();
        self.handoff = None;
        let publication = self.job.take();
        let foreground = self.foreground_job.take();
        let proof = self.proof_job.take();
        let maintenance = self.maintenance_job.take();
        let ((publication, foreground), (proof, maintenance)) = futures_util::future::join(
            futures_util::future::join(
                async {
                    match publication {
                        Some(job) => Some(job.await),
                        None => None,
                    }
                },
                async {
                    match foreground {
                        Some(job) => Some(job.await),
                        None => None,
                    }
                },
            ),
            futures_util::future::join(
                async {
                    match proof {
                        Some(job) => Some(job.await),
                        None => None,
                    }
                },
                async {
                    match maintenance {
                        Some(job) => Some(job.await),
                        None => None,
                    }
                },
            ),
        )
        .await;
        if let Some(completed) = publication {
            self.complete_publication(completed, shared, 0, true);
        }
        if let Some(completed) = foreground {
            self.complete_publication(completed, shared, 0, true);
        }
        if let Some(completed) = proof {
            self.complete_proof(completed, shared, 0, true);
        }
        if let Some(completed) = maintenance {
            self.complete_maintenance(completed, shared, 0, true);
        }
        for (group, entry) in &mut self.entries {
            entry.execution.join().await;
            for request in entry.waiters.drain(..) {
                request.fail(Arc::new(Error::Stopped));
            }
            // A publication joined above may have selected a new head after
            // shutdown closed scheduling. Finish its unretained predecessor
            // before closing the verifier; retained outputs preserve durable
            // debt and remote I/O failures remain visible in archive status.
            if let Some(context) = &entry.context {
                if let Err(error) = job::finish(context, &entry.execution).await {
                    if let Some(status) = shared
                        .archives
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .get_mut(group)
                    {
                        status.error = Some(Arc::new(error));
                    }
                }
            }
            entry.execution.join().await;
            entry.registration.store.close();
            if let Some(reply) = entry.reply.take() {
                reply.send(Err(Arc::new(Error::Stopped)));
            }
        }
        self.entries.clear();
        shared.foregrounds.clear();
        for status in shared
            .archives
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values_mut()
        {
            status.stopped = true;
        }
    }
}

fn confirm_coverage(
    runtime: &CellGroupRuntime,
    group: GroupHistory,
    coverage: &CellGroupArchiveCoverage,
) -> Result<()> {
    let local = runtime
        .log()
        .cell_group(&group)
        .map_err(|error| Error::Runtime(error.into()))?;
    local
        .archive_compaction
        .confirm(&local, coverage)
        .map_err(|error| Error::Runtime(error.into()))
}

fn archive_retryable(error: &CellGroupArchiveError) -> bool {
    // Payload admission and I/O can fail during byte verification or exact pin/adoption
    // reconciliation. Retry through the existing journaled archive intent;
    // coverage still requires independently verified bytes. Missing/corrupt
    // payloads and failed journal barriers remain terminal.
    matches!(
        error,
        CellGroupArchiveError::Busy
            | CellGroupArchiveError::Timeout
            | CellGroupArchiveError::Conflict
            | CellGroupArchiveError::Expired
            | CellGroupArchiveError::Unconfirmed
            | CellGroupArchiveError::Storage(_)
            // These failures do not disprove a referenced payload. Resume the
            // journaled publication and verify its bytes again on the next
            // attempt. Missing, invalid and retired payloads stay fatal.
            | CellGroupArchiveError::Payload(
                CellGroupPayloadError::Overloaded
                    | CellGroupPayloadError::DeadlineExceeded
                    | CellGroupPayloadError::Unconfirmed
                    | CellGroupPayloadError::Conflict
                    | CellGroupPayloadError::Storage(_)
            )
            | CellGroupArchiveError::Checkpoint(
                CellGroupCheckpointError::NotReady
                    | CellGroupCheckpointError::Busy
                    | CellGroupCheckpointError::Authority(
                        RuntimeError::NotReady | RuntimeError::Overloaded
                    )
            )
    )
}

fn retryable(error: &Error) -> bool {
    match error {
        Error::Archive(error) | Error::Binding(CellGroupArchiveBindingError::Archive(error)) => {
            archive_retryable(error)
        }
        Error::Binding(CellGroupArchiveBindingError::Catalog(error)) => matches!(
            error,
            crate::raft::catalog::CatalogError::Storage(_)
                | crate::raft::catalog::CatalogError::Unconfirmed
        ),
        Error::Runtime(RuntimeError::Overloaded | RuntimeError::NotReady) => true,
        _ => false,
    }
}
