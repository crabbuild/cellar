// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Complete group checkpoints and committed tails in immutable object storage. Upload confirmation
//! and independently recovered physical state are separate capabilities. Neither
//! authorizes S3 settlement, log truncation, membership or disaster recovery.

pub use super::checkpoint::{
    CellGroupArchiveCheckpointReceiver, PreparedCellGroupArchiveCheckpoint,
};
use super::{checkpoint::wire, CellGroupCheckpoint, CellGroupCheckpointError, GroupManifest};
use crate::raft::budget::{Budget, Permit};
use cellule_logic::cell_group::GroupHistory;
use object_store::{path::Path, ObjectStore};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fmt, sync::Arc};

mod execution;
pub use execution::CellGroupArchiveExecution;
pub(crate) use execution::ControllerExecution;

mod cache;
pub(in crate::raft::cell_groups) mod capacity;
mod checkpoint;
mod checkpoint_packing;
pub(in crate::raft::cell_groups) use cache::{CacheEviction, CachedCoverage};
pub(in crate::raft::cell_groups) use publication::WeakCoverage;
mod data_store;
mod fleet;
pub use data_store::CellGroupArchiveStore;
pub use fleet::VerifiedFleetGroupArchiveCoverage;
mod collection;
mod graph;
mod object_reuse;
mod objects;
mod payloads;
mod publication;
pub use collection::{
    CellGroupArchiveCollectionLimits, CellGroupArchiveCollectionProgress,
    CellGroupArchiveCollectionReport, CellGroupArchiveCollectionScan,
};
pub(in crate::raft::cell_groups) use object_reuse::ObjectReuse;
pub use publication::{CellGroupArchiveCoverage, PreparedCellGroupArchivePublication};
pub(in crate::raft::cell_groups) use publication::{CoverageIdentity, CoverageUse};
mod upload;
pub use upload::{
    CellGroupArchiveUpload, CellGroupArchiveUploadLimits, CellGroupArchiveUploadPool,
};
mod ownership;
pub(in crate::raft::cell_groups) use ownership::AllocationStart;
pub(crate) use ownership::CellGroupArchiveAcquireOutcome;
pub(crate) use ownership::CellGroupArchiveAllocationPlan;
pub use ownership::{
    CellGroupArchiveCreation, CellGroupArchiveHold, CellGroupArchiveIntent,
    CellGroupArchiveRegistry, CellGroupArchiveUploadTicket, PreparedCellGroupArchiveCreation,
};
pub(in crate::raft::cell_groups) mod enrollment;
pub(in crate::raft::cell_groups) mod query;
pub(in crate::raft::cell_groups) mod receipt;
mod replay;
mod tail;
mod tail_admission;
mod tail_codec;
pub use replay::VerifiedCellGroupArchiveRecovery;
pub use tail::{CellGroupArchiveTailReference, CellGroupArchiveUploadedTail};
pub use tail_admission::{CellGroupArchiveTailLimits, CellGroupArchiveTailPool};

const DOMAIN: &str = "cellule-cell-group-archive-checkpoint-1";

// Transport stays at 64 KiB even when immutable objects span many fragments.
const CHUNK_BYTES: usize = 64 * 1024;
const CONTAINER_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
pub enum CellGroupArchiveError {
    Invalid(&'static str),
    Limit,
    Busy,
    Stopped,
    Timeout,
    Conflict,
    Expired,
    Unconfirmed,
    MissingRegistry,
    Checkpoint(CellGroupCheckpointError),
    Replay(crate::raft::execution::ExecutionError),
    Enrollment(super::EnrollmentError),
    Storage(object_store::Error),
    Worker(crate::asyncrt::TaskPanic),
    Payload(super::CellGroupPayloadError),
}

impl fmt::Display for CellGroupArchiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cell-group archive: {self:?}")
    }
}

impl std::error::Error for CellGroupArchiveError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Checkpoint(e) => Some(e),
            Self::Replay(e) => Some(e),
            Self::Enrollment(e) => Some(e),
            Self::Storage(e) => Some(e),
            Self::Worker(e) => Some(e),
            Self::Payload(e) => Some(e),
            _ => None,
        }
    }
}

impl From<CellGroupCheckpointError> for CellGroupArchiveError {
    fn from(error: CellGroupCheckpointError) -> Self {
        Self::Checkpoint(error)
    }
}

type Result<T> = std::result::Result<T, CellGroupArchiveError>;

/// Share one archive pool across this node's group jobs. Clones share admission.
/// Checkpoint source/receiver pools separately account physical closures/scratch.
#[derive(Clone, Copy, Debug)]
pub struct CellGroupArchiveLimits {
    pub max_operations: usize,
    pub max_retained_bytes: usize,
    pub max_index_bytes: usize,
    /// Maximum original wire fragments across all packed checkpoint objects.
    pub max_chunks: usize,
    pub max_checkpoint_bytes: u64,
    /// Deadline for a complete individual PUT or GET, including its body stream.
    pub io_timeout_ms: u64,
    /// Minimum interval between two background archive turns of one group. It
    /// bounds how far the archive trails acknowledged Quorum writes, and sets
    /// how many object-store requests a busy group costs. The first change
    /// after a quiet interval and writes that wait for S3 start at once, and a
    /// filling log brings the next turn forward.
    pub background_interval_ms: u64,
    /// Node-wide bytes of immutable archive objects that the node controller's
    /// completed verifications may retain, so that a later verification of the
    /// same group can use them instead of downloading them again. A copy is
    /// used only while the hold of the coverage that read it remains in the
    /// registry. Zero disables reuse.
    pub max_reused_bytes: usize,
    /// Consecutive verifications that may use one retained copy before the
    /// object is read from the store again. Zero disables reuse.
    pub max_object_reuses: u32,
}

impl Default for CellGroupArchiveLimits {
    fn default() -> Self {
        Self {
            max_operations: 2,
            max_retained_bytes: 56 * 1024 * 1024,
            max_index_bytes: 1024 * 1024,
            max_chunks: 4096,
            max_checkpoint_bytes: 256 * 1024 * 1024,
            io_timeout_ms: 10_000,
            background_interval_ms: 10_000,
            max_reused_bytes: 128 * 1024 * 1024,
            max_object_reuses: 16,
        }
    }
}

impl CellGroupArchiveLimits {
    fn workspace(self) -> Result<usize> {
        if !(1..=4096).contains(&self.max_operations)
            || !(1024..=8 * 1024 * 1024).contains(&self.max_index_bytes)
            || !(1..=65_536).contains(&self.max_chunks)
            || !(64 * 1024..=1024 * 1024 * 1024).contains(&self.max_checkpoint_bytes)
            || !(1..=60_000).contains(&self.io_timeout_ms)
            || !(10..=60_000).contains(&self.background_interval_ms)
            || self.max_reused_bytes as u64 > 16 << 30
            || self.max_object_reuses > 1024
        {
            return Err(CellGroupArchiveError::Limit);
        }
        // Decoded records, bounded encoded index, GET/PUT windows and transport
        // copies. Two large objects plus up to six small ones in each
        // ordered window, one page bundle, the packer and bounded channels.
        // The physical source or receiver has its own pool reservation.
        self.max_index_bytes
            .checked_mul(6)
            .and_then(|n| n.checked_add(self.max_chunks.checked_mul(2048)?))
            .and_then(|n| n.checked_add(14 * CONTAINER_BYTES))
            .ok_or(CellGroupArchiveError::Limit)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellGroupArchiveUsage {
    pub operations: usize,
    pub retained_bytes: usize,
}

/// An untrusted locator, suitable for persistence by a later archive-head owner.
/// Its digest authenticates the index bytes, not their complete recovery closure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CellGroupArchiveReference {
    registry: [u8; 32],
    generation: u64,
    digest: [u8; 32],
    length: u64,
}

impl CellGroupArchiveReference {
    pub fn registry(&self) -> [u8; 32] {
        self.registry
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    fn object(&self) -> objects::Object {
        objects::Object {
            registry: self.registry,
            generation: self.generation,
            digest: self.digest,
            length: self.length,
        }
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn length(&self) -> u64 {
        self.length
    }
}

/// Every referenced object was downloaded, hashed and physically recovered on
/// the destination. The contained checkpoint retains receiver-local pins. This
/// is a checkpoint-only proof, without a tail, published head or remote GC lease.
pub struct VerifiedCellGroupArchiveCheckpoint {
    reference: CellGroupArchiveReference,
    checkpoint: PreparedCellGroupArchiveCheckpoint,
}

impl VerifiedCellGroupArchiveCheckpoint {
    pub fn reference(&self) -> &CellGroupArchiveReference {
        &self.reference
    }

    pub fn checkpoint(&self) -> &PreparedCellGroupArchiveCheckpoint {
        &self.checkpoint
    }

    pub fn into_checkpoint(self) -> PreparedCellGroupArchiveCheckpoint {
        self.checkpoint
    }
}

/// Group-owned archive namespace. No synthetic cell identity is involved.
#[derive(Clone)]
pub struct CellGroupArchive {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    history: GroupHistory,
    limits: CellGroupArchiveLimits,
    budget: Arc<Budget>,
    workspace: usize,
    payloads: Option<Arc<super::CellGroupPayloadPool>>,
    reuse: object_reuse::ReuseBank,
    jobs: Arc<tokio::sync::Semaphore>,
}

/// Node-wide archive admission, shared by every group binding and both transfer
/// directions. Holding a group handle consumes no operation slot or I/O buffer.
#[derive(Clone)]
pub struct CellGroupArchivePool {
    limits: CellGroupArchiveLimits,
    budget: Arc<Budget>,
    workspace: usize,
    payloads: Option<Arc<super::CellGroupPayloadPool>>,
    reuse: object_reuse::ReuseBank,
    jobs: Arc<tokio::sync::Semaphore>,
}

impl CellGroupArchivePool {
    pub fn new(limits: CellGroupArchiveLimits) -> Result<Self> {
        let workspace = limits.workspace()?;
        if limits.max_retained_bytes < workspace {
            return Err(CellGroupArchiveError::Limit);
        }
        Ok(Self {
            limits,
            budget: Budget::new(limits.max_retained_bytes, limits.max_operations),
            workspace,
            payloads: None,
            reuse: object_reuse::ReuseBank::new(&limits),
            jobs: Arc::new(tokio::sync::Semaphore::new(limits.max_operations)),
        })
    }

    /// Set once during host construction, before binding any group.
    pub(crate) fn with_blocking_limit(mut self, jobs: usize) -> Result<Self> {
        if !(1..=4).contains(&jobs) {
            return Err(CellGroupArchiveError::Limit);
        }
        self.jobs = Arc::new(tokio::sync::Semaphore::new(jobs));
        Ok(self)
    }

    /// Bytes of verified objects currently retained or staged for reuse.
    #[cfg(test)]
    pub(crate) fn reused_bytes(&self) -> usize {
        self.reuse.retained_bytes()
    }

    pub(crate) fn background_interval_ms(&self) -> u64 {
        self.limits.background_interval_ms
    }

    /// Deadline for one complete archive PUT or GET, including its body.
    pub(crate) fn io_timeout_ms(&self) -> u64 {
        self.limits.io_timeout_ms
    }

    /// Resolves after an archive operation releases node-wide credit. Enable
    /// it before admitting, so a release that precedes the await still wakes.
    pub(crate) fn released(&self) -> tokio::sync::futures::Notified<'_> {
        self.budget.wake.notified()
    }

    /// Share the node's external-byte admission with foreground reads and
    /// publication. Archives containing external references require this pool.
    pub fn with_payloads(mut self, payloads: super::CellGroupPayloadPool) -> Self {
        self.payloads = Some(Arc::new(payloads));
        self
    }

    pub(crate) fn bind_payload_namespace(
        &self,
        namespace: &crate::raft::catalog::NamespaceCatalog,
    ) -> Result<()> {
        if let Some(pool) = &self.payloads {
            namespace
                .cell_payloads(pool)
                .map_err(|_| CellGroupArchiveError::Invalid("payload namespace capability"))?;
        }
        Ok(())
    }

    pub fn for_group(
        &self,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        history: GroupHistory,
    ) -> Result<CellGroupArchive> {
        if prefix.as_ref().len() > 4096 {
            return Err(CellGroupArchiveError::Limit);
        }
        let mut binding = Sha256::new();
        binding.update(b"cellule-cell-group-archive-history-1\0");
        binding.update(history.cluster.bytes());
        binding.update(history.namespace.bytes());
        binding.update(history.group.bytes());
        binding.update(history.incarnation.bytes());
        let prefix = prefix.child(DOMAIN).child(hex::encode(binding.finalize()));
        Ok(CellGroupArchive {
            store,
            prefix,
            history,
            limits: self.limits,
            budget: self.budget.clone(),
            workspace: self.workspace,
            payloads: self.payloads.clone(),
            reuse: self.reuse.clone(),
            jobs: self.jobs.clone(),
        })
    }

    pub fn usage(&self) -> CellGroupArchiveUsage {
        let (retained_bytes, operations) = self.budget.usage();
        CellGroupArchiveUsage {
            operations,
            retained_bytes,
        }
    }
}

impl CellGroupArchive {
    /// Advisory node-wide counters shared with every binding from this pool.
    pub fn usage(&self) -> CellGroupArchiveUsage {
        let (retained_bytes, operations) = self.budget.usage();
        CellGroupArchiveUsage {
            operations,
            retained_bytes,
        }
    }

    fn admit(&self) -> Result<Arc<Permit>> {
        self.budget
            .acquire(self.workspace)
            .map(Arc::new)
            .ok_or(CellGroupArchiveError::Busy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};
    use futures_util::FutureExt as _;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::disallowed_methods)]
    async fn physical_archive_limit_is_shared_until_the_worker_exits() {
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let pool = CellGroupArchivePool::new(Default::default())
            .unwrap()
            .with_blocking_limit(1)
            .unwrap();
        let bind = |n| {
            pool.for_group(
                Arc::new(object_store::memory::InMemory::new()),
                Path::from("jobs"),
                GroupHistory {
                    cluster: ClusterId::new([1; 16]).unwrap(),
                    namespace: NamespaceId::new([2; 16]).unwrap(),
                    group: GroupId::new([n; 16]).unwrap(),
                    incarnation: IncarnationId::new([4; 16]).unwrap(),
                },
            )
            .unwrap()
        };
        let a = bind(3);
        let b = bind(5);
        let (send, wait) = std::sync::mpsc::sync_channel(1);
        let (entered, started) = tokio::sync::oneshot::channel();
        let job = a
            .physical(&domain, move || {
                entered.send(()).unwrap();
                wait.recv_timeout(std::time::Duration::from_secs(10))
                    .unwrap();
            })
            .await
            .unwrap();
        started.await.unwrap();
        drop(job);
        let next = b.physical(&domain, || 17);
        tokio::pin!(next);
        assert!(next.as_mut().now_or_never().is_none());
        // A waiting archive job has not occupied another blocking thread.
        assert_eq!(domain.blocking(|| 9).unwrap().await.unwrap(), 9);
        send.send(()).unwrap();
        assert_eq!(next.await.unwrap().await.unwrap(), 17);
        domain.shutdown().await;
    }

    #[test]
    fn released_operation_credit_wakes_an_enabled_waiter() {
        let pool = CellGroupArchivePool::new(CellGroupArchiveLimits {
            max_operations: 1,
            ..Default::default()
        })
        .expect("archive pool");
        let history = GroupHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            group: GroupId::new([3; 16]).unwrap(),
            incarnation: IncarnationId::new([4; 16]).unwrap(),
        };
        let archive = pool
            .for_group(
                Arc::new(object_store::memory::InMemory::new()),
                Path::from("released"),
                history,
            )
            .expect("group archive");
        let held = archive.admit().expect("first operation");
        assert!(matches!(archive.admit(), Err(CellGroupArchiveError::Busy)));
        let released = pool.released();
        tokio::pin!(released);
        released.as_mut().enable();
        assert!(released.as_mut().now_or_never().is_none());
        drop(held);
        assert!(released.as_mut().now_or_never().is_some());
        assert!(archive.admit().is_ok());
    }
}
