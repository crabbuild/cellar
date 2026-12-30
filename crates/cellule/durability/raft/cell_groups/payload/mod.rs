// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable external values retained independently of physical group archives.
//! Publication confirms bytes, never a Raft mutation or permission to collect.

use super::archive::capacity;
use crate::raft::budget::{Budget, Permit, RetainedBytes};
use cellule_logic::cell_group::CellHistory;
use cellule_logic::consensus::{ClusterId, NamespaceId};
use futures_util::TryStreamExt;
use object_store::{path::Path, ObjectStore, PutMode};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

const FORMAT: u8 = 1;

mod collection;
mod ownership;
pub(in crate::raft::cell_groups) use collection::PayloadArchiveCollectionMark;
pub use collection::{
    CellGroupPayloadCollectionLimits, CellGroupPayloadCollectionProgress,
    CellGroupPayloadCollectionReport, CellGroupPayloadCollectionScan,
};
pub use ownership::CellGroupPayloadHold;
pub(in crate::raft::cell_groups) use ownership::PayloadRootOwner;

// Native structured values are bounded at 64 MiB. KV's input/reply envelope
// adds framing while its individual public values retain their 25-MiB bound.
pub(crate) const MAX_BYTES: usize = 64 * 1024 * 1024 + 4096;
const MAX_CHUNKS: usize = 16_384;

#[derive(Debug)]
pub enum CellGroupPayloadError {
    Invalid(&'static str),
    Overloaded,
    DeadlineExceeded,
    Missing,
    Unconfirmed,
    Conflict,
    Retired,
    Storage(object_store::Error),
}

impl std::fmt::Display for CellGroupPayloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cell-group payload: {self:?}")
    }
}

impl std::error::Error for CellGroupPayloadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            _ => None,
        }
    }
}

impl From<object_store::Error> for CellGroupPayloadError {
    fn from(error: object_store::Error) -> Self {
        Self::Storage(error)
    }
}

type Result<T> = std::result::Result<T, CellGroupPayloadError>;

/// A locator, not publication, recovery, execution or deletion authority.
/// The logical owner remains stable across group movement and disaster recovery.
/// A new incarnation writes a separate immutable subtree and may read old rows.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CellGroupPayloadReference {
    format: u8,
    owner: [u8; 32],
    writer: [u8; 16],
    digest: [u8; 32],
    length: u64,
    allocation: [u8; 16],
}

fn owner(history: &CellHistory) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"cellule-cell-payload-owner-1\0");
    hash.update(history.cluster.bytes());
    hash.update(history.namespace.bytes());
    hash.update((history.cell.as_str().len() as u64).to_be_bytes());
    hash.update(history.cell.as_str());
    hash.finalize().into()
}

impl CellGroupPayloadReference {
    pub(crate) fn prepare(history: &CellHistory, digest: [u8; 32], length: u64) -> Self {
        let mut allocation = [0; 16];
        crate::asyncrt::rng("cell-group-payload-allocation").fill_bytes(&mut allocation);
        Self::for_allocation(history, digest, length, allocation)
    }

    pub(crate) fn for_allocation(
        history: &CellHistory,
        digest: [u8; 32],
        length: u64,
        allocation: [u8; 16],
    ) -> Self {
        Self {
            format: FORMAT,
            owner: owner(history),
            writer: history.incarnation.bytes(),
            digest,
            length,
            allocation,
        }
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    fn check(&self, history: &CellHistory, limit: usize) -> Result<()> {
        if self.format != FORMAT
            || self.owner != owner(history)
            || self.writer == [0; 16]
            || self.allocation == [0; 16]
            || self.length == 0
            || self.length > limit as u64
        {
            return Err(CellGroupPayloadError::Invalid(
                "reference binding or length",
            ));
        }
        Ok(())
    }

    fn verify(&self, bytes: &[u8]) -> Result<()> {
        if bytes.len() as u64 != self.length
            || <[u8; 32]>::from(Sha256::digest(bytes)) != self.digest
        {
            return Err(CellGroupPayloadError::Invalid("object digest or length"));
        }
        Ok(())
    }
}

/// Exact bytes were read back from the immutable namespace-owned object key.
/// The caller must still commit the reference through its fenced Raft turn.
pub struct PublishedCellGroupPayload(CellGroupPayloadReference);

impl PublishedCellGroupPayload {
    pub fn reference(&self) -> &CellGroupPayloadReference {
        &self.0
    }
}

/// Returned bytes continue charging the node pool after the I/O slot is freed.
pub struct CellGroupPayloadBytes {
    bytes: bytes::Bytes,
    _retained: RetainedBytes,
}

impl AsRef<[u8]> for CellGroupPayloadBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CellGroupPayloadLimits {
    pub max_operations: usize,
    pub max_retained_bytes: usize,
    pub max_payload_bytes: usize,
    /// Complete publication or read, including every body chunk and read-back.
    pub io_timeout: Duration,
}

impl Default for CellGroupPayloadLimits {
    fn default() -> Self {
        Self {
            max_operations: 2,
            max_retained_bytes: 104 * 1024 * 1024,
            max_payload_bytes: cellule_logic::kv::MAX_VALUE_BYTES,
            io_timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct CellGroupPayloadUsage {
    pub operations: usize,
    pub retained_bytes: usize,
}

/// Share one pool across all namespaces on a node. Binding a store is lazy and
/// allocates no value buffer. Exhaustion refuses admission without queueing it.
#[derive(Clone)]
pub struct CellGroupPayloadPool {
    limits: CellGroupPayloadLimits,
    budget: Arc<Budget>,
    capacity: capacity::Capture,
    bindings: Arc<Mutex<BTreeMap<(ClusterId, NamespaceId), NamespaceBinding>>>,
}

struct NamespaceBinding {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
}

impl CellGroupPayloadPool {
    pub(crate) fn limits(&self) -> CellGroupPayloadLimits {
        self.limits
    }

    pub fn new(limits: CellGroupPayloadLimits) -> Result<Self> {
        if !(1..=4096).contains(&limits.max_operations)
            || !(1..=MAX_BYTES).contains(&limits.max_payload_bytes)
            || limits.io_timeout.is_zero()
            || limits.io_timeout > Duration::from_secs(60)
            || limits.max_retained_bytes < Self::workspace(limits.max_payload_bytes)?
        {
            return Err(CellGroupPayloadError::Invalid("pool limits"));
        }
        Ok(Self {
            limits,
            budget: Budget::new(limits.max_retained_bytes, limits.max_operations),
            capacity: capacity::Capture::default(),
            bindings: Arc::default(),
        })
    }

    fn workspace(length: usize) -> Result<usize> {
        length
            .checked_mul(3)
            .and_then(|n| n.checked_add(4 * 64 * 1024))
            .ok_or(CellGroupPayloadError::Overloaded)
    }

    pub fn usage(&self) -> CellGroupPayloadUsage {
        let (retained_bytes, operations) = self.budget.usage();
        CellGroupPayloadUsage {
            operations,
            retained_bytes,
        }
    }

    pub(in crate::raft::cell_groups) fn capture_capacity(&mut self, capture: capacity::Capture) {
        self.capacity = capture;
    }

    fn acquire(&self, bytes: usize) -> Option<Permit> {
        self.capacity.acquire(&self.budget, bytes)
    }

    pub(crate) fn bind(
        &self,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        cluster: ClusterId,
        namespace: NamespaceId,
    ) -> Result<CellGroupPayloadStore> {
        let prefix = prefix.child("cell-payloads-1");
        if prefix.as_ref().len() > 4096 {
            return Err(CellGroupPayloadError::Invalid("payload namespace prefix"));
        }
        let mut bindings = self
            .bindings
            .lock()
            .map_err(|_| CellGroupPayloadError::Invalid("payload namespace owner"))?;
        match bindings.get(&(cluster, namespace)) {
            Some(bound) if !Arc::ptr_eq(&store, &bound.store) || prefix != bound.prefix => {
                return Err(CellGroupPayloadError::Conflict)
            }
            Some(_) => (),
            None => {
                if bindings.len() == 4096 {
                    return Err(CellGroupPayloadError::Overloaded);
                }
                bindings.insert(
                    (cluster, namespace),
                    NamespaceBinding {
                        store: store.clone(),
                        prefix: prefix.clone(),
                    },
                );
            }
        }
        Ok(CellGroupPayloadStore {
            store,
            prefix,
            cluster,
            namespace,
            pool: self.clone(),
        })
    }

    /// Resolve only host-bound capabilities. A foreign namespace may use a
    /// different catalog, prefix or backend; descriptors cannot choose one.
    pub(in crate::raft::cell_groups) fn resolve(
        &self,
        cluster: ClusterId,
        namespace: NamespaceId,
    ) -> Result<CellGroupPayloadStore> {
        let bindings = self
            .bindings
            .lock()
            .map_err(|_| CellGroupPayloadError::Invalid("payload namespace owner"))?;
        let bound = bindings
            .get(&(cluster, namespace))
            .ok_or(CellGroupPayloadError::Invalid(
                "payload namespace capability is not configured",
            ))?;
        Ok(CellGroupPayloadStore {
            store: bound.store.clone(),
            prefix: bound.prefix.clone(),
            cluster,
            namespace,
            pool: self.clone(),
        })
    }
}

/// Immutable namespace payloads with persistent upload and root ownership.
/// Dropping a handle never releases a persistent owner.
#[derive(Clone)]
pub struct CellGroupPayloadStore {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    cluster: ClusterId,
    namespace: NamespaceId,
    pool: CellGroupPayloadPool,
}

impl CellGroupPayloadStore {
    /// Prepare a fresh allocation without object I/O. Persist this exact
    /// locator when a publication must be reconciled after a lost response.
    pub fn prepare_reference(
        &self,
        history: &CellHistory,
        digest: [u8; 32],
        length: u64,
    ) -> Result<CellGroupPayloadReference> {
        let reference = CellGroupPayloadReference::prepare(history, digest, length);
        self.check(history, &reference)?;
        Ok(reference)
    }

    fn deadline(&self, timeout: Duration) -> Result<u64> {
        let duration = timeout.min(self.pool.limits.io_timeout);
        let millis = u64::try_from(duration.as_millis())
            .map_err(|_| CellGroupPayloadError::DeadlineExceeded)?;
        if millis == 0 {
            return Err(CellGroupPayloadError::DeadlineExceeded);
        }
        crate::asyncrt::mono_ms()
            .checked_add(millis)
            .ok_or(CellGroupPayloadError::DeadlineExceeded)
    }

    fn check_deadline(deadline: u64) -> Result<()> {
        if crate::asyncrt::mono_ms() >= deadline {
            return Err(CellGroupPayloadError::DeadlineExceeded);
        }
        Ok(())
    }

    fn check(&self, history: &CellHistory, reference: &CellGroupPayloadReference) -> Result<()> {
        if history.cluster != self.cluster || history.namespace != self.namespace {
            return Err(CellGroupPayloadError::Invalid("namespace"));
        }
        reference.check(history, self.pool.limits.max_payload_bytes)
    }

    fn path(&self, reference: &CellGroupPayloadReference) -> Path {
        self.prefix
            .child(hex::encode(reference.owner))
            .child(hex::encode(reference.writer))
            .child(hex::encode(reference.allocation))
            .child(format!(
                "{}-{}",
                reference.length,
                hex::encode(reference.digest)
            ))
    }

    // Call only under the operation's single deadline and precharged workspace.
    async fn read(
        &self,
        reference: &CellGroupPayloadReference,
        deadline: u64,
    ) -> Result<Option<bytes::Bytes>> {
        Self::check_deadline(deadline)?;
        let outcome = self.store.get(&self.path(reference)).await;
        Self::check_deadline(deadline)?;
        let response = match outcome {
            Ok(response) => response,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if response.meta.size != reference.length
            || response.range.start != 0
            || response.range.end != reference.length
        {
            return Err(CellGroupPayloadError::Invalid(
                "object response length or range",
            ));
        }
        let mut bytes = Vec::with_capacity(reference.length as usize);
        let mut stream = response.into_stream();
        let mut chunks = 0;
        while let Some(chunk) = stream.try_next().await? {
            Self::check_deadline(deadline)?;
            chunks += 1;
            if chunks > MAX_CHUNKS
                || bytes
                    .len()
                    .checked_add(chunk.len())
                    .is_none_or(|n| n > reference.length as usize)
            {
                return Err(CellGroupPayloadError::Invalid("object body bounds"));
            }
            bytes.extend_from_slice(&chunk);
        }
        reference.verify(&bytes)?;
        Self::check_deadline(deadline)?;
        Ok(Some(bytes.into()))
    }

    /// Publish immutable bytes and confirm the entire object. An ambiguous PUT
    /// is successful only if the exact bounded GET proves the expected bytes.
    /// Never overwrite an existing corrupt object or convert its error to a miss.
    pub async fn publish(
        &self,
        history: &CellHistory,
        bytes: bytes::Bytes,
        timeout: Duration,
    ) -> Result<PublishedCellGroupPayload> {
        self.publish_inner(history, None, bytes, timeout).await
    }

    /// Runtime KV stores the prepared locator in its row only after this exact
    /// publication. A stale writer or different payload refuses before I/O.
    pub async fn publish_prepared(
        &self,
        history: &CellHistory,
        reference: CellGroupPayloadReference,
        bytes: bytes::Bytes,
        timeout: Duration,
    ) -> Result<PublishedCellGroupPayload> {
        self.publish_inner(history, Some(reference), bytes, timeout)
            .await
    }

    async fn publish_inner(
        &self,
        history: &CellHistory,
        reference: Option<CellGroupPayloadReference>,
        bytes: bytes::Bytes,
        timeout: Duration,
    ) -> Result<PublishedCellGroupPayload> {
        let deadline = self.deadline(timeout)?;
        if bytes.is_empty() || bytes.len() > self.pool.limits.max_payload_bytes {
            return Err(CellGroupPayloadError::Invalid("payload length"));
        }
        if history.cluster != self.cluster || history.namespace != self.namespace {
            return Err(CellGroupPayloadError::Invalid("namespace"));
        }
        // Reject saturation before spending CPU hashing another maximum-size
        // value. The same reservation survives the full publication protocol.
        let permit = Arc::new(
            self.pool
                .acquire(CellGroupPayloadPool::workspace(bytes.len())?)
                .ok_or(CellGroupPayloadError::Overloaded)?,
        );
        let reference = match reference {
            Some(reference) => {
                self.check(history, &reference)?;
                if reference.writer != history.incarnation.bytes() {
                    return Err(CellGroupPayloadError::Invalid("retired payload writer"));
                }
                reference.verify(&bytes)?;
                reference
            }
            None => CellGroupPayloadReference::prepare(
                history,
                Sha256::digest(&bytes).into(),
                bytes.len() as u64,
            ),
        };
        self.check(history, &reference)?;
        Self::check_deadline(deadline)?;
        crate::asyncrt::timeout_at(deadline, async {
            self.reserve_upload(&reference).await?;
            let writer = ownership::Reader::acquire(self, &reference, permit.clone()).await?;
            let result = async {
                if self.read(&reference, deadline).await?.is_some() {
                    return Ok(());
                }
                let outcome = self
                    .store
                    .put_opts(&self.path(&reference), bytes.into(), PutMode::Create.into())
                    .await;
                match self.read(&reference, deadline).await? {
                    Some(_) => Ok(()),
                    None => match outcome {
                        Err(error) => Err(error.into()),
                        Ok(_) => Err(CellGroupPayloadError::Unconfirmed),
                    },
                }
            }
            .await;
            writer.release().await?;
            result?;
            Ok(PublishedCellGroupPayload(reference))
        })
        .await
        .map_err(|_| CellGroupPayloadError::DeadlineExceeded)?
    }

    /// Read under the current logical cell identity. A fresh incarnation may
    /// read references restored by a separately verified recovery procedure;
    /// this read itself neither verifies that procedure nor admits a cell.
    pub async fn get(
        &self,
        history: &CellHistory,
        reference: &CellGroupPayloadReference,
        timeout: Duration,
    ) -> Result<CellGroupPayloadBytes> {
        self.get_with_retained_copies(history, reference, timeout, 1)
            .await
    }

    /// A decoder retains its bounded body/graph workspace until the SDK or
    /// command owner finishes consuming it, rather than refunding on GET EOF.
    pub(crate) async fn get_with_retained_copies(
        &self,
        history: &CellHistory,
        reference: &CellGroupPayloadReference,
        timeout: Duration,
        copies: usize,
    ) -> Result<CellGroupPayloadBytes> {
        let deadline = self.deadline(timeout)?;
        self.check(history, reference)?;
        if !(1..=16).contains(&copies) {
            return Err(CellGroupPayloadError::Invalid("retained workspace"));
        }
        let retained_bytes = (reference.length as usize)
            .checked_mul(copies)
            .ok_or(CellGroupPayloadError::Overloaded)?;
        let workspace = retained_bytes
            .checked_add(64 * 1024)
            .ok_or(CellGroupPayloadError::Overloaded)?
            .max(CellGroupPayloadPool::workspace(reference.length as usize)?);
        let permit = Arc::new(
            self.pool
                .acquire(workspace)
                .ok_or(CellGroupPayloadError::Overloaded)?,
        );
        let bytes = crate::asyncrt::timeout_at(deadline, async {
            let reader = ownership::Reader::acquire(self, reference, permit.clone()).await?;
            let result = self.read(reference, deadline).await;
            // Cancellation or an uncertain release retains the durable pin.
            // Complete local bytes no longer depend on the remote object.
            reader.release().await?;
            result
        })
        .await
        .map_err(|_| CellGroupPayloadError::DeadlineExceeded)??
        .ok_or(CellGroupPayloadError::Missing)?;
        let retained = Arc::try_unwrap(permit)
            .map_err(|_| CellGroupPayloadError::Overloaded)?
            .retain_bytes(retained_bytes)
            .ok_or(CellGroupPayloadError::Overloaded)?;
        Ok(CellGroupPayloadBytes {
            bytes,
            _retained: retained,
        })
    }
}
