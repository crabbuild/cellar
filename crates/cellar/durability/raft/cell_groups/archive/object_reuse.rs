// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Node-local reuse of immutable archive objects that this node's own completed
//! verification read from the object store. A retained copy stands in for a
//! later download of the exact same object only while the hold of the coverage
//! that read it stays in the registry. Physical receive, replay and every cut
//! comparison still consume the complete closure. See
//! `docs/design/multi-raft/cell-groups/archive-verification-reuse.md`.
use super::{
    graph::{Key, Kind},
    objects::Object,
    *,
};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// Retained closures and in-flight attempts are counted only to bound the bank's
/// item dimension; bytes are the real limit.
const MAX_RETENTIONS: usize = 1 << 16;
/// Map node, key and handle overhead charged per retained object.
const OBJECT_OVERHEAD: usize = 256;

/// Node-wide admission for retained verified objects. Clones share the bank.
#[derive(Clone)]
pub(super) struct ReuseBank {
    budget: Arc<Budget>,
    max_uses: u32,
}

impl ReuseBank {
    pub(super) fn new(limits: &CellGroupArchiveLimits) -> Self {
        Self {
            budget: Budget::new(limits.max_reused_bytes, MAX_RETENTIONS),
            max_uses: limits.max_object_reuses,
        }
    }

    fn enabled(&self) -> bool {
        self.max_uses > 0 && self.budget.capacity().0 > 0
    }

    #[cfg(test)]
    pub(super) fn retained_bytes(&self) -> usize {
        self.budget.usage().0
    }
}

struct VerifiedCopy {
    bytes: Bytes,
    /// Consecutive verifications that substituted this copy for a download.
    uses: u32,
}

fn charge(bytes: &Bytes) -> usize {
    bytes.len().saturating_add(OBJECT_OVERHEAD)
}

/// The exact objects read by one completed verification, protected by `anchor`.
struct Retained {
    anchor: CellGroupArchiveHold,
    objects: BTreeMap<Key, VerifiedCopy>,
    _charge: Permit,
}

/// One group binding's retained closure. Clones share it. Only the node
/// controller's archive job creates one; every other verifier downloads.
#[derive(Clone)]
pub(in crate::raft::cell_groups) struct ObjectReuse {
    bank: ReuseBank,
    retained: Arc<Mutex<Option<Arc<Retained>>>>,
}

impl ObjectReuse {
    pub(super) fn new(bank: ReuseBank) -> Self {
        Self {
            bank,
            retained: Arc::new(Mutex::new(None)),
        }
    }

    fn slot(&self) -> std::sync::MutexGuard<'_, Option<Arc<Retained>>> {
        self.retained
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// Forget the retained closure. The next verification downloads every object.
    pub(super) fn discard(&self) {
        let previous = self.slot().take();
        drop(previous);
    }

    /// Start one verification. Returns `None` when reuse is disabled, so the
    /// caller verifies exactly as before.
    pub(super) fn attempt(&self) -> Option<ReuseAttempt> {
        if !self.bank.enabled() {
            return None;
        }
        Some(ReuseAttempt {
            owner: self.clone(),
            retained: self.slot().clone(),
            reads: Mutex::new(Reads::default()),
        })
    }

    #[cfg(test)]
    pub(super) fn anchor(&self) -> Option<CellGroupArchiveHold> {
        self.slot().as_ref().map(|retained| retained.anchor.clone())
    }

    #[cfg(test)]
    pub(super) fn retained_objects(&self) -> usize {
        self.slot()
            .as_ref()
            .map_or(0, |retained| retained.objects.len())
    }

    /// Replace one retained copy with other bytes, simulating a damaged cache.
    #[cfg(test)]
    pub(super) fn damage(&self, kind: Kind, object: &Object, bytes: Vec<u8>) {
        let mut slot = self.slot();
        let retained = slot.take().expect("retained closure");
        let Ok(mut retained) = Arc::try_unwrap(retained) else {
            panic!("retained closure is shared");
        };
        retained
            .objects
            .get_mut(&Key {
                kind,
                object: object.clone(),
            })
            .expect("retained object")
            .bytes = Bytes::from(bytes);
        *slot = Some(Arc::new(retained));
    }
}

#[derive(Default)]
struct Reads {
    /// Every object this verification consumed, with the copy it may retain.
    objects: BTreeMap<Key, VerifiedCopy>,
    /// Charge for copies this verification downloaded.
    staged: Option<Permit>,
    staging_refused: bool,
    substituted: usize,
    substituted_bytes: u64,
    downloaded: usize,
    downloaded_bytes: u64,
}

/// One verification's view of its group's retained closure and the objects it
/// reads. Dropping it without `commit` retains nothing new.
pub(super) struct ReuseAttempt {
    owner: ObjectReuse,
    /// The closure retained when this verification started. Its anchor must be
    /// in both the opening and the closing registry observation.
    retained: Option<Arc<Retained>>,
    reads: Mutex<Reads>,
}

impl ReuseAttempt {
    fn reads(&self) -> std::sync::MutexGuard<'_, Reads> {
        self.reads.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// The hold whose presence the registry observations must report.
    pub(super) fn anchor(&self) -> Option<&CellGroupArchiveHold> {
        self.retained.as_ref().map(|retained| &retained.anchor)
    }

    /// Apply the opening registry observation. A retained closure whose anchor
    /// is no longer held proves nothing about the store: forget it.
    pub(super) fn open(&mut self, anchor_held: bool) {
        if self.retained.is_some() && !anchor_held {
            self.retained = None;
            self.owner.discard();
        }
    }

    /// A retained copy of exactly this object, if one may stand in for a GET.
    /// Copies used `max_object_reuses` times, or that no longer hash to the
    /// object's digest, are read from the store again.
    pub(super) fn substitute(&self, kind: Kind, object: &Object) -> Option<Bytes> {
        let key = Key {
            kind,
            object: object.clone(),
        };
        if let Some(read) = self.reads().objects.get(&key) {
            // The same verification already consumed this exact object.
            return Some(read.bytes.clone());
        }
        let copy = self.retained.as_ref()?.objects.get(&key)?;
        if copy.uses >= self.owner.bank.max_uses || object.verify(&copy.bytes).is_err() {
            return None;
        }
        let mut reads = self.reads();
        reads.substituted += 1;
        reads.substituted_bytes = reads
            .substituted_bytes
            .saturating_add(copy.bytes.len() as u64);
        reads.objects.insert(
            key,
            VerifiedCopy {
                bytes: copy.bytes.clone(),
                uses: copy.uses + 1,
            },
        );
        Some(copy.bytes.clone())
    }

    /// Record bytes this verification just read from the store. They may be
    /// retained only if the verification completes and the bank has room.
    pub(super) fn record(&self, kind: Kind, object: &Object, bytes: &Bytes) {
        let key = Key {
            kind,
            object: object.clone(),
        };
        let mut reads = self.reads();
        if reads.objects.contains_key(&key) {
            return;
        }
        reads.downloaded += 1;
        reads.downloaded_bytes = reads.downloaded_bytes.saturating_add(bytes.len() as u64);
        if reads.staging_refused {
            return;
        }
        let amount = charge(bytes);
        let charged = match reads.staged.as_mut() {
            Some(staged) => staged.charge_more_in(&self.owner.bank.budget, amount),
            None => match self.owner.bank.budget.acquire(amount) {
                Some(staged) => {
                    reads.staged = Some(staged);
                    true
                }
                None => false,
            },
        };
        if !charged {
            // A full bank only loses this optimization. Stop staging rather
            // than retaining an arbitrary subset chosen by arrival order.
            reads.staging_refused = true;
            return;
        }
        reads.objects.insert(
            key,
            VerifiedCopy {
                bytes: bytes.clone(),
                uses: 0,
            },
        );
    }

    /// Whether a retained copy stood in for any download. Such coverage was
    /// not wholly read by its own verification, so it proves no S3 output.
    pub(super) fn substituted(&self) -> bool {
        self.reads().substituted != 0
    }

    /// Apply the closing registry observation, made after every read this
    /// verification substituted. Without the anchor, the substituted copies
    /// were not continuously protected: refuse, and download next time.
    pub(super) fn close(&self, anchor_held: bool) -> Result<()> {
        if self.reads().substituted != 0 && !anchor_held {
            self.owner.discard();
            return Err(CellGroupArchiveError::Expired);
        }
        Ok(())
    }

    /// An integrity refusal discards the retained closure, so the next
    /// verification re-establishes every object from the store.
    pub(super) fn fail(&self, error: &CellGroupArchiveError) {
        if !matches!(
            error,
            CellGroupArchiveError::Busy
                | CellGroupArchiveError::Stopped
                | CellGroupArchiveError::Timeout
                | CellGroupArchiveError::Conflict
                | CellGroupArchiveError::Expired
                | CellGroupArchiveError::Unconfirmed
                | CellGroupArchiveError::Storage(_)
        ) {
            self.owner.discard();
        }
    }

    /// Retain this completed verification's reads under the hold of the
    /// coverage it produced, replacing the group's previous closure.
    pub(super) fn commit(self, anchor: &CellGroupArchiveHold) {
        let Self {
            owner,
            retained,
            reads,
        } = self;
        let reads = reads
            .into_inner()
            .unwrap_or_else(|error| error.into_inner());
        tracing::debug!(target: "cellar::raft::group_archive", stage = "verified-reads",
            group = ?anchor.marker().route().history.group,
            index = anchor.marker().position().index.get(),
            substituted = reads.substituted, substituted_bytes = reads.substituted_bytes,
            downloaded = reads.downloaded, downloaded_bytes = reads.downloaded_bytes);
        let total = reads
            .objects
            .values()
            .try_fold(0usize, |sum, copy| sum.checked_add(charge(&copy.bytes)));
        let mut slot = owner.slot();
        // Release the predecessor's and this attempt's charges before charging
        // the successor. Shared copies stay alive in `reads.objects`.
        let previous = slot.take();
        drop((previous, retained, reads.staged));
        let Some(total) = total.filter(|total| *total != 0) else {
            return;
        };
        if let Some(charge) = owner.bank.budget.acquire(total) {
            *slot = Some(Arc::new(Retained {
                anchor: anchor.clone(),
                objects: reads.objects,
                _charge: charge,
            }));
        }
    }
}

#[cfg(test)]
#[path = "object_reuse_tests.rs"]
mod tests;
