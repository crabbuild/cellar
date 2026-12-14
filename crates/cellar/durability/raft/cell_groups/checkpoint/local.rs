// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use raft::prelude::Snapshot;
use std::sync::{Mutex, Weak};

struct Inner {
    source: CellGroupCheckpoint,
    snapshot: Snapshot,
}

/// A captured local cut. It retains source admission and physical pins through
/// publication; only the matching engine completion establishes a checkpoint.
#[derive(Clone)]
pub struct PreparedLocalCellGroupCheckpoint {
    inner: Arc<Inner>,
    // An ordinary source owns its operation permit directly. Only a
    // controller-resumed prefix needs to reacquire a separate slot.
    prefix_slot: Option<Arc<Permit>>,
}

impl std::fmt::Debug for PreparedLocalCellGroupCheckpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedLocalCellGroupCheckpoint")
            .field("marker", self.marker())
            .finish()
    }
}

pub(super) fn prepare(source: CellGroupCheckpoint) -> Result<PreparedLocalCellGroupCheckpoint> {
    if source.started {
        return Err(CellGroupCheckpointError::Invalid("source already streamed"));
    }
    let snapshot = source.snapshot()?;
    Ok(PreparedLocalCellGroupCheckpoint {
        inner: Arc::new(Inner { source, snapshot }),
        prefix_slot: None,
    })
}

impl PreparedLocalCellGroupCheckpoint {
    // Only the local controller can turn a durable capture into a historical
    // publication. Public sources and received snapshots never gain this flag.
    pub(crate) fn is_prefix(&self) -> bool {
        self.prefix_slot.is_some()
    }

    pub fn marker(&self) -> &GroupManifest {
        self.inner.source.marker()
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.inner.snapshot
    }

    pub(crate) fn root(&self) -> &PreparedGroupManifest {
        &self.inner.source.root
    }

    pub(crate) fn membership(&self) -> Result<GroupMembership> {
        Ok(Header::decode(&self.inner.source.header)?.membership)
    }
}

type Slot = Mutex<Option<Arc<Inner>>>;

/// One speculative source per group. The byte permit and physical pins
/// remain live, but a slow archive must not occupy a source operation slot.
pub(in crate::raft::cell_groups) struct Deferred(Arc<Slot>);

impl Deferred {
    pub(in crate::raft::cell_groups) fn marker(&self) -> Option<GroupManifest> {
        self.0
            .lock()
            .ok()?
            .as_ref()
            .map(|v| v.source.marker().clone())
    }

    pub(in crate::raft::cell_groups) fn resume(
        &self,
        pool: &CellGroupCheckpointPool,
    ) -> Option<PreparedLocalCellGroupCheckpoint> {
        let inner = self.0.lock().ok()?.as_ref()?.clone();
        let slot = pool.budget.acquire(0)?;
        Some(PreparedLocalCellGroupCheckpoint {
            inner,
            prefix_slot: Some(Arc::new(slot)),
        })
    }
}

/// A receiver or ordinary capture can evict speculative cuts before it
/// refuses admission. Weak handles do not extend group or controller life.
#[derive(Clone, Default)]
pub(in crate::raft::cell_groups) struct Candidates(Arc<Mutex<Vec<Weak<Slot>>>>);

impl Candidates {
    pub(super) fn remember(&self, mut source: CellGroupCheckpoint) -> Result<Deferred> {
        let snapshot = source.snapshot()?;
        // Register under the same lock as the operation refund so a byte
        // waiter woken by it can always find the newly evictable source.
        let mut slots = self.0.lock().map_err(|_| CellGroupCheckpointError::Busy)?;
        source._reservation.retain_in_place();
        let slot = Arc::new(Mutex::new(Some(Arc::new(Inner { source, snapshot }))));
        slots.retain(|s| s.strong_count() != 0);
        slots.push(Arc::downgrade(&slot));
        Ok(Deferred(slot))
    }

    pub(in crate::raft::cell_groups) fn make_room(&self, budget: &Budget, bytes: usize) {
        let Some(available) = budget.capacity().0.checked_sub(bytes) else {
            return;
        };
        while budget.usage().0 > available {
            let Some(weak) = self.0.lock().ok().and_then(|mut slots| slots.pop()) else {
                break;
            };
            if let Some(slot) = weak.upgrade() {
                // Release potentially large image trees outside both locks.
                let evicted = slot.lock().ok().and_then(|mut value| value.take());
                drop(evicted);
            }
        }
    }
}
