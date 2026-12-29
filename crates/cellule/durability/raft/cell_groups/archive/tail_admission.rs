// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::super::ManifestPins;
use super::*;

/// Additional node-wide admission for committed-tail capture and independent
/// LTX replay. Share this pool across all group bindings. The ordinary archive
/// pool still charges I/O and indexes; checkpoint pools still charge their cuts.
#[derive(Clone, Copy, Debug)]
pub struct CellGroupArchiveTailLimits {
    pub max_operations: usize,
    pub max_retained_bytes: usize,
    pub max_entries: usize,
    pub max_tail_bytes: usize,
    pub max_cells: u32,
    /// Must cover the destination store's captured image workspace bound.
    pub max_apply_bytes: usize,
}

impl Default for CellGroupArchiveTailLimits {
    fn default() -> Self {
        Self {
            max_operations: 1,
            max_retained_bytes: 512 * 1024 * 1024,
            max_entries: 1024,
            max_tail_bytes: 16 * 1024 * 1024,
            max_cells: 64,
            max_apply_bytes: 128 * 1024 * 1024,
        }
    }
}

#[derive(Clone)]
pub struct CellGroupArchiveTailPool {
    pub(super) limits: CellGroupArchiveTailLimits,
    budget: Arc<Budget>,
    workspace: usize,
    idle: CacheEviction,
    capacity: capacity::Capture,
}

impl CellGroupArchiveTailPool {
    pub fn new(limits: CellGroupArchiveTailLimits) -> Result<Self> {
        if !(1..=4096).contains(&limits.max_operations)
            || !(1..=65_536).contains(&limits.max_entries)
            || !(1024..=512 * 1024 * 1024).contains(&limits.max_tail_bytes)
            || !(1..=1_000_000).contains(&limits.max_cells)
            || !(4 * 1024 * 1024..=512 * 1024 * 1024).contains(&limits.max_apply_bytes)
        {
            return Err(CellGroupArchiveError::Limit);
        }
        // Base, predecessor and successor roots can coexist while one image
        // transition executes. Each cell may retain one extent manifest, whose
        // canonical length is bounded for every supported image size.
        let metadata = ManifestPins::maximum_bytes(limits.max_cells)
            .checked_add(
                (limits.max_cells as usize)
                    .checked_mul(cellule_ltx::internal::MAX_EXTENT_MANIFEST_BYTES)
                    .ok_or(CellGroupArchiveError::Limit)?,
            )
            .and_then(|n| n.checked_mul(3));
        let workspace = metadata
            .and_then(|n| n.checked_add(limits.max_tail_bytes.checked_mul(4)?))
            .and_then(|n| n.checked_add(limits.max_apply_bytes))
            .and_then(|n| n.checked_add(limits.max_entries.checked_mul(512)?))
            .and_then(|n| n.checked_add(1024 * 1024))
            .ok_or(CellGroupArchiveError::Limit)?;
        if workspace > limits.max_retained_bytes {
            return Err(CellGroupArchiveError::Limit);
        }
        Ok(Self {
            limits,
            budget: Budget::new(limits.max_retained_bytes, limits.max_operations),
            workspace,
            idle: CacheEviction::default(),
            capacity: capacity::Capture::default(),
        })
    }

    pub fn usage(&self) -> CellGroupArchiveUsage {
        let (retained_bytes, operations) = self.budget.usage();
        CellGroupArchiveUsage {
            retained_bytes,
            operations,
        }
    }

    pub(super) fn admit(&self) -> Result<Arc<Permit>> {
        self.idle.evict();
        self.capacity
            .acquire(&self.budget, self.workspace)
            .map(Arc::new)
            .ok_or(CellGroupArchiveError::Busy)
    }

    pub(in crate::raft::cell_groups) fn remember_idle(&self, cache: &Arc<CachedCoverage>) {
        self.idle.remember(cache);
    }

    pub(in crate::raft::cell_groups) fn capture_capacity(&mut self, capture: capacity::Capture) {
        self.capacity = capture;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_groups_fit_the_default_replay_bank_with_exact_manifest_bounds() {
        // 75 KiB covers the longest canonical extent manifest for any image.
        const { assert!(cellule_ltx::internal::MAX_EXTENT_MANIFEST_BYTES < 80 * 1024) };
        for max_cells in [64, 256, 1024] {
            let pool = CellGroupArchiveTailPool::new(CellGroupArchiveTailLimits {
                max_cells,
                ..Default::default()
            })
            .expect("default replay bank fits wide groups");
            assert!(pool.workspace <= pool.limits.max_retained_bytes);
        }
        // The reservation still refuses a bank smaller than its worst case.
        assert!(matches!(
            CellGroupArchiveTailPool::new(CellGroupArchiveTailLimits {
                max_cells: 1024,
                max_retained_bytes: 192 * 1024 * 1024,
                ..Default::default()
            }),
            Err(CellGroupArchiveError::Limit)
        ));
    }
}
