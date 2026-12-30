// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Private physical preparation, without a Raft mapping or voter identity.
use super::super::{apply::Storage, root::ArchiveManifestOwner, *};
use crate::application::consensus::group_protocol::GroupEntryLimits;
use crate::raft::execution::ExecutionError;
use cellule_logic::cell_group::GroupRoute;
use std::sync::{Arc, Mutex};

/// Owns archive verification pages/images for one expected route. Open dedicated
/// physical directories on the owning blocking domain, separately from serving
/// stores. No ReplicaLog, member claim,
/// bootstrap permission or application callback is created or required.
#[derive(Clone)]
pub struct CellGroupArchiveStore {
    route: GroupRoute,
    sql: Arc<Mutex<VerifiedSql>>,
    pub(in crate::raft::cell_groups) storage: Arc<Mutex<Storage>>,
    pub(in crate::raft::cell_groups) owner: Arc<ArchiveManifestOwner>,
}

impl CellGroupArchiveStore {
    pub fn new(
        route: GroupRoute,
        pages: ManifestPageStore,
        images: CellGroupApplyImages,
        manifest_limits: ManifestLimits,
        entry_limits: GroupEntryLimits,
        max_effect_rows: u32,
    ) -> Result<Self, ExecutionError> {
        let state = Storage::new(
            route.clone(),
            pages,
            images,
            manifest_limits,
            entry_limits,
            max_effect_rows,
        )?;
        Ok(Self {
            route,
            storage: Arc::new(Mutex::new(state)),
            owner: Arc::new(ArchiveManifestOwner::new()),
            sql: Arc::default(),
        })
    }

    // Only reuse deterministic SQL results on *freshly sealed* images. The
    // root binds history, schema, version, geometry and every extent digest.
    // This cannot supply a pin, a receipt, or any external dependency.
    pub(in crate::raft::cell_groups) fn verified_sql(&self, pin: &CellImagePin) -> bool {
        let CellImagePin::Extents(pin) = pin else {
            return false;
        };
        let root = pin.manifest().root().bytes();
        self.sql.lock().is_ok_and(|sql| sql.contains(&root))
    }

    // Only the payload scan of a fully replayed, facet-checked image can
    // populate this set. Even an unconfirmed or duplicate row prevents reuse.
    pub(super) fn record_verified_sql(&self, pin: &CellImagePin) {
        if let CellImagePin::Extents(pin) = pin {
            let root = pin.manifest().root().bytes();
            if let Ok(mut sql) = self.sql.lock() {
                sql.insert(root);
            }
        }
    }

    pub fn route(&self) -> &GroupRoute {
        &self.route
    }

    /// Refuse further receives/replay. Entered blocking work keeps its physical
    /// pins/admission until it exits; its execution domain owns the join.
    pub fn close(&self) {
        self.owner.close();
    }

    pub(in crate::raft::cell_groups) fn require_live(
        &self,
    ) -> Result<(), CellGroupCheckpointError> {
        self.owner
            .require_live()
            .map_err(CellGroupCheckpointError::from)
    }
}

// Per physical store, lazily allocated, at most 2 KiB of digests. Eviction
// or a poisoned cache only forces a new scan. No pins survive here.
#[derive(Default)]
struct VerifiedSql(std::collections::VecDeque<[u8; 32]>);

impl VerifiedSql {
    const LIMIT: usize = 64;

    fn contains(&self, root: &[u8; 32]) -> bool {
        self.0.contains(root)
    }

    fn insert(&mut self, root: [u8; 32]) {
        if !self.contains(&root) {
            if self.0.len() == Self::LIMIT {
                self.0.pop_front();
            }
            self.0.push_back(root);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verified_sql_matches_exact_roots_and_evicts_without_pins() {
        let mut sql = VerifiedSql::default();
        for i in 0..VerifiedSql::LIMIT {
            let mut root = [0; 32];
            root[31] = i as u8;
            assert!(!sql.contains(&root));
            sql.insert(root);
            sql.insert(root);
            assert!(sql.contains(&root));
        }
        assert!(sql.contains(&[0; 32]));
        sql.insert([1; 32]);
        assert!(!sql.contains(&[0; 32]));
        assert!(sql.contains(&[1; 32]));
        assert!(!VerifiedSql::default().contains(&[1; 32]));
    }
}
