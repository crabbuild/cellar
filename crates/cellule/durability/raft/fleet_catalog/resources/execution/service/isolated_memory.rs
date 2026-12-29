// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Keep live repair data charged without overlapping non-live model buffers
//! with quorum metadata. Every phase keeps the same operation/item owner.
use super::*;
use crate::raft::budget::{Budget, Permit};

pub(super) struct Memory {
    retained: Permit,
    planning_bytes: usize,
}

impl Memory {
    pub(super) fn new(budget: &Arc<Budget>, nodes: usize) -> Result<Self> {
        if nodes > cellule_logic::raft_fleet::MAX_FLEET_NODES {
            return Err(FleetCatalogError::Limit);
        }
        // Inventory buffers are reused across bounded probe batches. Only
        // compact model rows and attestations accumulate across batches.
        let planning_bytes = ROOT_LIMIT
            .checked_mul(2)
            .and_then(|n| n.checked_add(nodes.min(64).checked_mul(512 * 1024)?))
            .and_then(|n| n.checked_add(nodes.saturating_sub(64).checked_mul(8192)?))
            .ok_or(FleetCatalogError::Limit)?;
        // Preserve the full model's intrinsic-fit check and initial admission.
        let mut retained =
            super::super::topology::reserve_collection_memory(budget, planning_bytes, 0)?;
        if !retained.shrink_to(crate::raft::physical_inventory::RESPONSE_BYTES) {
            return Err(FleetCatalogError::Corrupt("isolated source reservation"));
        }
        Ok(Self {
            retained,
            planning_bytes,
        })
    }

    pub(super) fn planning(&mut self) -> Result<()> {
        // A refusal keeps the source proof charged until its caller drops it.
        if !self.retained.grow_to(self.planning_bytes) {
            return Err(FleetCatalogError::Overloaded);
        }
        Ok(())
    }

    pub(super) fn admission(&mut self) -> Result<()> {
        // No per-node physical inventories/model survive Planning::plan. The
        // validated inputs (bounded attestations/namespace handles) and the
        // selected scalar request remain within the two root-buffer envelope.
        if !self.retained.shrink_to(2 * ROOT_LIMIT) {
            return Err(FleetCatalogError::Corrupt("isolated admission reservation"));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "isolated_memory_tests.rs"]
mod tests;
