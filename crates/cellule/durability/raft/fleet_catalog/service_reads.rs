// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A local override for application readers that have opted into sharing.
//! The hold and counters follow owned clients of one open catalog. They
//! never change the catalog head, a heartbeat source or a storage poll.
use super::{FleetCatalog, FleetCatalogError, Result};

/// Affects only application checks configured for shared reads.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub enum FleetServiceReadMode {
    /// Honor each resolver and listener's existing configuration.
    #[default]
    Configured,
    /// Use bounded grants on explicitly armed catalogs and signed batch
    /// publications. All other services retain fresh authority reads.
    Granted,
    /// Force independent reads, including for existing clones.
    Direct,
    /// Compare a proposed shared check with a subsequent direct check.
    /// A disagreement or failed comparison forces direct reads.
    Shadow,
}

/// Local counts across mode changes since this catalog was opened.
/// A mismatch or failed comparison counts once per automatic rollback.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct FleetServiceReadStatus {
    pub generation: u64,
    pub mode: FleetServiceReadMode,
    pub matches: u64,
    pub disagreements: u64,
    pub failures: u64,
}

pub(crate) enum Comparison {
    Match,
    Disagreement,
    Failed,
}

impl FleetCatalog {
    /// Inspect the read policy shared by this catalog and its owned clients.
    pub fn service_read_status(&self) -> FleetServiceReadStatus {
        *self.inner.service_reads.lock()
    }

    /// Apply an operator decision to the observed generation. Reapply the
    /// desired override on each host when opening its catalog after restart.
    pub fn set_service_read_mode(
        &self,
        generation: u64,
        mode: FleetServiceReadMode,
    ) -> Result<FleetServiceReadStatus> {
        let mut state = self.inner.service_reads.lock();
        if state.generation != generation {
            return Err(FleetCatalogError::Conflict);
        }
        if state.mode != mode {
            state.generation = generation.checked_add(1).ok_or(FleetCatalogError::Limit)?;
            state.mode = mode;
        }
        Ok(*state)
    }

    // Invalidate all outstanding comparisons before exposing the fallback.
    // A late completion cannot undo an operator's more recent decision.
    pub(crate) fn finish_shadow_read(&self, generation: u64, result: Comparison) -> bool {
        let mut state = self.inner.service_reads.lock();
        if state.mode != FleetServiceReadMode::Shadow || generation != state.generation {
            return false;
        }
        match result {
            Comparison::Match => {
                state.matches = state.matches.saturating_add(1);
                return true;
            }
            Comparison::Disagreement => {
                state.disagreements = state.disagreements.saturating_add(1);
            }
            Comparison::Failed => {
                state.failures = state.failures.saturating_add(1);
            }
        }
        state.generation = generation.saturating_add(1);
        state.mode = FleetServiceReadMode::Direct;
        false
    }
}
