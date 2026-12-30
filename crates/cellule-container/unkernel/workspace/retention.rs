// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Check the prospective committed set inside the owning SQLite transaction.
//! Shared artifacts are charged once, including any base pinned by a delta.
use super::{
    super::{ResourceLimit, Runtime},
    Config,
};
use crate::Validation;
use anyhow::{ensure, Result};
use cellule::sdk::Storage;

#[derive(Clone, Copy)]
pub(in crate::unkernel) struct Retention {
    names: usize,
    bytes: usize,
}

impl Config {
    /// Limit workspace and saved template names together, and total bytes
    /// of sealed workspace parts and deltas per cell. Excludes SQLite overhead,
    /// volumes, and exported tickets. Recovery and deletion remain possible.
    pub fn workspace_retention(mut self, names: usize, bytes: usize) -> Result<Self> {
        ensure!(
            matches!(self.runtime, Runtime::Wasmtime(_)) && names > 0 && bytes > 0,
            Validation
        );
        self.retention = Some(Retention { names, bytes });
        Ok(self)
    }
}

impl Retention {
    pub(super) fn check_names(self, db: &Storage) -> Result<()> {
        let (_, rows, _) = db.sql(
            "SELECT (SELECT count(*) FROM unkernel_workspaces)
            + (SELECT count(*) FROM unkernel_workspace_templates)",
            &[],
        )?;
        ensure!(
            rows[0][0].as_u64().is_some_and(|n| n <= self.names as u64),
            ResourceLimit::WorkspaceRetention
        );
        Ok(())
    }

    pub(super) fn check_bytes(self, db: &Storage) -> Result<()> {
        let (_, rows, _) = db.sql(
            "SELECT (SELECT coalesce(sum(length(data)),0) FROM unkernel_workspace_parts)
            + (SELECT coalesce(sum(length(data)),0) FROM unkernel_workspace_deltas)",
            &[],
        )?;
        ensure!(
            rows[0][0].as_u64().is_some_and(|n| n <= self.bytes as u64),
            ResourceLimit::WorkspaceRetention
        );
        Ok(())
    }
}
