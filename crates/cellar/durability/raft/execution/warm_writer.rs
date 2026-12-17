// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The idle SQL owner has a frozen database and a weak fence. It cannot
//! execute, acknowledge a command, or replace a current execution authority.

use super::*;
use crate::raft::cell_groups::{CellActivationFence, CellImagePin};
use cellar_ltx::internal::NodeExtentStore;

pub(crate) struct WarmCellWriter {
    working: WorkingImage,
    options: Options,
    lock: PrivateLock,
    fence: CellActivationFence,
    at: u64,
}

impl CellPrivateExecutor {
    pub(crate) fn allow_reuse(&mut self) {
        self.reusable = true;
    }

    pub(crate) fn can_park(&self, version: &CellVersion) -> bool {
        self.reusable
            && self
                .options
                .images
                .workspace()
                .is_some_and(|w| w.has_headroom())
            && self.pending.is_none()
            && self.preparing.is_none()
            && self.poisoned
            && self.working.as_ref().is_some_and(|working| {
                matches!(working, WorkingImage::Rooted(_))
                    && working.captured_connection(version.image).is_some()
            })
    }

    /// Called only after exact settlement detached the retirement owner.
    pub(crate) fn park(
        mut self,
        fence: CellActivationFence,
        at: u64,
    ) -> Result<Box<WarmCellWriter>, ExecutionError> {
        let working = self.working.take().ok_or(ExecutionError::RebuildRequired)?;
        Ok(Box::new(WarmCellWriter {
            working,
            options: self.options,
            lock: self.lock.ok_or(ExecutionError::RebuildRequired)?,
            fence,
            at,
        }))
    }
}

impl WarmCellWriter {
    pub(crate) fn expired(&self, now: u64) -> bool {
        now.saturating_sub(self.at) >= 30_000
            || !self.fence.term_current()
            || !self
                .options
                .images
                .workspace()
                .is_some_and(|w| w.has_headroom())
    }

    pub(crate) fn matches(
        &self,
        authority: &CellExecutionAuthority,
        images: &NodeExtentStore,
        application_digest: [u8; 32],
        sqlite_vfs: &Option<String>,
    ) -> bool {
        let (WorkingImage::Rooted(working), CellImagePin::Extents(pin)) =
            (&self.working, authority.image())
        else {
            return false;
        };
        self.fence.accepts(authority)
            && self.options.application_digest == application_digest
            && &self.options.sqlite_vfs == sqlite_vfs
            && self
                .options
                .images
                .root_store()
                .is_some_and(|s| s.same_inventory(images))
            && images.owns_image(pin)
            && self
                .working
                .captured_connection(authority.cell().version.image)
                .is_some()
            && working.matches_pin(&self.options, pin)
    }

    pub(crate) fn resume(
        self,
        authority: CellExecutionAuthority,
    ) -> Result<CellPrivateExecutor, ExecutionError> {
        let check = (|| {
            authority.check().map_err(authority_failure)?;
            let store = self
                .options
                .images
                .root_store()
                .ok_or(ExecutionError::RebuildRequired)?;
            if store.usage().map_err(storage)?.quarantined {
                return Err(storage(cellar_ltx::internal::StoreError::Quarantined));
            }
            self.working
                .trim_cell(&self.options, authority.image())
                .map_err(storage)?;
            authority.check().map_err(authority_failure)
        })();
        if let Err(error) = check {
            self.close()?;
            return Err(error);
        }
        Ok(CellPrivateExecutor {
            options: self.options,
            authority: std::sync::Arc::new(authority),
            working: Some(self.working),
            pending: None,
            preparing: None,
            poisoned: false,
            reusable: true,
            receipt_cursor: None,
            lock: Some(self.lock),
        })
    }

    pub(crate) fn release(self) -> CellPrivateCleanup {
        // SQLite stays on this SQL worker. The joined physical owner retains
        // the lock and directory through deletion and the parent barrier.
        let closed = self.working.close_cell_writer().map_err(storage);
        CellPrivateCleanup {
            options: self.options,
            lock: Some(self.lock),
            closed,
            discard: true,
            retirement: None,
        }
    }

    pub(crate) fn close(self) -> Result<(), ExecutionError> {
        self.release().finish()
    }
}
