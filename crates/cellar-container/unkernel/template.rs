// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::{job::Mode, Job, Snapshot, Unkernel};
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{containers::ExecOutput, Context};
use std::sync::{Arc, Mutex};

/// Immutable Linux state scoped to this provider, execution domain, cell and
/// ownership epoch. Cloning a handle shares the saved state, never a running VM.
/// Drop the last handle or invalidate it to reclaim the saved pages.
#[derive(Clone)]
pub struct Template(Arc<Mutex<Option<Arc<Snapshot>>>>);

impl Template {
    pub(super) fn from_snapshot(snapshot: Snapshot) -> Self {
        Self(Arc::new(Mutex::new(Some(Arc::new(snapshot)))))
    }

    /// Saved guest RAM bytes, excluding metadata. Zero after invalidation.
    pub fn retained_bytes(&self) -> usize {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |s| s.saved.memory.retained())
    }

    /// Retire every handle. Jobs that already acquired the state may finish.
    pub fn invalidate(&self) {
        let retired = self.0.lock().unwrap().take();
        drop(retired);
    }

    fn acquire(&self) -> Result<Arc<Snapshot>> {
        self.0
            .lock()
            .unwrap()
            .clone()
            .context("Linux template invalidated")
    }
}

impl Unkernel {
    /// Boot once, run trusted setup and park Linux. Use only reproducible setup
    /// without secrets, open sessions or stateful application random generators.
    /// A failed command or unsupported device never publishes a template.
    pub async fn prepare(&self, context: &Context, setup: Job) -> Result<Template> {
        let (output, snapshot) = self.checkpoint(context, setup).await?;
        ensure!(
            output.exit_code == 0,
            "Linux template setup exited with status {}",
            output.exit_code
        );
        Ok(Template::from_snapshot(snapshot))
    }

    /// Restore an independent disposable guest, stage job files, run one command
    /// and retire it. Volumes, network attachments and grants are disallowed.
    pub async fn run_prepared(
        &self,
        context: &Context,
        template: &Template,
        job: Job,
    ) -> Result<ExecOutput> {
        let mode = Mode::Prepared(template.acquire()?);
        Ok(Box::pin(self.execute_job(context, job, mode)).await?.output)
    }
}
