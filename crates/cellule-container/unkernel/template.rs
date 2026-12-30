// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{job::Mode, Job, Snapshot, Unkernel};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{containers::ExecOutput, Context};
use std::sync::{Arc, Mutex};

/// Immutable Linux state scoped to this provider, execution domain, cell and
/// ownership epoch. Cloning a handle shares the saved state, never a running VM.
/// Drop the last handle or invalidate it to reclaim the saved pages.
#[derive(Clone)]
pub struct Template {
    snapshot: Arc<Mutex<Option<Arc<Snapshot>>>>,
    offline: bool,
}

impl Template {
    pub(super) fn from_snapshot(
        provider: &Unkernel,
        mut snapshot: Snapshot,
        offline: bool,
    ) -> Result<Self> {
        let saved = Arc::get_mut(&mut snapshot.saved).context("template already shared")?;
        saved.memory.freeze()?;
        let budget = &provider.host.config.template_memory;
        saved.template_charge =
            budget.reserve(&snapshot.identity.scope, saved.memory.retained())?;
        Ok(Self {
            snapshot: Arc::new(Mutex::new(Some(Arc::new(snapshot)))),
            offline,
        })
    }

    /// Saved guest RAM bytes, excluding metadata. Zero after invalidation.
    pub fn retained_bytes(&self) -> usize {
        self.snapshot
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |s| s.saved.memory.retained())
    }

    /// Retire every handle. Jobs that already acquired the state may finish.
    pub fn invalidate(&self) {
        let retired = self.snapshot.lock().unwrap().take();
        drop(retired);
    }

    pub(super) fn offline_snapshot(&self) -> Result<Arc<Snapshot>> {
        ensure!(
            self.offline,
            "only offline prepared templates can be exported"
        );
        self.acquire()
    }

    fn acquire(&self) -> Result<Arc<Snapshot>> {
        self.snapshot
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
        let offline = !setup.gateway;
        let done = Box::pin(self.execute_job(context, setup, Mode::Prepare)).await?;
        let output = done.output;
        let snapshot = done.snapshot.context("missing prepared checkpoint")?;
        ensure!(
            output.exit_code == 0,
            "Linux template setup exited with status {}",
            output.exit_code
        );
        Template::from_snapshot(self, snapshot, offline)
    }

    /// Restore an independent disposable guest, stage job files, run one command
    /// and retire it. Only an explicit Job::gateway can request network access.
    pub async fn run_prepared(
        &self,
        context: &Context,
        template: &Template,
        job: Job,
    ) -> Result<ExecOutput> {
        Ok(self.run_prepared_timed(context, template, job).await?.0)
    }

    /// Run a prepared job and report the time spent in the provider's start
    /// operation. This includes admission, restore, root checks and fresh guest
    /// identity. It excludes staging files, the user command and retirement.
    /// As with `run_prepared`, the result is returned only after retirement.
    pub async fn run_prepared_timed(
        &self,
        context: &Context,
        template: &Template,
        job: Job,
    ) -> Result<(ExecOutput, std::time::Duration)> {
        let mode = Mode::Prepared(template.acquire()?);
        let completed = Box::pin(self.execute_job(context, job, mode)).await?;
        let startup = completed
            .startup
            .context("missing prepared guest startup time")?;
        Ok((completed.output, startup))
    }
}
