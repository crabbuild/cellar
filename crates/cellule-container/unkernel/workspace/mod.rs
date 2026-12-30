// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A durable head in the owning cell and an optional, disposable warm VM.
//! Successful commands commit before returning. No timer holds a Context.
mod activity;
mod batch;
use batch::{Batch, Completed};
mod checkpoint;
pub(super) use checkpoint::Base;
mod fork;
mod machine;
mod manager;
pub use manager::SandboxManager;
mod request;
mod retention;
pub(super) use retention::Retention;
mod sandbox;
pub use sandbox::Sandbox;
mod session;
pub use session::{GuestConsole, GuestProcess, GuestTcp, ManagedSession};
mod store;
mod templates;
mod terminal;
pub use terminal::{Terminal, WindowSize};

use super::{portable::Codec, Config, Job, JobGuest, Unkernel};
use crate::{Cancelled, Validation};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{containers::ExecOutput, CellIdentity, Context, Storage},
};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use store::Head;

/// The workspace is missing, was reclaimed or no longer has this generation.
/// Recover the current head explicitly. Never automatically replay a command.
#[derive(Debug)]
pub struct WorkspaceFenced;

impl std::fmt::Display for WorkspaceFenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("workspace missing or ownership changed")
    }
}

impl std::error::Error for WorkspaceFenced {}

/// Local measurements for a successful workspace command. Byte counts
/// exclude tracking metadata, the free map and compressed storage.
#[derive(Debug, Clone, Copy)]
pub struct CheckpointStats {
    /// Time from requesting a parked guest to receiving the captured state.
    /// Excludes encoding and SQLite publication.
    pub capture: Duration,
    /// Guest page bytes read during capture, including newly zeroed pages.
    pub read_bytes: usize,
    /// Nonzero bytes reused directly from the immutable checkpoint backing.
    pub reused_bytes: usize,
}

/// Local measurements for one acknowledged workspace publication. Timings
/// are disjoint. Command execution and recovery are measured separately.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct CheckpointPublication {
    /// Guest capture and page accounting for this command.
    pub pages: CheckpointStats,
    /// Time spent choosing a base, encoding and sealing the new object.
    pub seal: Duration,
    /// Time in the SQLite transaction, including retention and reclamation.
    pub publish: Duration,
    /// Time waiting for the cell storage sync after publication.
    pub sync: Duration,
    /// Size of the new sealed object, excluding SQLite and shared base pages.
    pub sealed_bytes: usize,
    /// Whether recovery requires a separate immutable base.
    pub incremental: bool,
}

/// One exclusive claim on a named Linux workspace. Retain the handle on the
/// owning cell for warm reuse. Dropping it releases the VM, keeping SQLite.
#[doc = include_str!("../../workspaces.md")]
pub struct Workspace {
    provider: Unkernel,
    identity: CellIdentity,
    domain: Weak<dyn Send + Sync>,
    head: Head,
    warm: Option<Arc<JobGuest>>,
    publication: Option<CheckpointPublication>,
    base: Weak<Base>,
}

impl Config {
    /// Retire a committed workspace VM after this much idle time. Zero releases
    /// the guest before returning each result. The hard guest lifetime still applies.
    pub fn workspace_idle_timeout(mut self, timeout: Duration) -> Result<Self> {
        ensure!(timeout <= Duration::from_secs(3600), Validation);
        self.workspace_idle = timeout;
        Ok(self)
    }
}

#[derive(Clone, Copy)]
enum Claim<'a> {
    Create,
    FromTemplate(&'a str),
    Recover,
    Open,
}

impl Unkernel {
    /// Create an empty workspace, refusing any existing name. Requires a
    /// checkpoint key. The first successful command publishes generation one.
    pub async fn create_workspace(&self, context: &Context, name: &str) -> Result<Workspace> {
        self.claim(context, name, Claim::Create).await
    }

    /// Claim an existing workspace, superseding previous handles. Recovery
    /// authenticates the committed checkpoint lazily before starting Linux.
    pub async fn workspace(&self, context: &Context, name: &str) -> Result<Workspace> {
        self.claim(context, name, Claim::Recover).await
    }

    async fn claim(&self, context: &Context, name: &str, claim: Claim<'_>) -> Result<Workspace> {
        super::volume::validate(name)?;
        let authority = context.container_provider_authority()?;
        Codec::workspace(&self.host.config, context, "")?;
        let identity = context.identity().context(Validation)?.clone();
        let db = context.storage()?;
        authority.before_effect(context).await?;
        let head = Head::claim(&db, name, identity.epoch, claim, self.host.config.retention)?;
        // Cancel already admitted local workers without retaining their event.
        // The durable claim still fences publication from a concurrent worker.
        let previous = self.retire_workspace(&identity, name);
        db.sync().await?;
        for run in previous {
            run.wait().await?;
        }
        authority.check(context)?;
        head.check(&db)?;
        Ok(Workspace {
            provider: self.clone(),
            identity,
            domain: Arc::downgrade(&asyncrt::services()) as Weak<dyn Send + Sync>,
            head,
            warm: None,
            publication: None,
            base: Weak::new(),
        })
    }
}

impl Workspace {
    /// Last generation acknowledged through this handle. This is not an ownership check.
    pub fn generation(&self) -> i64 {
        self.head.generation
    }

    /// Last checkpoint acknowledged through this handle. Opening an existing
    /// head or copying a committed head does not perform a new capture.
    pub fn last_checkpoint(&self) -> Option<CheckpointStats> {
        self.publication.map(|p| p.pages)
    }

    /// Details of the last checkpoint acknowledged through this handle.
    /// Opening a workspace does not recover previous performance counters.
    pub fn last_publication(&self) -> Option<CheckpointPublication> {
        self.publication
    }

    /// Local observation only. A running guest may expire immediately.
    pub fn resident(&self) -> bool {
        self.warm
            .as_ref()
            .and_then(|g| g.run.get())
            .is_some_and(|run| run.running())
    }

    fn storage(&self, context: &Context) -> Result<Storage> {
        let current: Weak<dyn Send + Sync> =
            Arc::downgrade(&asyncrt::services()) as Weak<dyn Send + Sync>;
        context.container_provider_authority()?.check(context)?;
        ensure!(
            self.domain.ptr_eq(&current) && context.identity() == Some(&self.identity),
            WorkspaceFenced
        );
        let db = context.storage()?;
        self.head.check(&db)?;
        Ok(db)
    }

    /// Run one command. A zero exit commits a new checkpoint. A nonzero exit
    /// discards the private guest. If acknowledgement is lost, reopen and
    /// inspect durable state before deciding whether a retry is safe.
    pub async fn run(&mut self, context: &Context, job: Job) -> Result<ExecOutput> {
        let mut result = self.run_batch(context, Batch::single(job)).await?;
        result.commands.pop().context("missing command result")
    }

    async fn run_batch(&mut self, context: &Context, mut batch: Batch) -> Result<Completed> {
        let db = self.storage(context)?;
        let authority = context.container_provider_authority()?;
        let signal = batch.first.signal.take();
        if signal.as_ref().is_some_and(|s| s.aborted()) {
            return Err(Cancelled {
                before_dispatch: true,
            }
            .into());
        }
        batch.validate()?;
        let provider = self.provider.clone();
        let online = batch.first.gateway;
        let (network, driver) =
            provider.private_link(context, online, self.head.generation == 0)?;
        if network.is_some() && self.warm.is_some() {
            // Never reuse a switch, a packet queue or a guest with local
            // background activity when granting a new outbound capability.
            self.hibernate(context).await?;
        }
        authority.before_effect(context).await?;
        self.head.check(&db)?;
        let (guest, base) = self.acquire(context, &db).await?;
        if let Some(network) = network {
            guest.boot.lock().unwrap().network = Some(network);
        }
        // Loading a cold checkpoint can outlast the caller's deadline.
        // Avoid dispatching an already cancelled command after decryption.
        if signal.as_ref().is_some_and(|s| s.aborted()) {
            Self::stop(&guest).await?;
            return Err(Cancelled {
                before_dispatch: true,
            }
            .into());
        }
        // The cancellation branch also owns the execution future. Keep
        // dispatch, gateway and checkpoint state out of the select frame.
        let attempt = Box::pin(self.execute(context, &db, guest.clone(), batch, base, driver));
        let result = if let Some(signal) = signal {
            asyncrt::select_biased! {
                "an acknowledged result wins over late cancellation";
                result = attempt => result,
                _ = signal.cancelled() => Err(Cancelled { before_dispatch:false }.into()),
            }
        } else {
            attempt.await
        };
        let commit = match result {
            Ok((output, None)) => {
                Self::stop(&guest).await?;
                authority.check(context)?;
                self.head.check(&db)?;
                return Ok(output);
            }
            Err(error) => {
                if let Err(cleanup) = Self::stop(&guest).await {
                    return Err(error.context(format!("workspace cleanup also failed: {cleanup}")));
                }
                return Err(error);
            }
            Ok((output, Some(commit))) => (output, commit),
        };
        let (output, commit) = commit;
        authority.check(context)?;
        let start = asyncrt::instant();
        if let Err(error) = self.head.publish(&db, &commit) {
            if let Err(cleanup) = Self::stop(&guest).await {
                return Err(error.context(format!("workspace cleanup also failed: {cleanup}")));
            }
            return Err(error);
        }
        let publication = commit.sync(&db, start).await?;
        authority.check(context)?;
        self.acknowledge(&commit, publication);
        if online {
            Self::stop(&guest).await?;
            self.storage(context)?;
            return Ok(output);
        }
        self.head.check(&db)?;
        self.retain(context, guest, Some(commit.base)).await?;
        Ok(output)
    }

    fn acknowledge(&mut self, commit: &checkpoint::Commit, publication: CheckpointPublication) {
        self.head.artifact = commit.artifact.clone();
        self.publication = Some(publication);
        if let Some(g) = &self.provider.host.config.governor {
            let mut m = g.metrics.lock().unwrap();
            m.commits = m.commits.saturating_add(1);
            m.bytes_read = m.bytes_read.saturating_add(commit.stats.read_bytes as u64);
            m.bytes_reused = m
                .bytes_reused
                .saturating_add(commit.stats.reused_bytes as u64);
            m.capture_us = m
                .capture_us
                .saturating_add(commit.stats.capture.as_micros() as u64);
        }
        self.base = Weak::new();
        self.head.generation += 1;
    }

    /// Run one command in a fresh supervised process. This always returns a
    /// hibernated workspace. The parent authenticates the previous checkpoint,
    /// rechecks the claim and publishes only after the worker has exited.
    pub async fn run_isolated(
        &mut self,
        context: &Context,
        worker: &super::IsolatedWorker,
        job: Job,
    ) -> Result<ExecOutput> {
        self.isolated(context, worker, job, true).await
    }

    async fn isolated(
        &mut self,
        context: &Context,
        worker: &super::IsolatedWorker,
        job: Job,
        commit: bool,
    ) -> Result<ExecOutput> {
        job.validate_workspace()?;
        worker.check_provider(&self.provider)?;
        self.hibernate(context).await?;
        let db = self.storage(context)?;
        let authority = context.container_provider_authority()?;
        let (restore, base) = if self.head.generation == 0 {
            (None, None)
        } else {
            let (state, base) = checkpoint::load(
                &self.provider.host.config,
                context,
                &db,
                &self.head.artifact,
                None,
            )
            .await?;
            (Some(state), Some(base))
        };
        self.storage(context)?;
        let (output, state) = worker
            .execute(Some(&self.provider), context, job, commit, restore, || {
                self.head.check(&db)
            })
            .await?;
        if let Some((saved, stats)) = state {
            let commit =
                checkpoint::seal(&self.provider.host.config, context, saved, stats, base).await?;
            authority.before_effect(context).await?;
            self.head.check(&db)?;
            let start = asyncrt::instant();
            self.head.publish(&db, &commit)?;
            let publication = commit.sync(&db, start).await?;
            authority.check(context)?;
            self.acknowledge(&commit, publication);
        }
        self.storage(context)?;
        Ok(output)
    }

    async fn retain(
        &mut self,
        context: &Context,
        guest: Arc<JobGuest>,
        base: Option<Arc<Base>>,
    ) -> Result<()> {
        let idle = self.provider.host.config.workspace_idle;
        if idle.is_zero() {
            Self::stop(&guest).await?;
            self.storage(context)?;
        } else {
            let base = base.filter(|base| base.cacheable());
            self.base = base.as_ref().map(Arc::downgrade).unwrap_or_default();
            guest
                .run
                .get()
                .context("missing workspace VM")?
                .wasm()?
                .park(idle, base);
            self.warm = Some(guest);
        }
        Ok(())
    }

    /// Fork the last committed VM state into a new name in this cell.
    /// Both heads share the immutable object until their next successful write.
    pub async fn fork(&self, context: &Context, name: &str) -> Result<Self> {
        self.fork_many(context, &[name])
            .await?
            .pop()
            .context("missing workspace fork")
    }

    /// Fork 1 to 64 distinct new names in one SQLite transaction and sync.
    /// Returns handles in input order. On lost acknowledgement check the
    /// names before retrying. Each child restores lazily on first use.
    pub async fn fork_many(&self, context: &Context, names: &[&str]) -> Result<Vec<Self>> {
        ensure!((1..=64).contains(&names.len()), Validation);
        for name in names {
            super::volume::validate(name)?;
        }
        let db = self.storage(context)?;
        let authority = context.container_provider_authority()?;
        authority.before_effect(context).await?;
        let heads = self.head.fork_many(&db, names)?;
        db.sync().await?;
        authority.check(context)?;
        let mut forks = Vec::with_capacity(heads.len());
        for head in heads {
            head.check(&db)?;
            forks.push(Self {
                provider: self.provider.clone(),
                domain: self.domain.clone(),
                identity: self.identity.clone(),
                head,
                warm: None,
                publication: None,
                base: self.base.clone(),
            });
        }
        if let Some(g) = &self.provider.host.config.governor {
            let mut m = g.metrics.lock().unwrap();
            m.forks = m.forks.saturating_add(forks.len() as u64);
        }
        Ok(forks)
    }

    /// Release the warm machine immediately. Successful commands are already durable.
    pub async fn hibernate(&mut self, context: &Context) -> Result<()> {
        let db = self.storage(context)?;
        let authority = context.container_provider_authority()?;
        if let Some(guest) = self.warm.take() {
            Self::stop(&guest).await?;
        }
        authority.check(context)?;
        self.head.check(&db)
    }

    /// Delete only this head. The last reference reclaims its checkpoint.
    pub async fn delete(mut self, context: &Context) -> Result<()> {
        self.hibernate(context).await?;
        let db = self.storage(context)?;
        let authority = context.container_provider_authority()?;
        authority.before_effect(context).await?;
        self.head.delete(&db)?;
        db.sync().await?;
        authority.check(context)
    }
}
