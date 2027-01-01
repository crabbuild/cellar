// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{
    checkpoint::{self, Commit},
    Base, Batch, Completed, Workspace,
};
use crate::unkernel::{gateway, job::LIMITS, wasm::Boot, JobGuest, Run, Session, Unkernel};
use crate::{Adapter, Operation};
use anyhow::{Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{CellIdentity, Context, Storage},
};
use serde_json::json;
use std::sync::Arc;

impl Session {
    // A full provider may reclaim one acknowledged idle VM in this domain.
    // Never hold the slot lock while waiting for the worker to join.
    pub(in crate::unkernel) async fn reclaim_idle(&self, context: &Context) -> Result<()> {
        let key = self.key(context)?;
        let config = &self.host.config;
        let pressure = config.account(&key.scope).and_then(|account| {
            let image = config.runtime.image()?;
            account.pressure(config.memory_mib, image.virtual_cpus())
        });
        use crate::unkernel::ResourceLimit;
        let local = matches!(
            pressure,
            Some(
                ResourceLimit::CellGuests
                    | ResourceLimit::CellMemory
                    | ResourceLimit::CellVirtualCpus
            )
        );
        let victim = {
            let slots = self.host.slots.lock().unwrap();
            let full = slots.len()
                + self
                    .host
                    .processes
                    .load(std::sync::atomic::Ordering::Acquire)
                >= config.max_guests
                && !slots.values().any(|slot| {
                    Arc::strong_count(slot) == 1 && slot.current().is_none_or(|r| !r.live())
                });
            if slots.contains_key(&key) || (!full && pressure.is_none()) {
                return Ok(());
            }
            slots
                .iter()
                .filter(|(k, slot)| {
                    k.domain == key.domain
                        && slot.workspace.is_some()
                        && (!local || k.scope == key.scope)
                })
                .filter_map(|(_, slot)| slot.current())
                .find(|run| run.running() && run.wasm().is_ok_and(|vm| vm.reclaim()))
        };
        if let Some(run) = victim {
            run.stop().await?;
            context.container_provider_authority()?.check(context)?;
        }
        Ok(())
    }
}

impl Unkernel {
    pub(super) fn retire_workspace(&self, cell: &CellIdentity, name: &str) -> Vec<Arc<Run>> {
        let domain = Arc::as_ptr(&asyncrt::services()) as usize;
        let runs: Vec<_> = self
            .host
            .slots
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, slot)| {
                key.domain == domain
                    && key.scope == cell.scope
                    && key.epoch <= cell.epoch
                    && slot.workspace.as_deref() == Some(name)
            })
            .filter_map(|(_, slot)| slot.current())
            .filter(|run| run.live())
            .collect();
        for run in &runs {
            run.cancel();
        }
        runs
    }
}

impl Workspace {
    pub(super) async fn stop(guest: &JobGuest) -> Result<()> {
        if let Some(run) = guest.run.get() {
            run.stop().await?;
        }
        Ok(())
    }

    pub(super) async fn session(
        &self,
        context: &Context,
        guest: &Arc<JobGuest>,
    ) -> Result<crate::Session> {
        let provider = Unkernel {
            host: self.provider.host.clone(),
            job: Some(guest.clone()),
        };
        let session = Adapter::new(Arc::new(provider)).session();
        if guest.run.get().is_none() {
            session
                .execute(context, Operation::Start, json!({"options":{}}), &LIMITS)
                .await?;
        }
        Ok(session)
    }

    pub(super) async fn acquire(
        &mut self,
        context: &Context,
        db: &Storage,
    ) -> Result<(Arc<JobGuest>, Option<Arc<Base>>)> {
        if let Some(guest) = self.warm.take() {
            let run = guest.run.get().context("missing workspace VM")?;
            if run.running() && run.wasm()?.acquire() {
                return Ok((guest, self.base.upgrade()));
            }
            Self::stop(&guest).await?;
        }
        let (restore, base) = if self.head.generation == 0 {
            (None, None)
        } else {
            self.head.check(db)?;
            let (state, base) = checkpoint::load(
                &self.provider,
                context,
                db,
                &self.head.artifact,
                self.base.upgrade(),
            )
            .await?;
            (Some(state), Some(base))
        };
        self.storage(context)?;
        Ok((
            Arc::new(JobGuest {
                workspace: Some(self.head.name.clone()),
                boot: Boot {
                    restore,
                    prepared: true,
                    ..Default::default()
                }
                .into(),
                slot: Default::default(),
                run: Default::default(),
            }),
            base,
        ))
    }

    async fn dispatch(
        &self,
        context: &Context,
        db: &Storage,
        guest: Arc<JobGuest>,
        batch: Batch,
        linked: bool,
    ) -> Result<(crate::Session, Completed)> {
        let authority = context.container_provider_authority()?;
        let session = self.session(context, &guest).await?;
        if linked {
            gateway::ready(
                &session,
                context,
                self.head.generation != 0,
                batch.first.gateway,
            )
            .await?;
        }
        if !batch.first.files.is_empty() {
            guest
                .run
                .get()
                .context("missing workspace VM")?
                .stage_files(
                    &session,
                    context,
                    &batch.first.files,
                    self.head.generation == 0,
                    || self.head.check(db),
                )
                .await?;
        }
        self.head.check(db)?;
        let output = batch.run(&session, context, &guest).await?;
        authority.check(context)?;
        Ok((session, output))
    }

    pub(super) async fn execute(
        &self,
        context: &Context,
        db: &Storage,
        guest: Arc<JobGuest>,
        batch: Batch,
        base: Option<Arc<Base>>,
        driver: Option<gateway::Driver<'_>>,
    ) -> Result<(Completed, Option<Commit>)> {
        let authority = context.container_provider_authority()?;
        let online = batch.first.gateway;
        let run = self.dispatch(context, db, guest.clone(), batch, driver.is_some());
        let (session, output) = match driver {
            Some(driver) => {
                Box::pin(driver.run_checked(context, run, || self.head.check(db))).await?
            }
            None => run.await?,
        };
        if output.commands.iter().any(|value| value.exit_code != 0) {
            return Ok((output, None));
        }
        if online {
            gateway::down(&session, context).await?;
        }
        authority.before_effect(context).await?;
        self.head.check(db)?;
        Ok((output, Some(self.capture(context, &guest, base).await?)))
    }

    pub(super) async fn capture(
        &self,
        context: &Context,
        guest: &JobGuest,
        base: Option<Arc<Base>>,
    ) -> Result<Commit> {
        let authority = context.container_provider_authority()?;
        let start = asyncrt::instant();
        let snapshot = guest
            .run
            .get()
            .context("missing workspace VM")?
            .wasm()?
            .checkpoint()
            .await?;
        authority.check(context)?;
        let stats = super::CheckpointStats {
            capture: start.elapsed(),
            read_bytes: snapshot.memory.read_bytes,
            reused_bytes: snapshot.memory.reused_bytes,
        };
        checkpoint::seal(&self.provider.host.config, context, snapshot, stats, base).await
    }
}
