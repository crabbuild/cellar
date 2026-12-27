// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::{
    checkpoint::{self, Commit},
    Base, Workspace,
};
use crate::unkernel::{gateway, job::LIMITS, wasm::Boot, Job, JobGuest, Run, Session, Unkernel};
use crate::{values::field, Adapter, Operation};
use anyhow::{Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::{
    asyncrt,
    sdk::{containers::ExecOutput, CellIdentity, Context, Storage},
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
            let image = match &config.runtime {
                super::super::Runtime::Wasmtime(image) => image,
                #[cfg(feature = "unkernel")]
                super::super::Runtime::Node { .. } => return None,
            };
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
            let full = slots.len() >= config.max_guests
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
                &self.provider.host.config,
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
        job: Job,
        linked: bool,
    ) -> Result<(crate::Session, ExecOutput)> {
        let authority = context.container_provider_authority()?;
        let session = self.session(context, &guest).await?;
        let command = job.prepare()?;
        if linked {
            gateway::ready(&session, context, self.head.generation != 0, job.gateway).await?;
        }
        for (path, data) in job.files {
            session
                .execute(
                    context,
                    Operation::WriteFile,
                    json!({"path":path,"data":STANDARD.encode(data),"mode":0o600}),
                    &LIMITS,
                )
                .await?;
        }
        self.head.check(db)?;
        let value = job.io.execute(&session, context, command).await?;
        let output = ExecOutput {
            exit_code: value["exit_code"].as_i64().context("missing exit code")?,
            stdout: STANDARD.decode(field(&value, "stdout")?)?,
            stderr: STANDARD.decode(field(&value, "stderr")?)?,
        };
        authority.check(context)?;
        Ok((session, output))
    }

    pub(super) async fn execute(
        &self,
        context: &Context,
        db: &Storage,
        guest: Arc<JobGuest>,
        job: Job,
        base: Option<Arc<Base>>,
        driver: Option<gateway::Driver<'_>>,
    ) -> Result<(ExecOutput, Option<Commit>)> {
        let authority = context.container_provider_authority()?;
        let online = job.gateway;
        let run = self.dispatch(context, db, guest.clone(), job, driver.is_some());
        let (session, output) = match driver {
            Some(driver) => {
                Box::pin(driver.run_checked(context, run, || self.head.check(db))).await?
            }
            None => run.await?,
        };
        if output.exit_code != 0 {
            return Ok((output, None));
        }
        if online {
            gateway::down(&session, context).await?;
        }
        authority.before_effect(context).await?;
        self.head.check(db)?;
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
        let commit =
            checkpoint::seal(&self.provider.host.config, context, snapshot, stats, base).await?;
        Ok((output, Some(commit)))
    }
}
