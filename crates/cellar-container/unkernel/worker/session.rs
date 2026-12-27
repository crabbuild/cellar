// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The host enforces the grant and owns the workspace head. The worker has
//! just the one guest's sparse RAM, one command and an optional Ethernet port.
use super::{exchange, link, wire, IsolatedWorker, Reply, Request};
use crate::unkernel::{
    governor::{Account, Lease},
    Host,
};
use crate::{
    unkernel::{
        job::Mode, wasm::Checkpoint, CheckpointStats, CommandTimeout, Job, Network, Snapshot,
        Unkernel,
    },
    Cancelled, Validation,
};
use anyhow::{ensure, Context as _, Result};
use cellar::{
    asyncrt,
    sdk::{containers::ExecOutput, Context},
};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

pub(super) struct Reservation {
    host: Arc<Host>,
    pub(super) lease: Option<Arc<Lease>>,
}

impl Reservation {
    fn new(provider: &Unkernel, account: Option<Account>) -> Result<Self> {
        let host = provider.host.clone();
        let lease = account.map(|a| a.admit_process()).transpose()?;
        {
            let mut slots = host.slots.lock().unwrap();
            host.check_capacity(&mut slots)?;
            host.processes.fetch_add(1, Ordering::Release);
        }
        Ok(Self { host, lease })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.host.processes.fetch_sub(1, Ordering::Release);
    }
}

impl Unkernel {
    /// Run a disposable command in a fresh child. For Job::gateway the
    /// owning process authorizes and accounts every outbound flow.
    pub async fn run_isolated(
        &self,
        context: &Context,
        worker: &IsolatedWorker,
        job: Job,
    ) -> Result<ExecOutput> {
        Ok(worker
            .execute(self, context, job, false, None, || Ok(()))
            .await?
            .0)
    }
}

impl IsolatedWorker {
    pub(in crate::unkernel) fn check_provider(&self, provider: &Unkernel) -> Result<()> {
        let config = &provider.host.config;
        let image = config.runtime.image().context(Validation)?;
        ensure!(
            config.class == self.class
                && image.root_id() == "base"
                && image.virtual_cpus() == 1
                && config.memory_mib == 96,
            Validation
        );
        Ok(())
    }

    pub(in crate::unkernel) async fn execute(
        &self,
        provider: &Unkernel,
        context: &Context,
        mut job: Job,
        durable: bool,
        restore: Option<Arc<Checkpoint>>,
        check: impl Fn() -> Result<()>,
    ) -> Result<(ExecOutput, Option<(Checkpoint, CheckpointStats)>)> {
        let authority = context.container_provider_authority()?;
        let id = context.identity().context(Validation)?;
        let config = &provider.host.config;
        self.check_provider(provider)?;
        ensure!(id.class == self.class, Validation);
        let signal = job.signal.take();
        if signal.as_ref().is_some_and(|s| s.aborted()) {
            return Err(Cancelled {
                before_dispatch: true,
            }
            .into());
        }
        job.validate_workspace()?;
        ensure!(job.io.buffered(), Validation);
        let (network, driver) =
            provider.private_link(context, job.gateway, durable && restore.is_none())?;
        let limit = job.output_limit();
        let input = wire::Input {
            durable,
            resume: restore.is_some(),
            online: job.gateway,
            linked: network.is_some(),
            job: Request {
                command: job.command,
                files: job.files,
                io: job.io,
                limit,
            },
        };
        let (mut command, mut slot) = self.command()?;
        command.arg("--session");
        let account = config.account(&id.scope);
        slot.provider = Some(Reservation::new(provider, account.clone())?);
        let frame =
            asyncrt::try_blocking(move || wire::encode(&input, restore.as_deref()))?.await??;
        authority.before_effect(context).await?;
        check()?;
        if signal.as_ref().is_some_and(|s| s.aborted()) {
            return Err(Cancelled {
                before_dispatch: true,
            }
            .into());
        }
        let transfer = exchange(
            command,
            slot,
            frame,
            network,
            if durable { wire::MAX } else { super::FRAME + 4 },
        );
        let execute = async {
            match driver {
                Some(driver) => driver.run_checked(context, transfer, &check).await,
                None => transfer.await,
            }
        };
        let cancelled = async {
            if let Some(signal) = signal {
                signal.cancelled().await
            } else {
                std::future::pending().await
            }
        };
        let bytes = asyncrt::select_biased! {
            "retire the child before releasing its reservation on revocation";
            _=cancelled=>return Err(Cancelled{before_dispatch:false}.into()),
            _=asyncrt::sleep(self.lifetime.min(config.lifetime))=>return Err(CommandTimeout.into()),
            reply=execute=>reply?,
        };
        authority.check(context)?;
        check()?;
        let (reply, state) =
            asyncrt::try_blocking(move || wire::decode::<wire::Output>(&bytes, account))?.await??;
        let output = reply.result.checked(limit)?;
        ensure!(
            state.is_some() == (durable && output.exit_code == 0)
                && reply
                    .read_bytes
                    .checked_add(reply.reused_bytes)
                    .is_some_and(|n| n <= wire::RAM)
                && (state.is_some() || (reply.read_bytes == 0 && reply.reused_bytes == 0)),
            Validation
        );
        let saved = state.map(|state| {
            let stats = CheckpointStats {
                capture: Duration::from_micros(reply.capture_us),
                read_bytes: reply.read_bytes,
                reused_bytes: reply.reused_bytes,
            };
            (state, stats)
        });
        authority.check(context)?;
        check()?;
        Ok((output, saved))
    }

    /// Maximum number of bytes on the private session pipe.
    #[doc(hidden)]
    pub const SESSION_LIMIT: usize = wire::MAX;

    /// Companion worker entry point. Call only after receiving --session on
    /// the private child process command line, never from a public endpoint.
    #[doc(hidden)]
    pub async fn serve(context: &Context, provider: &Unkernel, frame: Vec<u8>) -> Result<Vec<u8>> {
        let (input, restore) =
            asyncrt::try_blocking(move || wire::decode::<wire::Input>(&frame, None))?.await??;
        ensure!(
            input.resume == restore.is_some()
                // A read-only workspace inspection restores the guest but
                // returns no checkpoint and must have no Ethernet link.
                && (!input.resume || input.durable || !input.linked)
                && (!input.online || input.linked),
            Validation
        );
        let request = input.job;
        let mut job = Job::new(request.command).max_output_bytes(request.limit);
        job.files = request.files;
        job.io = request.io;
        job.gateway = input.online;
        job.validate_workspace()?;
        ensure!(job.io.buffered(), Validation);
        let network = input.linked.then(Network::default);
        let bridge = link::bind_guest(network.clone()).await?;
        let mode = Mode::Worker {
            link: network,
            durable: input.durable,
            restore: restore
                .map(|s| Snapshot::bind(provider, context, s))
                .transpose()?,
        };
        let result =
            link::drive(bridge, Box::pin(provider.execute_job(context, job, mode))).await?;
        let saved = result.snapshot.map(|s| s.saved);
        let output = result.output;
        let reply = wire::Output {
            result: Reply {
                exit_code: output.exit_code,
                stdout: output.stdout,
                stderr: output.stderr,
            },
            capture_us: result.capture.as_micros() as u64,
            read_bytes: saved.as_ref().map_or(0, |s| s.memory.read_bytes),
            reused_bytes: saved.as_ref().map_or(0, |s| s.memory.reused_bytes),
        };
        asyncrt::try_blocking(move || wire::encode(&reply, saved.as_deref()))?.await?
    }
}
