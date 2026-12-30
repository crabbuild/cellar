// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The host enforces the grant and owns the workspace head. The worker has
//! just the one guest's sparse RAM, one command and an optional Ethernet port.
use super::{exchange, link, overlay, stream, wire, IsolatedWorker, Reply, Request};
use crate::unkernel::{
    governor::{Account, Lease},
    volume::Volume,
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
use cellule::{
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
    fn new(provider: &Unkernel, account: Option<Account>, profile: wire::Profile) -> Result<Self> {
        let host = provider.host.clone();
        let lease = account
            .map(|a| a.admit_process(profile.mib, profile.cpus))
            .transpose()?;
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
            .execute(Some(self), context, job, false, None, || Ok(()))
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
                && image.root_id() == self.root_id()
                && !image.hardware()
                && !image.shared_files
                && image.virtual_cpus() == self.profile.cpus
                && config.memory_mib == self.profile.mib,
            Validation
        );
        Ok(())
    }

    pub(in crate::unkernel) async fn execute(
        &self,
        provider: Option<&Unkernel>,
        context: &Context,
        mut job: Job,
        durable: bool,
        restore: Option<Arc<Checkpoint>>,
        check: impl Fn() -> Result<()>,
    ) -> Result<(ExecOutput, Option<(Checkpoint, CheckpointStats)>)> {
        let authority = context.container_provider_authority()?;
        let id = context.identity().context(Validation)?;
        let profile = self.profile;
        if let Some(provider) = provider {
            self.check_provider(provider)?;
        } else {
            ensure!(!durable && restore.is_none() && !job.gateway, Validation);
        }
        ensure!(id.class == self.class, Validation);
        let signal = job.signal.take();
        if signal.as_ref().is_some_and(|s| s.aborted()) {
            return Err(Cancelled {
                before_dispatch: true,
            }
            .into());
        }
        let mut volume = None;
        let mut disk = None;
        if let Some(name) = job.volume.take() {
            ensure!(!durable && restore.is_none(), Validation);
            let config = &provider.context(Validation)?.host.config;
            ensure!(
                config.volume_mib <= overlay::MAX_MIB,
                "isolated overlay exceeds worker limit"
            );
            let profile = config.runtime.image().context(Validation)?.disk_profile();
            let loaded = Volume::load(context, &name, config, profile)?;
            disk = Some((loaded.disk.clone(), config.volume_mib));
            volume = Some(loaded);
        }
        let expected = disk.as_ref().map(|(disk, limit)| (disk.profile, *limit));
        job.validate_workspace()?;
        let (network, driver) = match provider {
            Some(provider) => {
                provider.private_link(context, job.gateway, durable && restore.is_none())?
            }
            None => (None, None),
        };
        let limit = job.output_limit();
        let pipes = stream::Pipes::take(&mut job.io, profile, limit)?;
        let streams = pipes.spec();
        let input = wire::Input {
            root: self.root_id().to_owned(),
            profile,
            streams,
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
        if let Some((path, id)) = &self.root {
            command.arg(path).arg(id);
        }
        let mut lifetime = self.lifetime;
        let account = provider.and_then(|p| p.host.config.account(&id.scope));
        if let Some(provider) = provider {
            lifetime = lifetime.min(provider.host.config.lifetime);
            slot.provider = Some(Reservation::new(provider, account.clone(), profile)?);
        }
        let frame = asyncrt::try_blocking(move || {
            overlay::pack(wire::encode(profile, &input, restore.as_deref())?, disk)
        })?
        .await??;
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
            pipes,
            network,
            if durable {
                profile.max()
            } else if expected.is_some() {
                overlay::MAX_REPLY
            } else {
                super::FRAME + 4
            },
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
            _=asyncrt::sleep(lifetime)=>return Err(CommandTimeout.into()),
            reply=execute=>reply?,
        };
        authority.check(context)?;
        check()?;
        let (reply, state, returned) = asyncrt::try_blocking(move || {
            let (header, returned) =
                overlay::unpack(&bytes, expected.map(|v| v.0), expected.map_or(0, |v| v.1))?;
            let (reply, state) = wire::decode::<wire::Output>(profile, header, account)?;
            Ok::<_, anyhow::Error>((reply, state, returned))
        })?
        .await??;
        ensure!(
            reply.profile == profile,
            "worker returned a different guest profile"
        );
        let output = reply
            .result
            .checked(if streams.output { 0 } else { limit })?;
        ensure!(
            state.is_some() == (durable && output.exit_code == 0)
                && reply
                    .read_bytes
                    .checked_add(reply.reused_bytes)
                    .is_some_and(|n| n <= profile.ram())
                && (state.is_some() || (reply.read_bytes == 0 && reply.reused_bytes == 0)),
            "inconsistent worker checkpoint"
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
        ensure!(
            returned.is_some() == (volume.is_some() && output.exit_code == 0),
            Validation
        );
        if let (Some(mut volume), Some((disk, limit))) = (volume.take(), returned) {
            ensure!(expected == Some((disk.profile, limit)), Validation);
            volume.disk = disk;
            authority.before_effect(context).await?;
            check()?;
            let db = context.storage()?;
            db.transaction_sync(|tx| volume.publish(tx))?;
            db.sync().await?;
            authority.check(context)?;
        }
        Ok((output, saved))
    }

    /// Companion worker entry point. Call only after receiving --session on
    /// the private child process command line, never from a public endpoint.
    #[doc(hidden)]
    pub async fn serve(
        context: &Context,
        provider: &Unkernel,
        frame: Vec<u8>,
        stdin: impl tokio::io::AsyncRead + Unpin + Send,
        stdout: impl tokio::io::AsyncWrite + Unpin + Send,
    ) -> Result<Vec<u8>> {
        let config = &provider.host.config;
        let image = config.runtime.image().context(Validation)?;
        ensure!(!image.hardware(), Validation);
        let profile = wire::Profile::new(image.virtual_cpus(), config.memory_mib)?;
        let id = image.disk_profile();
        let (input, restore, overlay) = asyncrt::try_blocking(move || {
            let (header, overlay) = overlay::unpack(&frame, Some(id), overlay::MAX_MIB)?;
            let (input, restore) = wire::decode::<wire::Input>(profile, header, None)?;
            Ok::<_, anyhow::Error>((input, restore, overlay))
        })?
        .await??;
        ensure!(
            input.profile == profile
                && input.root == image.root_id()
                && (overlay.is_none() || !input.durable && restore.is_none()),
            Validation
        );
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
            disk: overlay.as_ref().map(|(disk, _)| disk.clone()),
            link: network,
            durable: input.durable,
            restore: restore
                .map(|s| Snapshot::bind(provider, context, s))
                .transpose()?,
        };
        let streams = input.streams;
        let channels = streams.attach(&mut job.io)?;
        let run = Box::pin(provider.execute_job(context, job, mode));
        let result = link::drive(bridge, channels.drive(stdin, stdout, run)).await?;
        let saved = result.snapshot.map(|s| s.saved);
        let output = result.output;
        let reply = wire::Output {
            profile,
            result: Reply {
                exit_code: output.exit_code,
                stdout: output.stdout,
                stderr: output.stderr,
            },
            capture_us: result.capture.as_micros() as u64,
            read_bytes: saved.as_ref().map_or(0, |s| s.memory.read_bytes),
            reused_bytes: saved.as_ref().map_or(0, |s| s.memory.reused_bytes),
        };
        let disk = overlay.filter(|_| output.exit_code == 0);
        asyncrt::try_blocking(move || {
            overlay::pack(wire::encode(profile, &reply, saved.as_deref())?, disk)
        })?
        .await?
    }
}
