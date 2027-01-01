// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{Run, Unkernel, MAX_BYTES};
use crate::{Adapter, Cancelled, Limits, Operation, Validation};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::web::AbortSignal;
use cellule::sdk::{
    containers::{ExecOutput, FilePath},
    Context,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    sync::{Arc, OnceLock},
};

/// A command and its input files for one fresh Linux guest.
#[derive(Clone)]
#[must_use]
pub struct Job {
    pub(super) command: Vec<String>,
    pub(super) files: Vec<(String, Vec<u8>)>,
    max_output_bytes: usize,
    pub(super) signal: Option<AbortSignal>,
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) io: Box<super::command::CommandIo>,
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) volume: Option<String>,
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) input: Option<super::wasm::Input>,
    #[cfg(feature = "unkernel-wasmtime")]
    network: Option<String>,
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) gateway: bool,
    #[cfg(feature = "unkernel-wasmtime")]
    grants: Vec<(String, &'static str)>,
}

impl Job {
    /// Pass an executable and its arguments directly. No implicit shell is used.
    pub fn new(command: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            command: command.into_iter().map(Into::into).collect(),
            files: Vec::new(),
            max_output_bytes: 65536,
            signal: None,
            #[cfg(feature = "unkernel-wasmtime")]
            io: Default::default(),
            #[cfg(feature = "unkernel-wasmtime")]
            volume: None,
            #[cfg(feature = "unkernel-wasmtime")]
            input: None,
            #[cfg(feature = "unkernel-wasmtime")]
            network: None,
            #[cfg(feature = "unkernel-wasmtime")]
            gateway: false,
            #[cfg(feature = "unkernel-wasmtime")]
            grants: Vec::new(),
        }
    }

    /// Mount an immutable tree of up to 128 files and directories (64 MiB total) at /mnt/input
    /// for a fresh native guest. Supply relative paths and owned bytes.
    /// The guest never sees a host filesystem path.
    ///
    /// ```
    /// use cellule_container::unkernel::Job;
    ///
    /// fn main() -> anyhow::Result<()> {
    ///     let job = Job::new(["cat", "/mnt/input/hello.txt"])
    ///         .read_only_inputs([("hello.txt".to_owned(), b"hello".to_vec().into())])?;
    ///     assert!(job.read_only_inputs([]).is_err());
    ///     Ok(())
    /// }
    /// ```
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn read_only_inputs(
        mut self,
        files: impl IntoIterator<Item = (String, bytes::Bytes)>,
    ) -> Result<Self> {
        ensure!(self.input.is_none(), Validation);
        self.input = Some(super::wasm::Input::new(files)?);
        Ok(self)
    }

    /// Run the launcher installed by `cellule image build`. Empty arguments select
    /// the image's Cmd. Other arguments replace Cmd and preserve Entrypoint.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn oci(args: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self::new(
            std::iter::once(String::from("/usr/local/sbin/cellule-oci"))
                .chain(args.into_iter().map(Into::into)),
        )
    }

    /// Write a binary file with mode 0600 under an existing guest directory.
    /// The OCI launcher gives the configured image user ownership of staged files.
    /// Use distinct canonical absolute paths. Up to 32 files and 1 MiB total.
    pub fn file(mut self, path: impl Into<String>, data: impl Into<Vec<u8>>) -> Self {
        self.files.push((path.into(), data.into()));
        self
    }

    /// Bound stdout and stderr together (default 64 KiB, maximum 1 MiB).
    /// Exceeding the limit fails the job instead of returning truncated data.
    pub fn max_output_bytes(mut self, bytes: usize) -> Self {
        self.max_output_bytes = bytes;
        self
    }

    /// Make a host-configured GET alias available via /tmp/.cellule-http/get.
    /// The guest can issue up to eight sequential requests in one job.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn allow_get(mut self, name: impl Into<String>) -> Self {
        self.grants.push((name.into(), "GET"));
        self
    }

    /// Grant /tmp/.cellule-http/post one upload from stdin (up to 64 KiB).
    /// A missing acknowledgement does not prove the remote service did nothing.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn allow_post(mut self, name: impl Into<String>) -> Self {
        self.grants.push((name.into(), "POST"));
        self
    }

    /// Grant one bounded exchange via /tmp/.cellule-http/tcp ALIAS.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn allow_tcp(mut self, name: impl Into<String>) -> Self {
        self.grants.push((name.into(), "TCP"));
        self
    }

    /// Attach eth0 to an operator-configured segment for this job only.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn network(mut self, name: impl Into<String>) -> Self {
        self.network = Some(name.into());
        self
    }

    /// Request the calling cell's host-configured, isolated IPv4 gateway.
    /// Request anew for each setup, prepared job or workspace command.
    /// Shared Ethernet, helper grants and live session checkpoints are excluded.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn gateway(mut self) -> Self {
        self.gateway = true;
        self
    }

    /// Mount a named ext4 disk at /data. A successful zero exit publishes
    /// changes after sync and teardown. Other outcomes discard the private copy.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn volume(mut self, name: impl Into<String>) -> Self {
        self.volume = Some(name.into());
        self
    }

    /// Stop the private guest when signalled. Cancellation cannot undo effects.
    pub fn cancel_on(mut self, signal: AbortSignal) -> Self {
        self.signal = Some(signal);
        self
    }

    pub(super) fn output_limit(&self) -> usize {
        self.max_output_bytes
    }

    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) fn validate_resume(&self) -> Result<()> {
        ensure!(!self.gateway, Validation);
        self.validate_workspace()
    }

    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) fn validate_workspace(&self) -> Result<()> {
        ensure!(
            self.volume.is_none()
                && self.input.is_none()
                && self.network.is_none()
                && self.grants.is_empty(),
            Validation
        );
        ensure!(
            !self.signal.as_ref().is_some_and(AbortSignal::aborted),
            Validation
        );
        self.prepare().context(Validation)?;
        Ok(())
    }

    pub(super) fn prepare(&self) -> Result<Value> {
        #[cfg(feature = "unkernel-wasmtime")]
        if let Some(name) = &self.volume {
            super::volume::validate(name)?;
        }
        ensure!(self.files.len() <= 32, "too many job files");
        let mut paths = HashSet::new();
        let mut remaining = MAX_BYTES;
        for (path, data) in &self.files {
            FilePath::new(path)?;
            ensure!(
                path != "/" && paths.insert(path),
                "invalid or duplicate job destination"
            );
            remaining = remaining
                .checked_sub(data.len())
                .context("job input exceeds 1 MiB")?;
        }
        let input = json!({"options":{"cmd": self.command}, "max_bytes": self.max_output_bytes});
        #[cfg(feature = "unkernel-wasmtime")]
        let input = if self
            .command
            .first()
            .is_some_and(|cmd| cmd == "/usr/local/sbin/cellule-oci")
        {
            let mut input = input;
            // These names are private to the guest launcher. It clears them
            // before invoking the image command.
            let mut env: Vec<_> = self
                .files
                .iter()
                .enumerate()
                .map(|(index, (path, _))| json!([format!("UNKERNEL_OCI_INPUT_{index}"), path]))
                .collect();
            if !self.grants.is_empty() {
                env.push(json!(["UNKERNEL_OCI_ROUTES", "1"]));
            }
            if !env.is_empty() {
                input["options"]["env"] = Value::Array(env);
            }
            input
        } else {
            input
        };
        #[cfg(feature = "unkernel-wasmtime")]
        let input = {
            let mut input = input;
            self.io.configure(&mut input, remaining)?;
            input
        };
        crate::native::validate(Operation::ExecOutput.name(), &input, &LIMITS)?;
        super::validate(Operation::ExecOutput, &input)?;
        Ok(input)
    }
}

pub(super) const LIMITS: Limits = Limits {
    max_body_bytes: MAX_BYTES,
};

// Only the private session can publish this run. Retirement targets that
// exact run even when cancellation interrupts an output gate or guest boot.
#[derive(Default)]
pub(super) struct JobGuest {
    pub(super) slot: OnceLock<u64>,
    pub(super) run: OnceLock<Arc<Run>>,
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) workspace: Option<String>,
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) boot: std::sync::Mutex<super::wasm::Boot>,
}

/// An opaque, single-use live VM checkpoint. Bound to the creating provider,
/// execution domain, cell and ownership epoch. Keep it in process.
#[cfg(feature = "unkernel-wasmtime")]
pub struct Snapshot {
    host: std::sync::Weak<super::Host>,
    domain: std::sync::Weak<dyn Send + Sync>,
    pub(super) identity: cellule::sdk::CellIdentity,
    pub(super) saved: Arc<super::wasm::Checkpoint>,
}

#[cfg(feature = "unkernel-wasmtime")]
impl Snapshot {
    pub(super) fn check_owner(&self, provider: &Unkernel, context: &Context) -> Result<()> {
        let current = Arc::downgrade(&cellule::asyncrt::services());
        let domain: std::sync::Weak<dyn Send + Sync> = current;
        ensure!(
            self.host.ptr_eq(&Arc::downgrade(&provider.host))
                && self.domain.ptr_eq(&domain)
                && context.identity() == Some(&self.identity),
            Validation
        );
        Ok(())
    }

    pub(super) fn bind(
        provider: &Unkernel,
        context: &Context,
        saved: impl Into<Arc<super::wasm::Checkpoint>>,
    ) -> Result<Self> {
        let domain = Arc::downgrade(&cellule::asyncrt::services());
        Ok(Self {
            host: Arc::downgrade(&provider.host),
            domain,
            identity: context.identity().context(Validation)?.clone(),
            saved: saved.into(),
        })
    }
}

pub(super) enum Mode {
    Fresh,
    #[cfg(feature = "unkernel-wasmtime")]
    Wasi(super::WasiProgram),
    #[cfg(feature = "unkernel-wasmtime")]
    Capture,
    #[cfg(feature = "unkernel-wasmtime")]
    Prepare,
    #[cfg(feature = "unkernel-wasmtime")]
    Restore(Snapshot),
    #[cfg(feature = "unkernel-wasmtime")]
    Prepared(Arc<Snapshot>),
    #[cfg(feature = "unkernel-wasmtime")]
    Worker {
        disk: Option<super::wasm::Disk>,
        restore: Option<Snapshot>,
        link: Option<super::Network>,
        durable: bool,
    },
}

pub(super) struct Completion {
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) startup: Option<std::time::Duration>,
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) capture: std::time::Duration,
    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) snapshot: Option<Snapshot>,
    pub output: ExecOutput,
    #[cfg(feature = "unkernel-wasmtime")]
    pub volume: Option<super::volume::Volume>,
}

impl JobGuest {
    pub(super) fn attach(&self, run: Arc<Run>) -> Result<()> {
        ensure!(self.run.set(run).is_ok(), "job already started");
        Ok(())
    }
}

impl Drop for JobGuest {
    fn drop(&mut self) {
        if let Some(run) = self.run.get() {
            run.cancel();
        }
    }
}

impl Unkernel {
    #[cfg(feature = "unkernel-wasmtime")]
    fn routes(&self, job: &Job) -> Result<std::collections::BTreeMap<String, super::Endpoint>> {
        use super::Endpoint;
        let mut routes = std::collections::BTreeMap::new();
        ensure!(
            !job.gateway || (job.network.is_none() && job.grants.is_empty()),
            Validation
        );
        if let Some(name) = &job.network {
            ensure!(self.host.config.networks.contains_key(name), Validation);
        }
        ensure!(job.grants.len() <= 8, Validation);
        for (name, method) in &job.grants {
            let route = self.host.config.routes.get(name).context(Validation)?;
            ensure!(
                matches!(
                    (*method, route),
                    ("GET", Endpoint::Get(_))
                        | ("POST", Endpoint::Post { .. })
                        | ("TCP", Endpoint::Tcp { .. })
                ),
                Validation
            );
            ensure!(
                routes.insert(name.clone(), route.clone()).is_none(),
                Validation
            );
        }
        #[cfg(all(feature = "unkernel", feature = "unkernel-wasmtime"))]
        ensure!(
            (routes.is_empty()
                && job.volume.is_none()
                && job.input.is_none()
                && job.network.is_none()
                && job.io.is_default())
                || matches!(self.host.config.runtime, super::Runtime::Wasmtime(_)),
            Validation
        );
        Ok(routes)
    }

    pub(super) fn digest(&self, context: &Context, job: &Job) -> Result<String> {
        let config = &self.host.config;
        context.container_provider_authority()?;
        ensure!(
            context
                .identity()
                .is_some_and(|cell| cell.class == config.class),
            Validation
        );
        let mut hash = Sha256::new();
        let command = job.prepare().context(Validation)?;
        #[cfg(feature = "unkernel-wasmtime")]
        let routes = self.routes(job)?;
        #[cfg(not(feature = "unkernel-wasmtime"))]
        let routes = std::collections::BTreeMap::<String, String>::new();
        hash.update(serde_json::to_vec(&(command, routes))?);
        let runtime = match &config.runtime {
            #[cfg(feature = "unkernel")]
            super::Runtime::Node { .. } => "node",
            #[cfg(feature = "unkernel-wasmtime")]
            super::Runtime::Wasmtime(image) => {
                if image.hardware() {
                    #[cfg(feature = "unkernel-kvm")]
                    if image.is_kvm() {
                        hash.update(b"\xffkvm-loops");
                    } else {
                        hash.update(b"\xffhvf");
                    }
                    #[cfg(not(feature = "unkernel-kvm"))]
                    hash.update(b"\xffhvf");
                }
                if image.virtual_cpus() > 1 {
                    hash.update(b"\xffcpus");
                    hash.update(image.virtual_cpus().to_le_bytes());
                }
                if job.volume.is_some() {
                    hash.update(image.disk_profile().encode());
                }
                image.root_id()
            }
        };
        hash.update(runtime);
        #[cfg(feature = "unkernel-wasmtime")]
        job.io.receipt(&mut hash)?;
        #[cfg(feature = "unkernel-wasmtime")]
        if let Some(name) = &job.volume {
            hash.update(b"\xffvolume");
            hash.update(serde_json::to_vec(name)?);
        }
        #[cfg(feature = "unkernel-wasmtime")]
        if let Some(input) = &job.input {
            ensure!(!input.live && !input.writable, Validation);
            hash.update(b"\xffreadonly");
            hash.update(input.digest);
        }
        #[cfg(feature = "unkernel-wasmtime")]
        if let Some(name) = &job.network {
            hash.update(b"\xffnetwork");
            hash.update(serde_json::to_vec(name)?);
        }
        #[cfg(feature = "unkernel-wasmtime")]
        if job.gateway {
            hash.update(b"\xffgateway");
            hash.update(self.gateway_grant(context)?.policy.fingerprint()?);
        }
        for (path, data) in &job.files {
            for bytes in [path.as_bytes(), data.as_slice()] {
                hash.update((bytes.len() as u64).to_le_bytes());
                hash.update(bytes);
            }
        }
        Ok(hex::encode(hash.finalize()))
    }

    /// Run a job in a private guest and await its retirement, even on failure.
    /// A nonzero command exit is a result. Dropping this future cancels the
    /// guest and its supervisor retains capacity until the worker has exited.
    /// Never infer that a failed command was not executed or replay it automatically.
    pub async fn run(&self, context: &Context, job: Job) -> Result<ExecOutput> {
        let completed = Box::pin(self.execute_job(context, job, Mode::Fresh)).await?;
        #[cfg(feature = "unkernel-wasmtime")]
        if let Some(volume) = completed.volume {
            let db = context.storage()?;
            db.transaction_sync(|tx| volume.publish(tx))?;
            db.sync().await?;
        }
        Ok(completed.output)
    }

    /// Execute a setup job, checkpoint the running Linux VM and retire the original.
    /// External network grants and writable disks are excluded from this mode.
    #[cfg(feature = "unkernel-wasmtime")]
    pub async fn checkpoint(&self, context: &Context, job: Job) -> Result<(ExecOutput, Snapshot)> {
        let done = Box::pin(self.execute_job(context, job, Mode::Capture)).await?;
        Ok((done.output, done.snapshot.context("missing checkpoint")?))
    }

    /// Consume a live checkpoint and execute one command in the resumed VM.
    #[cfg(feature = "unkernel-wasmtime")]
    pub async fn resume(
        &self,
        context: &Context,
        snapshot: Snapshot,
        job: Job,
    ) -> Result<ExecOutput> {
        Ok(
            Box::pin(self.execute_job(context, job, Mode::Restore(snapshot)))
                .await?
                .output,
        )
    }

    pub(super) async fn execute_job(
        &self,
        context: &Context,
        mut job: Job,
        mode: Mode,
    ) -> Result<Completion> {
        #[cfg(not(feature = "unkernel-wasmtime"))]
        let _ = mode;
        #[cfg(feature = "unkernel-wasmtime")]
        let worker = matches!(mode, Mode::Worker { .. });
        #[cfg(feature = "unkernel-wasmtime")]
        let capture = matches!(
            mode,
            Mode::Capture | Mode::Prepare | Mode::Worker { durable: true, .. }
        );
        #[cfg(feature = "unkernel-wasmtime")]
        let setup = matches!(mode, Mode::Prepare);
        #[cfg(feature = "unkernel-wasmtime")]
        let prepared = matches!(mode, Mode::Prepared(_));
        #[cfg(feature = "unkernel-wasmtime")]
        if !matches!(mode, Mode::Fresh | Mode::Wasi(_)) {
            ensure!(
                self.host
                    .config
                    .runtime
                    .image()
                    .is_some_and(|image| image.checkpoints())
                    && job.volume.is_none()
                    && job.input.is_none()
                    && job.grants.is_empty()
                    && job.network.is_none()
                    && (!job.gateway || setup || prepared || worker),
                Validation
            );
        }
        #[cfg(feature = "unkernel-wasmtime")]
        let restored = match &mode {
            Mode::Prepared(snapshot) => Some(snapshot.as_ref()),
            Mode::Restore(snapshot) => Some(snapshot),
            Mode::Worker { restore, .. } => restore.as_ref(),
            Mode::Fresh | Mode::Wasi(_) | Mode::Capture | Mode::Prepare => None,
        };
        #[cfg(feature = "unkernel-wasmtime")]
        let restore = if let Some(snapshot) = restored {
            snapshot.check_owner(self, context)?;
            Some(snapshot.saved.clone())
        } else {
            None
        };
        #[cfg(feature = "unkernel-wasmtime")]
        let mut snapshot = None;
        #[cfg(feature = "unkernel-wasmtime")]
        let mut capture_time = std::time::Duration::ZERO;

        ensure!(
            context
                .identity()
                .is_some_and(|cell| cell.class == self.host.config.class),
            Validation
        );
        let signal = job.signal.take();
        if signal.as_ref().is_some_and(AbortSignal::aborted) {
            return Err(Cancelled {
                before_dispatch: true,
            }
            .into());
        }

        let command = job.prepare().context(Validation)?;
        #[cfg(feature = "unkernel-wasmtime")]
        let routes = self.routes(&job)?;
        #[cfg(feature = "unkernel-wasmtime")]
        let volume = job
            .volume
            .as_deref()
            .map(|name| {
                super::volume::Volume::load(
                    context,
                    name,
                    &self.host.config,
                    self.host
                        .config
                        .runtime
                        .image()
                        .context(Validation)?
                        .disk_profile(),
                )
            })
            .transpose()?;
        #[cfg(feature = "unkernel-wasmtime")]
        let disk = match &mode {
            Mode::Worker { disk, .. } => disk.clone(),
            _ => volume.as_ref().map(|v| v.disk.clone()),
        };
        #[cfg(feature = "unkernel-wasmtime")]
        let mounted_disk = disk.is_some();
        #[cfg(feature = "unkernel-wasmtime")]
        let (gateway_network, gateway) = match &mode {
            Mode::Worker { link, .. } => (link.clone(), None),
            _ => self.private_link(context, job.gateway, setup)?,
        };
        #[cfg(feature = "unkernel-wasmtime")]
        let private_link = gateway_network.is_some();
        let guest = Arc::new(JobGuest {
            slot: OnceLock::new(),
            run: OnceLock::new(),
            #[cfg(feature = "unkernel-wasmtime")]
            workspace: None,
            #[cfg(feature = "unkernel-wasmtime")]
            boot: super::wasm::Boot {
                wasi: matches!(mode, Mode::Wasi(_)),
                input: job.input.clone(),
                disk,
                restore,
                // A template is already supervised by its setup job. Keep
                // the default long-lived entrypoint out of the snapshot.
                prepared: setup || prepared || worker,
                network: job
                    .network
                    .as_ref()
                    .and_then(|name| self.host.config.networks.get(name))
                    .cloned()
                    .or(gateway_network),
            }
            .into(),
        });
        let session = Adapter::new(Arc::new(Self {
            host: self.host.clone(),
            job: Some(guest.clone()),
        }))
        .session();
        let call = |op, input| Box::pin(session.execute(context, op, input, &LIMITS));
        #[cfg(feature = "unkernel-wasmtime")]
        let mut startup = None;
        let execute = async {
            #[cfg(feature = "unkernel-wasmtime")]
            let started = prepared.then(cellule::asyncrt::instant);
            call(Operation::Start, json!({"options":{}})).await?;
            #[cfg(feature = "unkernel-wasmtime")]
            if let Some(started) = started {
                startup = Some(started.elapsed());
            }
            #[cfg(feature = "unkernel-wasmtime")]
            if private_link {
                super::gateway::ready(&session, context, restored.is_some(), job.gateway).await?;
            } else if job.network.is_some() {
                let check = "test -e /sys/class/net/eth0";
                let cmd = ["sh", "-ec", check];
                let interface = call(
                    Operation::ExecOutput,
                    json!({"options":{"cmd":cmd},"max_bytes":4096}),
                )
                .await?;
                ensure!(interface["exit_code"] == 0, "guest Ethernet unavailable");
            }
            #[cfg(feature = "unkernel-wasmtime")]
            if let Some(input) = &job.input {
                let script = if input.writable {
                    "mkdir -p /mnt/input; /usr/bin/kwbox 9p fs1 /mnt/input; grep -q ' /mnt/input 9p rw' /proc/mounts"
                } else {
                    "mkdir -p /mnt/input; /usr/bin/kwbox 9p fs1 /mnt/input ro; grep -q ' /mnt/input 9p ro' /proc/mounts"
                };
                let mount = call(
                    Operation::ExecOutput,
                    json!({"options":{"cmd":["sh","-ec",script]},"max_bytes":4096}),
                )
                .await?;
                ensure!(mount["exit_code"] == 0, "9P mount failed: {mount}");
            }
            #[cfg(feature = "unkernel-wasmtime")]
            if mounted_disk {
                let check = "grep -q ' /data ext4 ' /proc/mounts";
                let mounted = call(
                    Operation::ExecOutput,
                    json!({"options":{"cmd":["sh","-ec",check]},"max_bytes":4096}),
                )
                .await?;
                ensure!(mounted["exit_code"] == 0, "kwdata is not mounted at /data");
            }
            if !job.files.is_empty() {
                guest
                    .run
                    .get()
                    .context("missing job guest")?
                    .stage_files(
                        &session,
                        context,
                        &job.files,
                        #[cfg(feature = "unkernel-wasmtime")]
                        restored.is_none(),
                        || Ok(()),
                    )
                    .await
                    .context("write job input")?;
            }
            drop(job.files);
            let execute = async {
                match &self.host.config.runtime {
                    #[cfg(feature = "unkernel-wasmtime")]
                    super::Runtime::Wasmtime(_) => {
                        job.io.execute(&session, context, &guest, command).await
                    }
                    #[cfg(feature = "unkernel")]
                    super::Runtime::Node { .. } => {
                        use crate::values::field;
                        use base64::{engine::general_purpose::STANDARD, Engine as _};
                        let out = call(Operation::ExecOutput, command).await?;
                        Ok::<_, anyhow::Error>(ExecOutput {
                            exit_code: out["exit_code"].as_i64().context("missing exit code")?,
                            stdout: STANDARD.decode(field(&out, "stdout")?)?,
                            stderr: STANDARD.decode(field(&out, "stderr")?)?,
                        })
                    }
                }
            };
            #[cfg(feature = "unkernel-wasmtime")]
            let out = if let Mode::Wasi(program) = &mode {
                guest
                    .run
                    .get()
                    .context("missing WASI guest")?
                    .wasm()?
                    .with_wasi(program, execute)
                    .await?
            } else if routes.is_empty() {
                execute.await?
            } else {
                guest
                    .run
                    .get()
                    .context("missing job guest")?
                    .wasm()?
                    .with_egress(context, &routes, execute)
                    .await?
            };
            #[cfg(not(feature = "unkernel-wasmtime"))]
            let out = execute.await?;
            #[cfg(feature = "unkernel-wasmtime")]
            if mounted_disk && out.exit_code == 0 {
                let flushed = call(
                    Operation::ExecOutput,
                    json!({"options":{"cmd":["sh","-ec","sync; umount /data"]},"max_bytes":4096}),
                )
                .await?;
                ensure!(flushed["exit_code"] == 0, "kwdata sync or unmount failed");
            }
            #[cfg(feature = "unkernel-wasmtime")]
            if job.input.as_ref().is_some_and(|i| i.writable) && out.exit_code == 0 {
                let flushed = call(
                    Operation::ExecOutput,
                    json!({"options":{"cmd":["sh","-ec","sync; umount /mnt/input"]},"max_bytes":4096}),
                )
                .await?;
                ensure!(flushed["exit_code"] == 0, "9P flush or detach failed");
            }
            Ok::<_, anyhow::Error>(out)
        };
        #[cfg(feature = "unkernel-wasmtime")]
        let execute = async {
            let output = match gateway {
                Some(driver) => Box::pin(driver.run(context, execute)).await,
                None => execute.await,
            }?;
            if (setup || (worker && capture)) && job.gateway {
                super::gateway::down(&session, context).await?;
            }
            if capture && (!worker || output.exit_code == 0) {
                let authority = context.container_provider_authority()?;
                authority.before_effect(context).await?;
                let start = cellule::asyncrt::instant();
                let saved = guest
                    .run
                    .get()
                    .context("missing guest")?
                    .wasm()?
                    .checkpoint()
                    .await?;
                authority.check(context)?;
                capture_time = start.elapsed();
                snapshot = Some(Snapshot::bind(self, context, saved)?);
            }
            Ok::<_, anyhow::Error>(output)
        };
        let result = if let Some(signal) = signal {
            cellule::asyncrt::select_biased! {
                "preserve an available job acknowledgement before cancellation";
                result = execute => result,
                _ = signal.cancelled() => Err(Cancelled{before_dispatch:false}.into()),
            }
        } else {
            execute.await
        };
        // This is local resource cleanup, independent of event authority.
        if let Some(run) = guest.run.get() {
            let cleanup = run.stop().await;
            if let Err(error) = cleanup {
                return match result {
                    Err(primary) => {
                        Err(primary.context(format!("guest cleanup also failed: {error}")))
                    }
                    Ok(_) => Err(error.context("retire job guest")),
                };
            }
        }
        let output = result?;
        Ok(Completion {
            #[cfg(feature = "unkernel-wasmtime")]
            startup,
            #[cfg(feature = "unkernel-wasmtime")]
            capture: capture_time,
            #[cfg(feature = "unkernel-wasmtime")]
            snapshot,
            #[cfg(feature = "unkernel-wasmtime")]
            volume: volume.filter(|_| output.exit_code == 0),
            output,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preflight_checks_command_and_budgets() {
        assert!(Job::new(Vec::<String>::new()).prepare().is_err());
        assert!(Job::new(["echo", "a\0b"]).prepare().is_err());
        assert!(Job::new(["echo", &"a".repeat(65536)]).prepare().is_err());
        let job = Job::new(["cat", "/tmp/a"]).file("/tmp/a", vec![0; MAX_BYTES]);
        assert!(job.clone().max_output_bytes(MAX_BYTES).prepare().is_ok());
        assert!(job
            .clone()
            .max_output_bytes(MAX_BYTES + 1)
            .prepare()
            .is_err());
        assert!(job.file("/tmp/b", [1]).prepare().is_err());
    }

    #[test]
    fn files_must_be_distinct_canonical_guest_destinations() {
        for path in ["/", "relative", "/tmp/../a", "/tmp//a", "/tmp/a"] {
            let job = Job::new(["true"]).file("/tmp/a", []).file(path, []);
            assert!(job.prepare().is_err(), "{path}");
        }
        let mut job = Job::new(["true"]);
        for i in 0..32 {
            job = job.file(format!("/tmp/{i}"), []);
        }
        assert!(job.prepare().is_ok());
        assert!(job.file("/tmp/32", []).prepare().is_err());
    }
}
