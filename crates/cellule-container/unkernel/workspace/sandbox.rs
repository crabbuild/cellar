// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{Claim, Job, Unkernel, Workspace};
use crate::{
    unkernel::{job::LIMITS, wasm::files, IsolatedWorker},
    Operation,
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    containers::{ExecOutput, FileMetadata, FilePath},
    Context,
};
use serde_json::{json, Value};
use tokio::sync::mpsc;

/// A named durable Linux sandbox bound to one cell event. Drop to release
/// the guest, or retain the underlying workspace on the cell for warm reuse.
pub struct Sandbox<'a> {
    pub(super) context: &'a Context,
    pub(super) workspace: Workspace,
}

impl Unkernel {
    /// Atomically create or recover a named sandbox. Reopening fences older
    /// handles. A newer epoch or a damaged checkpoint cannot become a fresh VM.
    pub async fn sandbox<'a>(&self, context: &'a Context, name: &str) -> Result<Sandbox<'a>> {
        Ok(Sandbox {
            context,
            workspace: self.claim(context, name, Claim::Open).await?,
        })
    }

    /// Create a new sandbox from a template saved in this cell. The new
    /// name starts at generation one and shares the committed artifact until
    /// its first write. A missing template or occupied name fails without
    /// replacing any owner. First use authenticates the checkpoint before boot.
    pub async fn sandbox_from_template<'a>(
        &self,
        context: &'a Context,
        name: &str,
        template: &str,
    ) -> Result<Sandbox<'a>> {
        super::super::volume::validate(template)?;
        Ok(Sandbox {
            context,
            workspace: self
                .claim(context, name, Claim::FromTemplate(template))
                .await?,
        })
    }
}

impl<'a> Sandbox<'a> {
    /// Measurements for the last checkpoint acknowledged through this sandbox.
    pub fn last_checkpoint(&self) -> Option<super::CheckpointStats> {
        self.workspace.last_checkpoint()
    }

    /// Timing, size and storage mode of the last acknowledged checkpoint.
    pub fn last_publication(&self) -> Option<super::CheckpointPublication> {
        self.workspace.last_publication()
    }

    /// Last acknowledged generation. Zero means no successful command yet.
    pub fn generation(&self) -> i64 {
        self.workspace.generation()
    }

    /// Execute the same Job used by disposable and prepared guests.
    pub async fn run(&mut self, job: Job) -> Result<ExecOutput> {
        self.workspace.run(self.context, job).await
    }

    pub(super) async fn run_on(
        &mut self,
        worker: Option<&IsolatedWorker>,
        job: Job,
    ) -> Result<ExecOutput> {
        // Keep both backends out of the caller's future. In particular a
        // local file upload would otherwise reserve the entire isolated
        // worker command, even when there is no worker. Poll the selected
        // backend in this task so cancellation still drops it immediately.
        match worker {
            Some(worker) => Box::pin(self.workspace.run_isolated(self.context, worker, job)).await,
            None => Box::pin(self.run(job)).await,
        }
    }

    /// Commit a binary file with mode 0600 in an existing directory.
    pub async fn write_file(&mut self, path: &str, bytes: impl Into<Vec<u8>>) -> Result<()> {
        self.write_on(None, path, bytes.into()).await
    }

    pub(super) async fn write_on(
        &mut self,
        worker: Option<&IsolatedWorker>,
        path: &str,
        bytes: Vec<u8>,
    ) -> Result<()> {
        // Run the writer itself as the transaction's command. A failed
        // command cannot publish, and a successful one needs no second exec.
        let job = self.writer(path)?.stdin(bytes);
        let result = self.run_on(worker, job).await?;
        ensure!(result.exit_code == 0, "sandbox write failed");
        Ok(())
    }

    /// Commit exactly `length` bytes once the sender closes. Send nonempty
    /// chunks of up to 1 MiB concurrently. A short or long stream fails
    /// before publication. Maximum 256 MiB, subject to guest filesystem space.
    pub async fn write_file_stream(
        &mut self,
        path: &str,
        length: usize,
        source: mpsc::Receiver<Vec<u8>>,
    ) -> Result<()> {
        self.upload(None, path, length, source).await
    }

    /// Stream a file through a fresh supervised child. A failed transfer
    /// discards the private guest and leaves the committed file intact.
    pub async fn write_file_stream_isolated(
        &mut self,
        worker: &IsolatedWorker,
        path: &str,
        length: usize,
        source: mpsc::Receiver<Vec<u8>>,
    ) -> Result<()> {
        self.upload(Some(worker), path, length, source).await
    }

    async fn upload(
        &mut self,
        worker: Option<&IsolatedWorker>,
        path: &str,
        length: usize,
        source: mpsc::Receiver<Vec<u8>>,
    ) -> Result<()> {
        let job = self.writer(path)?.stdin_stream(length, source)?;
        let result = self.run_on(worker, job).await?;
        ensure!(result.exit_code == 0, "sandbox upload failed");
        Ok(())
    }

    /// Stream a regular file without committing a generation. Drain concurrently
    /// and discard any partial data on failure. Maximum 256 MiB.
    pub async fn read_file_stream(
        &mut self,
        path: &str,
        max_bytes: usize,
        sink: mpsc::Sender<Vec<u8>>,
    ) -> Result<()> {
        FilePath::new(path)?;
        let mut job = self.download(path)?;
        job.io.download(max_bytes, sink)?;
        let input = job.prepare()?;
        let result = self
            .inspect_inner(async move |session, guest, context| {
                Box::pin(job.io.execute(session, context, guest, input)).await
            })
            .await?;
        ensure!(result.exit_code == 0, "sandbox download failed");
        Ok(())
    }

    /// Stream a regular file through an offline child without publishing
    /// any guest changes. Drain concurrently and discard partial output on error.
    pub async fn read_file_stream_isolated(
        &mut self,
        worker: &IsolatedWorker,
        path: &str,
        max_bytes: usize,
        sink: mpsc::Sender<Vec<u8>>,
    ) -> Result<()> {
        FilePath::new(path)?;
        let mut job = self.download(path)?;
        job.io.download(max_bytes, sink)?;
        let result = self
            .workspace
            .isolated(self.context, worker, job, false)
            .await?;
        ensure!(result.exit_code == 0, "sandbox download failed");
        Ok(())
    }

    fn file_job(&self, script: &str, path: &str, mode: &str) -> Result<Job> {
        let image = self
            .workspace
            .provider
            .host
            .config
            .runtime
            .image()
            .context("missing workspace image")?;
        Ok(Job::new(files::command(
            image.root_id() != "base",
            script,
            path,
            mode,
        )))
    }

    fn writer(&self, path: &str) -> Result<Job> {
        FilePath::new(path)?;
        ensure!(path != "/", "invalid destination");
        self.file_job(files::WRITE, path, "600")
    }

    fn download(&self, path: &str) -> Result<Job> {
        self.file_job(files::READ, path, "")
    }

    /// Read a bounded regular file in an offline child process. The private
    /// guest is discarded without advancing the workspace generation.
    pub async fn read_file_isolated(
        &mut self,
        worker: &IsolatedWorker,
        path: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        crate::files::validate(
            Operation::ReadFile,
            &json!({"path":path,"max_bytes":max_bytes}),
            &LIMITS,
        )?;
        let job = self.download(path)?.max_output_bytes(max_bytes);
        let result = self
            .workspace
            .isolated(self.context, worker, job, false)
            .await?;
        ensure!(result.exit_code == 0, "sandbox download failed");
        Ok(result.stdout)
    }

    /// Read a regular file without publishing a new generation.
    pub async fn read_file(&mut self, path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let path = FilePath::new(path)?;
        ensure!(
            max_bytes <= LIMITS.max_body_bytes,
            "file byte limit exceeds host limit"
        );
        self.inspect_inner(async move |_, guest, _| {
            let run = guest.run.get().context("missing workspace VM")?;
            ensure!(run.running(), super::WorkspaceFenced);
            let vm = run.wasm()?;
            vm.check_cpu()?;
            let data = vm.read_file(path.as_str(), max_bytes).await?;
            vm.check_cpu()?;
            Ok(data)
        })
        .await
    }

    /// Inspect one path without following a final symlink.
    pub async fn stat_file(&mut self, path: &str) -> Result<FileMetadata> {
        let data = self
            .inspect(Operation::StatFile, json!({"path":path}))
            .await?;
        Ok(serde_json::from_value(data)?)
    }

    /// List direct children, sorted by name. Oversized listings fail.
    pub async fn list_files(
        &mut self,
        path: &str,
        max_entries: usize,
    ) -> Result<Vec<FileMetadata>> {
        let data = self
            .inspect(
                Operation::ListFiles,
                json!({"path":path,"max_entries":max_entries,"max_bytes":LIMITS.max_body_bytes}),
            )
            .await?;
        let mut entries: Vec<FileMetadata> = serde_json::from_value(data)?;
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    async fn inspect(&mut self, operation: Operation, input: Value) -> Result<Value> {
        crate::files::validate(operation, &input, &LIMITS)?;
        self.inspect_inner(async move |session, _, context| {
            session.execute(context, operation, input, &LIMITS).await
        })
        .await
    }

    async fn inspect_inner<T>(
        &mut self,
        inspect: impl AsyncFnOnce(&crate::Session, &super::JobGuest, &Context) -> Result<T>,
    ) -> Result<T> {
        let context = self.context;
        let workspace = &mut self.workspace;
        let db = workspace.storage(context)?;
        context
            .container_provider_authority()?
            .before_effect(context)
            .await?;
        workspace.head.check(&db)?;
        let (guest, base) = workspace.acquire(context, &db).await?;
        let result = async {
            let session = workspace.session(context, &guest).await?;
            workspace.storage(context)?;
            let data = inspect(&session, &guest, context).await?;
            workspace.head.check(&db)?;
            workspace.storage(context)?;
            Ok::<_, anyhow::Error>(data)
        }
        .await;
        match result {
            Ok(data) => {
                workspace.retain(context, guest, base).await?;
                Ok(data)
            }
            Err(error) => {
                Workspace::stop(&guest).await?;
                Err(error)
            }
        }
    }

    /// Fork the last committed state into a distinct name in this cell.
    pub async fn fork(&self, name: &str) -> Result<Self> {
        Ok(Self {
            context: self.context,
            workspace: self.workspace.fork(self.context, name).await?,
        })
    }

    /// Atomically fork up to 64 new sandboxes in input order.
    pub async fn fork_many(&self, names: &[&str]) -> Result<Vec<Self>> {
        Ok(self
            .workspace
            .fork_many(self.context, names)
            .await?
            .into_iter()
            .map(|workspace| Self {
                context: self.context,
                workspace,
            })
            .collect())
    }

    /// Make the committed state available to disposable jobs.
    pub async fn save_template(&self, name: &str) -> Result<()> {
        self.workspace.save_template(self.context, name).await
    }

    /// Retire the warm machine and keep the committed state.
    pub async fn hibernate(&mut self) -> Result<()> {
        self.workspace.hibernate(self.context).await
    }

    /// Retire the machine and remove this sandbox's durable reference.
    pub async fn delete(self) -> Result<()> {
        self.workspace.delete(self.context).await
    }

    /// Detach the event context before keeping a workspace on its owning cell.
    pub fn into_workspace(self) -> Workspace {
        self.workspace
    }
}
