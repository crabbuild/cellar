// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::{Claim, Job, Unkernel, Workspace};
use crate::{unkernel::job::LIMITS, Operation};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::{
    containers::{ExecOutput, FileMetadata},
    Context,
};
use serde_json::{json, Value};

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

    /// Last acknowledged generation. Zero means no successful command yet.
    pub fn generation(&self) -> i64 {
        self.workspace.generation()
    }

    /// Execute the same Job used by disposable and prepared guests.
    pub async fn run(&mut self, job: Job) -> Result<ExecOutput> {
        self.workspace.run(self.context, job).await
    }

    /// Commit a binary file with mode 0600 in an existing directory.
    pub async fn write_file(&mut self, path: &str, bytes: impl Into<Vec<u8>>) -> Result<()> {
        let result = self
            .run(Job::new(["/bin/sh", "-c", ":"]).file(path, bytes))
            .await?;
        ensure!(result.exit_code == 0, "sandbox write failed");
        Ok(())
    }

    /// Read a regular file without publishing a new generation.
    pub async fn read_file(&mut self, path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let data = self
            .inspect(
                Operation::ReadFile,
                json!({"path":path,"max_bytes":max_bytes}),
            )
            .await?;
        Ok(STANDARD.decode(data.as_str().context("missing file data")?)?)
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
        let context = self.context;
        let workspace = &mut self.workspace;
        let db = workspace.storage(context)?;
        crate::files::validate(operation, &input, &LIMITS)?;
        context
            .container_provider_authority()?
            .before_effect(context)
            .await?;
        workspace.head.check(&db)?;
        let (guest, base) = workspace.acquire(context, &db).await?;
        let result = async {
            let session = workspace.session(context, &guest).await?;
            workspace.storage(context)?;
            let data = session.execute(context, operation, input, &LIMITS).await?;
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
