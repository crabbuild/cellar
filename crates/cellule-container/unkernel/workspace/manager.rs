// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One manager per cell activation. Only warm handles live in memory.
//! Recovery always requires an existing SQLite head and fresh authority.
use super::request::{prepare, Prepared};
use super::{sandbox::Sandbox, Unkernel, Workspace, WorkspaceFenced};
use crate::{unkernel::IsolatedWorker, Validation};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::{
    linux_sandbox::{Outcome, Reply, Request, MAX_MESSAGE, MAX_PAYLOAD},
    CellIdentity, Context,
};
use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
};
use tokio::sync::Mutex;

/// Install one instance in each owning cell, sharing a governed provider
/// across the node. The application must authenticate and authorize the
/// caller before dispatch. Inspection never creates a missing sandbox.
pub struct SandboxManager {
    provider: Unkernel,
    worker: Option<Arc<IsolatedWorker>>,
    gateway: bool,
    owner: OnceLock<CellIdentity>,
    warm: Mutex<HashMap<String, Workspace>>,
}

impl SandboxManager {
    pub fn new(provider: Unkernel) -> Self {
        Self {
            provider,
            worker: None,
            gateway: false,
            owner: OnceLock::new(),
            warm: Mutex::default(),
        }
    }

    /// Use a fresh supervised child for every command, upload and download.
    /// Share the worker across activations to enforce its process limit.
    /// Child failure never falls back to embedded execution. The parent
    /// retains the checkpoint key and owns all SQLite operations.
    pub fn isolated(provider: Unkernel, worker: Arc<IsolatedWorker>) -> Result<Self> {
        worker.check_provider(&provider)?;
        Ok(Self {
            worker: Some(worker),
            ..Self::new(provider)
        })
    }

    /// Require the owning cell's current gateway grant for every Exec.
    /// Uploads and downloads stay offline. No request can select a policy.
    /// Without this opt-in every managed operation runs offline.
    pub fn with_gateway(mut self) -> Self {
        self.gateway = true;
        self
    }

    /// Execute once. A successful mutation waits for the owning cell's
    /// durability proof. A transport error must not trigger automatic replay.
    pub async fn execute(&self, context: &Context, request: Request) -> Result<Reply> {
        let activity = self
            .provider
            .host
            .config
            .governor
            .as_ref()
            .map(|g| super::activity::Activity::begin(&g.metrics));
        let result = self.dispatch(context, request).await;
        if let Some(activity) = activity {
            activity.finish(&result);
        }
        result
    }

    async fn dispatch(&self, context: &Context, request: Request) -> Result<Reply> {
        let identity = context.identity().context("sandbox requires a cell")?;
        let authority = context.container_provider_authority()?;
        authority.check(context)?;
        ensure!(
            request
                .expected_epoch
                .is_none_or(|epoch| epoch == identity.epoch),
            WorkspaceFenced
        );
        ensure!(
            self.owner.get_or_init(|| identity.clone()) == identity,
            WorkspaceFenced
        );
        let (name, command) = prepare(request).context(Validation)?;
        // Serialize operations on this cell, including forks. Recheck event
        // authority after waiting and remove the active handle before work.
        // Cancellation drops the private VM and leaves only durable state.
        let mut cache = self.warm.lock().await;
        authority.check(context)?;
        cache.retain(|_, workspace| workspace.resident());
        let workspace = if matches!(command, Prepared::Create) {
            self.provider.create_workspace(context, &name).await?
        } else if let Some(ws) = cache.remove(&name) {
            ws.storage(context)?;
            ws
        } else {
            self.provider.workspace(context, &name).await?
        };
        let mut sandbox = Sandbox { context, workspace };
        let mut reply = Reply {
            name: name.clone(),
            epoch: identity.epoch,
            generation: sandbox.generation(),
            resident: false,
            result: Outcome::Ready,
        };
        match command {
            Prepared::Create | Prepared::Inspect => {}
            Prepared::Exec(job) => {
                let job = *job;
                let job = if self.gateway { job.gateway() } else { job };
                let outcome = sandbox.run_on(self.worker.as_deref(), job).await;
                if self.gateway {
                    // Count denied and failed jobs too. Preserve the original
                    // error on failure, including a stale owner refusal.
                    let summary = self.provider.flush_network_stats(context).await;
                    if outcome.is_ok() {
                        summary?;
                    }
                }
                let output = outcome?;
                reply.result = Outcome::Executed {
                    exit_code: output.exit_code,
                    stdout_base64: STANDARD.encode(output.stdout),
                    stderr_base64: STANDARD.encode(output.stderr),
                };
            }
            Prepared::Upload { path, bytes } => {
                sandbox
                    .write_on(self.worker.as_deref(), &path, bytes)
                    .await?;
            }
            Prepared::Download { path } => {
                let bytes = match &self.worker {
                    Some(worker) => {
                        sandbox
                            .read_file_isolated(worker, &path, MAX_PAYLOAD)
                            .await?
                    }
                    None => sandbox.read_file(&path, MAX_PAYLOAD).await?,
                };
                reply.result = Outcome::File {
                    base64: STANDARD.encode(bytes),
                };
            }
            Prepared::Fork { destination } => {
                let child = sandbox.fork(&destination).await?;
                reply.generation = child.generation();
                reply.name = destination;
            }
            Prepared::Hibernate => sandbox.hibernate().await?,
            Prepared::Destroy => {
                sandbox.delete().await?;
                reply.result = Outcome::Destroyed;
                return Ok(reply);
            }
        }
        let workspace = sandbox.into_workspace();
        workspace.storage(context)?;
        if reply.name == name {
            reply.generation = workspace.generation();
            reply.resident = workspace.resident();
        }
        if workspace.resident() {
            cache.insert(name, workspace);
        }
        Ok(reply)
    }
}

impl cellule::sdk::Cell for SandboxManager {
    fn invoke(
        self: std::sync::Arc<Self>,
        context: Context,
        event: cellule::sdk::Invocation,
    ) -> cellule::sdk::HandlerFuture<cellule::sdk::Output> {
        use cellule::sdk::{http::Response, Invocation, Output};
        use futures_util::StreamExt;
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            if request.method != "POST" {
                let headers = vec![("allow".to_owned(), "POST".to_owned())];
                return Ok(Output::Http(
                    Response::empty(405, headers).into_http(&context)?,
                ));
            }
            let mut body = context.take_body(request.body)?;
            let mut bytes = Vec::new();
            while let Some(chunk) = body.next().await {
                let chunk = chunk.map_err(anyhow::Error::msg)?;
                if chunk.len() > MAX_MESSAGE - bytes.len() {
                    return Ok(Output::Http(
                        Response::empty(413, Vec::new()).into_http(&context)?,
                    ));
                }
                bytes.extend_from_slice(&chunk);
            }
            let Ok(command) = serde_json::from_slice(&bytes) else {
                return Ok(Output::Http(
                    Response::empty(400, Vec::new()).into_http(&context)?,
                ));
            };
            let response = match self.execute(&context, command).await {
                Ok(reply) => Response::from_json(&reply)?,
                Err(error) if error.is::<Validation>() => Response::empty(400, Vec::new()),
                Err(error) if error.is::<WorkspaceFenced>() => {
                    Response::new(409, WorkspaceFenced.to_string(), Vec::new())
                }
                Err(error) => return Err(error),
            };
            Ok(Output::Http(response.into_http(&context)?))
        })
    }
}
