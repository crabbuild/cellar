// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group process sessions owned by the provider and scoped to the
//! invocation that opened them; see
//! `docs/design/multi-raft/cell-groups/container-sessions.md`.
use super::{
    backend::{ContainerReply, ContainerSession, ContainerSessionRequest, Handle},
    ExecInfo, ExecOutput, TerminalSize,
};
use crate::application::{consensus::CommandFailure, Context, InvocationAuthority};
use anyhow::{anyhow, ensure, Result};
use std::sync::Arc;

/// Every other invocation refuses this handle, including a later invocation
/// of the same cached activation. Dropping it releases nothing at the
/// provider, which ends the session at the opening deadline or revocation.
pub(super) struct Exec {
    container: Handle,
    invocation: InvocationAuthority,
    session: Arc<dyn ContainerSession>,
}

impl Exec {
    pub(super) fn new(
        context: &Context,
        container: Handle,
        session: Arc<dyn ContainerSession>,
    ) -> Result<Self> {
        let exec = Self {
            container,
            invocation: context.invocation_authority()?,
            session,
        };
        exec.check(context)?;
        Ok(exec)
    }

    fn check(&self, context: &Context) -> Result<()> {
        self.container.check(context)?;
        self.invocation.check(context)
    }

    pub(super) fn info(&self, context: &Context) -> Result<ExecInfo> {
        self.check(context)?;
        Ok(self.session.info())
    }

    async fn call(
        &self,
        context: &Context,
        request: ContainerSessionRequest,
    ) -> Result<ContainerReply> {
        self.check(context)?;
        let authority = context.container_provider_authority()?;
        let effect = request.effect();
        let call = self.session.prepare(context, request)?;
        if effect {
            // A call that sends bytes or signals first proves this
            // invocation's writes at the namespace's required minimum.
            authority.before_effect(context).await?;
            self.check(context)?;
        }
        let reply = call().await;
        // Output and outcomes reach application code only while the opening
        // invocation still holds its authority.
        authority.check(context)?;
        self.check(context)?;
        reply
    }

    async fn done(&self, context: &Context, request: ContainerSessionRequest) -> Result<()> {
        match self.call(context, request).await? {
            ContainerReply::Done => Ok(()),
            _ => Err(anyhow!("invalid container session result")),
        }
    }

    async fn read(&self, context: &Context, request: ContainerSessionRequest) -> Result<Vec<u8>> {
        match self.call(context, request).await? {
            ContainerReply::Bytes(bytes) => Ok(bytes),
            _ => Err(anyhow!("invalid container session output")),
        }
    }

    pub(super) async fn read_stdout(&self, context: &Context) -> Result<Vec<u8>> {
        self.read(context, ContainerSessionRequest::ReadStdout)
            .await
    }

    pub(super) async fn read_stderr(&self, context: &Context) -> Result<Vec<u8>> {
        self.read(context, ContainerSessionRequest::ReadStderr)
            .await
    }

    pub(super) async fn write(&self, context: &Context, bytes: &[u8]) -> Result<()> {
        self.check(context)?;
        if bytes.is_empty() {
            return Ok(());
        }
        self.done(context, ContainerSessionRequest::Write(bytes.to_vec()))
            .await
    }

    pub(super) async fn close_stdin(&self, context: &Context) -> Result<()> {
        self.done(context, ContainerSessionRequest::CloseStdin)
            .await
    }

    pub(super) async fn resize(&self, context: &Context, cols: u16, rows: u16) -> Result<()> {
        self.check(context)?;
        let size = TerminalSize::new(cols, rows)?;
        ensure!(
            self.session.info().is_pty,
            "exec process has no pseudo-terminal"
        );
        self.done(context, ContainerSessionRequest::Resize(size))
            .await
    }

    pub(super) async fn wait(&self, context: &Context) -> Result<i64> {
        match self.call(context, ContainerSessionRequest::Wait).await? {
            ContainerReply::Exited(code) => Ok(code),
            _ => Err(anyhow!("invalid container session exit")),
        }
    }

    /// As in native, only a PID verified inside the container is signalled.
    /// Without one the call refuses before any effect.
    pub(super) async fn kill(&self, context: &Context, signal: u32) -> Result<()> {
        self.check(context)?;
        ensure!((1..=64).contains(&signal), "invalid exec signal");
        ensure!(
            self.session.info().pid.is_some(),
            CommandFailure::UnsupportedCapability
        );
        self.done(context, ContainerSessionRequest::Kill(signal))
            .await
    }

    /// Drain stdout and stderr concurrently with a combined byte limit.
    pub(super) async fn output(self, context: &Context, max_bytes: usize) -> Result<ExecOutput> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let remaining = AtomicUsize::new(max_bytes);
        let collect = |request: fn() -> ContainerSessionRequest| {
            let remaining = &remaining;
            let this = &self;
            async move {
                let mut output = Vec::new();
                loop {
                    let bytes = this.read(context, request()).await?;
                    if bytes.is_empty() {
                        return Ok::<_, anyhow::Error>(output);
                    }
                    ensure!(
                        remaining
                            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n
                                .checked_sub(bytes.len()))
                            .is_ok(),
                        "container exec output exceeds byte limit"
                    );
                    output.extend(bytes);
                }
            }
        };
        let result = futures_util::try_join!(
            self.wait(context),
            collect(|| ContainerSessionRequest::ReadStdout),
            collect(|| ContainerSessionRequest::ReadStderr)
        );
        match result {
            Ok((exit_code, stdout, stderr)) => Ok(ExecOutput {
                exit_code,
                stdout,
                stderr,
            }),
            Err(error) => {
                if self.session.info().pid.is_some() {
                    let _ = self.kill(context, 9).await;
                }
                Err(error)
            }
        }
    }
}
