// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A group has a single owning cell, VM, execution attempt and commit.
use super::{Job, JobGuest, Sandbox};
use crate::{unkernel::MAX_BYTES, values::field, Session, Validation};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::{containers::ExecOutput, Context};
use futures_util::future::{try_join, try_join_all};

struct Exchange {
    port: u16,
    request: Vec<u8>,
    response_len: usize,
}

pub(super) struct Batch {
    pub first: Job,
    rest: Vec<Job>,
    exchange: Option<Exchange>,
}

pub(super) struct Completed {
    pub commands: Vec<ExecOutput>,
    response: Vec<u8>,
}

impl Batch {
    pub fn single(first: Job) -> Self {
        Self {
            first,
            rest: Vec::new(),
            exchange: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.first.validate_workspace()?;
        if !self.rest.is_empty() || self.exchange.is_some() {
            ensure!(!self.first.gateway && self.first.io.buffered(), Validation);
        }
        for job in &self.rest {
            job.validate_resume()?;
            ensure!(
                job.files.is_empty() && job.signal.is_none() && job.io.buffered(),
                Validation
            );
        }
        Ok(())
    }

    pub async fn run(
        self,
        session: &Session,
        ctx: &Context,
        guest: &JobGuest,
    ) -> Result<Completed> {
        // ExecOutput holds a session's control lock until exit. Siblings
        // may wait for one another, so give each an independent adapter
        // session. The provider still pins every command to the same JobGuest
        // and each session validates the original event's authority.
        let commands = try_join_all(
            std::iter::once(self.first)
                .chain(self.rest)
                .enumerate()
                .map(|(index, job)| async move {
                    let sibling = (index != 0)
                        .then(|| crate::Adapter::new(session.provider.clone()).session());
                    let session = sibling.as_ref().unwrap_or(session);
                    let command = job.prepare()?;
                    let value = job.io.execute(session, ctx, command).await?;
                    Ok::<_, anyhow::Error>(ExecOutput {
                        exit_code: value["exit_code"].as_i64().context("missing exit code")?,
                        stdout: STANDARD.decode(field(&value, "stdout")?)?,
                        stderr: STANDARD.decode(field(&value, "stderr")?)?,
                    })
                }),
        );
        let exchange = async {
            let Some(op) = self.exchange else {
                return Ok(Vec::new());
            };
            ctx.container_provider_authority()?
                .before_effect(ctx)
                .await?;
            let vm = guest.run.get().context("missing workspace VM")?.wasm()?;
            vm.exchange(op.port, op.request, op.response_len).await
        };
        let (commands, response) = try_join(commands, exchange).await?;
        Ok(Completed { commands, response })
    }
}

impl Sandbox<'_> {
    /// Launch up to eight offline buffered commands in one Linux guest.
    /// Only the first job may stage files or provide a group abort signal.
    /// Results are in request order. Any nonzero exit discards all changes.
    pub async fn run_parallel(&mut self, jobs: Vec<Job>) -> Result<Vec<ExecOutput>> {
        ensure!((1..=8).contains(&jobs.len()), Validation);
        let mut jobs = jobs.into_iter();
        let first = jobs.next().context(Validation)?;
        let batch = Batch {
            first,
            rest: jobs.collect(),
            exchange: None,
        };
        Ok(self
            .workspace
            .run_batch(self.context, batch)
            .await?
            .commands)
    }

    /// Launch one offline server command and exchange bytes with its guest
    /// loopback socket. Read exactly response_len bytes, then close. No host
    /// listener is created. Only the initial connection refusal is retried.
    pub async fn run_tcp(
        &mut self,
        job: Job,
        port: u16,
        request: Vec<u8>,
        response_len: usize,
    ) -> Result<(ExecOutput, Vec<u8>)> {
        ensure!(
            port != 0 && request.len() <= MAX_BYTES && (1..=MAX_BYTES).contains(&response_len),
            Validation
        );
        let mut batch = Batch::single(job);
        batch.exchange = Some(Exchange {
            port,
            request,
            response_len,
        });
        let mut output = self.workspace.run_batch(self.context, batch).await?;
        Ok((
            output.commands.pop().context("missing server response")?,
            output.response,
        ))
    }
}
