// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Optional, plaintext KWSNAP1 exchange. Checksums must be provisioned by the
//! host independently. Neither a Linux banner nor the file authenticates RAM.
mod prepared;
mod templates;
mod wire;

use super::{
    wasm::{Checkpoint, Memory},
    Config, Job, Snapshot, Unkernel,
};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{containers::ExecOutput, Context},
};
use sha2::{Digest, Sha256};

impl Config {
    /// Allow plaintext KWSNAP1 export for one cell scope. To import a trusted
    /// offline artifact, pin its SHA-256 from a separate authenticated channel.
    /// Each digest can be redeemed once in that cell. Default is disabled.
    pub fn kwsnap1(mut self, scope: impl Into<String>, import: Option<[u8; 32]>) -> Result<Self> {
        let scope = scope.into();
        ensure!(
            !scope.is_empty()
                && self.template_exchange.is_none()
                && !self.runtime.image().is_some_and(|image| image.shared_files),
            Validation
        );
        self.kwsnap = Some((scope, import));
        Ok(self)
    }

    fn exchange(&self, context: &Context) -> Result<(&super::Image, Option<[u8; 32]>)> {
        let id = context.identity().context(Validation)?;
        let (scope, trusted) = self.kwsnap.as_ref().context("KWSNAP1 disabled")?;
        ensure!(self.class == id.class && *scope == id.scope, Validation);
        let image = self.runtime.image().context(Validation)?;
        ensure!(
            !image.hardware() && !image.shared_files && image.root_id() == "base",
            "KWSNAP1 requires a Wasmtime base image"
        );
        Ok((image, *trusted))
    }
}

impl Unkernel {
    /// Export a quiescent Linux snapshot for trusted offline interchange.
    /// The returned bytes contain guest secrets. Use encrypted portable
    /// checkpoints for normal Cellule recovery.
    pub async fn checkpoint_kwsnap1(
        &self,
        context: &Context,
        job: Job,
    ) -> Result<(ExecOutput, Vec<u8>)> {
        let authority = context.container_provider_authority()?;
        let image = self.host.config.exchange(context)?.0;
        let cpus = image.virtual_cpus();
        let fingerprint = image.fingerprint()?.to_owned();
        let (output, snapshot) = self.checkpoint(context, job).await?;
        let bytes = asyncrt::try_blocking(move || {
            let state = &snapshot.saved;
            ensure!(
                prepared::banner(&state.memory, cpus)? == fingerprint,
                "KWSNAP1 Linux banner mismatch"
            );
            wire::State {
                cpus,
                size: state.memory.len(),
                monotonic: state.monotonic,
                cid: state.cid,
                max: state.max,
            }
            .encode(&fingerprint, state.memory.chunks())
        })?
        .await??;
        authority.check(context)?;
        Ok((output, bytes))
    }

    /// Redeem a host-pinned KWSNAP1 artifact. A failed execution after the
    /// durable claim consumes the artifact, even if the response was lost.
    pub async fn resume_kwsnap1(
        &self,
        context: &Context,
        bytes: Vec<u8>,
        job: Job,
    ) -> Result<ExecOutput> {
        let authority = context.container_provider_authority()?;
        let config = &self.host.config;
        let (image, trusted) = config.exchange(context)?;
        let cpus = image.virtual_cpus();
        let fingerprint = image.fingerprint()?.to_owned();
        let digest = trusted.context("KWSNAP1 import disabled")?;
        let size = (config.memory_mib as usize) << 20;
        ensure!(bytes.len() <= wire::limit(size), Validation);
        job.validate_resume()?;
        let account = config.account(&context.identity().context(Validation)?.scope);
        let saved = asyncrt::try_blocking(move || -> Result<_> {
            ensure!(
                <[u8; 32]>::from(Sha256::digest(&bytes)) == digest,
                "KWSNAP1 digest mismatch"
            );
            let (state, pages) = wire::State::decode(&bytes, &fingerprint, cpus, size)?;
            let memory = Memory::exchange(size, &pages, account)?;
            ensure!(
                prepared::banner(&memory, cpus)? == fingerprint,
                "KWSNAP1 Linux banner mismatch"
            );
            Ok(Checkpoint {
                memory,
                template_charge: None,
                monotonic: state.monotonic,
                cid: state.cid,
                max: state.max,
            })
        })?
        .await??;
        authority.before_effect(context).await?;
        let db = context.storage()?;
        db.sql(
            "CREATE TABLE IF NOT EXISTS unkernel_kwsnap1 (digest TEXT PRIMARY KEY)",
            &[],
        )?;
        let (_, rows, _) = db.sql(
            "INSERT INTO unkernel_kwsnap1 (digest) VALUES (?) ON CONFLICT DO NOTHING RETURNING digest",
            &[hex::encode(digest).into()],
        )?;
        ensure!(rows.len() == 1, "consumed KWSNAP1 checkpoint");
        db.sync().await?;
        authority.check(context)?;
        self.resume(context, Snapshot::bind(self, context, saved)?, job)
            .await
    }
}
