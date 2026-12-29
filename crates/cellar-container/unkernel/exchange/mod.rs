// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Opt-in exchange of trusted, stateless prepared machines. A plaintext
//! KWSNAP1 is never a durable reference, ownership proof or portable ticket.
mod wire;

use super::{governor::Account, Config, Snapshot, Template, Unkernel};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use cellar::{asyncrt, sdk::Context};

impl Config {
    /// Enable plaintext KWSNAP1 import and export for trusted setup code.
    /// Only the pinned one-CPU initramfs without attached devices is supported.
    /// Leave disabled for tenants that can supply their own setup artifacts.
    pub fn trusted_template_exchange(mut self) -> Result<Self> {
        let image = self.runtime.image().context(Validation)?;
        ensure!(
            image.virtual_cpus() == 1 && image.root_id() == "base" && !image.hardware(),
            "KWSNAP1 requires the one-CPU Wasmtime base kernel"
        );
        self.template_exchange = true;
        Ok(self)
    }

    fn exchange_account(&self, context: &Context) -> Result<Option<Account>> {
        let cell = context.identity().context(Validation)?;
        ensure!(
            self.template_exchange && self.class == cell.class,
            Validation
        );
        Ok(self.account(&cell.scope))
    }
}

impl Unkernel {
    /// Export a cell-owned template as **plaintext guest RAM**. Keep the
    /// artifact private. It can contain secrets, and anyone with a copy can
    /// replay it. The returned bytes retain their checkpoint budget charge.
    pub async fn export_kwsnap1(&self, context: &Context, template: &Template) -> Result<Bytes> {
        let account = self.host.config.exchange_account(context)?;
        let authority = context.container_provider_authority()?;
        authority.check(context)?;
        let snapshot = template.offline_snapshot()?;
        snapshot.check_owner(self, context)?;
        let artifact =
            asyncrt::try_blocking(move || wire::encode(&snapshot.saved, account))?.await??;
        authority.check(context)?;
        Ok(artifact)
    }

    /// Bind an offline, trusted KWSNAP1 to this cell as a new prepared
    /// template. Supply a SHA-256 digest obtained independently from a trusted
    /// publisher. Do not accept an artifact and its digest from a tenant.
    /// No guest executes until the caller runs a prepared job.
    pub async fn import_kwsnap1(
        &self,
        context: &Context,
        artifact: Bytes,
        trusted_sha256: [u8; 32],
    ) -> Result<Template> {
        let config = &self.host.config;
        let account = config.exchange_account(context)?;
        let size = (config.memory_mib as usize) << 20;
        let authority = context.container_provider_authority()?;
        authority.check(context)?;
        let saved = asyncrt::try_blocking(move || {
            let mut saved = wire::decode(&artifact, trusted_sha256, size, account)?;
            saved.memory.freeze()?;
            Ok::<_, anyhow::Error>(saved)
        })?
        .await??;
        authority.check(context)?;
        Template::from_snapshot(self, Snapshot::bind(self, context, saved)?, true)
    }
}
