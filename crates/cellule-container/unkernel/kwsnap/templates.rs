// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Opt-in exchange of trusted, stateless prepared machines. A plaintext
//! KWSNAP1 is never a durable reference, ownership proof or portable ticket.
use super::prepared as wire;

use super::super::{governor::Account, Config, Snapshot, Template, Unkernel};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use cellule::{asyncrt, sdk::Context};

impl Config {
    /// Enable plaintext KWSNAP1 import and export for trusted setup code.
    /// Only the pinned base initramfs without attached devices is supported.
    /// Leave disabled for tenants that can supply their own setup artifacts.
    pub fn trusted_template_exchange(mut self, scope: impl Into<String>) -> Result<Self> {
        let scope = scope.into();
        ensure!(!scope.is_empty() && self.kwsnap.is_none(), Validation);
        let image = self.runtime.image().context(Validation)?;
        ensure!(
            image.root_id() == "base" && !image.hardware() && !image.shared_files,
            "KWSNAP1 requires the Wasmtime base kernel"
        );
        self.template_exchange = Some(scope);
        Ok(self)
    }

    fn exchange_account(&self, context: &Context) -> Result<Option<Account>> {
        let cell = context.identity().context(Validation)?;
        ensure!(
            self.template_exchange.as_ref() == Some(&cell.scope) && self.class == cell.class,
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
        self.export_template(context, template, false).await
    }

    /// Export one Zstandard frame readable by WasmKernel with zstd support.
    /// Compression provides no confidentiality. Pin the compressed bytes.
    pub async fn export_kwsnap1_zstd(
        &self,
        context: &Context,
        template: &Template,
    ) -> Result<Bytes> {
        self.export_template(context, template, true).await
    }

    async fn export_template(
        &self,
        context: &Context,
        template: &Template,
        compress: bool,
    ) -> Result<Bytes> {
        let account = self.host.config.exchange_account(context)?;
        let authority = context.container_provider_authority()?;
        authority.check(context)?;
        let snapshot = template.offline_snapshot()?;
        snapshot.check_owner(self, context)?;
        let cpus = self
            .host
            .config
            .runtime
            .image()
            .context(Validation)?
            .virtual_cpus();
        let artifact = asyncrt::try_blocking(move || {
            let raw = wire::encode(&snapshot.saved, cpus, account.clone())?;
            if compress {
                wire::compress(raw, account)
            } else {
                Ok(raw)
            }
        })?
        .await??;
        authority.check(context)?;
        Ok(artifact)
    }

    /// Bind a trusted raw or single-frame Zstandard KWSNAP1 to this cell as a new prepared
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
        let image = config.runtime.image().context(Validation)?;
        let cpus = image.virtual_cpus();
        let fingerprint = image.fingerprint()?.to_owned();
        let saved = asyncrt::try_blocking(move || {
            let mut saved =
                wire::decode(&artifact, trusted_sha256, size, account, &fingerprint, cpus)?;
            saved.memory.freeze()?;
            Ok::<_, anyhow::Error>(saved)
        })?
        .await??;
        authority.check(context)?;
        Template::from_snapshot(self, Snapshot::bind(self, context, saved)?, true)
    }
}
