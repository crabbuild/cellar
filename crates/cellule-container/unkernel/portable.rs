// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Portable guest state. The artifact travels separately from the one-use
//! ticket in the owning cell. No Wasmtime objects or native code are decoded.
use super::{wasm::Checkpoint, Config, Job, Snapshot, Unkernel};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{containers::ExecOutput, Context, Storage},
};
use flate2::{read::DeflateDecoder, write::DeflateEncoder, Compression};
use rand::RngCore;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use sha2::{Digest, Sha256};
use std::io::{BufReader, BufWriter, Read, Write};
use std::sync::Arc;

const MAGIC: &[u8; 8] = b"CLVM\0\0\0\x01";
const ZSTD_MAGIC: &[u8; 8] = b"CLVZ\0\0\0\x01";
const WINDOW_LOG: u32 = 18;
const HEADER: usize = MAGIC.len() + 12;
const TAG: usize = 16;

impl Config {
    /// Enable portable checkpoints with a deployment-specific, secret random key.
    /// Provision the same key on trusted destination nodes outside the guest.
    pub fn checkpoint_key(mut self, key: [u8; 32]) -> Self {
        self.checkpoint_key = Some(key);
        self
    }
}

#[derive(Clone)]
pub(super) struct Codec {
    key: [u8; 32],
    binding: Vec<u8>,
    size: usize,
    sparse: bool,
    relative_to: Option<Arc<Checkpoint>>,
    account: Option<super::governor::Account>,
}

impl Codec {
    fn new(config: &Config, context: &Context) -> Result<Self> {
        let identity = context.identity().context(Validation)?;
        Self::bound(config, context, &identity.scope, identity.name.as_deref())
    }

    fn bound(config: &Config, context: &Context, scope: &str, name: Option<&str>) -> Result<Self> {
        let identity = context.identity().context(Validation)?;
        ensure!(identity.class == config.class, Validation);
        let image = config.runtime.image().context(Validation)?;
        ensure!(image.checkpoints(), Validation);
        let mut binding = serde_json::to_vec(&(
            MAGIC,
            image.digest(),
            image.root_id(),
            config.memory_mib,
            &identity.class,
            scope,
            name,
        ))?;
        image.bind_backend(&mut binding);
        if image.virtual_cpus() > 1 {
            binding.extend_from_slice(b"\0cpus\0");
            binding.extend_from_slice(&image.virtual_cpus().to_le_bytes());
        }
        Ok(Self {
            key: config
                .checkpoint_key
                .context("portable checkpoints disabled")?,
            binding,
            sparse: false,
            relative_to: None,
            account: config.account(&identity.scope),
            size: (config.memory_mib as usize) << 20,
        })
    }

    pub(super) fn workspace(config: &Config, context: &Context, artifact: &str) -> Result<Self> {
        let mut codec = Self::new(config, context)?;
        // Workspace objects can be shared by forks but must never be accepted
        // as portable tickets or substituted for a different immutable object.
        codec.binding.extend_from_slice(b"\0workspace\0");
        codec.binding.extend_from_slice(artifact.as_bytes());
        codec.sparse = true;
        Ok(codec)
    }

    pub(super) fn fork(
        config: &Config,
        context: &Context,
        source: (&str, &str),
        target: (&str, &str),
    ) -> Result<Self> {
        // The application authorizes the pair. Account RAM to the local
        // invocation, but bind identical endpoints on both machines.
        for (scope, name) in [source, target] {
            super::volume::validate(name)?;
            let (class, id) = scope.rsplit_once(':').context(Validation)?;
            ensure!(
                class == config.class
                    && id.len() == 64
                    && id.bytes().all(|c| c.is_ascii_hexdigit()),
                Validation
            );
        }
        ensure!(source.0 != target.0, Validation);
        let mut codec = Self::bound(config, context, target.0, None)?;
        codec.binding.extend_from_slice(b"\0workspace-fork\0");
        serde_json::to_writer(&mut codec.binding, &(source, target.1))?;
        codec.sparse = true;
        Ok(codec)
    }

    pub(super) fn delta(mut self, base: &str, state: &Arc<Checkpoint>) -> Self {
        self.relative_to = Some(state.clone());
        self.binding.extend_from_slice(b"\0delta-lines\0");
        self.binding.extend_from_slice(base.as_bytes());
        self
    }

    pub(super) fn max_bytes(&self) -> usize {
        self.size + self.size / 8 + 4096
    }

    // Use the same hardware-dispatched implementation as the native TLS
    // stack. The artifact supplies a fresh host-generated nonce at seal time.
    fn cipher(&self) -> Result<LessSafeKey> {
        UnboundKey::new(&AES_256_GCM, &self.key)
            .map(LessSafeKey::new)
            .map_err(|_| anyhow::anyhow!("checkpoint cipher initialization failed"))
    }

    fn encode<W: Write>(&self, state: &Checkpoint, compressor: W) -> Result<W> {
        // Batch the short length fields between sparse page runs.
        let mut encoder = BufWriter::with_capacity(32 * 1024, compressor);
        encoder.write_all(&state.monotonic.to_le_bytes())?;
        encoder.write_all(&state.cid.to_le_bytes())?;
        encoder.write_all(&u32::try_from(state.max)?.to_le_bytes())?;
        if let Some(parent) = &self.relative_to {
            state.memory.encode_delta(&mut encoder, &parent.memory)?;
        } else if self.sparse {
            state.memory.encode_sparse(&mut encoder)?;
        } else {
            state.memory.encode(&mut encoder)?;
        }
        Ok(encoder.into_inner().map_err(|e| e.into_error())?)
    }

    pub(super) fn seal(mut self, state: &Checkpoint, nonce: [u8; 12]) -> Result<Vec<u8>> {
        ensure!(state.memory.len() == self.size, Validation);
        // Large sparse changes can fit the delta budget with a wider history
        // window. Keep small changes and portable tickets on DEFLATE.
        let wide = self.sparse && state.memory.sparse_len() >= 1 << 20;
        let mut header = if wide { ZSTD_MAGIC } else { MAGIC }.to_vec();
        header.extend(nonce);
        let mut artifact = if wide {
            self.binding.extend_from_slice(ZSTD_MAGIC);
            let mut compressor = zstd::stream::write::Encoder::new(header, 1)?;
            compressor.window_log(WINDOW_LOG)?;
            self.encode(state, compressor)?.finish()?
        } else {
            self.encode(state, DeflateEncoder::new(header, Compression::fast()))?
                .finish()?
        };
        let tag = self
            .cipher()?
            .seal_in_place_separate_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(&self.binding),
                &mut artifact[HEADER..],
            )
            .map_err(|_| anyhow::anyhow!("checkpoint encryption failed"))?;
        artifact.extend_from_slice(tag.as_ref());
        Ok(artifact)
    }

    fn validate(&self, artifact: &[u8]) -> Result<()> {
        ensure!(
            (artifact.starts_with(MAGIC) || self.sparse && artifact.starts_with(ZSTD_MAGIC))
                && (HEADER + TAG..=self.max_bytes()).contains(&artifact.len()),
            "invalid checkpoint envelope"
        );
        Ok(())
    }

    pub(super) fn open(self, artifact: Vec<u8>) -> Result<Checkpoint> {
        self.decode(artifact, false)
    }

    pub(super) fn open_base(self, artifact: Vec<u8>) -> Result<Checkpoint> {
        ensure!(self.sparse && self.relative_to.is_none(), Validation);
        self.decode(artifact, true)
    }

    fn decode(mut self, mut artifact: Vec<u8>, base: bool) -> Result<Checkpoint> {
        self.validate(&artifact)?;
        let (header, rest) = artifact.split_at_mut(HEADER);
        let wide = header.starts_with(ZSTD_MAGIC);
        if wide {
            self.binding.extend_from_slice(ZSTD_MAGIC);
        }
        let payload = self
            .cipher()?
            .open_in_place(
                Nonce::try_assume_unique_for_key(&header[MAGIC.len()..])
                    .map_err(|_| anyhow::anyhow!("invalid checkpoint nonce"))?,
                Aad::from(&self.binding),
                rest,
            )
            .map_err(|_| anyhow::anyhow!("checkpoint authentication failed"))?;
        if wide {
            let (state, stream) = self.restore(base, || {
                let mut stream =
                    zstd::stream::read::Decoder::with_buffer(&*payload)?.single_frame();
                stream.window_log_max(WINDOW_LOG)?;
                Ok(stream)
            })?;
            ensure!(stream.finish().is_empty(), "trailing checkpoint data");
            Ok(state)
        } else {
            let (state, stream) = self.restore(base, || Ok(DeflateDecoder::new(&*payload)))?;
            ensure!(
                stream.total_in() == payload.len() as u64,
                "trailing checkpoint data"
            );
            Ok(state)
        }
    }

    fn restore<R: Read>(
        self,
        base: bool,
        stream: impl Fn() -> std::io::Result<R>,
    ) -> Result<(Checkpoint, R)> {
        // Do not allocate from fields inside the compressed stream.
        let reader = || stream().map(|input| BufReader::with_capacity(32 * 1024, input));
        let mut decoder = reader()?;
        let mut meta = [0; 16];
        decoder.read_exact(&mut meta)?;
        let monotonic = u64::from_le_bytes(meta[..8].try_into()?);
        let cid = u32::from_le_bytes(meta[8..12].try_into()?);
        let max = u32::from_le_bytes(meta[12..].try_into()?) as usize;
        ensure!(
            (1..=super::wasm::MAX_VSOCK_PAYLOAD).contains(&max),
            "invalid checkpoint vsock"
        );
        use super::wasm::Memory;
        let memory = if base {
            Memory::decode_base(&mut decoder, self.size, self.account, || {
                // Replay the same authenticated plaintext, skipping the device
                // header we already validated.
                let mut replay = reader()?;
                replay.read_exact(&mut [0; 16])?;
                Ok(replay)
            })?
        } else if let Some(parent) = self.relative_to {
            ensure!(parent.memory.len() == self.size, Validation);
            parent.memory.decode_delta(&mut decoder, self.account)?
        } else if self.sparse {
            Memory::decode_sparse(&mut decoder, self.size, self.account)?
        } else {
            Memory::decode(&mut decoder, self.size, self.account)?
        };
        ensure!(decoder.read(&mut [0])? == 0, "invalid checkpoint length");
        let state = Checkpoint {
            template_charge: None,
            memory,
            monotonic,
            cid,
            max,
        };
        Ok((state, decoder.into_inner()))
    }
}

fn tickets(context: &Context) -> Result<Storage> {
    let db = context.storage()?;
    db.sql(
        "CREATE TABLE IF NOT EXISTS unkernel_checkpoints (digest TEXT PRIMARY KEY)",
        &[],
    )?;
    Ok(db)
}

impl Unkernel {
    /// Park a Linux guest and export its encrypted state. Persist the artifact
    /// separately. Its one-use ticket travels with the cell's durable storage.
    pub async fn checkpoint_portable(
        &self,
        context: &Context,
        job: Job,
    ) -> Result<(ExecOutput, Vec<u8>)> {
        let authority = context.container_provider_authority()?;
        let codec = Codec::new(&self.host.config, context)?;
        let (out, snapshot) = self.checkpoint(context, job).await?;
        let mut nonce = [0; 12];
        asyncrt::rng("unkernel.checkpoint").try_fill_bytes(&mut nonce)?;
        let (artifact, digest) = asyncrt::try_blocking(move || -> Result<_> {
            let artifact = codec.seal(&snapshot.saved, nonce)?;
            let digest = hex::encode(Sha256::digest(&artifact));
            Ok((artifact, digest))
        })?
        .await??;
        authority.check(context)?;
        let db = tickets(context)?;
        db.sql(
            "INSERT INTO unkernel_checkpoints (digest) VALUES (?)",
            &[digest.into()],
        )?;
        db.sync().await?;
        authority.check(context)?;
        Ok((out, artifact))
    }

    /// Redeem a portable checkpoint after a restart or move of this same cell.
    /// The ticket is durably consumed before VM startup. A failure after that
    /// boundary cannot safely be retried. Call outside a storage transaction.
    pub async fn resume_portable(
        &self,
        context: &Context,
        artifact: Vec<u8>,
        job: Job,
    ) -> Result<ExecOutput> {
        let authority = context.container_provider_authority()?;
        let codec = Codec::new(&self.host.config, context)?;
        job.validate_resume()?;
        codec.validate(&artifact)?;
        let (digest, artifact) =
            asyncrt::try_blocking(move || (hex::encode(Sha256::digest(&artifact)), artifact))?
                .await?;
        authority.check(context)?;
        let db = tickets(context)?;
        let key = [digest.into()];
        let (_, rows, _) = db.sql("SELECT 1 FROM unkernel_checkpoints WHERE digest=?", &key)?;
        ensure!(!rows.is_empty(), "unknown or consumed checkpoint");
        let saved = asyncrt::try_blocking(move || codec.open(artifact))?.await??;
        authority.before_effect(context).await?;
        let (_, rows, _) = db.sql(
            "DELETE FROM unkernel_checkpoints WHERE digest=? RETURNING digest",
            &key,
        )?;
        ensure!(rows.len() == 1, "unknown or consumed checkpoint");
        db.sync().await?;
        authority.check(context)?;
        self.resume(context, Snapshot::bind(self, context, saved)?, job)
            .await
    }
}

#[cfg(test)]
#[path = "portable_tests.rs"]
mod tests;
