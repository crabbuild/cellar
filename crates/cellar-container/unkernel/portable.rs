// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Portable guest state. The artifact travels separately from the one-use
//! ticket in the owning cell. No Wasmtime objects or native code are decoded.
use super::{wasm::Checkpoint, Config, Job, Runtime, Snapshot, Unkernel};
use crate::Validation;
use aes_gcm::{aead::AeadInPlace, Aes256Gcm, KeyInit, Nonce};
use anyhow::{ensure, Context as _, Result};
use cellar::{
    asyncrt,
    sdk::{containers::ExecOutput, Context, Storage},
};
use flate2::{read::DeflateDecoder, write::DeflateEncoder, Compression};
use rand::RngCore;
use sha2::{Digest, Sha256};
use std::io::{Read, Write};

const MAGIC: &[u8; 8] = b"CLVM\0\0\0\x01";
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

pub(super) struct Codec {
    key: [u8; 32],
    binding: Vec<u8>,
    size: usize,
    sparse: bool,
}

impl Codec {
    fn new(config: &Config, context: &Context) -> Result<Self> {
        let identity = context.identity().context(Validation)?;
        ensure!(identity.class == config.class, Validation);
        let image = match &config.runtime {
            Runtime::Wasmtime(image) => image,
            #[cfg(feature = "unkernel")]
            Runtime::Node { .. } => anyhow::bail!(Validation),
        };
        let mut binding = serde_json::to_vec(&(
            MAGIC,
            super::wasm::KERNEL_HASH,
            image.root_id(),
            config.memory_mib,
            &identity.class,
            &identity.scope,
            &identity.name,
        ))?;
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

    pub(super) fn max_bytes(&self) -> usize {
        self.size + self.size / 8 + 4096
    }

    pub(super) fn seal(self, state: &Checkpoint, nonce: [u8; 12]) -> Result<Vec<u8>> {
        ensure!(state.memory.len() == self.size, Validation);
        let mut header = MAGIC.to_vec();
        header.extend(nonce);
        let mut encoder = DeflateEncoder::new(header, Compression::fast());
        encoder.write_all(&state.monotonic.to_le_bytes())?;
        encoder.write_all(&state.cid.to_le_bytes())?;
        encoder.write_all(&u32::try_from(state.max)?.to_le_bytes())?;
        if self.sparse {
            state.memory.encode_sparse(&mut encoder)?;
        } else {
            state.memory.encode(&mut encoder)?;
        }
        let mut artifact = encoder.finish()?;
        let tag = Aes256Gcm::new(&self.key.into())
            .encrypt_in_place_detached(&nonce.into(), &self.binding, &mut artifact[HEADER..])
            .map_err(|_| anyhow::anyhow!("checkpoint encryption failed"))?;
        artifact.extend_from_slice(&tag);
        Ok(artifact)
    }

    fn validate(&self, artifact: &[u8]) -> Result<()> {
        ensure!(
            artifact.starts_with(MAGIC)
                && (HEADER + TAG..=self.max_bytes()).contains(&artifact.len()),
            "invalid checkpoint envelope"
        );
        Ok(())
    }

    pub(super) fn open(self, mut artifact: Vec<u8>) -> Result<Checkpoint> {
        self.validate(&artifact)?;
        let (header, rest) = artifact.split_at_mut(HEADER);
        let (payload, tag) = rest.split_at_mut(rest.len() - TAG);
        Aes256Gcm::new(&self.key.into())
            .decrypt_in_place_detached(
                Nonce::from_slice(&header[MAGIC.len()..]),
                &self.binding,
                payload,
                aes_gcm::Tag::from_slice(tag),
            )
            .map_err(|_| anyhow::anyhow!("checkpoint authentication failed"))?;
        // Do not allocate from fields inside the compressed stream.
        let mut decoder = DeflateDecoder::new(&*payload);
        let mut meta = [0; 16];
        decoder.read_exact(&mut meta)?;
        let monotonic = u64::from_le_bytes(meta[..8].try_into()?);
        let cid = u32::from_le_bytes(meta[8..12].try_into()?);
        let max = u32::from_le_bytes(meta[12..].try_into()?) as usize;
        ensure!((1..=4096).contains(&max), "invalid checkpoint vsock");
        let memory = if self.sparse {
            super::wasm::Memory::decode_sparse(&mut decoder, self.size)?
        } else {
            super::wasm::Memory::decode(&mut decoder, self.size)?
        };
        ensure!(
            decoder.read(&mut [0])? == 0 && decoder.total_in() == payload.len() as u64,
            "invalid checkpoint length"
        );
        Ok(Checkpoint {
            template_charge: None,
            memory,
            monotonic,
            cid,
            max,
        })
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
mod tests {
    use super::*;

    #[test]
    fn sealed_state_is_bounded_and_bound_to_the_host_configuration() -> Result<()> {
        let codec = || Codec {
            key: [3; 32],
            binding: b"test-cell".to_vec(),
            size: 4096,
            sparse: false,
        };
        let snapshot = Checkpoint {
            template_charge: None,
            memory: crate::unkernel::wasm::Memory::decode(&mut &[4; 4096][..], 4096)?,
            monotonic: 128,
            cid: 3,
            max: 2048,
        };
        let mut bytes = codec().seal(&snapshot, [9; 12])?;
        let restored = codec().open(bytes.clone())?;
        assert_eq!(restored.memory, snapshot.memory);
        assert_eq!(
            (restored.monotonic, restored.cid, restored.max),
            (128, 3, 2048)
        );
        let mut other = codec();
        other.binding.push(1);
        assert!(other.open(bytes.clone()).is_err());
        assert!(codec().open(bytes[..HEADER].to_vec()).is_err());
        bytes[HEADER] ^= 1;
        assert!(codec().open(bytes).is_err());
        let mut large = MAGIC.to_vec();
        large.resize(10000, 0);
        assert!(codec().open(large).is_err());
        Ok(())
    }
}
