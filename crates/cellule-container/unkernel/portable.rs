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

#[derive(Clone)]
pub(super) struct Codec {
    key: [u8; 32],
    binding: Vec<u8>,
    size: usize,
    sparse: bool,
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

    pub(super) fn delta(mut self, base: &str) -> Self {
        self.binding.extend_from_slice(b"\0delta\0");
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

    pub(super) fn seal(self, state: &Checkpoint, nonce: [u8; 12]) -> Result<Vec<u8>> {
        ensure!(state.memory.len() == self.size, Validation);
        let mut header = MAGIC.to_vec();
        header.extend(nonce);
        let compressor = DeflateEncoder::new(header, Compression::fast());
        // Sparse pages have two short length fields before each run. Batch
        // small writes into the compressor without flushing the DEFLATE stream
        // between records. Propagate the final buffered write failure.
        let mut encoder = BufWriter::with_capacity(32 * 1024, compressor);
        encoder.write_all(&state.monotonic.to_le_bytes())?;
        encoder.write_all(&state.cid.to_le_bytes())?;
        encoder.write_all(&u32::try_from(state.max)?.to_le_bytes())?;
        if self.sparse {
            state.memory.encode_sparse(&mut encoder)?;
        } else {
            state.memory.encode(&mut encoder)?;
        }
        let mut artifact = encoder.into_inner().map_err(|e| e.into_error())?.finish()?;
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
            artifact.starts_with(MAGIC)
                && (HEADER + TAG..=self.max_bytes()).contains(&artifact.len()),
            "invalid checkpoint envelope"
        );
        Ok(())
    }

    pub(super) fn open(self, artifact: Vec<u8>) -> Result<Checkpoint> {
        self.decode(artifact, false)
    }

    pub(super) fn open_base(self, artifact: Vec<u8>) -> Result<Checkpoint> {
        ensure!(self.sparse, Validation);
        self.decode(artifact, true)
    }

    fn decode(self, mut artifact: Vec<u8>, base: bool) -> Result<Checkpoint> {
        self.validate(&artifact)?;
        let (header, rest) = artifact.split_at_mut(HEADER);
        let payload = self
            .cipher()?
            .open_in_place(
                Nonce::try_assume_unique_for_key(&header[MAGIC.len()..])
                    .map_err(|_| anyhow::anyhow!("invalid checkpoint nonce"))?,
                Aad::from(&self.binding),
                rest,
            )
            .map_err(|_| anyhow::anyhow!("checkpoint authentication failed"))?;
        // Do not allocate from fields inside the compressed stream.
        let stream = || BufReader::with_capacity(32 * 1024, DeflateDecoder::new(&*payload));
        let mut decoder = stream();
        let mut meta = [0; 16];
        decoder.read_exact(&mut meta)?;
        let monotonic = u64::from_le_bytes(meta[..8].try_into()?);
        let cid = u32::from_le_bytes(meta[8..12].try_into()?);
        let max = u32::from_le_bytes(meta[12..].try_into()?) as usize;
        ensure!((1..=4096).contains(&max), "invalid checkpoint vsock");
        use super::wasm::Memory;
        let memory = if base {
            Memory::decode_base(&mut decoder, self.size, self.account, || {
                // Replay the same authenticated plaintext, skipping the device
                // header we already validated.
                let mut replay = stream();
                replay.read_exact(&mut [0; 16])?;
                Ok(replay)
            })?
        } else if self.sparse {
            Memory::decode_sparse(&mut decoder, self.size, self.account)?
        } else {
            Memory::decode(&mut decoder, self.size, self.account)?
        };
        ensure!(
            decoder.read(&mut [0])? == 0 && decoder.get_ref().total_in() == payload.len() as u64,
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
    fn checkpoints_interoperate_with_rustcrypto() -> Result<()> {
        use aes_gcm::{aead::Aead, aead::Payload, Aes256Gcm, KeyInit};
        for sparse in [false, true] {
            let codec = || Codec {
                account: None,
                key: [3; 32],
                binding: b"test-cell".to_vec(),
                size: 8192,
                sparse,
            };
            let snapshot = Checkpoint {
                template_charge: None,
                memory: crate::unkernel::wasm::Memory::decode(&mut &[7; 8192][..], 8192, None)?,
                monotonic: 128,
                cid: 3,
                max: 2048,
            };
            let nonce = [u8::from(sparse); 12];
            let artifact = codec().seal(&snapshot, nonce)?;
            let cipher = Aes256Gcm::new(&codec().key.into());
            let compressed = cipher
                .decrypt(
                    &nonce.into(),
                    Payload {
                        msg: &artifact[HEADER..],
                        aad: &codec().binding,
                    },
                )
                .expect("RustCrypto must authenticate the new envelope");
            let other = [u8::from(sparse) + 2; 12];
            let mut reference = MAGIC.to_vec();
            reference.extend(other);
            reference.extend(
                cipher
                    .encrypt(
                        &other.into(),
                        Payload {
                            msg: &compressed,
                            aad: &codec().binding,
                        },
                    )
                    .expect("seal reference envelope"),
            );
            assert_eq!(codec().open(reference)?.memory, snapshot.memory);
        }
        Ok(())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn fragmented_checkpoint_crosses_multiple_compression_windows() -> Result<()> {
        let mut raw = vec![0u8; 4096 * 129];
        for (i, page) in raw.chunks_mut(4096).enumerate().step_by(2) {
            page.fill(i as u8 + 1);
        }
        for sparse in [true, false] {
            let codec = || Codec {
                account: None,
                key: [6; 32],
                binding: b"fragmented".to_vec(),
                size: raw.len(),
                sparse,
            };
            let state = Checkpoint {
                template_charge: None,
                memory: crate::unkernel::wasm::Memory::decode(&mut &raw[..], raw.len(), None)?,
                monotonic: 43,
                cid: 12,
                max: 4096,
            };
            let encoded = codec().seal(&state, [u8::from(sparse); 12])?;
            let decoded = codec().open(encoded.clone())?;
            let mut restored = Vec::new();
            decoded.memory.encode(&mut restored)?;
            assert_eq!(restored, raw);
            if sparse {
                let base = codec().open_base(encoded)?;
                restored.clear();
                base.memory.encode(&mut restored)?;
                assert_eq!(restored, raw);
            }
        }
        Ok(())
    }

    #[test]
    fn restored_workspace_charges_one_sparse_backing() -> Result<()> {
        use crate::unkernel::{governor::test_account, wasm::Memory, ResourceLimit, RuntimeLimits};
        let account = test_account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
        let codec = || Codec {
            key: [3; 32],
            binding: b"restore".to_vec(),
            account: Some(account.clone()),
            size: 1 << 20,
            sparse: true,
        };
        let mut payload = vec![17; 1 << 20];
        payload[256 << 10..512 << 10].fill(0);
        let state = Checkpoint {
            memory: Memory::decode(&mut payload.as_slice(), payload.len(), None)?,
            monotonic: 128,
            cid: 3,
            max: 2048,
            template_charge: None,
        };
        let bytes = codec().seal(&state, [4; 12])?;
        let mut saved = codec().open_base(bytes.clone())?;
        saved.memory.freeze()?;
        assert_eq!(saved.memory.retained(), 768 << 10);
        let mut restored = Vec::new();
        saved.memory.encode(&mut restored)?;
        assert_eq!(restored, payload);
        let error = codec()
            .open_base(bytes.clone())
            .err()
            .expect("two bases cannot fit");
        assert_eq!(error.downcast_ref(), Some(&ResourceLimit::CheckpointMemory));
        drop(saved);
        let mut damaged = bytes.clone();
        damaged[HEADER] ^= 1;
        assert!(codec().open_base(damaged).is_err());
        let mut next = codec().open_base(bytes)?;
        next.memory.freeze()?;
        Ok(())
    }

    #[test]
    fn sealed_state_is_bounded_and_bound_to_the_host_configuration() -> Result<()> {
        let codec = || Codec {
            account: None,
            key: [3; 32],
            binding: b"test-cell".to_vec(),
            size: 4096,
            sparse: false,
        };
        let snapshot = Checkpoint {
            template_charge: None,
            memory: crate::unkernel::wasm::Memory::decode(&mut &[4; 4096][..], 4096, None)?,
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
