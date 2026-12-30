// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! At most one delta per head. A new delta always describes the changes
//! since the immutable full capture, never since an intermediate delta.
use super::{
    store::{self, Head},
    Codec, Config,
};
use crate::unkernel::wasm::Checkpoint;
use anyhow::{ensure, Result};
use cellule::{
    asyncrt,
    sdk::{Context, Storage},
};
use rand::RngCore;
use ring::digest::{digest, Digest, SHA256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(in crate::unkernel) struct Base {
    pub(super) id: String,
    state: Arc<Checkpoint>,
    digest: Digest,
    bytes: usize,
}

impl Base {
    fn new(id: String, mut state: Checkpoint, bytes: &[u8]) -> Result<Arc<Self>> {
        state.memory.freeze()?;
        Ok(Arc::new(Self {
            id,
            state: Arc::new(state),
            digest: digest(&SHA256, bytes),
            bytes: bytes.len(),
        }))
    }

    // Never publish a new dependency on a missing or changed object.
    pub(super) fn verify(&self, db: &Storage) -> Result<()> {
        let mut hash = ring::digest::Context::new(&SHA256);
        Head::parts(db, &self.id, self.bytes, |part| hash.update(part))?;
        ensure!(
            hash.finish().as_ref() == self.digest.as_ref(),
            "workspace base changed"
        );
        Ok(())
    }

    pub(super) fn cacheable(&self) -> bool {
        self.state.memory.retained() <= 64 * 1024 * 1024
    }
}

pub(super) struct Commit {
    pub artifact: String,
    pub base: Arc<Base>,
    pub bytes: Vec<u8>,
    pub stats: super::CheckpointStats,
    seal: Duration,
}

impl Commit {
    pub(super) async fn sync(
        &self,
        db: &Storage,
        start: Instant,
    ) -> Result<super::CheckpointPublication> {
        let publish = start.elapsed();
        let sync = asyncrt::instant();
        db.sync().await?;
        Ok(super::CheckpointPublication {
            pages: self.stats,
            seal: self.seal,
            publish,
            sync: sync.elapsed(),
            sealed_bytes: self.bytes.len(),
            incremental: self.base.id != self.artifact,
        })
    }
}

pub(super) async fn load(
    config: &Config,
    context: &Context,
    db: &Storage,
    artifact: &str,
    hint: Option<Arc<Base>>,
) -> Result<(Arc<Checkpoint>, Arc<Base>)> {
    let delta = Head::delta(db, artifact)?;
    let id = delta.as_ref().map_or(artifact, |(id, _)| id).to_owned();
    let codec = Codec::workspace(config, context, &id)?;
    // Hints come exclusively from this handle or its parent in the same
    // activation. Match the exact authenticated bytes before sharing RAM.
    let base = if let Some(base) = hint.filter(|base| base.id == id) {
        base.verify(db)?;
        base
    } else {
        let bytes = Head::read(db, &id, codec.max_bytes())?;
        asyncrt::try_blocking(move || {
            let digest = digest(&SHA256, &bytes);
            let len = bytes.len();
            let state = Arc::new(codec.open_base(bytes)?);
            Ok::<_, anyhow::Error>(Arc::new(Base {
                id,
                digest,
                bytes: len,
                state,
            }))
        })?
        .await??
    };
    let Some((_, data)) = delta else {
        return Ok((base.state.clone(), base));
    };
    let overlay = Codec::workspace(config, context, artifact)?.delta(&base.id);
    asyncrt::try_blocking(move || {
        let mut change = overlay.open(data)?;
        change.memory = base.state.memory.apply(&change.memory)?;
        let saved = Arc::new(change);
        Ok((saved, base))
    })?
    .await?
}

pub(super) async fn seal(
    config: &Config,
    context: &Context,
    state: Checkpoint,
    stats: super::CheckpointStats,
    base: Option<Arc<Base>>,
) -> Result<Commit> {
    let artifact = store::id()?;
    let codec = Codec::workspace(config, context, &artifact)?;
    let mut nonces = [0; 24];
    asyncrt::rng("unkernel.workspace.checkpoint").try_fill_bytes(&mut nonces)?;
    asyncrt::try_blocking(move || {
        let start = asyncrt::instant();
        if let Some(base) = base {
            if let Some(memory) = base.state.memory.workspace_delta(&state.memory)? {
                let change = Checkpoint {
                    memory,
                    template_charge: None,
                    ..state
                };
                let bytes = codec
                    .clone()
                    .delta(&base.id)
                    .seal(&change, nonces[..12].try_into()?)?;
                if bytes.len() <= store::CHUNK && bytes.len() < base.bytes {
                    return Ok(Commit {
                        seal: start.elapsed(),
                        stats,
                        artifact,
                        bytes,
                        base,
                    });
                }
            }
        }
        // Rebase high churn with an independent nonce even if we already
        // encrypted a candidate delta.
        let bytes = codec.seal(&state, nonces[12..].try_into()?)?;
        let base = Base::new(artifact.clone(), state, &bytes)?;
        Ok(Commit {
            seal: start.elapsed(),
            stats,
            artifact,
            bytes,
            base,
        })
    })?
    .await?
}
