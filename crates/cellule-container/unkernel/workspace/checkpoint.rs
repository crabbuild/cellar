// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! At most one delta per head. A new delta always describes the changes
//! since the immutable full capture, never since an intermediate delta.
use super::{
    store::{self, Head},
    Codec, Config,
};
use crate::unkernel::{wasm::Checkpoint, Unkernel};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{CellIdentity, Context, Storage},
};
use rand::RngCore;
use ring::digest::{digest, Digest, SHA256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(in crate::unkernel) struct Base {
    pub(super) id: String,
    cell: CellIdentity,
    state: Arc<Checkpoint>,
    digest: Digest,
    bytes: usize,
}

impl Base {
    fn new(
        id: String,
        cell: CellIdentity,
        mut state: Checkpoint,
        bytes: &[u8],
    ) -> Result<Arc<Self>> {
        state.memory.freeze()?;
        Ok(Arc::new(Self {
            id,
            cell,
            state: Arc::new(state),
            digest: digest(&SHA256, bytes),
            bytes: bytes.len(),
        }))
    }

    // Never publish a new dependency on a missing or changed object.
    pub(super) fn verify(&self, db: &Storage) -> Result<()> {
        let mut hash = ring::digest::Context::new(&SHA256);
        Head::parts(db, &self.id, self.bytes, |part| hash.update(&part))?;
        ensure!(
            hash.finish().as_ref() == self.digest.as_ref(),
            "workspace base changed"
        );
        Ok(())
    }

    pub(super) fn cacheable(&self) -> bool {
        self.state.memory.retained() <= 64 * 1024 * 1024
    }

    // A freshly claimed child has no handle hint. Look only among the
    // provider's bounded resident slots. Never pin a base between calls.
    fn resident(provider: &Unkernel, cell: &CellIdentity, id: &str) -> Option<Arc<Self>> {
        let domain = Arc::as_ptr(&asyncrt::services()) as usize;
        let candidates: Vec<_> = provider
            .host
            .slots
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, slot)| {
                key.domain == domain
                    && key.epoch == cell.epoch
                    && key.scope == cell.scope
                    && slot.workspace.is_some()
            })
            .filter_map(|(_, slot)| slot.current())
            .collect();
        candidates
            .into_iter()
            .filter(|run| run.running())
            .filter_map(|run| run.wasm().ok()?.resident_base())
            .find(|base| base.id == id && &base.cell == cell)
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
    provider: &Unkernel,
    context: &Context,
    db: &Storage,
    artifact: &str,
    hint: Option<Arc<Base>>,
) -> Result<(Arc<Checkpoint>, Arc<Base>)> {
    let delta = Head::delta(db, artifact)?;
    let id = delta.as_ref().map_or(artifact, |(id, _)| id).to_owned();
    let config = &provider.host.config;
    let cell = context.identity().context("missing workspace cell")?;
    let codec = Codec::workspace(config, context, &id)?;
    let overlay = match delta {
        Some((_, data)) => Some((
            Codec::workspace(config, context, artifact)?.delta(&id),
            data,
        )),
        None => None,
    };
    // Sharing RAM never replaces checking all durable bytes. The delta
    // still requires independent authentication against this exact base.
    let resident = hint
        .filter(|base| base.id == id && &base.cell == cell)
        .or_else(|| Base::resident(provider, cell, &id));
    if let Some(base) = resident {
        let Some((codec, data)) = overlay else {
            base.verify(db)?;
            return Ok((base.state.clone(), base));
        };
        // Verify the stored base while the immutable resident copy is used
        // to decode its delta. Join the worker even on verification failure.
        let state = base.state.clone();
        let decoding = asyncrt::try_blocking(move || apply(&state, codec, data))?;
        let verified = base.verify(db);
        let decoded = decoding.await;
        verified?;
        return Ok((decoded??, base));
    }

    // Keep the cold base and its optional delta on a single worker. Release
    // base decoder scratch before charging the delta, even under pressure.
    let bytes = Head::read(db, &id, codec.max_bytes())?;
    let cell = cell.clone();
    asyncrt::try_blocking(move || {
        let base = Arc::new(Base {
            id,
            cell,
            digest: digest(&SHA256, &bytes),
            bytes: bytes.len(),
            state: Arc::new(codec.open_base(bytes)?),
        });
        let saved = match overlay {
            Some((codec, data)) => apply(&base.state, codec, data)?,
            None => base.state.clone(),
        };
        Ok((saved, base))
    })?
    .await?
}

fn apply(base: &Checkpoint, codec: Codec, data: Vec<u8>) -> Result<Arc<Checkpoint>> {
    let mut change = codec.open(data)?;
    change.memory = base.memory.apply(&change.memory)?;
    Ok(Arc::new(change))
}

pub(super) async fn seal(
    config: &Config,
    context: &Context,
    state: Checkpoint,
    stats: super::CheckpointStats,
    base: Option<Arc<Base>>,
) -> Result<Commit> {
    let artifact = store::id()?;
    let cell = context
        .identity()
        .context("missing workspace cell")?
        .clone();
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
        let base = Base::new(artifact.clone(), cell, state, &bytes)?;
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
