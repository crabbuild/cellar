// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable, content-addressed manifest and chunk objects for volume cuts.
use super::manifest::{ChunkRef, ManifestReference, VolumeManifest};
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use object_store::{path::Path, ObjectStore, PutMode, PutOptions, PutPayload};
use sha2::{Digest, Sha256};
use std::sync::Arc;

/// Object storage for sealed volume cuts. Keys are SHA-256 digests, so an
/// existing object is reused only after its bytes verify against its key.
#[derive(Clone)]
pub struct VolumeStore {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
}

impl VolumeStore {
    /// `prefix` isolates this custody authority's objects within the store.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<Self> {
        let prefix = Path::parse(prefix).context("invalid provider-volume store prefix")?;
        ensure!(
            prefix.parts().count() > 0,
            "provider-volume objects require an isolated store prefix"
        );
        Ok(Self { store, prefix })
    }

    fn path(&self, kind: &str, digest: &[u8; 32]) -> Path {
        self.prefix.child(kind).child(hex::encode(digest))
    }

    async fn read_exact(&self, path: &Path, length: u64, digest: &[u8; 32]) -> Result<Bytes> {
        let result = self.store.get(path).await?;
        ensure!(
            result.meta.size == length,
            "provider-volume object {path} has an unexpected length"
        );
        let bytes = result.bytes().await?;
        ensure!(
            u64::try_from(bytes.len())? == length
                && <[u8; 32]>::from(Sha256::digest(&bytes)) == *digest,
            "provider-volume object {path} differs from its digest"
        );
        Ok(bytes)
    }

    async fn put_immutable(&self, path: Path, bytes: Bytes, digest: &[u8; 32]) -> Result<()> {
        let length = u64::try_from(bytes.len())?;
        match self
            .store
            .put_opts(
                &path,
                PutPayload::from(bytes),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) => Ok(()),
            // An earlier attempt or another cut stored this content. Reuse it
            // only after the existing bytes verify against the key.
            Err(object_store::Error::AlreadyExists { .. }) => {
                self.read_exact(&path, length, digest).await.map(drop)
            }
            Err(error) => Err(error).context("store provider-volume object"),
        }
    }

    pub async fn put_chunk(&self, digest: [u8; 32], bytes: Bytes) -> Result<()> {
        ensure!(
            <[u8; 32]>::from(Sha256::digest(&bytes)) == digest,
            "provider-volume chunk differs from its digest"
        );
        self.put_immutable(self.path("chunks", &digest), bytes, &digest)
            .await
    }

    pub async fn get_chunk(&self, chunk: &ChunkRef) -> Result<Bytes> {
        self.read_exact(
            &self.path("chunks", &chunk.sha256),
            u64::from(chunk.length),
            &chunk.sha256,
        )
        .await
    }

    pub async fn put_manifest(&self, manifest: &VolumeManifest) -> Result<ManifestReference> {
        let (bytes, reference) = manifest.encode()?;
        self.put_immutable(
            self.path("manifests", &reference.sha256),
            Bytes::from(bytes),
            &reference.sha256,
        )
        .await?;
        Ok(reference)
    }

    pub async fn get_manifest(&self, reference: &ManifestReference) -> Result<VolumeManifest> {
        reference.validate()?;
        let bytes = self
            .read_exact(
                &self.path("manifests", &reference.sha256),
                reference.length,
                &reference.sha256,
            )
            .await?;
        VolumeManifest::decode(&bytes, reference)
    }
}
