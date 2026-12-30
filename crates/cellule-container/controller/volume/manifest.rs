// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Requests, receipts and the immutable manifest of one sealed volume cut.
use super::profile::{self, VolumeProfile, PERMISSION_BITS};
use anyhow::{ensure, Context as _, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

/// Fixed-size identifiers travel as lowercase hex in requests and manifests.
pub(super) mod hex_bytes {
    use serde::{de::Error as _, Deserialize as _, Deserializer, Serializer};

    pub fn serialize<S: Serializer, const N: usize>(
        bytes: &[u8; N],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex::encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>, const N: usize>(
        deserializer: D,
    ) -> Result<[u8; N], D::Error> {
        let text = String::deserialize(deserializer)?;
        let mut bytes = [0u8; N];
        hex::decode_to_slice(&text, &mut bytes).map_err(D::Error::custom)?;
        ensure_lower(&text).map_err(D::Error::custom)?;
        Ok(bytes)
    }

    pub(in crate::controller::volume) fn ensure_lower(text: &str) -> Result<(), &'static str> {
        if text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            Ok(())
        } else {
            Err("identifiers use lowercase hex")
        }
    }
}

mod hex_option {
    use serde::{de::Error as _, Deserialize as _, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        bytes: &Option<[u8; 32]>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match bytes {
            Some(bytes) => serializer.serialize_str(&hex::encode(bytes)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<[u8; 32]>, D::Error> {
        let Some(text) = Option::<String>::deserialize(deserializer)? else {
            return Ok(None);
        };
        let mut bytes = [0u8; 32];
        hex::decode_to_slice(&text, &mut bytes).map_err(D::Error::custom)?;
        super::hex_bytes::ensure_lower(&text).map_err(D::Error::custom)?;
        Ok(Some(bytes))
    }
}

fn token(value: &str, maximum: usize) -> bool {
    (1..=maximum).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'-'))
}

fn digest64(value: &str) -> bool {
    value.len() == 64 && hex_bytes::ensure_lower(value).is_ok()
}

/// A Docker volume name owned by the custody driver.
pub fn validate_volume_name(name: &str) -> Result<()> {
    ensure!(
        (2..=255).contains(&name.len())
            && name.as_bytes()[0].is_ascii_alphanumeric()
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-')),
        "invalid provider volume name"
    );
    Ok(())
}

/// The cell binding whose volume a checkpoint captures. Custody records these
/// fields in the manifest; the controller verifies them against its claim.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointScope {
    /// Exact cell history key, including cluster, namespace and incarnation.
    pub history: String,
    pub binding: String,
    pub generation: u64,
    /// The original create request of this binding generation.
    pub create_request: String,
    /// The immutable engine resource that mounted the volume.
    pub resource: String,
    /// The admitted controller configuration digest.
    pub controller: String,
    /// The effective durability minimum: `quorum` or `s3`.
    pub durability: String,
}

impl CheckpointScope {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            token(&self.history, 512)
                && token(&self.binding, 128)
                && self.generation > 0
                && token(&self.create_request, 128)
                && token(&self.resource, 128)
                && digest64(&self.controller)
                && matches!(self.durability.as_str(), "quorum" | "s3"),
            "invalid provider-volume checkpoint scope"
        );
        Ok(())
    }
}

/// Close write admission and capture one sealed cut. The canonical bytes bind
/// the original operation to the exact binding, physical volume and profile.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointRequest {
    #[serde(with = "hex_bytes")]
    pub operation: [u8; 16],
    pub volume: String,
    #[serde(with = "hex_bytes")]
    pub instance: [u8; 32],
    pub scope: CheckpointScope,
    #[serde(with = "hex_bytes")]
    pub profile: [u8; 32],
    /// The original deadline limits entry to a new physical capture.
    pub expires_unix_ms: u64,
}

impl CheckpointRequest {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.operation != [0; 16] && self.instance != [0; 32] && self.expires_unix_ms > 0,
            "invalid provider-volume checkpoint identity"
        );
        validate_volume_name(&self.volume)?;
        self.scope.validate()
    }

    pub fn digest(&self) -> Result<[u8; 32]> {
        domain_digest(b"cellule-volume-checkpoint-request-1\0", self)
    }
}

/// Install a selected manifest into a fresh, isolated volume instance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    #[serde(with = "hex_bytes")]
    pub operation: [u8; 16],
    /// Destination Docker volume name.
    pub volume: String,
    /// The destination creation token, journaled by the controller first.
    #[serde(with = "hex_bytes")]
    pub token: [u8; 16],
    pub manifest: ManifestReference,
    /// The checkpoint operation and scope named by the selected receipt.
    #[serde(with = "hex_bytes")]
    pub checkpoint: [u8; 16],
    pub source: CheckpointScope,
    /// The fresh binding that will own the restored volume.
    pub destination: CheckpointScope,
    pub expires_unix_ms: u64,
}

impl RestoreRequest {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.operation != [0; 16]
                && self.token != [0; 16]
                && self.checkpoint != [0; 16]
                && self.expires_unix_ms > 0,
            "invalid provider-volume restore identity"
        );
        validate_volume_name(&self.volume)?;
        self.source.validate()?;
        self.destination.validate()?;
        ensure!(
            self.source.history != self.destination.history,
            "restore requires a fresh destination history"
        );
        self.manifest.validate()
    }

    pub fn digest(&self) -> Result<[u8; 32]> {
        domain_digest(b"cellule-volume-restore-request-1\0", self)
    }
}

fn domain_digest(domain: &[u8], value: &impl Serialize) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(serde_json::to_vec(value)?);
    Ok(hash.finalize().into())
}

/// An immutable, content-addressed manifest object.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestReference {
    #[serde(with = "hex_bytes")]
    pub sha256: [u8; 32],
    pub length: u64,
}

impl ManifestReference {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.length > 0 && self.length <= 256 * 1024 * 1024,
            "invalid provider-volume manifest reference"
        );
        Ok(())
    }
}

/// The completed checkpoint outcome. A retry under the original operation
/// returns these exact bytes after the manifest and every chunk are durable.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointReceipt {
    #[serde(with = "hex_bytes")]
    pub operation: [u8; 16],
    #[serde(with = "hex_bytes")]
    pub request: [u8; 32],
    #[serde(with = "hex_bytes")]
    pub authority: [u8; 16],
    pub volume: String,
    #[serde(with = "hex_bytes")]
    pub instance: [u8; 32],
    /// The custody journal position at which write admission was sealed.
    pub sealed: u64,
    /// The source binding recorded in the manifest. A restore names it.
    pub scope: CheckpointScope,
    pub manifest: ManifestReference,
    pub entries: u32,
    pub chunks: u32,
    pub total_bytes: u64,
}

/// The completed restore outcome: the new, still isolated instance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreReceipt {
    #[serde(with = "hex_bytes")]
    pub operation: [u8; 16],
    #[serde(with = "hex_bytes")]
    pub request: [u8; 32],
    #[serde(with = "hex_bytes")]
    pub authority: [u8; 16],
    pub volume: String,
    #[serde(with = "hex_bytes")]
    pub instance: [u8; 32],
    pub manifest: ManifestReference,
    pub entries: u32,
    pub total_bytes: u64,
    /// The custody journal position of the durable install record.
    pub installed: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    Directory,
    File,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkRef {
    #[serde(with = "hex_bytes")]
    pub sha256: [u8; 32],
    pub length: u32,
}

/// One captured directory or regular file below the volume root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestEntry {
    pub path: String,
    pub kind: EntryKind,
    /// Permission bits only.
    pub mode: u32,
    pub modified_sec: i64,
    pub modified_nsec: u32,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "hex_option")]
    pub sha256: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chunks: Vec<ChunkRef>,
}

/// The independently durable description of a sealed cut. Entries are sorted
/// by path bytes, so each directory precedes everything beneath it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeManifest {
    pub format: u8,
    #[serde(with = "hex_bytes")]
    pub authority: [u8; 16],
    #[serde(with = "hex_bytes")]
    pub instance: [u8; 32],
    #[serde(with = "hex_bytes")]
    pub operation: [u8; 16],
    #[serde(with = "hex_bytes")]
    pub request: [u8; 32],
    pub scope: CheckpointScope,
    pub profile: VolumeProfile,
    pub sealed: u64,
    pub total_bytes: u64,
    pub entries: Vec<ManifestEntry>,
}

impl VolumeManifest {
    pub fn encode(&self) -> Result<(Vec<u8>, ManifestReference)> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)?;
        ensure!(
            bytes.len() <= self.profile.max_manifest_bytes as usize,
            "provider-volume manifest exceeds its profile"
        );
        let reference = ManifestReference {
            sha256: Sha256::digest(&bytes).into(),
            length: u64::try_from(bytes.len())?,
        };
        Ok((bytes, reference))
    }

    /// Verify the exact object bytes against their reference before decoding.
    pub fn decode(bytes: &[u8], reference: &ManifestReference) -> Result<Self> {
        reference.validate()?;
        ensure!(
            u64::try_from(bytes.len())? == reference.length
                && <[u8; 32]>::from(Sha256::digest(bytes)) == reference.sha256,
            "provider-volume manifest differs from its reference"
        );
        let manifest: Self =
            serde_json::from_slice(bytes).context("decode provider-volume manifest")?;
        manifest.validate()?;
        ensure!(
            bytes.len() <= manifest.profile.max_manifest_bytes as usize,
            "provider-volume manifest exceeds its profile"
        );
        Ok(manifest)
    }

    pub fn chunk_count(&self) -> usize {
        self.entries.iter().map(|entry| entry.chunks.len()).sum()
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.format == 1
                && self.authority != [0; 16]
                && self.instance != [0; 32]
                && self.operation != [0; 16],
            "invalid provider-volume manifest identity"
        );
        self.profile.validate()?;
        self.scope.validate()?;
        let profile = &self.profile;
        ensure!(
            self.entries.len() <= profile.max_entries as usize,
            "provider-volume manifest exceeds its entry bound"
        );
        let mut directories = BTreeSet::new();
        let mut previous: Option<&str> = None;
        let mut total = 0u64;
        for entry in &self.entries {
            profile.check_path(&entry.path)?;
            ensure!(
                previous.is_none_or(|previous| previous.as_bytes() < entry.path.as_bytes()),
                "provider-volume manifest entries are not strictly sorted"
            );
            previous = Some(&entry.path);
            match profile::parent(&entry.path) {
                Some(parent) => ensure!(
                    directories.contains(parent),
                    "provider-volume entry lacks a declared directory parent"
                ),
                None => ensure!(
                    !profile::reserved(&entry.path),
                    "provider-volume manifest contains a provider-owned path"
                ),
            }
            ensure!(
                entry.mode & !PERMISSION_BITS == 0 && entry.modified_nsec < 1_000_000_000,
                "invalid provider-volume entry metadata"
            );
            match entry.kind {
                EntryKind::Directory => {
                    ensure!(
                        entry.size == 0 && entry.sha256.is_none() && entry.chunks.is_empty(),
                        "provider-volume directory carries file content"
                    );
                    directories.insert(entry.path.as_str());
                }
                EntryKind::File => {
                    ensure!(
                        entry.sha256.is_some() && entry.size <= profile.max_file_bytes,
                        "invalid provider-volume file entry"
                    );
                    check_chunks(entry, profile.chunk_bytes)?;
                    total = total
                        .checked_add(entry.size)
                        .context("provider-volume size overflow")?;
                }
            }
        }
        ensure!(
            total == self.total_bytes && total <= profile.max_total_bytes,
            "provider-volume manifest size differs from its entries"
        );
        Ok(())
    }
}

fn check_chunks(entry: &ManifestEntry, chunk_bytes: u32) -> Result<()> {
    let chunk = u64::from(chunk_bytes);
    let expected = entry.size.div_ceil(chunk);
    ensure!(
        u64::try_from(entry.chunks.len())? == expected,
        "provider-volume file has the wrong chunk count"
    );
    for (index, reference) in entry.chunks.iter().enumerate() {
        let offset = u64::try_from(index)? * chunk;
        let length = (entry.size - offset).min(chunk);
        ensure!(
            u64::from(reference.length) == length,
            "provider-volume chunk length differs from its file layout"
        );
    }
    Ok(())
}
