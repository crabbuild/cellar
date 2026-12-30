// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded marker-1 encoding. LTX bytes retain their upstream representation.

use cellule_logic::consensus::{
    ClusterId, GroupId, GroupScope, IncarnationId, NamespaceId, ProposalId,
};
use cellule_ltx::internal::{ExtentRootReference, ImageRoot};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;

const MAGIC: &[u8; 4] = b"CLRF";
const MARKER: u32 = 1;
const PREFIX: usize = 20;
const DIGEST_LEN: usize = 32;

// Wire markers remain 1. The immutable namespace identity also binds member
// metadata so incompatible binaries cannot attach to the same namespace.
const PROTOCOL: &str =
    "cellule-raft-ltx-1/members-1/seeds-1/s3-1/repairs-1/nodes-1/bundles-1/fleet-1/enrollment-1/node-probes-1/birth-admission-1/managed-genesis-1/group-reservations-1/birth-inventory-1/namespace-import-1/fleet-namespaces-1/catalog-trust-1/fleet-admission-1/fleet-quorum-1/fleet-cuts-1/empty-archives-1/archive-cuts-1/fleet-finalization-1/fleet-stop-1/fleet-stop-rpc-1/capacity-readiness-1/resource-reservations-1/physical-inventory-1/fleet-removal-1/resource-movement-1/movement-completion-1/node-isolation-1/isolated-removal-1/images-1/fenced-movement-1/fleet-execution-1/aborted-movement-1/topology-bindings-1/topology-intent-1/config-tails-1/restart-stop-1/restart-return-1/restart-resume-1/maintenance-operator-1/stop-consent-refresh-1/extent-owners-1/operator-lifecycle-1/extent-fleet-proofs-1/failure-recovery-1/cell-group-fleet-1/group-import-1/partition-cancellation-1/partition-placement-1/seed-lineage-1";

/// Bounds apply before decoding the header or copying any payload. The LTX
/// decoder must additionally enforce these bounds on actual decoded pages;
/// declarations in this envelope are never a substitute for that check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnvelopeLimits {
    pub max_header_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_files: usize,
    pub max_decoded_bytes: u64,
    pub max_pages: u64,
}

impl Default for EnvelopeLimits {
    fn default() -> Self {
        Self {
            max_header_bytes: 64 * 1024,
            max_payload_bytes: 16 * 1024 * 1024,
            max_files: 64,
            max_decoded_bytes: 64 * 1024 * 1024,
            max_pages: 131_072,
        }
    }
}

impl EnvelopeLimits {
    pub fn validate(self) -> Result<(), ProtocolError> {
        if self.max_header_bytes == 0
            || self.max_header_bytes > 1024 * 1024
            || self.max_payload_bytes == 0
            || self.max_payload_bytes > 64 * 1024 * 1024
            || self.max_files == 0
            || self.max_files > 1024
            || self.max_decoded_bytes == 0
            || self.max_decoded_bytes > 256 * 1024 * 1024
            || self.max_pages == 0
            || self.max_pages > 524_288
        {
            return Err(ProtocolError::Limit);
        }
        Ok(())
    }
}

/// A complete image commitment. Hash domains and physical owners stay distinct;
/// an extent root must never be interpreted as a full-file SHA-256 digest.
/// Neither variant by itself establishes a local seal or native authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireCommitment", into = "WireCommitment")]
pub enum ImageCommitment {
    Sha256([u8; 32]),
    Extents(ExtentRootReference),
}

impl ImageCommitment {
    /// Materialized owners must refuse a root they cannot independently replay.
    pub(crate) fn sha256(self) -> Result<[u8; 32], ProtocolError> {
        match self {
            Self::Sha256(digest) => Ok(digest),
            Self::Extents(_) => Err(ProtocolError::Identity),
        }
    }

    fn same_kind(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Sha256(_), Self::Sha256(_)) | (Self::Extents(_), Self::Extents(_))
        )
    }
}

impl From<[u8; 32]> for ImageCommitment {
    fn from(digest: [u8; 32]) -> Self {
        Self::Sha256(digest)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum WireCommitment {
    #[serde(rename = "sha256")]
    Sha256 { digest: String },
    #[serde(rename = "extents")]
    Extents { root: String, manifest_bytes: u32 },
}

impl From<ImageCommitment> for WireCommitment {
    fn from(commitment: ImageCommitment) -> Self {
        match commitment {
            ImageCommitment::Sha256(digest) => Self::Sha256 {
                digest: hex::encode(digest),
            },
            ImageCommitment::Extents(reference) => Self::Extents {
                root: hex::encode(reference.root().bytes()),
                manifest_bytes: reference.encoded_length(),
            },
        }
    }
}

impl TryFrom<WireCommitment> for ImageCommitment {
    type Error = ProtocolError;

    fn try_from(value: WireCommitment) -> Result<Self, Self::Error> {
        Ok(match value {
            WireCommitment::Sha256 { digest } => Self::Sha256(decode_hex(&digest)?),
            WireCommitment::Extents {
                root,
                manifest_bytes,
            } => Self::Extents(
                ExtentRootReference::new(ImageRoot::from_bytes(decode_hex(&root)?), manifest_bytes)
                    .map_err(|_| ProtocolError::Identity)?,
            ),
        })
    }
}

/// LTX position and independent image commitment. NoChecksum LTX still requires
/// its exact base/result commitment and the corresponding physical verifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LtxImage {
    pub epoch: u64,
    pub txid: u64,
    pub checksum: u64,
    pub commitment: ImageCommitment,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LtxUpdate {
    pub min_txid: u64,
    pub max_txid: u64,
    pub page_count: u64,
    pub decoded_bytes: u64,
    pub bytes: Vec<u8>,
}

/// One atomic data proposal, potentially containing several complete LTX files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CellUpdate {
    pub scope: GroupScope,
    pub application_digest: [u8; 32],
    pub proposal: ProposalId,
    pub base: LtxImage,
    pub result: LtxImage,
    pub files: Vec<LtxUpdate>,
}

impl CellUpdate {
    pub fn encode(&self, limits: EnvelopeLimits) -> Result<Vec<u8>, ProtocolError> {
        limits.validate()?;
        self.validate(limits)?;
        let mut offset = 0_u64;
        let mut spans = Vec::with_capacity(self.files.len());
        for file in &self.files {
            spans.push(WireFile {
                offset: offset.into(),
                length: (file.bytes.len() as u64).into(),
                min_txid: file.min_txid.into(),
                max_txid: file.max_txid.into(),
                page_count: file.page_count.into(),
                decoded_bytes: file.decoded_bytes.into(),
            });
            offset = offset
                .checked_add(file.bytes.len() as u64)
                .ok_or(ProtocolError::Limit)?;
        }
        let header = WireHeader {
            protocol: protocol_digest(),
            scope: WireScope::from(&self.scope),
            application_digest: hex::encode(self.application_digest),
            proposal: hex::encode(self.proposal.bytes()),
            base: self.base.into(),
            result: self.result.into(),
            files: spans,
        };
        let header = serde_json::to_vec(&header).map_err(|_| ProtocolError::Header)?;
        if header.len() > limits.max_header_bytes {
            return Err(ProtocolError::Limit);
        }
        let length = PREFIX
            .checked_add(header.len())
            .and_then(|n| n.checked_add(offset as usize))
            .and_then(|n| n.checked_add(DIGEST_LEN))
            .ok_or(ProtocolError::Limit)?;
        let mut bytes = Vec::with_capacity(length);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&MARKER.to_be_bytes());
        bytes.extend_from_slice(&(header.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&offset.to_be_bytes());
        bytes.extend_from_slice(&header);
        for file in &self.files {
            bytes.extend_from_slice(&file.bytes);
        }
        let digest = Sha256::digest(&bytes);
        bytes.extend_from_slice(&digest);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8], limits: EnvelopeLimits) -> Result<Self, ProtocolError> {
        limits.validate()?;
        if bytes.len() < PREFIX + DIGEST_LEN || &bytes[..4] != MAGIC {
            return Err(ProtocolError::Framing);
        }
        let read_u32 = |start| -> Result<u32, ProtocolError> {
            Ok(u32::from_be_bytes(
                bytes[start..start + 4]
                    .try_into()
                    .map_err(|_| ProtocolError::Framing)?,
            ))
        };
        if read_u32(4)? != MARKER {
            return Err(ProtocolError::Protocol);
        }
        let header_len = read_u32(8)? as usize;
        let payload_len = u64::from_be_bytes(
            bytes[12..20]
                .try_into()
                .map_err(|_| ProtocolError::Framing)?,
        );
        if header_len > limits.max_header_bytes || payload_len > limits.max_payload_bytes as u64 {
            return Err(ProtocolError::Limit);
        }
        let payload_start = PREFIX.checked_add(header_len).ok_or(ProtocolError::Limit)?;
        let end = payload_start
            .checked_add(payload_len as usize)
            .ok_or(ProtocolError::Limit)?;
        if end.checked_add(DIGEST_LEN) != Some(bytes.len()) {
            return Err(ProtocolError::Framing);
        }
        if Sha256::digest(&bytes[..end])[..] != bytes[end..] {
            return Err(ProtocolError::Digest);
        }
        // Derive rejects duplicate named fields; deny_unknown_fields prevents
        // peers from assuming support for an unrecognized required contract.
        let header: WireHeader = serde_json::from_slice(&bytes[PREFIX..payload_start])
            .map_err(|_| ProtocolError::Header)?;
        if header.protocol != protocol_digest() {
            return Err(ProtocolError::Protocol);
        }
        if header.files.is_empty() || header.files.len() > limits.max_files {
            return Err(ProtocolError::Limit);
        }
        let mut expected_offset = 0_u64;
        let mut files = Vec::with_capacity(header.files.len());
        for file in header.files {
            let offset = file.offset.value()?;
            let length = file.length.value()?;
            let next = offset.checked_add(length).ok_or(ProtocolError::Limit)?;
            if offset != expected_offset || length == 0 || next > payload_len {
                return Err(ProtocolError::FileTable);
            }
            files.push(LtxUpdate {
                min_txid: file.min_txid.value()?,
                max_txid: file.max_txid.value()?,
                page_count: file.page_count.value()?,
                decoded_bytes: file.decoded_bytes.value()?,
                bytes: bytes[payload_start + offset as usize..payload_start + next as usize]
                    .to_vec(),
            });
            expected_offset = next;
        }
        if expected_offset != payload_len {
            return Err(ProtocolError::FileTable);
        }
        let update = Self {
            scope: header.scope.decode()?,
            application_digest: decode_hex(&header.application_digest)?,
            proposal: ProposalId::new(decode_hex(&header.proposal)?)
                .map_err(|_| ProtocolError::Identity)?,
            base: header.base.decode()?,
            result: header.result.decode()?,
            files,
        };
        update.validate(limits)?;
        Ok(update)
    }

    fn validate(&self, limits: EnvelopeLimits) -> Result<(), ProtocolError> {
        self.scope.validate().map_err(|_| ProtocolError::Identity)?;
        if self.base.epoch == 0
            || self.base.epoch != self.result.epoch
            || self.result.txid <= self.base.txid
            || !self.base.commitment.same_kind(self.result.commitment)
        {
            return Err(ProtocolError::Chain);
        }
        if self.files.is_empty() || self.files.len() > limits.max_files {
            return Err(ProtocolError::Limit);
        }
        let mut txid = self.base.txid;
        let (mut encoded, mut decoded, mut pages) = (0_u64, 0_u64, 0_u64);
        for file in &self.files {
            if txid.checked_add(1) != Some(file.min_txid)
                || file.max_txid < file.min_txid
                || file.bytes.is_empty()
            {
                return Err(ProtocolError::Chain);
            }
            txid = file.max_txid;
            encoded = encoded
                .checked_add(file.bytes.len() as u64)
                .ok_or(ProtocolError::Limit)?;
            decoded = decoded
                .checked_add(file.decoded_bytes)
                .ok_or(ProtocolError::Limit)?;
            pages = pages
                .checked_add(file.page_count)
                .ok_or(ProtocolError::Limit)?;
        }
        if txid != self.result.txid {
            return Err(ProtocolError::Chain);
        }
        if encoded > limits.max_payload_bytes as u64
            || decoded > limits.max_decoded_bytes
            || pages > limits.max_pages
        {
            return Err(ProtocolError::Limit);
        }
        Ok(())
    }
}

pub(crate) fn protocol_identity() -> [u8; 32] {
    Sha256::digest(PROTOCOL.as_bytes()).into()
}

fn protocol_digest() -> String {
    hex::encode(protocol_identity())
}

fn decode_hex<const N: usize>(value: &str) -> Result<[u8; N], ProtocolError> {
    if value.len() != 2 * N
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(ProtocolError::Header);
    }
    let mut bytes = [0; N];
    hex::decode_to_slice(value, &mut bytes).map_err(|_| ProtocolError::Header)?;
    Ok(bytes)
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct Decimal(String);

impl From<u64> for Decimal {
    fn from(value: u64) -> Self {
        Self(value.to_string())
    }
}

impl Decimal {
    fn value(&self) -> Result<u64, ProtocolError> {
        if self.0.is_empty()
            || self.0.len() > 20
            || !self.0.bytes().all(|byte| byte.is_ascii_digit())
            || (self.0.len() > 1 && self.0.starts_with('0'))
        {
            return Err(ProtocolError::Header);
        }
        self.0.parse().map_err(|_| ProtocolError::Header)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireHeader {
    protocol: String,
    scope: WireScope,
    application_digest: String,
    proposal: String,
    base: WireImage,
    result: WireImage,
    files: Vec<WireFile>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WireScope {
    cluster: String,
    namespace: String,
    cell: String,
    group: String,
    incarnation: String,
}

impl From<&GroupScope> for WireScope {
    fn from(scope: &GroupScope) -> Self {
        Self {
            cluster: hex::encode(scope.cluster.bytes()),
            namespace: hex::encode(scope.namespace.bytes()),
            cell: scope.cell.clone(),
            group: hex::encode(scope.group.bytes()),
            incarnation: hex::encode(scope.incarnation.bytes()),
        }
    }
}

impl WireScope {
    pub(crate) fn cell(&self) -> &str {
        &self.cell
    }

    pub(crate) fn decode(self) -> Result<GroupScope, ProtocolError> {
        Ok(GroupScope {
            cluster: ClusterId::new(decode_hex(&self.cluster)?)
                .map_err(|_| ProtocolError::Identity)?,
            namespace: NamespaceId::new(decode_hex(&self.namespace)?)
                .map_err(|_| ProtocolError::Identity)?,
            cell: self.cell,
            group: GroupId::new(decode_hex(&self.group)?).map_err(|_| ProtocolError::Identity)?,
            incarnation: IncarnationId::new(decode_hex(&self.incarnation)?)
                .map_err(|_| ProtocolError::Identity)?,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireImage {
    epoch: Decimal,
    txid: Decimal,
    checksum: Decimal,
    commitment: ImageCommitment,
}

impl From<LtxImage> for WireImage {
    fn from(image: LtxImage) -> Self {
        Self {
            epoch: image.epoch.into(),
            txid: image.txid.into(),
            checksum: image.checksum.into(),
            commitment: image.commitment,
        }
    }
}

impl WireImage {
    fn decode(self) -> Result<LtxImage, ProtocolError> {
        Ok(LtxImage {
            epoch: self.epoch.value()?,
            txid: self.txid.value()?,
            checksum: self.checksum.value()?,
            commitment: self.commitment,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireFile {
    offset: Decimal,
    length: Decimal,
    min_txid: Decimal,
    max_txid: Decimal,
    page_count: Decimal,
    decoded_bytes: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtocolError {
    Framing,
    Protocol,
    Header,
    Digest,
    Identity,
    FileTable,
    Chain,
    Limit,
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid Raft update envelope: {self:?}")
    }
}

impl std::error::Error for ProtocolError {}
