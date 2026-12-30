// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::manifest::{
    CellImageGeometry, CellManifestLeaf, EffectSummary, ManifestError, ManifestLimits,
};
use crate::raft::{
    hosting::{ImageCommitment, LtxImage},
    json::JsonWriter,
};
use cellule_logic::{cell_group::*, consensus::*};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[cfg(test)]
#[path = "page_wire_tests.rs"]
mod tests;

const MAGIC: &[u8; 8] = b"CLRCGM01";
pub(super) const MAX_PAGE_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PageRef {
    pub digest: [u8; 32],
    pub height: u8,
    pub cells: u32,
    pub pending_calls: u64,
    pub last_mutation_index: u64,
    pub last_mutation_term: u64,
    // Required even when null: internal marker-1 hard cutover, no old reader.
    #[serde(deserialize_with = "required_due")]
    pub next_due_unix_millis: Option<u64>,
}

fn required_due<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    Option::<u64>::deserialize(deserializer)
}

pub(super) struct Page {
    pub leaf: CellManifestLeaf,
    pub left: Option<PageRef>,
    pub right: Option<PageRef>,
}

impl Page {
    pub fn reference(
        &self,
        bytes: &[u8],
        limits: ManifestLimits,
    ) -> Result<PageRef, ManifestError> {
        self.children().summary(&self.leaf, digest(bytes), limits)
    }

    fn children(&self) -> Children {
        Children {
            left: self.left,
            right: self.right,
        }
    }
}

/// The subtrees of a page, which come after its leaf in the encoding.
#[derive(Clone, Copy)]
pub(super) struct Children {
    pub left: Option<PageRef>,
    pub right: Option<PageRef>,
}

impl Children {
    /// The reference that `encode` gives a page of `leaf` with these children.
    pub fn reference(
        &self,
        leaf: &CellManifestLeaf,
        hash: &LeafHash,
        limits: ManifestLimits,
    ) -> Result<PageRef, ManifestError> {
        let mut json = JsonWriter::new(Vec::with_capacity(TYPICAL_CHILDREN_BYTES));
        write_children(&mut json, *self).map_err(|_| ManifestError::Invalid("page encoding"))?;
        let children = json.into_bytes();
        if hash.bytes + children.len() > MAX_PAGE_BYTES {
            return Err(ManifestError::Limit);
        }
        let mut page = hash.state.clone();
        page.update(&children);
        self.summary(leaf, page.finalize().into(), limits)
    }

    fn summary(
        &self,
        leaf: &CellManifestLeaf,
        digest: [u8; 32],
        limits: ManifestLimits,
    ) -> Result<PageRef, ManifestError> {
        let height = |p: Option<PageRef>| p.map_or(0, |p| p.height);
        let count = |p: Option<PageRef>| p.map_or(0, |p| p.cells);
        for child in [self.left, self.right].into_iter().flatten() {
            if child.height == 0
                || child.height > limits.max_depth
                || child.cells == 0
                || child.cells > limits.max_cells
                || child.last_mutation_index == 0
                || child.last_mutation_term == 0
                || child.last_mutation_index >= u64::MAX - 2
                || child.last_mutation_term >= u64::MAX - 2
                || child
                    .next_due_unix_millis
                    .is_some_and(|due| due > i64::MAX as u64)
            {
                return Err(ManifestError::Invalid("child bounds"));
            }
        }
        if height(self.left).abs_diff(height(self.right)) > 1 {
            return Err(ManifestError::Invalid("unbalanced page"));
        }
        let height = height(self.left)
            .max(height(self.right))
            .checked_add(1)
            .ok_or(ManifestError::Limit)?;
        let cells = count(self.left)
            .checked_add(count(self.right))
            .and_then(|n| n.checked_add(1))
            .ok_or(ManifestError::Limit)?;
        if height > limits.max_depth || cells > limits.max_cells {
            return Err(ManifestError::Limit);
        }
        let mut latest = leaf.last_mutation;
        for child in [self.left, self.right].into_iter().flatten() {
            let next = LogPosition {
                index: LogIndex::new(child.last_mutation_index),
                term: Term::new(child.last_mutation_term),
            };
            if (next.index < latest.index && next.term > latest.term)
                || (next.index > latest.index && next.term < latest.term)
                || (next.index == latest.index && next.term != latest.term)
            {
                return Err(ManifestError::Invalid("subtree mutation order"));
            }
            if next.index > latest.index {
                latest = next;
            }
        }
        Ok(PageRef {
            digest,
            height,
            cells,
            pending_calls: leaf
                .effects
                .pending_calls
                .checked_add(self.left.map_or(0, |p| p.pending_calls))
                .and_then(|n| n.checked_add(self.right.map_or(0, |p| p.pending_calls)))
                .ok_or(ManifestError::Limit)?,
            last_mutation_index: latest.index.get(),
            last_mutation_term: latest.term.get(),
            next_due_unix_millis: [
                leaf.effects.next_due_unix_millis(),
                self.left.and_then(|p| p.next_due_unix_millis),
                self.right.and_then(|p| p.next_due_unix_millis),
            ]
            .into_iter()
            .flatten()
            .min(),
        })
    }
}

/// The stored shape. `encode` gives the same bytes as this type's
/// `Serialize`, which only the tests use, to check exactly that.
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
#[serde(deny_unknown_fields)]
struct WirePage {
    enrollment: super::EnrollmentRecord,
    schema: [u8; 32],
    cluster: [u8; 16],
    namespace: [u8; 16],
    cell: String,
    incarnation: [u8; 16],
    sequence: u64,
    commitment: ImageCommitment,
    epoch: u64,
    txid: u64,
    checksum: u64,
    geometry: CellImageGeometry,
    mutation_index: u64,
    mutation_term: u64,
    witness: WireWitness,
    effects: EffectSummary,
    left: Option<PageRef>,
    right: Option<PageRef>,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
#[serde(deny_unknown_fields)]
struct WireWitness {
    cluster: [u8; 16],
    namespace: [u8; 16],
    group: [u8; 16],
    incarnation: [u8; 16],
    index: u64,
    term: u64,
    proposal: [u8; 16],
}

#[cfg(test)]
impl From<CommitWitness> for WireWitness {
    fn from(witness: CommitWitness) -> Self {
        Self {
            cluster: witness.group.cluster.bytes(),
            namespace: witness.group.namespace.bytes(),
            group: witness.group.group.bytes(),
            incarnation: witness.group.incarnation.bytes(),
            index: witness.position.index.get(),
            term: witness.position.term.get(),
            proposal: witness.proposal.bytes(),
        }
    }
}

impl TryFrom<WireWitness> for CommitWitness {
    type Error = ManifestError;

    fn try_from(wire: WireWitness) -> Result<Self, Self::Error> {
        let invalid = |_| ManifestError::Invalid("cell commit witness");
        Ok(Self {
            group: GroupHistory {
                cluster: ClusterId::new(wire.cluster).map_err(invalid)?,
                namespace: NamespaceId::new(wire.namespace).map_err(invalid)?,
                group: GroupId::new(wire.group).map_err(invalid)?,
                incarnation: IncarnationId::new(wire.incarnation).map_err(invalid)?,
            },
            position: LogPosition {
                index: LogIndex::new(wire.index),
                term: Term::new(wire.term),
            },
            proposal: ProposalId::new(wire.proposal).map_err(invalid)?,
        })
    }
}

fn page_hash(bytes: &[u8]) -> Sha256 {
    let mut hash = Sha256::new();
    hash.update(b"cellule-cell-group-manifest-page-1\0");
    hash.update(bytes);
    hash
}

pub(super) fn digest(bytes: &[u8]) -> [u8; 32] {
    page_hash(bytes).finalize().into()
}

/// The part of a page's digest that its leaf decides. The children come last
/// in a page, so a change below the leaf hashes only them again.
pub(super) struct LeafHash {
    state: Sha256,
    bytes: usize,
}

pub(super) fn hash_leaf(
    leaf: &CellManifestLeaf,
    route: &GroupRoute,
) -> Result<LeafHash, ManifestError> {
    let bytes = encode_leaf(leaf, route)?.into_bytes();
    Ok(LeafHash {
        state: page_hash(&bytes),
        bytes: bytes.len(),
    })
}

/// Bytes most pages need. A cell's name can make one larger.
const TYPICAL_PAGE_BYTES: usize = 3 * 1024;
const TYPICAL_CHILDREN_BYTES: usize = 1024;

pub(super) fn encode(
    page: &Page,
    route: &GroupRoute,
    limits: ManifestLimits,
) -> Result<(Vec<u8>, PageRef), ManifestError> {
    let mut json = encode_leaf(&page.leaf, route)?;
    write_children(&mut json, page.children())
        .map_err(|_| ManifestError::Invalid("page encoding"))?;
    let bytes = json.into_bytes();
    if bytes.len() > MAX_PAGE_BYTES {
        return Err(ManifestError::Limit);
    }
    let reference = page.reference(&bytes, limits)?;
    Ok((bytes, reference))
}

/// A page up to its children. Every committed write encodes one leaf on each
/// replica to learn its page's digest.
fn encode_leaf(leaf: &CellManifestLeaf, route: &GroupRoute) -> Result<JsonWriter, ManifestError> {
    leaf.validate(route)?;
    let commitment = LtxImage::try_from(leaf.version.image)
        .map_err(|_| ManifestError::Invalid("image commitment"))?
        .commitment;
    let mut bytes = Vec::with_capacity(TYPICAL_PAGE_BYTES);
    bytes.extend_from_slice(MAGIC);
    let mut json = JsonWriter::new(bytes);
    write_leaf(&mut json, leaf, commitment, route)
        .map_err(|_| ManifestError::Invalid("page encoding"))?;
    Ok(json)
}

fn write_leaf(
    json: &mut JsonWriter,
    leaf: &CellManifestLeaf,
    commitment: ImageCommitment,
    route: &GroupRoute,
) -> serde_json::Result<()> {
    let (history, image) = (&leaf.version.history, &leaf.version.image);
    json.raw(r#"{"enrollment":"#);
    leaf.enrollment.write_json(json)?;
    json.raw(r#","schema":"#)
        .bytes(&route.schema_digest)
        .raw(r#","cluster":"#)
        .bytes(&history.cluster.bytes())
        .raw(r#","namespace":"#)
        .bytes(&history.namespace.bytes())
        .raw(r#","cell":"#)
        .value(history.cell.as_str())?
        .raw(r#","incarnation":"#)
        .bytes(&history.incarnation.bytes())
        .raw(r#","sequence":"#)
        .value(&leaf.version.sequence.get())?
        .raw(r#","commitment":"#)
        .value(&commitment)?
        .raw(r#","epoch":"#)
        .value(&image.epoch)?
        .raw(r#","txid":"#)
        .value(&image.txid)?
        .raw(r#","checksum":"#)
        .value(&image.checksum)?
        .raw(r#","geometry":"#)
        .value(&leaf.geometry)?
        .raw(r#","mutation_index":"#)
        .value(&leaf.last_mutation.index.get())?
        .raw(r#","mutation_term":"#)
        .value(&leaf.last_mutation.term.get())?
        .raw(r#","witness":"#);
    write_witness(json, &leaf.witness)?;
    json.raw(r#","effects":"#).value(&leaf.effects)?;
    Ok(())
}

/// The rest of a page. A committed write encodes only this for the ancestors of
/// the cell it changed.
fn write_children(json: &mut JsonWriter, children: Children) -> serde_json::Result<()> {
    for (name, child) in [
        (r#","left":"#, children.left),
        (r#","right":"#, children.right),
    ] {
        json.raw(name);
        match child {
            Some(child) => write_reference(json, &child)?,
            None => {
                json.raw("null");
            }
        }
    }
    json.raw("}");
    Ok(())
}

fn write_witness(json: &mut JsonWriter, witness: &CommitWitness) -> serde_json::Result<()> {
    json.raw(r#"{"cluster":"#)
        .bytes(&witness.group.cluster.bytes())
        .raw(r#","namespace":"#)
        .bytes(&witness.group.namespace.bytes())
        .raw(r#","group":"#)
        .bytes(&witness.group.group.bytes())
        .raw(r#","incarnation":"#)
        .bytes(&witness.group.incarnation.bytes())
        .raw(r#","index":"#)
        .value(&witness.position.index.get())?
        .raw(r#","term":"#)
        .value(&witness.position.term.get())?
        .raw(r#","proposal":"#)
        .bytes(&witness.proposal.bytes())
        .raw("}");
    Ok(())
}

/// Append the bytes that `PageRef`'s `Serialize` gives.
pub(super) fn write_reference(
    json: &mut JsonWriter,
    reference: &PageRef,
) -> serde_json::Result<()> {
    json.raw(r#"{"digest":"#)
        .bytes(&reference.digest)
        .raw(r#","height":"#)
        .value(&reference.height)?
        .raw(r#","cells":"#)
        .value(&reference.cells)?
        .raw(r#","pending_calls":"#)
        .value(&reference.pending_calls)?
        .raw(r#","last_mutation_index":"#)
        .value(&reference.last_mutation_index)?
        .raw(r#","last_mutation_term":"#)
        .value(&reference.last_mutation_term)?
        .raw(r#","next_due_unix_millis":"#)
        .value(&reference.next_due_unix_millis)?
        .raw("}");
    Ok(())
}

pub(super) fn decode(
    bytes: &[u8],
    route: &GroupRoute,
    limits: ManifestLimits,
) -> Result<Page, ManifestError> {
    // Reject length before JSON allocation. The schema has no unbounded vectors
    // or recursive fields; serde's recursion limit remains enabled.
    if bytes.len() > MAX_PAGE_BYTES {
        return Err(ManifestError::Limit);
    }
    if !bytes.starts_with(MAGIC) {
        return Err(ManifestError::Invalid("page domain"));
    }
    let wire: WirePage = serde_json::from_slice(&bytes[MAGIC.len()..])
        .map_err(|_| ManifestError::Invalid("page decoding"))?;
    if wire.schema != route.schema_digest {
        return Err(ManifestError::Invalid("page schema"));
    }
    let history = CellHistory {
        cluster: ClusterId::new(wire.cluster).map_err(|_| ManifestError::Invalid("cluster"))?,
        namespace: NamespaceId::new(wire.namespace)
            .map_err(|_| ManifestError::Invalid("namespace"))?,
        cell: CellId::new(wire.cell).map_err(|_| ManifestError::Invalid("cell ID"))?,
        incarnation: IncarnationId::new(wire.incarnation)
            .map_err(|_| ManifestError::Invalid("incarnation"))?,
    };
    let image = LtxImage {
        epoch: wire.epoch,
        txid: wire.txid,
        checksum: wire.checksum,
        commitment: wire.commitment,
    };
    let page = Page {
        leaf: CellManifestLeaf {
            enrollment: wire.enrollment,
            version: CellVersion {
                history,
                sequence: MutationSequence::new(wire.sequence)
                    .map_err(|_| ManifestError::Invalid("sequence"))?,
                image: image.into(),
            },
            geometry: wire.geometry,
            last_mutation: LogPosition {
                index: LogIndex::new(wire.mutation_index),
                term: Term::new(wire.mutation_term),
            },
            witness: wire.witness.try_into()?,
            effects: wire.effects,
        },
        left: wire.left,
        right: wire.right,
    };
    if encode(&page, route, limits)?.0 != bytes {
        return Err(ManifestError::Invalid("noncanonical page"));
    }
    Ok(page)
}
