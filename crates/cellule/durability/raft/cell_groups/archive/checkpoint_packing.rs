// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded archive objects retain the original physical wire-part boundaries.
use super::{wire, CellGroupCheckpointError, CHUNK_BYTES, CONTAINER_BYTES};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

type Result<T> = std::result::Result<T, CellGroupCheckpointError>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Fragment {
    pub part: wire::Part,
    pub offset: u64,
    pub length: u64,
    pub bytes: u64,
}

#[derive(Default)]
pub(super) struct Packed {
    pub parts: Vec<Fragment>,
    pub bytes: Vec<u8>,
}

pub(super) struct Packer {
    pending: Packed,
    metadata: Packed,
    before: Vec<usize>,
    // Payload fragments so far; bundled metadata is placed between them.
    payloads: usize,
    bundle: bool,
    shared: bool,
    parts: usize,
    bytes: u64,
    max_parts: usize,
    max_bytes: u64,
}

pub(super) fn bundle_metadata(cells: u32) -> bool {
    cells >= 8
}

/// In a small group each image is an object of its own, so an unchanged one is
/// inherited alone. From this size on, images that fit share containers: the
/// number of requests then follows the group's bytes, not its cells.
const SHARED_CELLS: u32 = 16;

/// The largest image that shares a container.
const SHARED_IMAGE_BYTES: u64 = CONTAINER_BYTES as u64 / 4;

/// Whether a shared container may end before this cell. Taking the boundary
/// from the cell's name keeps later containers unchanged when an earlier image
/// grows, so the next checkpoint still inherits them.
fn boundary(cell: &str) -> bool {
    Sha256::digest(cell.as_bytes())[0] % 8 == 0
}

impl Packer {
    pub fn new(max_parts: usize, max_bytes: u64, cells: u32) -> Self {
        Self {
            pending: Packed::default(),
            metadata: Packed::default(),
            before: Vec::new(),
            payloads: 0,
            // Amortize a separate metadata read across several payloads.
            bundle: bundle_metadata(cells),
            shared: cells >= SHARED_CELLS,
            parts: 0,
            bytes: 0,
            max_parts,
            max_bytes,
        }
    }

    pub fn push(
        &mut self,
        chunk: wire::Chunk,
        emit: &mut impl FnMut(Packed) -> Result<()>,
    ) -> Result<()> {
        self.parts = self
            .parts
            .checked_add(1)
            .filter(|n| *n <= self.max_parts)
            .ok_or(CellGroupCheckpointError::Limit)?;
        self.bytes = self
            .bytes
            .checked_add(chunk.bytes.len() as u64)
            .filter(|n| *n <= self.max_bytes)
            .ok_or(CellGroupCheckpointError::Limit)?;
        if chunk.bytes.is_empty() || chunk.bytes.len() > CHUNK_BYTES {
            return Err(CellGroupCheckpointError::Limit);
        }
        // The authenticated tree page contains child commitments, so it can
        // change while this cell's entire SQLite image remains identical.
        // Keep one bounded metadata object. Beyond it use ordinary ordered
        // chunks, never a second unbounded staging buffer.
        if self.bundle && is_metadata(&chunk.part) {
            if self.metadata.bytes.len() + chunk.bytes.len() <= CONTAINER_BYTES {
                self.before.push(self.payloads);
                self.metadata.append(chunk);
                return Ok(());
            }
            self.bundle = false;
        }
        // Keep each payload on its own grid. A variable-length manifest or
        // page must not shift the boundaries of a large image's containers.
        let same = self
            .pending
            .parts
            .last()
            .is_none_or(|previous| compatible(&previous.part, &chunk.part));
        // Keep compact streams packed where there is no separate metadata
        // object. Start large images on their own boundary in either layout.
        let compact = self.before.is_empty()
            && self.pending.parts.last().is_some_and(|previous| {
                matches!(
                    previous.part,
                    wire::Part::Page { .. } | wire::Part::ExtentManifest { .. }
                )
            })
            && !matches!(chunk.part, wire::Part::Page { .. })
            && chunk.length <= CHUNK_BYTES as u64
            && self.pending.bytes.len() + chunk.bytes.len() <= CHUNK_BYTES;
        let joins = same || compact || self.shares(&chunk);
        if !joins || self.pending.bytes.len() + chunk.bytes.len() > CONTAINER_BYTES {
            self.flush(emit)?;
        }
        self.pending.append(chunk);
        self.payloads += 1;
        Ok(())
    }

    /// Whether this image starts in the container of the ones before it. Only
    /// whole small images share: a large one keeps its own grid on both sides.
    fn shares(&self, next: &wire::Chunk) -> bool {
        let Some(cell) = payload(&next.part).filter(|_| self.shared && next.offset == 0) else {
            return false;
        };
        let bytes = self.pending.bytes.len() as u64;
        next.length <= SHARED_IMAGE_BYTES
            && bytes + next.length <= CONTAINER_BYTES as u64
            && !(bytes >= SHARED_IMAGE_BYTES && boundary(cell))
            && self.pending.parts.iter().all(|before| {
                payload(&before.part).is_some() && before.length <= SHARED_IMAGE_BYTES
            })
    }

    fn flush(&mut self, emit: &mut impl FnMut(Packed) -> Result<()>) -> Result<()> {
        if !self.pending.parts.is_empty() {
            emit(std::mem::take(&mut self.pending))?;
        }
        Ok(())
    }

    pub fn finish(mut self, emit: &mut impl FnMut(Packed) -> Result<()>) -> Result<Vec<usize>> {
        self.flush(emit)?;
        if !self.before.is_empty() {
            emit(self.metadata)?;
        }
        Ok(self.before)
    }
}

impl Packed {
    fn append(&mut self, chunk: wire::Chunk) {
        self.parts.push(Fragment {
            part: chunk.part,
            offset: chunk.offset,
            length: chunk.length,
            bytes: chunk.bytes.len() as u64,
        });
        // Geometric Vec growth from a non-power-of-two first fragment can
        // otherwise retain almost twice the admitted container size.
        let needed = self.bytes.len() + chunk.bytes.len();
        if needed > self.bytes.capacity() {
            self.bytes
                .reserve_exact(needed.next_power_of_two() - self.bytes.len());
        }
        self.bytes.extend_from_slice(&chunk.bytes);
    }
}

// Merge the verified final object back into the original stream, one
// metadata fragment at a time. Positions count payload fragments.
pub(super) fn ordered<T>(
    data: impl Iterator<Item = T>,
    metadata: impl Iterator<Item = T>,
    before: impl Iterator<Item = usize>,
) -> impl Iterator<Item = T> {
    let mut data = data;
    let mut pages = before.zip(metadata).peekable();
    let mut ordinal = 0;
    std::iter::from_fn(move || {
        if pages.peek().is_some_and(|(at, _)| *at == ordinal) {
            return pages.next().map(|(_, page)| page);
        }
        let chunk = data.next()?;
        ordinal += 1;
        Some(chunk)
    })
}

pub(super) fn is_metadata(part: &wire::Part) -> bool {
    matches!(
        part,
        wire::Part::Header | wire::Part::Page { .. } | wire::Part::ExtentManifest { .. }
    )
}

/// The cell whose image bytes this part carries.
fn payload(part: &wire::Part) -> Option<&str> {
    match part {
        wire::Part::Materialized { cell } | wire::Part::Extent { cell, .. } => Some(cell),
        _ => None,
    }
}

fn compatible(before: &wire::Part, after: &wire::Part) -> bool {
    use wire::Part::*;
    match (before, after) {
        (Header, Header) | (Page { .. }, Page { .. }) => true,
        (Header, _) | (_, Header) => false,
        (Page { .. }, _) | (_, Page { .. }) => false,
        (ExtentManifest { .. }, Extent { .. }) => false,
        (
            Materialized { cell: a } | ExtentManifest { cell: a } | Extent { cell: a, .. },
            Materialized { cell: b } | ExtentManifest { cell: b } | Extent { cell: b, .. },
        ) => a == b,
    }
}

// Even the shortest valid fragment needs these JSON fields. This bound
// deliberately excludes object descriptors and all surrounding index bytes.
pub(super) const MIN_FRAGMENT_BYTES: usize =
    br#"{"part":{"kind":"Page"},"offset":0,"length":1,"bytes":1}"#.len();

/// Pass one verified object through the bounded channel without allocating
/// every owned wire chunk at once. Validate the complete span before handing
/// even the first fragment to a seed sink or receiver.
pub(super) struct Fragments {
    parts: std::vec::IntoIter<Fragment>,
    bytes: bytes::Bytes,
}

pub(super) fn unpack(parts: Vec<Fragment>, bytes: bytes::Bytes) -> Result<Fragments> {
    let mut remaining = bytes.len();
    for part in &parts {
        let length = usize::try_from(part.bytes).map_err(|_| CellGroupCheckpointError::Limit)?;
        remaining = remaining
            .checked_sub(length)
            .filter(|_| length != 0)
            .ok_or(CellGroupCheckpointError::Invalid("packed fragment bounds"))?;
    }
    if remaining != 0 || parts.is_empty() {
        return Err(CellGroupCheckpointError::Invalid("packed fragment length"));
    }
    Ok(Fragments {
        parts: parts.into_iter(),
        bytes,
    })
}

/// `ordered` for a consumer that receives payload containers one by one: it
/// takes the metadata due before each payload fragment from here.
pub(super) struct Merge {
    metadata: std::iter::Peekable<std::iter::Zip<std::vec::IntoIter<usize>, Metadata>>,
    payloads: usize,
}

type Metadata = std::iter::Flatten<std::option::IntoIter<Fragments>>;

impl Merge {
    pub fn new(before: Vec<usize>, metadata: Option<Fragments>) -> Self {
        Self {
            metadata: before
                .into_iter()
                .zip(metadata.into_iter().flatten())
                .peekable(),
            payloads: 0,
        }
    }

    /// The next metadata fragment that precedes the next payload fragment.
    pub fn due(&mut self) -> Option<wire::Chunk> {
        let payloads = self.payloads;
        self.metadata
            .next_if(|(at, _)| *at == payloads)
            .map(|(_, chunk)| chunk)
    }

    /// One payload fragment was delivered.
    pub fn delivered(&mut self) {
        self.payloads += 1;
    }
}

impl Iterator for Fragments {
    type Item = wire::Chunk;

    fn next(&mut self) -> Option<Self::Item> {
        let part = self.parts.next()?;
        let length = part.bytes as usize;
        // unpack checked every conversion and the sum against this exact body.
        let body = self.bytes.split_to(length);
        Some(wire::Chunk {
            part: part.part,
            offset: part.offset,
            length: part.length,
            bytes: body.to_vec(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn fragment(offset: u64, bytes: u64) -> Fragment {
        Fragment {
            part: wire::Part::Header,
            offset,
            length: 3,
            bytes,
        }
    }

    #[test]
    fn metadata_spill_and_large_images_preserve_fragment_order() {
        let mut packer = Packer::new(128, 6 * CONTAINER_BYTES as u64, 12);
        let mut packed = Vec::new();
        let mut emit = |item| {
            packed.push(item);
            Ok(())
        };
        let per_container = CONTAINER_BYTES / CHUNK_BYTES;
        let mut raw = Vec::new();
        for i in 0..3 * per_container + 3 {
            let part = match i {
                0 => wire::Part::Header,
                1..=33 => wire::Part::Materialized { cell: "a".into() },
                _ => wire::Part::Page {
                    digest: [i as u8; 32],
                },
            };
            let bytes = vec![i as u8; CHUNK_BYTES];
            raw.push(i as u8);
            packer
                .push(
                    wire::Chunk {
                        part,
                        offset: 0,
                        length: CHUNK_BYTES as u64,
                        bytes,
                    },
                    &mut emit,
                )
                .unwrap();
        }
        let before = packer.finish(&mut emit).unwrap();
        assert_eq!(before.len(), per_container);
        let metadata = packed.pop().unwrap();
        assert_eq!(metadata.bytes.len(), CONTAINER_BYTES);
        assert_eq!(packed[0].bytes.len(), CONTAINER_BYTES);
        assert_eq!(packed[1].bytes.len(), CONTAINER_BYTES);
        assert_eq!(packed[2].bytes.len(), CHUNK_BYTES);
        let rebuilt: Vec<_> = rebuild(packed, Some(metadata), before)
            .into_iter()
            .map(|chunk| chunk.bytes[0])
            .collect();
        assert_eq!(rebuilt, raw);
    }

    /// Both consumers of an index must see the original stream.
    fn rebuild(
        packed: Vec<Packed>,
        metadata: Option<Packed>,
        before: Vec<usize>,
    ) -> Vec<wire::Chunk> {
        let split = |v: Packed| unpack(v.parts, v.bytes.into()).unwrap();
        let expected: Vec<_> = ordered(
            packed.iter().flat_map(|object| &object.parts),
            metadata.iter().flat_map(|object| &object.parts),
            before.iter().copied(),
        )
        .map(|part| (part.part.clone(), part.offset))
        .collect();
        let mut merge = Merge::new(before, metadata.map(split));
        let mut rebuilt = Vec::new();
        rebuilt.extend(std::iter::from_fn(|| merge.due()));
        for object in packed {
            for chunk in split(object) {
                rebuilt.push(chunk);
                merge.delivered();
                rebuilt.extend(std::iter::from_fn(|| merge.due()));
            }
        }
        let order: Vec<_> = rebuilt
            .iter()
            .map(|chunk| (chunk.part.clone(), chunk.offset))
            .collect();
        assert_eq!(order, expected);
        rebuilt
    }

    /// One image per cell, each behind its own metadata, as a capture emits it.
    fn pack(images: &[(String, usize)]) -> (Vec<Packed>, Packed, Vec<usize>, Vec<u8>) {
        let mut packer = Packer::new(4096, 64 * CONTAINER_BYTES as u64, images.len() as u32);
        let mut packed = Vec::new();
        let mut raw = Vec::new();
        let mut emit = |item| {
            packed.push(item);
            Ok(())
        };
        for (at, (cell, length)) in images.iter().enumerate() {
            let manifest = wire::Part::ExtentManifest { cell: cell.clone() };
            let extent = wire::Part::Extent {
                cell: cell.clone(),
                ordinal: 0,
                digest: [at as u8; 32],
            };
            for (part, body) in [
                (manifest, vec![at as u8; 40]),
                (extent, vec![!(at as u8); *length]),
            ] {
                for (index, bytes) in body.chunks(CHUNK_BYTES).enumerate() {
                    raw.extend_from_slice(bytes);
                    let chunk = wire::Chunk {
                        part: part.clone(),
                        offset: (index * CHUNK_BYTES) as u64,
                        length: body.len() as u64,
                        bytes: bytes.to_vec(),
                    };
                    packer.push(chunk, &mut emit).unwrap();
                }
            }
        }
        let before = packer.finish(&mut emit).unwrap();
        let metadata = packed.pop().unwrap();
        (packed, metadata, before, raw)
    }

    fn images(cells: usize, length: usize) -> Vec<(String, usize)> {
        (0..cells)
            .map(|n| (format!("cell-{n:03}"), length))
            .collect()
    }

    #[test]
    fn many_small_images_share_containers_and_few_keep_their_own() {
        let small = 76 * 1024;
        let (packed, metadata, before, raw) = pack(&images(80, small));
        // Eighty images fill at least six containers. Name boundaries may end
        // one early, but never below a quarter of the container.
        assert!((6..=24).contains(&packed.len()), "{}", packed.len());
        for object in &packed[..packed.len() - 1] {
            assert!(object.bytes.len() >= CONTAINER_BYTES / 4);
            assert!(object.bytes.len() <= CONTAINER_BYTES);
        }
        // No image is split across two objects.
        for object in &packed {
            assert_eq!(object.parts[0].offset, 0);
            let last = object.parts.last().unwrap();
            assert_eq!(last.offset + last.bytes, last.length);
        }
        let rebuilt = rebuild(packed, Some(metadata), before);
        assert_eq!(
            rebuilt
                .into_iter()
                .flat_map(|c| c.bytes)
                .collect::<Vec<_>>(),
            raw
        );

        let few = SHARED_CELLS as usize - 1;
        assert_eq!(pack(&images(few, small)).0.len(), few);
    }

    #[test]
    fn one_grown_image_changes_only_nearby_containers() {
        let mut cells = images(400, 24 * 1024);
        let digests = |packed: &[Packed]| -> std::collections::BTreeSet<[u8; 32]> {
            packed
                .iter()
                .map(|object| Sha256::digest(&object.bytes).into())
                .collect()
        };
        let before = digests(&pack(&cells).0);
        cells[3].1 += 8192;
        let after = digests(&pack(&cells).0);
        assert!(before.len() > 8);
        assert!(before.difference(&after).count() <= 4);
    }

    #[test]
    fn a_large_image_never_shares_its_containers() {
        let mut cells = images(20, 24 * 1024);
        cells[7].1 = 2 * CONTAINER_BYTES + 1000;
        let (packed, metadata, before, raw) = pack(&cells);
        let large: Vec<_> = packed
            .iter()
            .filter(|object| {
                object
                    .parts
                    .iter()
                    .any(|p| payload(&p.part) == Some("cell-007"))
            })
            .collect();
        assert_eq!(large.len(), 3);
        for object in large {
            assert!(object
                .parts
                .iter()
                .all(|p| payload(&p.part) == Some("cell-007")));
        }
        let rebuilt = rebuild(packed, Some(metadata), before);
        assert_eq!(
            rebuilt
                .into_iter()
                .flat_map(|c| c.bytes)
                .collect::<Vec<_>>(),
            raw
        );
    }

    #[test]
    fn fragment_stream_validates_the_complete_span_before_delivery() {
        let body = Bytes::from_static(b"abc");
        for parts in [
            vec![],
            vec![fragment(0, 0), fragment(0, 3)],
            vec![fragment(0, 1)],
            vec![fragment(0, 1), fragment(1, u64::MAX)],
        ] {
            assert!(unpack(parts, body.clone()).is_err());
        }
        let mut stream = unpack(vec![fragment(0, 1), fragment(1, 2)], body).unwrap();
        let first = stream.next().unwrap();
        assert_eq!(first.bytes, b"a");
        let second = stream.next().unwrap();
        assert_eq!(second.offset, 1);
        assert_eq!(second.bytes, b"bc");
        assert!(stream.next().is_none());
    }
}
