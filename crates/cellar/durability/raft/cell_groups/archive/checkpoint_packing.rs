// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded archive objects retain the original physical wire-part boundaries.
use super::{wire, CellGroupCheckpointError, CHUNK_BYTES, CONTAINER_BYTES};
use serde::{Deserialize, Serialize};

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
    emitted: usize,
    bundle: bool,
    parts: usize,
    bytes: u64,
    max_parts: usize,
    max_bytes: u64,
}

pub(super) fn bundle_metadata(cells: u32) -> bool {
    cells >= 8
}

impl Packer {
    pub fn new(max_parts: usize, max_bytes: u64, cells: u32) -> Self {
        Self {
            pending: Packed::default(),
            metadata: Packed::default(),
            before: Vec::new(),
            emitted: 0,
            // Amortize a separate metadata read across several payloads.
            bundle: bundle_metadata(cells),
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
            self.flush(emit)?;
            if self.metadata.bytes.len() + chunk.bytes.len() <= CONTAINER_BYTES {
                self.before.push(self.emitted);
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
        if !(same || compact) || self.pending.bytes.len() + chunk.bytes.len() > CONTAINER_BYTES {
            self.flush(emit)?;
        }
        self.pending.append(chunk);
        Ok(())
    }

    fn flush(&mut self, emit: &mut impl FnMut(Packed) -> Result<()>) -> Result<()> {
        if !self.pending.parts.is_empty() {
            emit(std::mem::take(&mut self.pending))?;
            self.emitted += 1;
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
// metadata fragment at a time. Positions count complete payload objects.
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

impl Fragments {
    // Split the already verified metadata body without copying all of its
    // fragments. Only the next wire chunk needs an owned buffer.
    pub fn sections(mut self) -> impl Iterator<Item = Self> {
        std::iter::from_fn(move || {
            let part = self.parts.next()?;
            let bytes = self.bytes.split_to(part.bytes as usize);
            Some(Self {
                parts: vec![part].into_iter(),
                bytes,
            })
        })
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
        let split = |v: Packed| unpack(v.parts, v.bytes.into()).unwrap();
        let rebuilt: Vec<_> = ordered(
            packed.into_iter().map(split),
            split(metadata).sections(),
            before.into_iter(),
        )
        .flatten()
        .map(|part| part.bytes[0])
        .collect();
        assert_eq!(rebuilt, raw);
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
