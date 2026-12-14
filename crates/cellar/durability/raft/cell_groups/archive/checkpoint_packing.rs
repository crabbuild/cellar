// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Bounded archive objects retain the original physical wire-part boundaries.
use super::{wire, CellGroupCheckpointError, CHUNK_BYTES};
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

pub(super) struct Packed {
    pub parts: Vec<Fragment>,
    pub bytes: Vec<u8>,
}

pub(super) struct Packer {
    pending: Packed,
    parts: usize,
    bytes: u64,
    max_parts: usize,
    max_bytes: u64,
}

impl Packer {
    pub fn new(max_parts: usize, max_bytes: u64) -> Self {
        Self {
            pending: Packed {
                parts: Vec::new(),
                bytes: Vec::new(),
            },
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
        // Keep cell payloads independent. A shared tree page may precede its
        // image, but the next tree page starts a new object's dependency set.
        let same = self
            .pending
            .parts
            .last()
            .is_none_or(|previous| compatible(&previous.part, &chunk.part));
        if self.pending.bytes.len() + chunk.bytes.len() > CHUNK_BYTES || !same {
            self.finish(emit)?;
        }
        self.pending.parts.push(Fragment {
            part: chunk.part,
            offset: chunk.offset,
            length: chunk.length,
            bytes: chunk.bytes.len() as u64,
        });
        if self.pending.bytes.capacity() == 0 {
            self.pending.bytes = Vec::with_capacity(CHUNK_BYTES);
        }
        self.pending.bytes.extend_from_slice(&chunk.bytes);
        Ok(())
    }

    pub fn finish(&mut self, emit: &mut impl FnMut(Packed) -> Result<()>) -> Result<()> {
        if !self.pending.parts.is_empty() {
            emit(Packed {
                parts: std::mem::take(&mut self.pending.parts),
                bytes: std::mem::take(&mut self.pending.bytes),
            })?;
        }
        Ok(())
    }
}

fn compatible(before: &wire::Part, after: &wire::Part) -> bool {
    use wire::Part::*;
    match (before, after) {
        (Header, Header) | (Page { .. }, Page { .. }) => true,
        (Header, _) | (_, Header) => false,
        (Page { .. }, _) => true,
        (_, Page { .. }) => false,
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
