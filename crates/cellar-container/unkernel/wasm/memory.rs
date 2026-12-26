// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Immutable runs of guest RAM. Only the parked kernel can identify free pages.
//! The authenticated portable stream still contains exactly the configured RAM
//! length, with zeroes in the holes. Never trust offsets from an artifact.
use super::host;
use anyhow::{ensure, Result};
use std::io::{Read, Write};
use wasmtime::SharedMemory;

const PAGE: usize = 4096;
static ZERO: [u8; 65536] = [0; 65536];

#[derive(Debug, PartialEq)]
pub(in crate::unkernel) struct Memory {
    size: usize,
    runs: Vec<(usize, Vec<u8>)>,
}

fn pages(
    size: usize,
    free: &[u8],
    bits: usize,
) -> impl Iterator<Item = std::ops::Range<usize>> + '_ {
    let mut start = None;
    (0..=size.div_ceil(PAGE)).filter_map(move |page| {
        let at = (page * PAGE).min(size);
        // Unreported pages (including a partial last page) must be retained.
        if at == size || (page < bits && free[page / 8] & (1 << (page % 8)) != 0) {
            start.take().map(|begin| begin..at)
        } else {
            start.get_or_insert(at);
            None
        }
    })
}

impl Memory {
    pub(super) fn capture(memory: &SharedMemory, map: usize, bits: usize) -> Result<Self> {
        let size = memory.data_size();
        let bits = if map == 0 { 0 } else { bits.min(size / PAGE) };
        let free = if bits == 0 {
            Vec::new()
        } else {
            host::read(memory, map, bits.div_ceil(8))?
        };
        let mut runs = Vec::new();
        for range in pages(size, &free, bits) {
            runs.push((range.start, host::read(memory, range.start, range.len())?));
        }
        Ok(Self { size, runs })
    }

    pub(in crate::unkernel) fn len(&self) -> usize {
        self.size
    }

    pub(in crate::unkernel) fn retained(&self) -> usize {
        self.runs.iter().map(|(_, bytes)| bytes.len()).sum()
    }

    fn visit(&self, mut write: impl FnMut(usize, &[u8], bool) -> Result<()>) -> Result<()> {
        let mut offset = 0;
        for (start, bytes) in self
            .runs
            .iter()
            .map(|(p, b)| (*p, b.as_slice()))
            .chain([(self.size, &[][..])])
        {
            while offset < start {
                let n = (start - offset).min(ZERO.len());
                write(offset, &ZERO[..n], true)?;
                offset += n;
            }
            if !bytes.is_empty() {
                write(start, bytes, false)?;
                offset += bytes.len();
            }
        }
        Ok(())
    }

    pub(super) fn restore(&self, memory: &SharedMemory, initialized: usize) -> Result<()> {
        ensure!(memory.data_size() == self.size, "snapshot size mismatch");
        // Fresh shared memory is zero-filled outside the kernel's static image.
        self.visit(|at, bytes, hole| {
            if !hole || at < initialized {
                host::put(memory, at, bytes)?;
            }
            Ok(())
        })
    }

    // Workspaces publish after every zero exit. Avoid processing empty RAM on
    // the command path. The portable ticket format still uses the full stream.
    pub(in crate::unkernel) fn encode_sparse(&self, writer: &mut impl Write) -> Result<()> {
        writer.write_all(&u32::try_from(self.runs.len())?.to_le_bytes())?;
        for (offset, bytes) in &self.runs {
            writer.write_all(&u32::try_from(*offset)?.to_le_bytes())?;
            writer.write_all(&u32::try_from(bytes.len())?.to_le_bytes())?;
            writer.write_all(bytes)?;
        }
        Ok(())
    }

    pub(in crate::unkernel) fn decode_sparse(reader: &mut impl Read, size: usize) -> Result<Self> {
        fn number(reader: &mut impl Read) -> Result<usize> {
            let mut buf = [0; 4];
            reader.read_exact(&mut buf)?;
            Ok(u32::from_le_bytes(buf) as usize)
        }
        let count = number(reader)?;
        ensure!(count <= size.div_ceil(PAGE), "too many memory runs");
        let mut runs = Vec::new();
        let mut end = 0;
        for _ in 0..count {
            let offset = number(reader)?;
            let len = number(reader)?;
            ensure!(
                offset >= end
                    && offset < size
                    && offset.is_multiple_of(PAGE)
                    && len > 0
                    && len <= size - offset
                    && (len.is_multiple_of(PAGE) || len == size - offset),
                "invalid memory run"
            );
            end = offset + len;
            let mut bytes = vec![0; len];
            reader.read_exact(&mut bytes)?;
            runs.push((offset, bytes));
        }
        Ok(Self { size, runs })
    }

    pub(in crate::unkernel) fn encode(&self, writer: &mut impl Write) -> Result<()> {
        self.visit(|_, bytes, _| Ok(writer.write_all(bytes)?))
    }

    pub(in crate::unkernel) fn decode(reader: &mut impl Read, size: usize) -> Result<Self> {
        let mut runs = Vec::new();
        let mut buffer = vec![0; ZERO.len()];
        for at in (0..size).step_by(ZERO.len()) {
            let bytes = &mut buffer[..(size - at).min(ZERO.len())];
            reader.read_exact(bytes)?;
            if bytes.iter().any(|&b| b != 0) {
                runs.push((at, bytes.to_vec()));
            }
        }
        Ok(Self { size, runs })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn free_map_keeps_unreported_tail() {
        assert_eq!(
            pages(11 * PAGE, &[0b1000_0011, 0xff], 9).collect::<Vec<_>>(),
            [2 * PAGE..7 * PAGE, 9 * PAGE..11 * PAGE]
        );
        assert_eq!(pages(PAGE, &[], 0).next(), Some(0..PAGE));
        assert_eq!(pages(PAGE, &[1], 1).next(), None);
    }

    #[test]
    fn workspace_runs_are_sparse_bounded_and_ordered() -> Result<()> {
        let size = 100 * PAGE;
        let state = Memory {
            size,
            runs: vec![(PAGE, vec![1; PAGE]), (99 * PAGE, vec![2; PAGE])],
        };
        let mut data = Vec::new();
        state.encode_sparse(&mut data)?;
        assert!(data.len() < 3 * PAGE);
        assert_eq!(Memory::decode_sparse(&mut data.as_slice(), size)?, state);
        assert!(Memory::decode_sparse(&mut &data[..data.len() - 1], size).is_err());
        assert!(Memory::decode_sparse(&mut data.as_slice(), size - PAGE).is_err());
        data[12 + PAGE..16 + PAGE].copy_from_slice(&0u32.to_le_bytes());
        assert!(Memory::decode_sparse(&mut data.as_slice(), size).is_err());
        Ok(())
    }

    #[test]
    fn portable_holes_preserve_offsets_and_exact_length() -> Result<()> {
        let size = 4 * ZERO.len() + 7;
        let state = Memory {
            size,
            runs: vec![(PAGE, vec![12; PAGE]), (size - 2, vec![8])],
        };
        let mut wire = Vec::new();
        state.encode(&mut wire)?;
        assert_eq!(wire.len(), size);
        assert_eq!(wire[PAGE], 12);
        assert_eq!(&wire[size - 3..], &[0, 8, 0]);
        let decoded = Memory::decode(&mut &wire[..], size)?;
        assert_eq!(decoded.retained(), ZERO.len() + 7);
        let mut copy = Vec::new();
        decoded.encode(&mut copy)?;
        assert_eq!(wire, copy);
        assert!(Memory::decode(&mut &wire[1..], size).is_err());
        Ok(())
    }
}
