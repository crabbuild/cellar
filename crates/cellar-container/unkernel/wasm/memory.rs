// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Immutable runs of guest RAM. Only the parked kernel can identify free pages.
//! The authenticated portable stream still contains exactly the configured RAM
//! length, with zeroes in the holes. Never trust offsets from an artifact.
use super::{
    super::governor::{Account, Pages},
    host,
};
use anyhow::{ensure, Result};
use std::io::{Read, Write};
use wasmtime::SharedMemory;

const PAGE: usize = 4096;
static ZERO: [u8; 65536] = [0; 65536];

pub(in crate::unkernel) struct Memory {
    size: usize,
    runs: Vec<(usize, Vec<u8>)>,
    charge: Pages,
}

// Admission metadata does not participate in guest memory equality.
#[cfg(test)]
impl PartialEq for Memory {
    fn eq(&self, other: &Self) -> bool {
        self.size == other.size && self.runs == other.runs
    }
}

#[cfg(test)]
impl std::fmt::Debug for Memory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Memory")
            .field("size", &self.size)
            .field("retained", &self.retained())
            .finish()
    }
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

// Some allocated pages (notably zero-initialized kernel data) are entirely
// zero. Encode them as holes as well. Keep adjacent nonzero pages together
// and bound the temporary copy to one chunk, even without a free map.
fn retain_pages(
    runs: &mut Vec<(usize, Vec<u8>)>,
    charge: &mut Pages,
    offset: usize,
    bytes: &[u8],
) -> Result<()> {
    let mut start = None;
    for (i, page) in bytes.chunks(PAGE).enumerate() {
        let at = i * PAGE;
        if page == &ZERO[..page.len()] {
            if let Some(begin) = start.take() {
                charge.grow(at - begin)?;
                runs.push((offset + begin, bytes[begin..at].to_vec()));
            }
        } else {
            start.get_or_insert(at);
        }
    }
    if let Some(begin) = start {
        charge.grow(bytes.len() - begin)?;
        runs.push((offset + begin, bytes[begin..].to_vec()));
    }
    Ok(())
}

impl Memory {
    pub(super) fn capture(
        memory: &SharedMemory,
        map: usize,
        bits: usize,
        account: Option<Account>,
    ) -> Result<Self> {
        let size = memory.data_size();
        let bits = if map == 0 { 0 } else { bits.min(size / PAGE) };
        let mut scratch = Pages::new(account.clone());
        scratch.grow(ZERO.len() + bits.div_ceil(8))?;
        let free = if bits == 0 {
            Vec::new()
        } else {
            host::read(memory, map, bits.div_ceil(8))?
        };
        let mut charge = Pages::new(account);
        let mut runs = Vec::new();
        let mut buffer = vec![0; ZERO.len()];
        for range in pages(size, &free, bits) {
            let end = range.end;
            for at in range.step_by(ZERO.len()) {
                let bytes = &mut buffer[..(end - at).min(ZERO.len())];
                host::read_into(memory, at, bytes)?;
                retain_pages(&mut runs, &mut charge, at, bytes)?;
            }
        }
        Ok(Self { size, runs, charge })
    }

    pub(in crate::unkernel) fn len(&self) -> usize {
        self.size
    }

    pub(in crate::unkernel) fn retained(&self) -> usize {
        self.runs.iter().map(|(_, bytes)| bytes.len()).sum()
    }

    fn chunks(&self) -> impl Iterator<Item = (usize, &[u8])> {
        self.runs.iter().flat_map(|(start, data)| {
            data.chunks(PAGE)
                .enumerate()
                .map(move |(i, page)| (start + i * PAGE, page))
        })
    }

    // A missing page in a full capture means zero. In a delta it means
    // unchanged, so clearing a previously occupied page needs an explicit run.
    pub(in crate::unkernel) fn difference(&self, current: &Self) -> Result<Self> {
        self.merge(current, |old, new| {
            if old == new {
                None
            } else {
                new.or_else(|| old.map(|page| &ZERO[..page.len()]))
            }
        })
    }

    pub(in crate::unkernel) fn apply(&self, delta: &Self) -> Result<Self> {
        self.merge(delta, |old, new| {
            new.or(old).filter(|p| *p != &ZERO[..p.len()])
        })
    }

    fn merge<'a>(
        &'a self,
        other: &'a Self,
        select: impl Fn(Option<&'a [u8]>, Option<&'a [u8]>) -> Option<&'a [u8]>,
    ) -> Result<Self> {
        ensure!(self.size == other.size, "checkpoint memory size mismatch");
        let mut left = self.chunks().peekable();
        let mut right = other.chunks().peekable();
        let mut charge = Pages::new(self.charge.account.clone());
        let mut runs: Vec<(usize, Vec<u8>)> = Vec::new();
        loop {
            let at = left
                .peek()
                .map_or(self.size, |p| p.0)
                .min(right.peek().map_or(self.size, |p| p.0));
            if at == self.size {
                break;
            }
            let old = left.next_if(|p| p.0 == at).map(|p| p.1);
            let new = right.next_if(|p| p.0 == at).map(|p| p.1);
            let Some(page) = select(old, new) else {
                continue;
            };
            charge.grow(page.len())?;
            if let Some((start, data)) = runs.last_mut() {
                if *start + data.len() == at && data.len() < ZERO.len() {
                    data.extend_from_slice(page);
                    continue;
                }
            }
            runs.push((at, page.to_vec()));
        }
        Ok(Self {
            size: self.size,
            runs,
            charge,
        })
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
            if !hole {
                host::put(memory, at, bytes)?;
            } else if at < initialized {
                host::put(memory, at, &bytes[..bytes.len().min(initialized - at)])?;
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

    pub(in crate::unkernel) fn decode_sparse(
        reader: &mut impl Read,
        size: usize,
        account: Option<Account>,
    ) -> Result<Self> {
        fn number(reader: &mut impl Read) -> Result<usize> {
            let mut buf = [0; 4];
            reader.read_exact(&mut buf)?;
            Ok(u32::from_le_bytes(buf) as usize)
        }
        let count = number(reader)?;
        ensure!(count <= size.div_ceil(PAGE), "too many memory runs");
        let mut charge = Pages::new(account);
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
            charge.grow(len)?;
            let mut bytes = vec![0; len];
            reader.read_exact(&mut bytes)?;
            runs.push((offset, bytes));
        }
        Ok(Self { size, runs, charge })
    }

    pub(in crate::unkernel) fn encode(&self, writer: &mut impl Write) -> Result<()> {
        self.visit(|_, bytes, _| Ok(writer.write_all(bytes)?))
    }

    pub(in crate::unkernel) fn decode(
        reader: &mut impl Read,
        size: usize,
        account: Option<Account>,
    ) -> Result<Self> {
        let mut scratch = Pages::new(account.clone());
        scratch.grow(ZERO.len())?;
        let mut charge = Pages::new(account);
        let mut runs = Vec::new();
        let mut buffer = vec![0; ZERO.len()];
        for at in (0..size).step_by(ZERO.len()) {
            let bytes = &mut buffer[..(size - at).min(ZERO.len())];
            reader.read_exact(bytes)?;
            retain_pages(&mut runs, &mut charge, at, bytes)?;
        }
        Ok(Self { size, runs, charge })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changes_include_erased_pages_and_partial_tail() -> Result<()> {
        let size = 20 * PAGE + 37;
        let mut original = vec![0; size];
        original[..3 * PAGE].fill(2);
        original[size - 1] = 5;
        let base = Memory::decode(&mut &original[..], size, None)?;
        assert_eq!(base.difference(&base)?.retained(), 0);
        let mut changed = original.clone();
        changed[PAGE..2 * PAGE].fill(0);
        changed[2 * PAGE] = 9;
        changed[4 * PAGE..20 * PAGE].fill(7);
        changed[size - 1] = 0;
        let latest = Memory::decode(&mut &changed[..], size, None)?;
        let delta = base.difference(&latest)?;
        assert_eq!(delta.retained(), 18 * PAGE + 37);
        let mut bytes = Vec::new();
        delta.encode_sparse(&mut bytes)?;
        let decoded = Memory::decode_sparse(&mut &bytes[..], size, None)?;
        let mut recovered = Vec::new();
        base.apply(&decoded)?.encode(&mut recovered)?;
        assert_eq!(recovered, changed);
        let small = Memory::decode(&mut &original[..], PAGE, None)?;
        assert!(small.apply(&delta).is_err());
        assert!(small.difference(&latest).is_err());
        Ok(())
    }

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
    fn sparse_restore_clears_initialized_holes_and_preserves_page_boundaries() -> Result<()> {
        let mut config = wasmtime::Config::new();
        config.shared_memory(true).wasm_threads(true);
        let engine = wasmtime::Engine::new(&config)?;
        let memory = || SharedMemory::new(&engine, wasmtime::MemoryType::shared(2, 2)?);
        let source = memory()?;
        let size = source.data_size();
        let mut expected = vec![0; size];
        // Entirely zero pages can occur even when Linux has no free map.
        for at in [0, PAGE - 1, ZERO.len() - 1, ZERO.len(), size - 1] {
            expected[at] = 17;
        }
        host::put(&source, 0, &expected)?;
        let saved = Memory::capture(&source, 0, 0, None)?;
        assert_eq!(saved.retained(), 4 * PAGE);
        let mut wire = Vec::new();
        saved.encode(&mut wire)?;
        assert_eq!(wire, expected);
        let decoded = Memory::decode(&mut &wire[..], size, None)?;
        assert_eq!(decoded, saved);
        let restored = memory()?;
        let initialized = 2 * PAGE + 13;
        host::put(&restored, 0, &vec![23; initialized])?;
        decoded.restore(&restored, initialized)?;
        assert_eq!(host::read(&restored, 0, size)?, expected);
        Ok(())
    }

    #[test]
    fn workspace_runs_are_sparse_bounded_and_ordered() -> Result<()> {
        let size = 100 * PAGE;
        let state = Memory {
            charge: Pages::default(),
            size,
            runs: vec![(PAGE, vec![1; PAGE]), (99 * PAGE, vec![2; PAGE])],
        };
        let mut data = Vec::new();
        state.encode_sparse(&mut data)?;
        assert!(data.len() < 3 * PAGE);
        assert_eq!(
            Memory::decode_sparse(&mut data.as_slice(), size, None)?,
            state
        );
        assert!(Memory::decode_sparse(&mut &data[..data.len() - 1], size, None).is_err());
        assert!(Memory::decode_sparse(&mut data.as_slice(), size - PAGE, None).is_err());
        data[12 + PAGE..16 + PAGE].copy_from_slice(&0u32.to_le_bytes());
        assert!(Memory::decode_sparse(&mut data.as_slice(), size, None).is_err());
        Ok(())
    }

    #[test]
    fn portable_holes_preserve_offsets_and_exact_length() -> Result<()> {
        let size = 4 * ZERO.len() + 7;
        let state = Memory {
            charge: Pages::default(),
            size,
            runs: vec![(PAGE, vec![12; PAGE]), (size - 2, vec![8])],
        };
        let mut wire = Vec::new();
        state.encode(&mut wire)?;
        assert_eq!(wire.len(), size);
        assert_eq!(wire[PAGE], 12);
        assert_eq!(&wire[size - 3..], &[0, 8, 0]);
        let decoded = Memory::decode(&mut &wire[..], size, None)?;
        assert_eq!(decoded.retained(), PAGE + 7);
        let mut copy = Vec::new();
        decoded.encode(&mut copy)?;
        assert_eq!(wire, copy);
        assert!(Memory::decode(&mut &wire[1..], size, None).is_err());
        Ok(())
    }
}
