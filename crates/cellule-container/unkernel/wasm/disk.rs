// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Copy-on-write kwdata over the kernel's pinned KWSPARS1 ext4 template.
use anyhow::{ensure, Context as _, Result};
use flate2::read::GzDecoder;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::Read,
    sync::{Arc, Mutex},
};

#[cfg(test)]
const SIZE: u64 = 1 << 32;
const MAX_TEMPLATE: usize = 8192;
pub(super) const PAGE: usize = 4096;
#[cfg(test)]
const MAX_PAGES: usize = 2048;
const REGION: u32 = 256;
const ZERO: [u8; PAGE] = [0; PAGE];

type Pages = BTreeMap<u32, Box<[u8; PAGE]>>;

/// The same logical capacity can have different ext4 metadata and UUIDs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::unkernel) struct Profile {
    pub(super) bytes: u64,
    digest: [u8; 32],
}

impl Profile {
    fn new(bytes: u64, digest: [u8; 32]) -> Result<Self> {
        ensure!(
            (1 << 30..=32u64 << 30).contains(&bytes) && bytes.is_multiple_of(1 << 30),
            "expected a 1–32 GiB data disk"
        );
        Ok(Self { bytes, digest })
    }

    pub(in crate::unkernel) fn encode(self) -> Vec<u8> {
        let mut key = self.bytes.to_le_bytes().to_vec();
        key.extend_from_slice(&self.digest);
        key
    }

    pub(in crate::unkernel) fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() == 40, "invalid data disk identity");
        Self::new(
            u64::from_le_bytes(bytes[..8].try_into()?),
            bytes[8..].try_into()?,
        )
    }
}

pub(super) struct Template(Pages, pub(super) Profile);

impl Template {
    pub(super) fn parse(gzip: &[u8]) -> Result<Self> {
        let limit = 24 + MAX_TEMPLATE * (8 + PAGE);
        ensure!(gzip.len() <= limit, "oversize data disk template");
        let mut source = GzDecoder::new(gzip);
        let mut header = [0; 24];
        source.read_exact(&mut header)?;
        ensure!(
            &header[..8] == b"KWSPARS1"
                && u32::from_le_bytes(header[16..20].try_into()?) == PAGE as u32,
            "invalid kwdata geometry"
        );
        let profile = Profile::new(
            u64::from_le_bytes(header[8..16].try_into()?),
            Sha256::digest(gzip).into(),
        )?;
        let count = u32::from_le_bytes(header[20..24].try_into()?) as usize;
        ensure!(count <= MAX_TEMPLATE, "invalid kwdata length");
        // Only the index (at most 64 KiB) needs staging. Inflate directly
        // into the final page allocations instead of retaining a second
        // decompressed template while building the map.
        let mut indices = vec![0; count * 8];
        source.read_exact(&mut indices)?;
        let mut pages = Pages::new();
        for index in indices.as_chunks::<8>().0 {
            let n = u64::from_le_bytes(*index);
            ensure!(n < profile.bytes / PAGE as u64, "invalid kwdata page");
            let mut page = Box::new([0; PAGE]);
            source.read_exact(page.as_mut())?;
            ensure!(
                pages.insert(n as u32, page).is_none(),
                "invalid kwdata page"
            );
        }
        // Drive the decoder through its checksum and reject even one
        // undeclared byte without decompressing an unbounded suffix.
        ensure!(source.read(&mut [0])? == 0, "invalid kwdata length");
        Ok(Self(pages, profile))
    }
}

pub(in crate::unkernel) const MAX_VOLUME_MIB: usize = 32 * 1024;

// A large volume keeps one bitmap and digest per committed region.
// A vCPU has no cell invocation authority. While the owning cell verifies
// SQLite chunks, stage their packed pages in a private sparse file. A clean
// digest permits reuse on publish without trusting the scratch file.
#[derive(Default)]
struct Overlay {
    regions: BTreeMap<u32, Region>,
    count: usize,
    spill: Option<std::fs::File>,
    cached: Option<(u32, Box<[u8]>)>,
    small: Pages,
}

#[derive(Default)]
struct Region {
    map: [u8; 32],
    key: Option<[u8; 32]>,
}

impl Region {
    fn has(&self, n: u32) -> bool {
        self.map[(n % REGION / 8) as usize] & (1 << (n % 8)) != 0
    }

    // Byte ranges relative to this region, in the same order as its packed
    // payload. One seek and transfer per run of adjacent materialized pages.
    fn runs(&self) -> impl Iterator<Item = std::ops::Range<usize>> + '_ {
        let mut next = 0;
        std::iter::from_fn(move || {
            while next < REGION && !self.has(next) {
                next += 1;
            }
            let start = next;
            while next < REGION && self.has(next) {
                next += 1;
            }
            (start < next).then_some(start as usize * PAGE..next as usize * PAGE)
        })
    }

    fn packed_len(&self) -> usize {
        self.map
            .iter()
            .map(|b| b.count_ones() as usize)
            .sum::<usize>()
            * PAGE
    }

    fn header(&self, first: u32) -> Vec<u8> {
        let mut header = first.to_le_bytes().to_vec();
        header.extend_from_slice(&self.map);
        header
    }
}

fn verify(header: &[u8], bytes: &[u8], digest: &[u8]) -> Result<()> {
    ensure!(
        header.len() == 36
            && !bytes.is_empty()
            && bytes.len() <= PAGE * REGION as usize
            && header[4..]
                .iter()
                .map(|b| b.count_ones() as usize)
                .sum::<usize>()
                * PAGE
                == bytes.len(),
        "invalid volume region"
    );
    ensure!(
        Sha256::new()
            .chain_update(header)
            .chain_update(bytes)
            .finalize()
            .as_slice()
            == digest,
        "invalid volume checksum"
    );
    Ok(())
}

fn first(n: u32) -> u32 {
    n / REGION * REGION
}

impl Overlay {
    fn scratch(&mut self) -> Result<&mut std::fs::File> {
        if self.spill.is_none() {
            self.spill = Some(tempfile::tempfile()?);
        }
        self.spill.as_mut().context("missing volume scratch")
    }

    fn load_clean(&mut self, at: u32, key: [u8; 32]) -> Result<()> {
        if self.cached.as_ref().is_some_and(|(index, _)| *index == at) {
            return Ok(());
        }
        use std::io::{Seek, SeekFrom};
        let region = &self.regions[&at];
        let file = self.spill.as_mut().context("missing volume scratch")?;
        file.seek(SeekFrom::Start(u64::from(at) * PAGE as u64))?;
        // Drop the previous region before allocating its replacement.
        // Verify packed bytes first. Expand backwards so no unread source
        // page is overwritten, including when a run overlaps its target.
        self.cached = None;
        let mut buffer = vec![0; REGION as usize * PAGE].into_boxed_slice();
        let packed = region.packed_len();
        let mut end = packed;
        file.read_exact(&mut buffer[..end])?;
        verify(&region.header(at), &buffer[..end], &key)?;
        if end < buffer.len() {
            for i in (0..REGION).rev() {
                let offset = i as usize * PAGE;
                if region.has(i) {
                    end -= PAGE;
                    if end != offset {
                        buffer.copy_within(end..end + PAGE, offset);
                    }
                } else if offset < packed {
                    buffer[offset..offset + PAGE].fill(0);
                }
            }
        }
        self.cached = Some((at, buffer));
        Ok(())
    }

    fn get(&mut self, n: u32, page: &mut [u8; PAGE]) -> Result<()> {
        use std::io::{Seek, SeekFrom};
        let at = first(n);
        if let Some(local) = self.small.get(&n) {
            page.copy_from_slice(local.as_slice());
        } else if let Some(key) = self.regions[&at].key {
            self.load_clean(at, key)?;
            let offset = (n - at) as usize * PAGE;
            page.copy_from_slice(
                &self.cached.as_ref().context("missing cached region")?.1[offset..offset + PAGE],
            );
        } else {
            let file = self.spill.as_mut().context("missing volume scratch")?;
            file.seek(SeekFrom::Start(u64::from(n) * PAGE as u64))?;
            file.read_exact(page)?;
        }
        Ok(())
    }

    fn put(&mut self, n: u32, page: &[u8; PAGE], remove: bool, large: bool) -> Result<()> {
        use std::io::{Seek, SeekFrom, Write};
        let at = first(n);
        let was = self.regions.get(&at).is_some_and(|r| r.has(n));
        if large {
            if let Some(key) = self.regions.get(&at).and_then(|r| r.key) {
                self.load_clean(at, key)?;
                let (_, data) = self.cached.take().context("missing volume region")?;
                // Expand a packed region only on its first modification.
                // Dense regions already use the logical page offsets.
                let region = &self.regions[&at];
                if region.map != [u8::MAX; 32] {
                    let file = self.spill.as_mut().context("missing volume scratch")?;
                    for range in region.runs() {
                        file.seek(SeekFrom::Start(
                            u64::from(at) * PAGE as u64 + range.start as u64,
                        ))?;
                        file.write_all(&data[range])?;
                    }
                }
            }
            if !remove {
                let file = self.scratch()?;
                file.seek(SeekFrom::Start(u64::from(n) * PAGE as u64))?;
                file.write_all(page)?;
            }
        } else if remove {
            self.small.remove(&n);
        } else {
            self.small.insert(n, Box::new(*page));
        }
        let region = self.regions.entry(at).or_default();
        region.key = None;
        let byte = &mut region.map[((n - at) / 8) as usize];
        let mask = 1 << (n % 8);
        if remove {
            *byte &= !mask;
            self.count -= usize::from(was);
            if region.map == [0; 32] {
                self.regions.remove(&at);
            }
        } else {
            *byte |= mask;
            self.count += usize::from(!was);
        }
        Ok(())
    }
}

/// One 1 MiB logical region per chunk. A write in a sparse hole cannot
/// move pages in later regions. Only materialized pages consume storage.
#[derive(Clone)]
pub(in crate::unkernel) struct Disk {
    pub(in crate::unkernel) profile: Profile,
    pages: Arc<Mutex<Overlay>>,
    limit: usize,
}

impl Disk {
    pub(in crate::unkernel) fn new(mib: usize, profile: Profile) -> Self {
        Self {
            profile,
            pages: Default::default(),
            limit: mib * REGION as usize,
        }
    }

    pub(in crate::unkernel) fn load_region(
        &self,
        header: &[u8],
        bytes: &[u8],
        digest: &[u8],
    ) -> Result<()> {
        self.attach(header, bytes, digest, false)
    }

    pub(in crate::unkernel) fn attach(
        &self,
        header: &[u8],
        bytes: &[u8],
        digest: &[u8],
        committed: bool,
    ) -> Result<()> {
        verify(header, bytes, digest)?;
        let at = u32::from_le_bytes(header[..4].try_into()?);
        ensure!(
            at.is_multiple_of(REGION) && u64::from(at) < self.profile.bytes / PAGE as u64,
            "invalid disk offset"
        );
        let mut pages = self.pages.lock().unwrap();
        ensure!(
            pages.count + bytes.len() / PAGE <= self.limit,
            "volume exceeds changed block limit"
        );
        ensure!(
            pages.regions.last_key_value().is_none_or(|(n, _)| *n < at),
            "unordered volume regions"
        );
        let large = self.limit > 8 * REGION as usize;
        if large && committed {
            use std::io::{Seek, SeekFrom, Write};
            let file = pages.scratch()?;
            file.seek(SeekFrom::Start(u64::from(at) * PAGE as u64))?;
            file.write_all(bytes)?;
            pages.count += bytes.len() / PAGE;
            pages.regions.insert(
                at,
                Region {
                    map: header[4..].try_into()?,
                    key: Some(digest.try_into()?),
                },
            );
        } else {
            let mut blocks = bytes.as_chunks::<PAGE>().0.iter();
            for i in 0..REGION {
                if header[4 + i as usize / 8] & (1 << (i % 8)) != 0 {
                    pages.put(
                        at + i,
                        blocks.next().context("missing volume block")?,
                        false,
                        large,
                    )?;
                }
            }
        }
        Ok(())
    }

    // The supervisor has joined the last writer. Move scratch state out
    // before hashing or touching SQLite. A pipe needs all the bytes.
    pub(in crate::unkernel) fn finish(
        self,
        mut emit: impl FnMut(Vec<u8>, Vec<u8>, Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        self.drain(false, |key, data| {
            let (header, bytes) = data.context("missing disk payload")?;
            emit(key, header, bytes)
        })
    }

    pub(in crate::unkernel) fn publish(
        self,
        mut emit: impl FnMut(Vec<u8>, Option<(Vec<u8>, Vec<u8>)>) -> Result<()>,
    ) -> Result<()> {
        if self.limit <= 8 * REGION as usize {
            return self.finish(|key, header, data| emit(key, Some((header, data))));
        }
        self.drain(true, emit)
    }

    fn drain(
        self,
        reuse: bool,
        mut emit: impl FnMut(Vec<u8>, Option<(Vec<u8>, Vec<u8>)>) -> Result<()>,
    ) -> Result<()> {
        let mut pages = std::mem::take(&mut *self.pages.lock().unwrap());
        pages.cached = None;
        for (&at, region) in &pages.regions {
            if let Some(key) = region.key.filter(|_| reuse) {
                emit(key.to_vec(), None)?;
                continue;
            }
            let header = region.header(at);
            let mut bytes = vec![0; region.packed_len()];
            if self.limit > 8 * REGION as usize {
                use std::io::{Seek, SeekFrom};
                let file = pages.spill.as_mut().context("missing volume scratch")?;
                let base = u64::from(at) * PAGE as u64;
                if let Some(key) = region.key {
                    // The worker pipe needs the packed bytes, even on a clean hit.
                    file.seek(SeekFrom::Start(base))?;
                    file.read_exact(&mut bytes)?;
                    verify(&header, &bytes, &key)?;
                    emit(key.to_vec(), Some((header, bytes)))?;
                    continue;
                }
                let mut offset = 0;
                for range in region.runs() {
                    file.seek(SeekFrom::Start(base + range.start as u64))?;
                    file.read_exact(&mut bytes[offset..offset + range.len()])?;
                    offset += range.len();
                }
            } else {
                let mut blocks = bytes.as_chunks_mut::<PAGE>().0.iter_mut();
                for i in 0..REGION {
                    if region.has(i) {
                        let page = pages.small.get(&(at + i)).context("missing volume page")?;
                        blocks
                            .next()
                            .context("missing volume block")?
                            .copy_from_slice(page.as_ref());
                    }
                }
            }
            let key = Sha256::new()
                .chain_update(&header)
                .chain_update(&bytes)
                .finalize()
                .to_vec();
            emit(key, Some((header, bytes)))?;
        }
        Ok(())
    }
}

pub(super) struct Data {
    pub template: Arc<Template>,
    pub disk: Disk,
}

impl Data {
    pub(super) fn transfer(
        &self,
        mut offset: usize,
        mut bytes: &mut [u8],
        write: bool,
    ) -> Result<()> {
        ensure!(
            self.disk.profile == self.template.1
                && offset as u64 <= self.disk.profile.bytes
                && bytes.len() as u64 <= self.disk.profile.bytes - offset as u64,
            "invalid data disk range"
        );
        let mut pages = self.disk.pages.lock().unwrap();
        while !bytes.is_empty() {
            let n = (offset / PAGE) as u32;
            let start = offset % PAGE;
            let len = bytes.len().min(PAGE - start);
            let base = self.template.0.get(&n).map_or(&ZERO, Box::as_ref);
            let range = start..start + len;
            let region = pages.regions.get(&first(n));
            let existing = region.is_some_and(|r| r.has(n));
            let large = self.disk.limit > 8 * REGION as usize;
            // A complete replacement needs no read-modify-write. Preserve
            // verification and clean digest reuse on committed regions, and
            // keep the cheap equality check for small in-memory updates.
            if write
                && len == PAGE
                && (!existing || (large && region.is_some_and(|r| r.key.is_none())))
            {
                let page: &[u8; PAGE] = bytes[..PAGE].try_into()?;
                let remove = page == base;
                if existing || !remove {
                    ensure!(
                        existing || pages.count < self.disk.limit,
                        "volume exceeds changed block limit"
                    );
                    pages.put(n, page, remove, large)?;
                }
            } else if !write && !existing {
                bytes[..len].copy_from_slice(&base[range]);
            } else if !write && len == PAGE {
                pages.get(n, (&mut bytes[..len]).try_into()?)?;
            } else {
                let mut page = *base;
                if existing {
                    pages.get(n, &mut page)?;
                }
                if write {
                    if bytes[..len] != page[range.clone()] {
                        ensure!(
                            existing || pages.count < self.disk.limit,
                            "volume exceeds changed block limit"
                        );
                        page[range].copy_from_slice(&bytes[..len]);
                        pages.put(n, &page, &page == base, large)?;
                    }
                } else {
                    bytes[..len].copy_from_slice(&page[range]);
                }
            }
            offset = offset
                .checked_add(len)
                .context("data disk offset overflow")?;
            bytes = &mut bytes[len..];
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: Profile = Profile {
        bytes: SIZE,
        digest: [0; 32],
    };

    #[test]
    fn complete_page_replacement_skips_dirty_reads_and_reclaims_template_pages() -> Result<()> {
        let mut template = Pages::new();
        template.insert(1, Box::new([3; PAGE]));
        let data = Data {
            template: Arc::new(Template(template, BASE)),
            disk: Disk::new(16, BASE),
        };
        data.transfer(PAGE, &mut [3; PAGE], true)?;
        assert_eq!(data.disk.pages.lock().unwrap().count, 0);
        data.transfer(PAGE, &mut [5; PAGE], true)?;
        // A dirty extent that is about to be completely overwritten need
        // not be readable. Truncate only this test's private scratch file.
        data.disk.pages.lock().unwrap().scratch()?.set_len(0)?;
        data.transfer(PAGE, &mut [6; PAGE], true)?;
        data.transfer(PAGE + 1, &mut [7], true)?;
        let mut page = [0; PAGE];
        data.transfer(PAGE, &mut page, false)?;
        assert_eq!(page[..3], [6, 7, 6]);
        assert_eq!(data.disk.pages.lock().unwrap().count, 1);
        data.transfer(PAGE, &mut [3; PAGE], true)?;
        assert_eq!(data.disk.pages.lock().unwrap().count, 0);
        data.transfer(PAGE, &mut page, false)?;
        assert_eq!(page, [3; PAGE]);
        Ok(())
    }

    #[test]
    fn clean_regions_reject_corrupt_scratch_before_caching() -> Result<()> {
        use std::io::{Seek, SeekFrom, Write};
        let disk = Disk::new(16, BASE);
        let mut map = [0u8; 32];
        map[0] = 0b101;
        let header = Region { map, key: None }.header(REGION);
        let bytes = [vec![3; PAGE], vec![7; PAGE]].concat();
        let key: [u8; 32] = Sha256::new()
            .chain_update(&header)
            .chain_update(&bytes)
            .finalize()
            .into();
        disk.attach(&header, &bytes, &key, true)?;
        let mut overlay = disk.pages.lock().unwrap();
        let start = SeekFrom::Start(u64::from(REGION) * PAGE as u64);
        overlay.scratch()?.seek(start)?;
        overlay.scratch()?.write_all(&[0])?;
        assert!(overlay.load_clean(REGION, key).is_err());
        assert!(overlay.cached.is_none());
        overlay.scratch()?.seek(start)?;
        overlay.scratch()?.write_all(&bytes)?;
        overlay.load_clean(REGION, key)?;
        let (_, cached) = overlay.cached.as_ref().unwrap();
        let (pages, tail) = cached.as_chunks::<PAGE>();
        assert!(tail.is_empty());
        assert_eq!(pages[0], [3; PAGE]);
        assert_eq!(pages[1], ZERO);
        assert_eq!(pages[2], [7; PAGE]);
        // Export through the worker pipe must verify scratch again even
        // if the guest already populated a clean read cache.
        overlay.scratch()?.seek(start)?;
        overlay.scratch()?.write_all(&[0])?;
        drop(overlay);
        assert!(disk
            .finish(|_, _, _| panic!("published corrupt region"))
            .is_err());
        Ok(())
    }

    #[test]
    fn committed_regions_reopen_without_cell_storage_and_reuse_clean_digests() -> Result<()> {
        let data = Data {
            template: Arc::new(Template(Pages::new(), BASE)),
            disk: Disk::new(16, BASE),
        };
        let region = REGION as usize * PAGE;
        for (offset, byte) in [(0, 3), (PAGE * 2, 7), (region * 2, 8)] {
            data.transfer(offset, &mut [byte], true)?;
        }
        let reopened = Data {
            template: data.template.clone(),
            disk: Disk::new(16, BASE),
        };
        let mut keys = Vec::new();
        data.disk.finish(|key, header, bytes| {
            reopened.disk.attach(&header, &bytes, &key, true)?;
            keys.push(key);
            Ok(())
        })?;
        reopened.transfer(PAGE, &mut [4], true)?;
        for (offset, byte) in [(0, 3), (PAGE, 4), (PAGE * 2, 7), (region * 2, 8)] {
            let mut buf = [0];
            reopened.transfer(offset, &mut buf, false)?;
            assert_eq!(buf, [byte]);
        }
        let mut emitted = Vec::new();
        reopened.disk.publish(|key, payload| {
            emitted.push((key, payload.is_some()));
            Ok(())
        })?;
        assert_eq!(emitted.len(), 2);
        assert_ne!(emitted[0].0, keys[0]);
        assert!(emitted[0].1);
        assert_eq!(emitted[1], (keys[1].clone(), false));
        Ok(())
    }

    #[test]
    fn packed_regions_match_memory_through_reopen_and_mutation() -> Result<()> {
        let data = |mib| Data {
            template: Arc::new(Template(Pages::new(), BASE)),
            disk: Disk::new(mib, BASE),
        };
        let original = data(8);
        let large = data(16);
        let reopened = data(16);
        let mut expected = vec![0; PAGE * REGION as usize * 2];
        for (n, page) in expected.as_chunks_mut::<PAGE>().0.iter_mut().enumerate() {
            // Leading and internal holes, a run spanning bitmap bytes, the
            // region boundary, and an entirely dense second region.
            if (3..=19).contains(&n) || n >= 253 {
                page.fill((n % 253 + 1) as u8);
            }
        }
        original.transfer(0, &mut expected, true)?;
        large.transfer(0, &mut expected, true)?;
        let collect = |disk: Disk| -> Result<_> {
            let mut regions = Vec::new();
            disk.finish(|key, header, bytes| {
                regions.push((key, header, bytes));
                Ok(())
            })?;
            Ok(regions)
        };
        let reference = collect(original.disk)?;
        assert_eq!(collect(large.disk)?, reference);
        for (key, header, bytes) in &reference {
            reopened.disk.attach(header, bytes, key, true)?;
        }
        let mut out = vec![9; expected.len()];
        reopened.transfer(0, &mut out, false)?;
        assert_eq!(out, expected);
        reopened.transfer(PAGE * 2 - 1, &mut [7; 3], true)?;
        expected[PAGE * 2 - 1..PAGE * 2 + 2].fill(7);
        let copy = data(8);
        copy.transfer(0, &mut expected, true)?;
        assert_eq!(collect(reopened.disk)?, collect(copy.disk)?);
        Ok(())
    }

    #[test]
    fn scatter_write_and_read_preserve_partial_pages_and_dirty_marks() -> Result<()> {
        scatter_roundtrip(false)?;
        scatter_roundtrip(true)
    }

    fn scatter_roundtrip(exclusive: bool) -> Result<()> {
        use super::super::{
            block::{submit, Device},
            host::{get, put},
            ram::Ram,
        };
        use wasmtime::{Config, Engine, MemoryType};
        let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
        let ram = wasmtime::SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let flags = wasmtime::SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let data = Data {
            template: Arc::new(Template(Pages::new(), BASE)),
            disk: Disk::new(16, BASE),
        };
        let disk = Device::Data(&data);
        let view = if exclusive {
            // SAFETY: only this test thread accesses the fresh allocation.
            unsafe { Ram::exclusive(&ram) }
        } else {
            Ram::from(&ram)
        };
        for (i, word) in [1u64 << 32, 1, 5017, 2, 4096, 5000, 16384, 17]
            .into_iter()
            .enumerate()
        {
            put(&ram, i * 8, &word.to_le_bytes())?;
        }
        put(&ram, 4096, &[3; 5000])?;
        put(&ram, 16384, &[7; 17])?;
        assert_eq!(submit(view, 0, disk, Some(&flags))?, 0);
        assert_eq!(get::<5>(&flags, 0)?, [0; 5]);
        put(&ram, 4, &0u32.to_le_bytes())?;
        put(&ram, 4096, &[0; 5000])?;
        put(&ram, 16384, &[0; 18])?;
        assert_eq!(submit(view, 0, disk, Some(&flags))?, 0);
        assert_eq!(get::<5000>(&ram, 4096)?, [3; 5000]);
        assert_eq!(get::<17>(&ram, 16384)?, [7; 17]);
        assert_eq!(get::<1>(&ram, 16401)?, [0]);
        assert_eq!(get::<5>(&flags, 0)?, [0, 1, 1, 0, 1]);
        Ok(())
    }

    #[test]
    fn sparse_high_offsets_survive_region_restore() -> Result<()> {
        for gib in [1u64, 8, 16, 32] {
            let profile = Profile::new(gib << 30, [7; 32])?;
            assert_eq!(Profile::decode(&profile.encode())?, profile);
            let mut data = Data {
                template: Arc::new(Template(Pages::new(), profile)),
                disk: Disk::new(1, profile),
            };
            let end = usize::try_from(profile.bytes)?;
            data.transfer(end - 1, &mut [9], true)?;
            assert!(data.transfer(end, &mut [0], true).is_err());
            let restored = Disk::new(1, profile);
            data.disk.finish(|digest, header, bytes| {
                assert_eq!(bytes.len(), PAGE);
                restored.load_region(&header, &bytes, &digest)
            })?;
            data.disk = restored;
            let mut value = [0];
            data.transfer(end - 1, &mut value, false)?;
            assert_eq!(value, [9]);
            data.template = Arc::new(Template(Pages::new(), BASE));
            assert!(data.transfer(0, &mut value, false).is_err());
        }
        assert!(Profile::new(33 << 30, [0; 32]).is_err());
        assert!(Profile::new(1, [0; 32]).is_err());
        Ok(())
    }

    #[test]
    fn sparse_overlay_round_trip_and_reclamation() -> Result<()> {
        let template = Arc::new(Template(BTreeMap::from([(1, Box::new([7; PAGE]))]), BASE));
        let mut data = Data {
            template,
            disk: Disk::new(8, BASE),
        };
        let mut buf = [0; 4];
        data.transfer(PAGE - 2, &mut buf, false)?;
        assert_eq!(buf, [0, 0, 7, 7]);
        data.transfer(PAGE - 2, &mut [1, 2, 3, 4], true)?;
        let restored = Disk::new(8, BASE);
        data.disk.finish(|digest, header, mut bytes| {
            assert_eq!(bytes.len(), 2 * PAGE);
            restored.load_region(&header, &bytes, &digest)?;
            bytes[0] ^= 1;
            assert!(Disk::new(8, BASE)
                .load_region(&header, &bytes, &digest)
                .is_err());
            Ok(())
        })?;
        data.disk = restored;
        data.transfer(PAGE - 2, &mut buf, false)?;
        assert_eq!(buf, [1, 2, 3, 4]);
        data.transfer(PAGE - 2, &mut [0, 0, 7, 7], true)?;
        assert_eq!(data.disk.pages.lock().unwrap().count, 0);
        assert!(data.transfer(usize::MAX, &mut buf, false).is_err());
        Ok(())
    }

    #[test]
    fn filling_a_hole_preserves_later_region_digests() -> Result<()> {
        let regions = |fill| -> Result<Vec<Vec<u8>>> {
            let data = Data {
                template: Arc::new(Template(Pages::new(), BASE)),
                disk: Disk::new(16, BASE),
            };
            for n in 0..=MAX_PAGES {
                data.transfer(n * PAGE, &mut [1], true)?;
            }
            if fill {
                data.transfer(12 << 20, &mut [5], true)?;
            }
            data.transfer((SIZE - 1) as usize, &mut [3], true)?;
            let mut keys = vec![];
            data.disk.finish(|key, _, _| {
                keys.push(key);
                Ok(())
            })?;
            Ok(keys)
        };
        let a = regions(false)?;
        let b = regions(true)?;
        assert_eq!(a.len() + 1, b.len());
        assert_eq!(a.last(), b.last());
        assert_eq!(a[..a.len() - 1], b[..a.len() - 1]);
        Ok(())
    }

    #[test]
    fn sparse_scratch_stays_bounded_above_old_ceiling() -> Result<()> {
        let profile = Profile::new(32u64 << 30, [19; 32])?;
        let data = Data {
            template: Arc::new(Template(Pages::new(), profile)),
            disk: Disk::new(MAX_VOLUME_MIB, profile),
        };
        let last = usize::try_from(profile.bytes)? - 1;
        for offset in [0, 600 << 20, last] {
            data.transfer(offset, &mut [7], true)?;
        }
        let mut high = [0];
        data.transfer(last, &mut high, false)?;
        assert_eq!(high, [7]);
        let overlay = data.disk.pages.lock().unwrap();
        assert_eq!(overlay.count, 3);
        assert!(overlay.small.is_empty() && overlay.spill.is_some());
        drop(overlay);
        let mut bytes = 0;
        data.disk.finish(|_, _, data| {
            bytes += data.len();
            Ok(())
        })?;
        assert_eq!(bytes, 3 * PAGE);
        Ok(())
    }

    #[test]
    fn template_stream_checks_geometry_pages_and_gzip_trailer() -> Result<()> {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;

        let encode = |bytes: &[u8]| -> Result<Vec<u8>> {
            let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
            writer.write_all(bytes)?;
            Ok(writer.finish()?)
        };
        let mut bytes = b"KWSPARS1".to_vec();
        bytes.extend_from_slice(&SIZE.to_le_bytes());
        bytes.extend_from_slice(&(PAGE as u32).to_le_bytes());
        bytes.extend_from_slice(&2u32.to_le_bytes());
        bytes.extend_from_slice(&9u64.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&[7; PAGE]);
        bytes.extend_from_slice(&[3; PAGE]);
        let gzip = encode(&bytes)?;
        let template = Template::parse(&gzip)?;
        assert_eq!(template.0.len(), 2);
        assert_eq!(template.0[&9].as_ref(), &[7; PAGE]);
        assert_eq!(template.0[&0].as_ref(), &[3; PAGE]);
        assert_eq!(
            template.1,
            Profile::new(SIZE, Sha256::digest(&gzip).into())?
        );
        let mut corrupt = gzip.clone();
        corrupt[gzip.len() - 8] ^= 1;
        assert!(Template::parse(&corrupt).is_err());
        assert!(Template::parse(&gzip[..gzip.len() - 1]).is_err());
        assert!(Template::parse(&encode(&bytes[..bytes.len() - 1])?).is_err());
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(Template::parse(&encode(&extra)?).is_err());
        for n in [0, SIZE / PAGE as u64] {
            bytes[24..32].copy_from_slice(&n.to_le_bytes());
            assert!(Template::parse(&encode(&bytes)?).is_err());
        }
        bytes[20..24].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(Template::parse(&encode(&bytes[..24])?).is_err());
        bytes[20..24].copy_from_slice(&0u32.to_le_bytes());
        assert!(Template::parse(&encode(&bytes[..24])?)?.0.is_empty());
        bytes[16..20].fill(0);
        assert!(Template::parse(&encode(&bytes[..24])?).is_err());
        Ok(())
    }

    #[test]
    fn quota_counts_distinct_changes() -> Result<()> {
        let data = Data {
            template: Arc::new(Template(Pages::new(), BASE)),
            disk: Disk::new(8, BASE),
        };
        for n in 0..MAX_PAGES {
            data.transfer(n * PAGE, &mut [1], true)?;
        }
        data.transfer(0, &mut [2], true)?;
        data.transfer(MAX_PAGES * PAGE, &mut [0], true)?;
        assert!(data.transfer(MAX_PAGES * PAGE, &mut [1], true).is_err());
        Ok(())
    }
}
