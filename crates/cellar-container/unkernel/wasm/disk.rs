// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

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
const PAGE: usize = 4096;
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
        let mut bytes = Vec::new();
        let limit = 24 + MAX_TEMPLATE * (8 + PAGE);
        ensure!(gzip.len() <= limit, "oversize data disk template");
        GzDecoder::new(gzip)
            .take(limit as u64 + 1)
            .read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() >= 24
                && &bytes[..8] == b"KWSPARS1"
                && u32::from_le_bytes(bytes[16..20].try_into()?) == PAGE as u32,
            "invalid kwdata geometry"
        );
        let profile = Profile::new(
            u64::from_le_bytes(bytes[8..16].try_into()?),
            Sha256::digest(gzip).into(),
        )?;
        let count = u32::from_le_bytes(bytes[20..24].try_into()?) as usize;
        ensure!(
            count <= MAX_TEMPLATE && bytes.len() == 24 + count * (8 + PAGE),
            "invalid kwdata length"
        );
        let (indices, data) = bytes[24..].split_at(count * 8);
        let mut pages = Pages::new();
        let (indices, _) = indices.as_chunks::<8>();
        let (data, _) = data.as_chunks::<PAGE>();
        for (index, page) in indices.iter().zip(data) {
            let n = u64::from_le_bytes(*index);
            ensure!(
                n < profile.bytes / PAGE as u64
                    && pages.insert(n as u32, Box::new(*page)).is_none(),
                "invalid kwdata page"
            );
        }
        Ok(Self(pages, profile))
    }
}

pub(in crate::unkernel) const MAX_VOLUME_MIB: usize = 32 * 1024;

// A large volume keeps one bitmap and digest per committed region.
// Clean regions are faulted from the existing immutable chunk table. A
// private sparse file holds only modified regions, never published paths.
#[derive(Default)]
struct Overlay {
    regions: BTreeMap<u32, Region>,
    count: usize,
    source: Option<Box<dyn RegionSource>>,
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

// Keep the cell activation graph out of every guest's Send and Sync proofs.
// The source owns its storage handle and can only fetch immutable chunks.
trait RegionSource: Send {
    fn read_region(&self, key: &[u8; 32]) -> Result<(Vec<u8>, Vec<u8>)>;
}

impl RegionSource for cellar::sdk::Storage {
    fn read_region(&self, key: &[u8; 32]) -> Result<(Vec<u8>, Vec<u8>)> {
        use cellar::sdk::storage::SqlValue;
        let mut cursor = self.sql_cursor(
            "SELECT header,data FROM unkernel_volume_chunks WHERE digest=?",
            &[SqlValue::Blob(key.to_vec())],
        )?;
        let row = cursor
            .next_raw()?
            .context("volume region no longer available")?;
        let columns: [SqlValue; 2] = row
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid volume region"))?;
        let [SqlValue::Blob(header), SqlValue::Blob(data)] = columns else {
            anyhow::bail!("invalid volume region")
        };
        Ok((header, data))
    }
}

impl Overlay {
    fn load_clean(&mut self, at: u32, key: [u8; 32]) -> Result<()> {
        if self.cached.as_ref().is_some_and(|(index, _)| *index == at) {
            return Ok(());
        }
        let source = self.source.as_ref().context("missing chunk store")?;
        let (header, data) = source.read_region(&key)?;
        verify(&header, &data, &key)?;
        let region = &self.regions[&at];
        ensure!(header == region.header(at), "changed volume header");
        let mut buffer = vec![0; REGION as usize * PAGE].into_boxed_slice();
        let mut blocks = data.as_chunks::<PAGE>().0.iter();
        for (i, page) in buffer.as_chunks_mut::<PAGE>().0.iter_mut().enumerate() {
            if region.has(i as u32) {
                page.copy_from_slice(blocks.next().context("missing block")?);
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
            if self.spill.is_none() {
                self.spill = Some(tempfile::tempfile()?);
            }
            if let Some(key) = self.regions.get(&at).and_then(|r| r.key) {
                self.load_clean(at, key)?;
                let (_, data) = self.cached.take().context("missing volume region")?;
                let file = self.spill.as_mut().context("missing volume scratch")?;
                file.seek(SeekFrom::Start(u64::from(at) * PAGE as u64))?;
                file.write_all(&data)?;
            }
            if !remove {
                let file = self.spill.as_mut().context("missing volume scratch")?;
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
        self.attach(header, bytes, digest, None)
    }

    pub(in crate::unkernel) fn attach(
        &self,
        header: &[u8],
        bytes: &[u8],
        digest: &[u8],
        source: Option<&cellar::sdk::Storage>,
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
        if let Some(db) = source.filter(|_| large) {
            pages.source.get_or_insert_with(|| Box::new(db.clone()));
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
        let indices = pages.regions.keys().copied().collect::<Vec<_>>();
        let mut page = [0; PAGE];
        for at in indices {
            if let Some(key) = pages.regions[&at].key.filter(|_| reuse) {
                emit(key.to_vec(), None)?;
                continue;
            }
            let header = pages.regions[&at].header(at);
            let mut bytes = Vec::new();
            for i in 0..REGION {
                if pages.regions[&at].has(i) {
                    pages.get(at + i, &mut page)?;
                    bytes.extend_from_slice(&page);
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
            let existing = pages.regions.get(&first(n)).is_some_and(|r| r.has(n));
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
                    pages.put(
                        n,
                        &page,
                        &page == base,
                        self.disk.limit > 8 * REGION as usize,
                    )?;
                }
            } else {
                bytes[..len].copy_from_slice(&page[range]);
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
    fn clean_regions_verify_sources_before_caching_sparse_pages() -> Result<()> {
        struct Source(Vec<u8>, Vec<u8>);

        impl RegionSource for Source {
            fn read_region(&self, _: &[u8; 32]) -> Result<(Vec<u8>, Vec<u8>)> {
                Ok((self.0.clone(), self.1.clone()))
            }
        }

        let mut map = [0u8; 32];
        map[0] = 0b101;
        let mut region = Region { map, key: None };
        let header = region.header(REGION);
        let data = [vec![3; PAGE], vec![7; PAGE]].concat();
        let key = Sha256::new()
            .chain_update(&header)
            .chain_update(&data)
            .finalize()
            .into();
        region.key = Some(key);
        let mut overlay = Overlay {
            source: Some(Box::new(Source(header.clone(), vec![0; data.len()]))),
            regions: BTreeMap::from([(REGION, region)]),
            ..Overlay::default()
        };
        assert!(overlay.load_clean(REGION, key).is_err());
        assert!(overlay.cached.is_none());
        overlay.source = Some(Box::new(Source(header, data)));
        overlay.load_clean(REGION, key)?;
        let (_, cached) = overlay.cached.as_ref().unwrap();
        let (pages, tail) = cached.as_chunks::<PAGE>();
        assert!(tail.is_empty());
        assert_eq!(pages[0], [3; PAGE]);
        assert_eq!(pages[1], ZERO);
        assert_eq!(pages[2], [7; PAGE]);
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
