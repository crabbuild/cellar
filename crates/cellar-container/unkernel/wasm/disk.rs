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

pub(super) const SIZE: u64 = 1 << 32;
const PAGE: usize = 4096;
const MAX_PAGES: usize = 2048;
const REGION: u32 = 256;
const ZERO: [u8; PAGE] = [0; PAGE];

type Pages = BTreeMap<u32, Box<[u8; PAGE]>>;

pub(super) struct Template(Pages);

impl Template {
    pub(super) fn parse(gzip: &[u8]) -> Result<Self> {
        let mut bytes = Vec::new();
        GzDecoder::new(gzip).take(4 << 20).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() >= 24
                && &bytes[..8] == b"KWSPARS1"
                && u64::from_le_bytes(bytes[8..16].try_into()?) == SIZE
                && u32::from_le_bytes(bytes[16..20].try_into()?) == PAGE as u32,
            "invalid kwdata geometry"
        );
        let count = u32::from_le_bytes(bytes[20..24].try_into()?) as usize;
        ensure!(
            count <= MAX_PAGES && bytes.len() == 24 + count * (8 + PAGE),
            "invalid kwdata length"
        );
        let (indices, data) = bytes[24..].split_at(count * 8);
        let mut pages = Pages::new();
        let (indices, _) = indices.as_chunks::<8>();
        let (data, _) = data.as_chunks::<PAGE>();
        for (index, page) in indices.iter().zip(data) {
            let n = u64::from_le_bytes(*index);
            ensure!(
                n < SIZE / PAGE as u64 && pages.insert(n as u32, Box::new(*page)).is_none(),
                "invalid kwdata page"
            );
        }
        Ok(Self(pages))
    }
}

pub(in crate::unkernel) const MAX_VOLUME_MIB: usize = 256;

/// One 1 MiB logical region per chunk. A write in a sparse hole cannot
/// move pages in later regions. Only materialized pages consume storage.
#[derive(Clone)]
pub(in crate::unkernel) struct Disk {
    pages: Arc<Mutex<Pages>>,
    limit: usize,
}

impl Disk {
    pub(in crate::unkernel) fn new(mib: usize) -> Self {
        Self {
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
        ensure!(
            header.len() == 36
                && !bytes.is_empty()
                && bytes.len() <= PAGE * REGION as usize
                && bytes.len().is_multiple_of(PAGE),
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
        let first = u32::from_le_bytes(header[..4].try_into()?);
        ensure!(
            first.is_multiple_of(REGION) && u64::from(first) < SIZE / PAGE as u64,
            "invalid disk offset"
        );
        let mut pages = self.pages.lock().unwrap();
        ensure!(
            pages.len() + bytes.len() / PAGE <= self.limit,
            "volume exceeds changed block limit"
        );
        ensure!(
            pages.last_key_value().is_none_or(|(n, _)| *n < first),
            "unordered volume regions"
        );
        let mut blocks = bytes.as_chunks::<PAGE>().0.iter();
        for i in 0..REGION {
            if header[4 + i as usize / 8] & (1 << (i % 8)) != 0 {
                pages.insert(
                    first + i,
                    Box::new(*blocks.next().context("missing volume block")?),
                );
            }
        }
        ensure!(blocks.next().is_none(), "unexpected volume block");
        Ok(())
    }

    // The supervisor joins the only writer before publication. Drain one
    // region at a time without holding the disk mutex during SQLite I/O.
    pub(in crate::unkernel) fn finish(
        self,
        mut emit: impl FnMut(Vec<u8>, Vec<u8>, Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let mut pages = std::mem::take(&mut *self.pages.lock().unwrap())
            .into_iter()
            .peekable();
        while let Some(&(n, _)) = pages.peek() {
            let first = n / REGION * REGION;
            let mut header = vec![0; 36];
            header[..4].copy_from_slice(&first.to_le_bytes());
            let mut data = Vec::new();
            while let Some((index, page)) = pages.next_if(|(index, _)| *index < first + REGION) {
                let at = (index - first) as usize;
                header[4 + at / 8] |= 1 << (at % 8);
                data.extend_from_slice(page.as_slice());
            }
            let key = Sha256::new()
                .chain_update(&header)
                .chain_update(&data)
                .finalize()
                .to_vec();
            emit(key, header, data)?;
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
            offset as u64 <= SIZE && bytes.len() as u64 <= SIZE - offset as u64,
            "invalid data disk range"
        );
        let mut pages = self.disk.pages.lock().unwrap();
        while !bytes.is_empty() {
            let n = (offset / PAGE) as u32;
            let start = offset % PAGE;
            let len = bytes.len().min(PAGE - start);
            let base = self.template.0.get(&n).map_or(&ZERO, Box::as_ref);
            let range = start..start + len;
            if write {
                // Skip writes of unchanged blocks, including sparse zeroes.
                if pages.contains_key(&n) || bytes[..len] != base[range.clone()] {
                    ensure!(
                        pages.len() < self.disk.limit || pages.contains_key(&n),
                        "volume exceeds changed block limit"
                    );
                    let page = pages.entry(n).or_insert_with(|| Box::new(*base));
                    page[range].copy_from_slice(&bytes[..len]);
                    if page.as_ref() == base {
                        pages.remove(&n);
                    }
                }
            } else {
                let page = pages.get(&n).map_or(base, Box::as_ref);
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

    #[test]
    fn sparse_overlay_round_trip_and_reclamation() -> Result<()> {
        let template = Arc::new(Template(BTreeMap::from([(1, Box::new([7; PAGE]))])));
        let mut data = Data {
            template,
            disk: Disk::new(8),
        };
        let mut buf = [0; 4];
        data.transfer(PAGE - 2, &mut buf, false)?;
        assert_eq!(buf, [0, 0, 7, 7]);
        data.transfer(PAGE - 2, &mut [1, 2, 3, 4], true)?;
        let restored = Disk::new(8);
        data.disk.finish(|digest, header, mut bytes| {
            assert_eq!(bytes.len(), 2 * PAGE);
            restored.load_region(&header, &bytes, &digest)?;
            bytes[0] ^= 1;
            assert!(Disk::new(8).load_region(&header, &bytes, &digest).is_err());
            Ok(())
        })?;
        data.disk = restored;
        data.transfer(PAGE - 2, &mut buf, false)?;
        assert_eq!(buf, [1, 2, 3, 4]);
        data.transfer(PAGE - 2, &mut [0, 0, 7, 7], true)?;
        assert!(data.disk.pages.lock().unwrap().is_empty());
        assert!(data.transfer(usize::MAX, &mut buf, false).is_err());
        Ok(())
    }

    #[test]
    fn filling_a_hole_preserves_later_region_digests() -> Result<()> {
        let regions = |fill| -> Result<Vec<Vec<u8>>> {
            let data = Data {
                template: Arc::new(Template(Pages::new())),
                disk: Disk::new(16),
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
    fn quota_counts_distinct_changes() -> Result<()> {
        let data = Data {
            template: Arc::new(Template(Pages::new())),
            disk: Disk::new(8),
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
