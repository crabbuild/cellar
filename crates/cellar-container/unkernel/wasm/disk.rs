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
const ENTRY: usize = PAGE + 4;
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

pub(in crate::unkernel) const MAX_IMAGE: usize = 32 + MAX_PAGES * ENTRY;

/// Private to one boot. The supervisor joins the only writer before publication.
#[derive(Clone, Default)]
pub(in crate::unkernel) struct Disk(Arc<Mutex<Pages>>);

impl Disk {
    pub(in crate::unkernel) fn restore(bytes: &[u8]) -> Result<Self> {
        ensure!(
            (32..=MAX_IMAGE).contains(&bytes.len()) && (bytes.len() - 32).is_multiple_of(ENTRY),
            "invalid volume length"
        );
        let (hash, payload) = bytes.split_at(32);
        ensure!(
            Sha256::digest(payload).as_slice() == hash,
            "invalid volume checksum"
        );
        let mut pages = Pages::new();
        for entry in payload.as_chunks::<ENTRY>().0 {
            let n = u32::from_le_bytes(entry[..4].try_into()?);
            ensure!(
                u64::from(n) < SIZE / PAGE as u64
                    && pages.insert(n, Box::new(entry[4..].try_into()?)).is_none(),
                "invalid volume block"
            );
        }
        Ok(Self(Arc::new(Mutex::new(pages))))
    }

    pub(in crate::unkernel) fn finish(&self) -> Vec<u8> {
        let pages = std::mem::take(&mut *self.0.lock().unwrap());
        let mut data = vec![0; 32];
        for (n, bytes) in pages {
            data.extend_from_slice(&n.to_le_bytes());
            data.extend_from_slice(bytes.as_slice());
        }
        let hash = Sha256::digest(&data[32..]);
        data[..32].copy_from_slice(&hash);
        data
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
        let mut pages = self.disk.0.lock().unwrap();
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
                        pages.len() < MAX_PAGES || pages.contains_key(&n),
                        "volume exceeds 8 MiB of changed blocks"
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
            disk: Disk::default(),
        };
        let mut buf = [0; 4];
        data.transfer(PAGE - 2, &mut buf, false)?;
        assert_eq!(buf, [0, 0, 7, 7]);
        data.transfer(PAGE - 2, &mut [1, 2, 3, 4], true)?;
        let mut image = data.disk.finish();
        assert_eq!(image.len(), 32 + 2 * ENTRY);
        data.disk = Disk::restore(&image)?;
        image[32] ^= 1;
        assert!(Disk::restore(&image).is_err());
        data.transfer(PAGE - 2, &mut buf, false)?;
        assert_eq!(buf, [1, 2, 3, 4]);
        data.transfer(PAGE - 2, &mut [0, 0, 7, 7], true)?;
        assert_eq!(data.disk.finish().len(), 32);
        assert!(data.transfer(usize::MAX, &mut buf, false).is_err());
        Ok(())
    }

    #[test]
    fn quota_counts_distinct_changes() -> Result<()> {
        let data = Data {
            template: Arc::new(Template(Pages::new())),
            disk: Disk::default(),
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
