// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Pinned kwblk interface for the optional EROFS root and writable data disk.
use super::dirty::write as write_tracked;
use super::host::get;
use anyhow::{ensure, Result};
use sha2::{Digest, Sha256};
use wasmtime::SharedMemory;

/// Verified upstream EROFS root images for the pinned kernel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Distro {
    Alpine,
    Debian,
}

impl Distro {
    pub(super) fn verify(self, bytes: &[u8]) -> Result<()> {
        let (len, digest) = match self {
            Self::Alpine => (
                4046848,
                "562fe5903b78ff621cb06ba89c16a07a62eb951fbbad3a2873975a09541c28bc",
            ),
            Self::Debian => (
                77791232,
                "15c80aff5089bf6cbcd82964bcecafa1bea5086aa526170bcbd4974b947cdf78",
            ),
        };
        ensure!(
            bytes.len() == len && hex::encode(Sha256::digest(bytes)) == digest,
            "expected pinned {self:?} EROFS image"
        );
        Ok(())
    }
}

// Match the pinned initramfs and upstream probeDistro. The operator supplies
// the digest independently. Superblock checks alone cannot establish trust.
pub(super) fn verify_root(bytes: &[u8], expected: &str) -> Result<()> {
    ensure!(
        bytes.len() >= 4096 && bytes.len().is_multiple_of(512),
        "invalid root disk size"
    );
    ensure!(
        hex::encode(Sha256::digest(bytes)) == expected,
        "root disk checksum mismatch"
    );
    let label = if bytes[1024..1028] == 0xe0f5e1e2_u32.to_le_bytes() {
        &bytes[1088..1104]
    } else if bytes[1080..1082] == 0xef53_u16.to_le_bytes() {
        &bytes[1144..1160]
    } else {
        anyhow::bail!("expected EROFS or ext4 root disk")
    };
    ensure!(
        label.split(|&b| b == 0).next() == Some(b"kwroot".as_slice()),
        "expected kwroot volume label"
    );
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum Device<'a> {
    Root(&'a [u8]),
    Data(&'a super::disk::Data),
}

impl Device<'_> {
    fn size(self) -> u64 {
        match self {
            Self::Root(bytes) => bytes.len() as u64,
            Self::Data(data) => data.disk.profile.bytes,
        }
    }
}

pub(super) fn info(
    memory: &SharedMemory,
    addr: usize,
    disk: Device<'_>,
    flags: Option<&SharedMemory>,
) -> Result<i32> {
    let mut data = [0; 16];
    data[..8].copy_from_slice(&disk.size().to_le_bytes());
    data[8..12].copy_from_slice(&u32::from(matches!(disk, Device::Root(_))).to_le_bytes());
    data[12..].copy_from_slice(&512u32.to_le_bytes());
    write_tracked(memory, flags, addr, &data)?;
    Ok(0)
}

// Requests complete inline. Validate every scatter segment before any writes.
pub(super) fn submit(
    ram: super::ram::Ram<'_>,
    addr: usize,
    disk: Device<'_>,
    flags: Option<&SharedMemory>,
) -> Result<i32> {
    let memory = ram.memory();
    let header = get::<32>(memory, addr)?;
    let write = match u32::from_le_bytes(header[4..8].try_into()?) {
        0 => false,
        1 if matches!(disk, Device::Data(_)) => true,
        2 => return Ok(0),
        1 => return Ok(-30),
        _ => return Ok(-95),
    };
    let sector = u64::from_le_bytes(header[8..16].try_into()?);
    let length = u64::from_le_bytes(header[16..24].try_into()?);
    let n = u32::from_le_bytes(header[24..28].try_into()?) as usize;
    if sector > disk.size() / 512 || n > 4096 || length > disk.size() - sector * 512 {
        return Ok(-5);
    }
    let mut remaining = length;
    // Snapshot the complete descriptor list before mutating RAM or disk.
    // Normal filesystem requests fit inline. Keep the bounded heap path for
    // larger scatter/gather lists, including lists overlapping the output.
    let mut inline = [(0usize, 0usize); 16];
    let mut overflow;
    let segments = if n <= inline.len() {
        &mut inline[..n]
    } else {
        overflow = vec![(0usize, 0usize); n];
        &mut overflow[..]
    };
    for (i, slot) in segments.iter_mut().enumerate() {
        let seg = get::<16>(memory, addr + 32 + i * 16)?;
        let target = usize::try_from(u64::from_le_bytes(seg[..8].try_into()?))?;
        let len = u64::from_le_bytes(seg[8..].try_into()?);
        if len > remaining
            || target > memory.data_size()
            || len > (memory.data_size() - target) as u64
        {
            return Ok(-5);
        }
        remaining -= len;
        *slot = (target, len as usize);
    }
    if remaining != 0 {
        return Ok(-5);
    }
    let mut offset = usize::try_from(sector * 512)?;
    let mut scratch = [0; super::disk::PAGE];
    for &(target, len) in segments.iter() {
        match disk {
            Device::Root(bytes) => ram.write(flags, target, &bytes[offset..offset + len])?,
            Device::Data(data) => {
                for start in (0..len).step_by(super::disk::PAGE) {
                    let size = (len - start).min(super::disk::PAGE);
                    let bytes = &mut scratch[..size];
                    if write {
                        ram.read_into(target + start, bytes)?;
                    }
                    data.transfer(offset + start, bytes, write)?;
                    if !write {
                        ram.write(flags, target + start, bytes)?;
                    }
                }
            }
        }
        offset += len;
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::super::host::put;
    use super::*;
    use wasmtime::{Config, Engine, MemoryType};

    #[test]
    fn custom_roots_require_a_trusted_digest_and_kwroot_label() {
        let mut disk = vec![0; 4096];
        let digest = |data: &[u8]| hex::encode(Sha256::digest(data));
        assert!(verify_root(&disk, &digest(&disk)).is_err());
        disk[1080..1082].copy_from_slice(&0xef53_u16.to_le_bytes());
        assert!(verify_root(&disk, &digest(&disk)).is_err());
        disk[1144..1150].copy_from_slice(b"kwroot");
        let expected = digest(&disk);
        assert!(verify_root(&disk, &expected).is_ok());
        disk[3000] = 1;
        assert!(verify_root(&disk, &expected).is_err());
        assert!(verify_root(&[], &expected).is_err());
    }

    #[test]
    fn only_pinned_distro_bytes_are_admitted() {
        assert!(Distro::Alpine.verify(&vec![0; 4046848]).is_err());
        assert!(Distro::Debian.verify(&[]).is_err());
    }

    #[test]
    fn scatter_validates_every_descriptor_before_overlapping_output() -> Result<()> {
        let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
        let ram = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let disk = [0x5a; 512];
        for count in [16usize, 17] {
            put(&ram, 0, &[0; 32])?;
            put(&ram, 16, &(count as u64).to_le_bytes())?;
            put(&ram, 24, &(count as u32).to_le_bytes())?;
            for i in 0..count {
                // The first byte overwrites the last descriptor's address.
                let target = if i == 0 {
                    32 + 16 * (count - 1)
                } else {
                    512 + i
                };
                put(&ram, 32 + i * 16, &(target as u64).to_le_bytes())?;
                put(&ram, 40 + i * 16, &1u64.to_le_bytes())?;
            }
            let last = 32 + 16 * (count - 1);
            let address = get::<8>(&ram, last)?;
            put(&ram, last + 8, &2u64.to_le_bytes())?;
            assert_eq!(submit((&ram).into(), 0, Device::Root(&disk), None)?, -5);
            assert_eq!(get::<8>(&ram, last)?, address);
            put(&ram, last + 8, &1u64.to_le_bytes())?;
            assert_eq!(submit((&ram).into(), 0, Device::Root(&disk), None)?, 0);
            assert_eq!(get::<1>(&ram, last)?, [0x5a]);
            assert_eq!(get::<1>(&ram, 511 + count)?, [0x5a]);
        }
        Ok(())
    }

    #[test]
    fn reads_scatter_across_buffers_and_rejects_malformed_requests() -> Result<()> {
        let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
        let m = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let disk: Vec<u8> = (0..1024).map(|i| (i / 2) as u8).collect();
        info(&m, 128, Device::Root(&disk), None)?;
        ensure!(
            u64::from_le_bytes(get(&m, 128)?) == 1024 && u32::from_le_bytes(get(&m, 136)?) == 1
        );
        for (i, word) in [0u64, 1, 512, 2, 1024, 100, 2048, 412]
            .into_iter()
            .enumerate()
        {
            put(&m, i * 8, &word.to_le_bytes())?;
        }
        ensure!(submit((&m).into(), 0, Device::Root(&disk), None)? == 0);
        ensure!(get::<100>(&m, 1024)? == disk[512..612]);
        ensure!(get::<412>(&m, 2048)? == disk[612..]);
        put(&m, 40, &513u64.to_le_bytes())?;
        ensure!(submit((&m).into(), 0, Device::Root(&disk), None)? == -5);
        put(&m, 8, &u64::MAX.to_le_bytes())?;
        ensure!(submit((&m).into(), 0, Device::Root(&disk), None)? == -5);
        put(&m, 4, &1u32.to_le_bytes())?;
        ensure!(submit((&m).into(), 0, Device::Root(&disk), None)? == -30);
        ensure!(submit((&m).into(), usize::MAX, Device::Root(&disk), None).is_err());
        Ok(())
    }
}
