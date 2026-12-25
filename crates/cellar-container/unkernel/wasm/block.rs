// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Synchronous, read-only kwblk device 0 for the pinned unkernel release.
use super::host::{get, put};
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

pub(super) fn info(memory: &SharedMemory, addr: usize, disk: &[u8]) -> Result<i32> {
    let mut data = [0; 16];
    data[..8].copy_from_slice(&(disk.len() as u64).to_le_bytes());
    data[8..12].copy_from_slice(&1u32.to_le_bytes()); // read only
    data[12..].copy_from_slice(&512u32.to_le_bytes());
    put(memory, addr, &data)?;
    Ok(0)
}

// kwblk uses sectors for offsets, bytes for lengths and 64-bit guest pointers.
// All reads finish inline. No IRQ or asynchronous completion queue is needed.
pub(super) fn submit(memory: &SharedMemory, addr: usize, disk: &[u8]) -> Result<i32> {
    let header = get::<32>(memory, addr)?;
    if u32::from_le_bytes(header[..4].try_into()?) != 0 {
        return Ok(-19);
    }
    match u32::from_le_bytes(header[4..8].try_into()?) {
        0 => (),
        2 => return Ok(0),
        1 | 3 | 4 => return Ok(-30),
        _ => return Ok(-95),
    }
    let sector = u64::from_le_bytes(header[8..16].try_into()?);
    let length = u64::from_le_bytes(header[16..24].try_into()?);
    let n = u32::from_le_bytes(header[24..28].try_into()?) as usize;
    if sector > (disk.len() / 512) as u64 || n > 4096 {
        return Ok(-5);
    }
    let start = sector as usize * 512;
    if length > (disk.len() - start) as u64 {
        return Ok(-5);
    }
    let mut source = &disk[start..start + length as usize];
    for i in 0..n {
        let seg = get::<16>(memory, addr + 32 + i * 16)?;
        let target = usize::try_from(u64::from_le_bytes(seg[..8].try_into()?))?;
        let len = usize::try_from(u64::from_le_bytes(seg[8..].try_into()?))?;
        if len > source.len() {
            return Ok(-5);
        }
        put(memory, target, &source[..len])?;
        source = &source[len..];
    }
    Ok(if source.is_empty() { 0 } else { -5 })
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmtime::{Config, Engine, MemoryType};

    #[test]
    fn only_pinned_distro_bytes_are_admitted() {
        assert!(Distro::Alpine.verify(&vec![0; 4046848]).is_err());
        assert!(Distro::Debian.verify(&[]).is_err());
    }

    #[test]
    fn reads_scatter_across_buffers_and_rejects_malformed_requests() -> Result<()> {
        let engine = Engine::new(Config::new().wasm_threads(true).shared_memory(true))?;
        let m = SharedMemory::new(&engine, MemoryType::shared(1, 1)?)?;
        let disk: Vec<u8> = (0..1024).map(|i| (i / 2) as u8).collect();
        info(&m, 128, &disk)?;
        ensure!(
            u64::from_le_bytes(get(&m, 128)?) == 1024 && u32::from_le_bytes(get(&m, 136)?) == 1
        );
        for (i, word) in [0u64, 1, 512, 2, 1024, 100, 2048, 412]
            .into_iter()
            .enumerate()
        {
            put(&m, i * 8, &word.to_le_bytes())?;
        }
        ensure!(submit(&m, 0, &disk)? == 0);
        ensure!(get::<100>(&m, 1024)? == disk[512..612]);
        ensure!(get::<412>(&m, 2048)? == disk[612..]);
        put(&m, 40, &513u64.to_le_bytes())?;
        ensure!(submit(&m, 0, &disk)? == -5);
        put(&m, 8, &u64::MAX.to_le_bytes())?;
        ensure!(submit(&m, 0, &disk)? == -5);
        put(&m, 4, &1u32.to_le_bytes())?;
        ensure!(submit(&m, 0, &disk)? == -30);
        ensure!(submit(&m, usize::MAX, &disk).is_err());
        Ok(())
    }
}
