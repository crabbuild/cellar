// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A private sparse disk exchange. No SQLite name, generation, retention
//! decision or checkpoint key is entrusted to the child. Disk and memory
//! checkpoint payloads are mutually exclusive in the bounded pipe.
use super::FRAME;
use crate::{
    unkernel::wasm::{Disk, Profile},
    Validation,
};
use anyhow::{ensure, Context as _, Result};

// Even an overlay scattered over thousands of regions fits inside the
// smallest worker memory frame. Larger volumes require streaming block I/O.
pub(super) const MAX_MIB: usize = 32;
const MAGIC: [u8; 4] = *b"DSK1";
pub(super) const MAX_REPLY: usize = FRAME + 4 + 52 + MAX_MIB * 256 * (4096 + 72);

type DiskWithQuota = (Disk, usize);

pub(super) fn pack(mut header: Vec<u8>, disk: Option<DiskWithQuota>) -> Result<Vec<u8>> {
    let Some((disk, quota)) = disk else {
        return Ok(header);
    };
    ensure!(
        (1..=MAX_MIB).contains(&quota) && header.len() <= FRAME + 4,
        Validation
    );
    let mut frame = MAGIC.to_vec();
    frame.extend_from_slice(&u32::try_from(header.len())?.to_le_bytes());
    frame.extend_from_slice(&u32::try_from(quota)?.to_le_bytes());
    frame.extend_from_slice(&disk.profile.encode());
    frame.append(&mut header);
    disk.finish(|key, map, data| {
        frame.extend_from_slice(&u32::try_from(data.len())?.to_le_bytes());
        frame.extend_from_slice(&key);
        frame.extend_from_slice(&map);
        frame.extend_from_slice(&data);
        ensure!(frame.len() <= MAX_REPLY, Validation);
        Ok(())
    })?;
    Ok(frame)
}

fn take<'a>(buf: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (data, rest) = buf.split_at_checked(n).context("truncated worker disk")?;
    *buf = rest;
    Ok(data)
}

fn size(buf: &mut &[u8]) -> Result<usize> {
    Ok(u32::from_le_bytes(take(buf, 4)?.try_into()?) as usize)
}

pub(super) fn unpack(
    mut bytes: &[u8],
    profile: Option<Profile>,
    max: usize,
) -> Result<(&[u8], Option<DiskWithQuota>)> {
    if !bytes.starts_with(&MAGIC) {
        return Ok((bytes, None));
    }
    ensure!(bytes.len() <= MAX_REPLY, Validation);
    take(&mut bytes, 4)?;
    let length = size(&mut bytes)?;
    let quota = size(&mut bytes)?;
    ensure!(
        (4..=FRAME + 4).contains(&length) && (1..=max.min(MAX_MIB)).contains(&quota),
        Validation
    );
    let id = Profile::decode(take(&mut bytes, 40)?)?;
    ensure!(Some(id) == profile, "worker data disk identity mismatch");
    let header = take(&mut bytes, length)?;
    // A normal header cannot hide another (memory) checkpoint.
    ensure!(
        u32::from_le_bytes(header[..4].try_into()?) as usize == length - 4,
        Validation
    );
    let disk = Disk::new(quota, id);
    while !bytes.is_empty() {
        let n = size(&mut bytes)?;
        let key = take(&mut bytes, 32)?;
        let map = take(&mut bytes, 36)?;
        disk.load_region(map, take(&mut bytes, n)?, key)?;
    }
    Ok((header, Some((disk, quota))))
}

#[cfg(test)]
#[test]
fn private_disk_is_bounded_and_cannot_substitute_its_identity() -> Result<()> {
    use sha2::{Digest, Sha256};
    let mut id = [0; 40];
    id[..8].copy_from_slice(&(1u64 << 30).to_le_bytes());
    let profile = Profile::decode(&id)?;
    let disk = Disk::new(1, profile);
    let mut map = [0u8; 36];
    map[4] = 1;
    let data = [7u8; 4096];
    let key = Sha256::new()
        .chain_update(map)
        .chain_update(data)
        .finalize();
    disk.load_region(&map, &data, &key)?;
    let mut frame = pack(vec![1, 0, 0, 0, b'0'], Some((disk, 1)))?;
    assert!(unpack(&frame, None, 1).is_err());
    assert!(unpack(&frame, Some(profile), 0).is_err());
    let (header, decoded) = unpack(&frame, Some(profile), 1)?;
    assert_eq!(pack(header.to_vec(), decoded)?, frame);
    frame.pop();
    assert!(unpack(&frame, Some(profile), 1).is_err());
    Ok(())
}
