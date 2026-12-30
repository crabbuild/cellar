// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Physical SQLite rows for a private 9P tree. A logical entry can exceed
//! the SQLite value limit. Its manifest and parts commit in one generation.
use super::{shares::MAX_FILE, ShareLimits};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const CHUNK: usize = 1 << 20;
const PREFIX: &str = "////";
const _: () = assert!(MAX_FILE <= 9 * CHUNK);

type Entry = (String, Vec<u8>);
type Hashes = BTreeMap<String, [u8; 32]>;

fn hash(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

// The longest metadata prefix in a logical name is "///" (a mode).
// Guest paths never contain empty components. The "//" suffix groups
// each file's manifest (0) and chunks (1–8) in SQLite binary order.
fn key(name: &str, index: usize) -> String {
    format!("{PREFIX}{name}//{index}")
}

pub(super) fn load(
    limits: ShareLimits,
    mut next: impl FnMut() -> Result<Option<Entry>>,
) -> Result<(Vec<Entry>, Hashes)> {
    let mut files = Vec::new();
    let mut remaining = limits.bytes;
    let mut original = Hashes::new();
    while let Some((id, data)) = next()? {
        ensure!(files.len() < limits.entries, Validation);
        let Some(record) = id.strip_prefix(PREFIX) else {
            ensure!(data.len() <= CHUNK, Validation);
            remaining = remaining
                .checked_sub(data.len())
                .context("oversized share")?;
            original.insert(id.clone(), hash(&data));
            files.push((id, data));
            continue;
        };
        let name = record
            .strip_suffix("//0")
            .context("missing share manifest")?;
        ensure!(data.len() == 36 && !name.starts_with(PREFIX), Validation);
        let size = u32::from_le_bytes(data[..4].try_into()?) as usize;
        ensure!(size > CHUNK && size <= MAX_FILE, Validation);
        remaining = remaining.checked_sub(size).context("oversized share")?;
        let name = name.to_owned();
        original.insert(id, hash(&data));
        let mut body = Vec::with_capacity(size);
        for part in 1..=size.div_ceil(CHUNK) {
            let (id, bytes) = next()?.context("missing share chunk")?;
            ensure!(
                id == key(&name, part) && bytes.len() == CHUNK.min(size - body.len()),
                "invalid share chunk"
            );
            original.insert(id, hash(&bytes));
            body.extend_from_slice(&bytes);
        }
        ensure!(hash(&body) == data[4..], "invalid share checksum");
        files.push((name, body));
    }
    Ok((files, original))
}

// Remove matching keys even when the payload changed. Keys left in
// original become deletes, including obsolete parts after a truncation.
pub(super) fn changes(files: Vec<Entry>, original: &mut Hashes) -> Result<Vec<Entry>> {
    let mut writes = Vec::new();
    for (name, bytes) in files {
        ensure!(
            bytes.len() <= MAX_FILE && !name.starts_with(PREFIX),
            Validation
        );
        if bytes.len() <= CHUNK {
            if original.remove(&name).is_none_or(|old| old != hash(&bytes)) {
                writes.push((name, bytes));
            }
            continue;
        }
        let mut manifest = (bytes.len() as u32).to_le_bytes().to_vec();
        manifest.extend_from_slice(&hash(&bytes));
        for (index, data) in std::iter::once(manifest.as_slice())
            .chain(bytes.chunks(CHUNK))
            .enumerate()
        {
            let id = key(&name, index);
            if original.remove(&id).is_none_or(|old| old != hash(data)) {
                writes.push((id, data.to_vec()));
            }
        }
    }
    Ok(writes)
}

#[cfg(test)]
#[path = "share_rows_tests.rs"]
mod tests;
