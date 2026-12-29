// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! KWSNAP1 v1 little-endian records. Keep this codec independent of the
//! authenticated Cellar checkpoint codec. Refuse unsupported state in full.
use super::super::{
    governor::{Account, Pages},
    wasm::{Checkpoint, Memory},
};
use super::wire::State;
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use sha2::{Digest, Sha256};

// Address of the exported linux_banner in the pinned uniprocessor kernel.
const BANNER_ADDRESS: usize = 0xe50d0;

fn banner(memory: &Memory) -> Result<&str> {
    let data = memory
        .chunks()
        .find_map(|(start, data)| {
            data.get(BANNER_ADDRESS.checked_sub(start)?..)
                .filter(|s| !s.is_empty())
        })
        .context("missing Linux banner")?;
    let end = data
        .iter()
        .take(512)
        .position(|&b| b == 0)
        .context("invalid Linux banner")?;
    Ok(std::str::from_utf8(&data[..end])?.trim())
}

struct Export {
    bytes: Vec<u8>,
    _charge: Pages,
}

impl AsRef<[u8]> for Export {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub(super) fn encode(state: &Checkpoint, account: Option<Account>) -> Result<Bytes> {
    let mut charge = Pages::new(account);
    let bytes = State {
        size: state.memory.len(),
        monotonic: state.monotonic,
        cid: state.cid,
        max: state.max,
    }
    .encode_reserved(banner(&state.memory)?, state.memory.chunks(), |n| {
        charge.grow(n)
    })?;
    Ok(Bytes::from_owner(Export {
        bytes,
        _charge: charge,
    }))
}

pub(super) fn decode(
    bytes: &[u8],
    digest: [u8; 32],
    size: usize,
    account: Option<Account>,
    fingerprint: &str,
) -> Result<Checkpoint> {
    ensure!(bytes.len() <= super::wire::limit(size), "oversized KWSNAP1");
    ensure!(
        Sha256::digest(bytes).as_slice() == digest,
        "KWSNAP1 digest mismatch"
    );
    let (state, pages) = State::decode(bytes, fingerprint, size)?;
    let memory = Memory::exchange(size, &pages, account)?;
    ensure!(
        banner(&memory)? == fingerprint,
        "KWSNAP1 Linux banner mismatch"
    );
    Ok(Checkpoint {
        memory,
        template_charge: None,
        monotonic: state.monotonic,
        cid: state.cid,
        max: state.max,
    })
}

#[cfg(test)]
#[path = "prepared_tests.rs"]
mod tests;
