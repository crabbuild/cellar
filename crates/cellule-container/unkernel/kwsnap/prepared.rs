// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! KWSNAP1 v1 little-endian records. Keep this codec independent of the
//! authenticated Cellule checkpoint codec. Refuse unsupported state in full.
use super::super::{
    governor::{Account, Pages},
    wasm::{Checkpoint, Memory},
};
use super::wire::State;
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::io::Read;

// Exported linux_banner addresses in the two digest-pinned base kernels.
const BANNER_ADDRESS: usize = 0xe50d0;

pub(super) fn banner(memory: &Memory, cpus: u32) -> Result<&str> {
    let address = if cpus == 1 { BANNER_ADDRESS } else { 0xfeec0 };
    let data = memory
        .chunks()
        .find_map(|(start, data)| {
            data.get(address.checked_sub(start)?..)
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

pub(super) fn encode(state: &Checkpoint, cpus: u32, account: Option<Account>) -> Result<Bytes> {
    let mut charge = Pages::new(account);
    let bytes = State {
        cpus,
        size: state.memory.len(),
        monotonic: state.monotonic,
        cid: state.cid,
        max: state.max,
    }
    .encode_reserved(banner(&state.memory, cpus)?, state.memory.chunks(), |n| {
        charge.grow(n)
    })?;
    Ok(Bytes::from_owner(Export {
        bytes,
        _charge: charge,
    }))
}

const ZSTD: &[u8] = &[0x28, 0xb5, 0x2f, 0xfd];

pub(super) fn compress(raw: Bytes, account: Option<Account>) -> Result<Bytes> {
    let mut workspace = Pages::new(account.clone());
    workspace.grow(zstd::zstd_safe::compress_bound(raw.len()))?;
    let bytes = zstd::bulk::compress(&raw, 3)?;
    // Keep only the actual encoded size charged after the compressor exits.
    let mut charge = Pages::new(account);
    charge.grow(bytes.len())?;
    let bytes = bytes.into_boxed_slice().into_vec();
    Ok(Bytes::from_owner(Export {
        bytes,
        _charge: charge,
    }))
}

// WasmKernel can stream a frame without declaring its length. Authenticate
// before decompression, cap the decoder window and reject trailing frames.
// Charge each output chunk before extending the temporary allocation.
fn expand(bytes: &[u8], limit: usize, account: Option<Account>) -> Result<Export> {
    let mut reader = zstd::stream::read::Decoder::with_buffer(bytes)?.single_frame();
    reader.window_log_max(23)?;
    let mut charge = Pages::new(account);
    let mut result = Vec::new();
    let mut chunk = [0; 65536];
    loop {
        let n = reader.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        ensure!(n <= limit - result.len(), "oversized KWSNAP1");
        charge.grow(n)?;
        result.try_reserve_exact(n)?;
        result.extend_from_slice(&chunk[..n]);
    }
    ensure!(reader.finish().is_empty(), "trailing KWSNAP1 data");
    Ok(Export {
        bytes: result,
        _charge: charge,
    })
}

pub(super) fn decode(
    bytes: &[u8],
    digest: [u8; 32],
    size: usize,
    account: Option<Account>,
    fingerprint: &str,
    cpus: u32,
) -> Result<Checkpoint> {
    let limit = super::wire::limit(size);
    let compressed = bytes.starts_with(ZSTD);
    let max = if compressed {
        zstd::zstd_safe::compress_bound(limit)
    } else {
        limit
    };
    ensure!(bytes.len() <= max, "oversized KWSNAP1");
    ensure!(
        Sha256::digest(bytes).as_slice() == digest,
        "KWSNAP1 digest mismatch"
    );
    let decoded;
    let bytes = if compressed {
        decoded = expand(bytes, limit, account.clone())?;
        decoded.as_ref()
    } else {
        bytes
    };
    let (state, pages) = State::decode(bytes, fingerprint, cpus, size)?;
    let memory = Memory::exchange(size, &pages, account)?;
    ensure!(
        banner(&memory, cpus)? == fingerprint,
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
