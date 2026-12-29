// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! KWSNAP1 v1 little-endian records. Keep this codec independent of the
//! authenticated Cellar checkpoint codec. Refuse unsupported state in full.
use super::super::{
    governor::{Account, Pages},
    wasm::{Checkpoint, Memory},
};
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAGIC: &[u8; 8] = b"KWSNAP1\n";
const BLOCK: usize = 65536;
const RECORD: usize = BLOCK + 4;
const MAX_HEADER: usize = 16384;
const CONSOLE: u32 = 80 | (24 << 16);
const VSOCK_HEADER: usize = 44;
// The trimmed linux_banner of the verified uniprocessor kernel. The digest
// identifies compatibility only. The caller separately pins the whole file.
const BANNER_ADDRESS: usize = 0xe50d0;
const BANNER_SHA: &str = "7f6436be8663de2de0df3547b2790a27ab3e5566a2e6a6869ca2fbfa3945f8aa";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Header {
    version: u32,
    fingerprint: String,
    #[serde(default = "one_cpu")]
    cpus: u32,
    memory64: bool,
    memory_bytes: usize,
    free_bytes: usize,
    monotonic_ms: f64,
    console_size: u32,
    input_bytes: usize,
    chunks: usize,
    disks: Vec<()>,
    devices: Devices,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ttys: Vec<()>,
}

fn one_cpu() -> u32 {
    1
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Devices {
    vsock: Vsock,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Vsock {
    guest_cid: u32,
    rx_max: usize,
}

impl Header {
    fn validate(&self, size: usize) -> Result<()> {
        ensure!(
            self.version == 1
                && self.cpus == 1
                && !self.memory64
                && self.memory_bytes == size
                && size.is_multiple_of(BLOCK)
                && self.free_bytes <= size
                && self.chunks <= size / BLOCK,
            "incompatible KWSNAP1 machine"
        );
        ensure!(
            self.disks.is_empty()
                && self.ttys.is_empty()
                && self.input_bytes == 0
                && matches!(self.console_size, 0 | CONSOLE),
            "KWSNAP1 requires a quiescent, diskless guest"
        );
        let device = &self.devices.vsock;
        ensure!(
            device.guest_cid == 3 && (VSOCK_HEADER + 1..=BLOCK).contains(&device.rx_max),
            "unsupported KWSNAP1 vsock"
        );
        ensure!(
            (0.0..(i64::MAX as f64)).contains(&(self.monotonic_ms * 1e6)),
            "invalid KWSNAP1 clock"
        );
        ensure!(
            hex::encode(Sha256::digest(self.fingerprint.as_bytes())) == BANNER_SHA,
            "incompatible KWSNAP1 kernel"
        );
        Ok(())
    }
}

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
    let ram = &state.memory;
    let mut last = None;
    let mut chunks = 0;
    for (at, _) in ram.chunks() {
        if last.replace(at / BLOCK) != Some(at / BLOCK) {
            chunks += 1;
        }
    }
    let header = Header {
        version: 1,
        fingerprint: banner(ram)?.to_owned(),
        cpus: 1,
        memory64: false,
        memory_bytes: ram.len(),
        // No free-page bitmap survives preparation. Zero is conservative.
        free_bytes: 0,
        monotonic_ms: state.monotonic as f64 / 1e6,
        console_size: CONSOLE,
        input_bytes: 0,
        chunks,
        disks: vec![],
        devices: Devices {
            vsock: Vsock {
                guest_cid: state.cid,
                rx_max: state.max + VSOCK_HEADER,
            },
        },
        ttys: vec![],
    };
    header.validate(ram.len())?;
    let header = serde_json::to_vec(&header)?;
    let len = 12 + header.len() + chunks * RECORD;
    let mut charge = Pages::new(account);
    charge.grow(len)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(len)?;
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&u32::try_from(header.len())?.to_le_bytes());
    bytes.extend_from_slice(&header);
    last = None;
    for (at, page) in ram.chunks() {
        let index = at / BLOCK;
        if last.replace(index) != Some(index) {
            bytes.extend_from_slice(&u32::try_from(index)?.to_le_bytes());
            bytes.resize(bytes.len() + BLOCK, 0);
        }
        let start = bytes.len() - BLOCK + at % BLOCK;
        bytes[start..start + page.len()].copy_from_slice(page);
    }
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
) -> Result<Checkpoint> {
    ensure!(
        bytes.starts_with(MAGIC)
            && (12..=12 + MAX_HEADER + (size / BLOCK) * RECORD).contains(&bytes.len()),
        "invalid KWSNAP1 envelope"
    );
    ensure!(
        Sha256::digest(bytes).as_slice() == digest,
        "KWSNAP1 digest mismatch"
    );
    let header_len = u32::from_le_bytes(bytes[8..12].try_into()?) as usize;
    ensure!(
        header_len <= MAX_HEADER && header_len <= bytes.len() - 12,
        "invalid KWSNAP1 header"
    );
    let (json, records) = bytes[12..].split_at(header_len);
    let header: Header = serde_json::from_slice(json)?;
    header.validate(size)?;
    ensure!(
        records.len() == header.chunks * RECORD,
        "invalid KWSNAP1 extent"
    );
    let blocks = records.chunks_exact(RECORD).map(|record| {
        let index = u32::from_le_bytes([record[0], record[1], record[2], record[3]]);
        ((index as usize).saturating_mul(BLOCK), &record[4..])
    });
    let memory = Memory::from_blocks(size, account, blocks)?;
    ensure!(
        banner(&memory)? == header.fingerprint,
        "KWSNAP1 Linux banner mismatch"
    );
    let driver = header.devices.vsock;
    Ok(Checkpoint {
        memory,
        template_charge: None,
        monotonic: (header.monotonic_ms * 1e6).round() as u64,
        cid: driver.guest_cid,
        max: (driver.rx_max - VSOCK_HEADER).min(4096),
    })
}

#[cfg(test)]
#[path = "wire_tests.rs"]
mod tests;
