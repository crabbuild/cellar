// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Uncompressed KWSNAP1 interchange for a quiescent base image.
use crate::unkernel::wasm::{MAX_VSOCK_PAYLOAD, VSOCK_HEADER};
use anyhow::{ensure, Context as _, Result};
use serde::{Deserialize, Serialize};

pub(super) const PAGE: usize = 65536;
const MAGIC: &[u8; 8] = b"KWSNAP1\n";

type Region<'a> = (usize, &'a [u8]);

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Header {
    version: u8,
    fingerprint: String,
    #[serde(default = "one_cpu")]
    cpus: u32,
    memory64: bool,
    memory_bytes: usize,
    free_bytes: usize,
    monotonic_ms: f64,
    console_size: usize,
    input_bytes: usize,
    chunks: usize,
    disks: Vec<()>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ttys: Vec<()>,
    devices: Devices,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Devices {
    vsock: Socket,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Socket {
    guest_cid: u32,
    rx_max: u32,
}

pub(super) struct State {
    pub cpus: u32,
    pub size: usize,
    pub monotonic: u64,
    pub cid: u32,
    pub max: usize,
}

pub(super) fn limit(size: usize) -> usize {
    12 + PAGE + (size / PAGE) * (PAGE + 4)
}

fn one_cpu() -> u32 {
    1
}

impl State {
    pub fn encode<'a>(
        &self,
        fingerprint: &str,
        runs: impl Iterator<Item = Region<'a>> + Clone,
    ) -> Result<Vec<u8>> {
        self.encode_reserved(fingerprint, runs, |_| Ok(()))
    }

    pub(super) fn encode_reserved<'a>(
        &self,
        fingerprint: &str,
        runs: impl Iterator<Item = Region<'a>> + Clone,
        reserve: impl FnOnce(usize) -> Result<()>,
    ) -> Result<Vec<u8>> {
        ensure!(
            (1..=16).contains(&self.cpus)
                && self.size.is_multiple_of(PAGE)
                && (1..=MAX_VSOCK_PAYLOAD).contains(&self.max),
            "invalid machine"
        );
        let mut previous = None;
        let mut chunks = 0;
        for (offset, bytes) in runs.clone() {
            let index = offset / PAGE;
            ensure!(
                offset < self.size && bytes.len() <= PAGE - offset % PAGE,
                "invalid memory extent"
            );
            if previous != Some(index) && bytes.iter().any(|b| *b != 0) {
                chunks += 1;
                previous = Some(index);
            }
        }
        let header = serde_json::to_vec(&Header {
            version: 1,
            fingerprint: fingerprint.into(),
            cpus: self.cpus,
            memory64: false,
            memory_bytes: self.size,
            free_bytes: 0,
            monotonic_ms: self.monotonic as f64 / 1e6,
            console_size: 0,
            input_bytes: 0,
            chunks,
            disks: Vec::new(),
            ttys: Vec::new(),
            devices: Devices {
                vsock: Socket {
                    guest_cid: self.cid,
                    rx_max: (self.max + VSOCK_HEADER) as u32,
                },
            },
        })?;
        ensure!(header.len() <= PAGE, "oversized KWSNAP1 header");
        let mut out = Vec::new();
        let len = 12 + header.len() + chunks * (4 + PAGE);
        reserve(len)?;
        out.try_reserve_exact(len)?;
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&(header.len() as u32).to_le_bytes());
        out.extend_from_slice(&header);
        previous = None;
        for (offset, bytes) in runs {
            let index = offset / PAGE;
            if previous != Some(index) {
                if bytes.iter().all(|b| *b == 0) {
                    continue;
                }
                ensure!(previous.is_none_or(|p| p < index), "unordered memory");
                out.extend_from_slice(&u32::try_from(index)?.to_le_bytes());
                out.resize(out.len() + PAGE, 0);
                previous = Some(index);
            }
            let start = out.len() - PAGE + offset % PAGE;
            out[start..start + bytes.len()].copy_from_slice(bytes);
        }
        Ok(out)
    }

    pub fn decode<'a>(
        artifact: &'a [u8],
        fingerprint: &str,
        cpus: u32,
        size: usize,
    ) -> Result<(Self, Vec<Region<'a>>)> {
        ensure!(
            artifact.starts_with(MAGIC) && (12..=limit(size)).contains(&artifact.len()),
            "invalid KWSNAP1 envelope"
        );
        let end = 12usize
            .checked_add(usize::try_from(u32::from_le_bytes(
                artifact[8..12].try_into()?,
            ))?)
            .context("oversized KWSNAP1 header")?;
        ensure!(end <= 12 + PAGE, "oversized KWSNAP1 header");
        let h: Header = serde_json::from_slice(artifact.get(12..end).context("truncated header")?)?;
        ensure!(
            h.version == 1
                && h.fingerprint == fingerprint
                && (1..=16).contains(&cpus)
                && h.cpus == cpus
                && !h.memory64
                && h.memory_bytes == size
                && size.is_multiple_of(PAGE)
                && h.free_bytes <= size
                && (h.console_size == 0 || h.console_size == (80 | 24 << 16))
                && h.ttys.is_empty()
                && h.input_bytes == 0
                && h.disks.is_empty(),
            "incompatible KWSNAP1 guest"
        );
        let socket = h.devices.vsock;
        let max = (socket.rx_max as usize).saturating_sub(VSOCK_HEADER);
        let nanos = h.monotonic_ms * 1e6;
        ensure!(
            socket.guest_cid == 3
                && (1..=MAX_VSOCK_PAYLOAD).contains(&max)
                && (0.0..u64::MAX as f64).contains(&nanos),
            "invalid KWSNAP1 device state"
        );
        ensure!(
            h.chunks <= size / PAGE && artifact.len() - end == h.chunks * (4 + PAGE),
            "invalid KWSNAP1 payload"
        );
        let mut pages = Vec::with_capacity(h.chunks);
        let mut next = 0;
        for record in artifact[end..].as_chunks::<{ 4 + PAGE }>().0 {
            let index = u32::from_le_bytes(record[..4].try_into()?) as usize;
            ensure!((next..size / PAGE).contains(&index), "invalid KWSNAP1 page");
            pages.push((index * PAGE, &record[4..]));
            next = index + 1;
        }
        Ok((
            Self {
                cpus,
                size,
                monotonic: nanos.round() as u64,
                cid: socket.guest_cid,
                max,
            },
            pages,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_records_and_fail_closed_parsing() -> Result<()> {
        let state = State {
            cpus: 1,
            size: PAGE * 3,
            monotonic: 1_234_567,
            cid: 3,
            max: 4096,
        };
        let parts = [
            (4096, &[7u8][..]),
            (8192, &[8][..]),
            (PAGE, &[0][..]),
            (PAGE * 2, &[9][..]),
        ];
        let bytes = state.encode("linux", parts.into_iter())?;
        let read = |raw: &[u8]| State::decode(raw, "linux", 1, state.size).map(|_| ());
        let (restored, pages) = State::decode(&bytes, "linux", 1, state.size)?;
        assert_eq!(restored.monotonic, state.monotonic);
        assert_eq!((restored.cid, restored.max), (3, 4096));
        assert_eq!(pages.len(), 2);
        assert_eq!(
            (pages[0].1[4096], pages[0].1[8192], pages[1].1[0]),
            (7, 8, 9)
        );
        assert_eq!(pages[1].0, 2 * PAGE);
        assert!(State::decode(&bytes, "other", 1, state.size).is_err());
        assert!(State::decode(&bytes, "linux", 1, 2 * PAGE).is_err());
        for n in [0, 8, 11, 12, 25, bytes.len() - 1] {
            assert!(read(&bytes[..n]).is_err());
        }
        let mut invalid = bytes.clone();
        let last = invalid.len() - PAGE - 4;
        for index in [0u32, 3, u32::MAX] {
            invalid[last..last + 4].copy_from_slice(&index.to_le_bytes());
            assert!(read(&invalid).is_err());
        }
        let mut extra = bytes;
        extra.push(0);
        assert!(read(&extra).is_err());
        Ok(())
    }
}
