// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The extra data on the private pipe is a bounded sparse image, never a
//! SQLite key or a serialized Wasmtime module. Nothing is staged on disk.
use super::{stream::Spec, Reply, Request, FRAME};
use crate::{
    unkernel::{
        governor::Account,
        wasm::{Checkpoint, Memory, MAX_VSOCK_PAYLOAD},
    },
    Validation,
};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::io::Read;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Profile {
    pub cpus: u32,
    pub mib: u32,
}

impl Profile {
    pub const BASE: Self = Self { cpus: 1, mib: 96 };

    pub fn new(cpus: u32, mib: u32) -> Result<Self> {
        let minimum = match cpus {
            1 => 64,
            2..=8 => 96,
            9..=16 => 256,
            _ => anyhow::bail!(Validation),
        };
        ensure!((minimum..=1024).contains(&mib), Validation);
        Ok(Self { cpus, mib })
    }

    pub fn ram(self) -> usize {
        (self.mib as usize) << 20
    }

    pub fn max(self) -> usize {
        let size = self.ram();
        4 + FRAME + 20 + size + size / 4096 * 8
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    pub root: String,
    pub profile: Profile,
    pub streams: Spec,
    pub job: Request,
    pub durable: bool,
    pub online: bool,
    pub linked: bool,
    pub resume: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Output {
    pub profile: Profile,
    pub result: Reply,
    pub capture_us: u64,
    pub read_bytes: usize,
    pub reused_bytes: usize,
}

pub(super) fn encode(
    profile: Profile,
    header: &impl Serialize,
    state: Option<&Checkpoint>,
) -> Result<Vec<u8>> {
    let mut frame = vec![0; 4];
    serde_json::to_writer(&mut frame, header)?;
    let length = frame.len() - 4;
    ensure!(length <= FRAME, Validation);
    frame[..4].copy_from_slice(&(length as u32).to_le_bytes());
    if let Some(state) = state {
        ensure!(state.memory.len() == profile.ram(), Validation);
        // Grow once, without rounding an almost-full image up to twice its size.
        frame.try_reserve_exact(16 + state.memory.sparse_len())?;
        frame.extend_from_slice(&state.monotonic.to_le_bytes());
        frame.extend_from_slice(&state.cid.to_le_bytes());
        frame.extend_from_slice(&u32::try_from(state.max)?.to_le_bytes());
        state.memory.encode_sparse(&mut frame)?;
    }
    ensure!(frame.len() <= profile.max(), Validation);
    Ok(frame)
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(
    profile: Profile,
    bytes: &[u8],
    account: Option<Account>,
) -> Result<(T, Option<Checkpoint>)> {
    ensure!(
        (4..=profile.max()).contains(&bytes.len()),
        "invalid worker frame size"
    );
    let len = u32::from_le_bytes(bytes[..4].try_into()?) as usize;
    ensure!(
        len <= FRAME && len <= bytes.len() - 4,
        "invalid worker header size"
    );
    let (header, mut data) = bytes[4..].split_at(len);
    let parsed = serde_json::from_slice(header)?;
    if data.is_empty() {
        return Ok((parsed, None));
    }
    let mut meta = [0; 16];
    data.read_exact(&mut meta)?;
    let monotonic = u64::from_le_bytes(meta[..8].try_into()?);
    let cid = u32::from_le_bytes(meta[8..12].try_into()?);
    let max = u32::from_le_bytes(meta[12..].try_into()?) as usize;
    ensure!(
        (1..=MAX_VSOCK_PAYLOAD).contains(&max),
        "invalid worker socket limit"
    );
    let start = data;
    let memory = Memory::decode_base(&mut data, profile.ram(), account, || Ok(start))?;
    ensure!(data.is_empty(), "trailing worker state");
    Ok((
        parsed,
        Some(Checkpoint {
            memory,
            template_charge: None,
            monotonic,
            cid,
            max,
        }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_profiles_fail_before_reserving_a_frame() {
        for (cpus, mib) in [(0, 96), (17, 256), (4, 64), (16, 96), (1, 1025)] {
            assert!(Profile::new(cpus, mib).is_err());
        }
        assert!(Profile::new(16, 256).is_ok());
        assert_eq!(Profile::new(2, 1024).unwrap().ram(), 1 << 30);
    }

    #[test]
    fn worker_rejects_truncation_trailing_state_and_oversized_header() -> Result<()> {
        let frame = encode(Profile::BASE, &42u32, None)?;
        for n in 0..frame.len() {
            assert!(decode::<u32>(Profile::BASE, &frame[..n], None).is_err());
        }
        assert_eq!(decode::<u32>(Profile::BASE, &frame, None)?.0, 42);
        let mut extra = frame;
        extra.extend_from_slice(&[0; 20]);
        assert!(decode::<u32>(Profile::BASE, &extra, None).is_err());
        let offset = extra.len() - 8;
        for max in [MAX_VSOCK_PAYLOAD + 1, 32404, MAX_VSOCK_PAYLOAD, 1] {
            extra[offset..offset + 4].copy_from_slice(&(max as u32).to_le_bytes());
            let result = decode::<u32>(Profile::BASE, &extra, None);
            if max <= MAX_VSOCK_PAYLOAD {
                assert_eq!(result?.1.unwrap().max, max);
            } else {
                assert!(result.is_err());
            }
        }
        extra.push(1);
        assert!(decode::<u32>(Profile::BASE, &extra, None).is_err());
        assert!(decode::<u32>(Profile::BASE, &u32::MAX.to_le_bytes(), None).is_err());
        Ok(())
    }
}
