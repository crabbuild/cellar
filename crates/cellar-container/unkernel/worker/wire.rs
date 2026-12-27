// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The extra data on the private pipe is a bounded sparse image, never a
//! SQLite key or a serialized Wasmtime module. Nothing is staged on disk.
use super::{Reply, Request, FRAME};
use crate::{
    unkernel::{
        governor::Account,
        wasm::{Checkpoint, Memory},
    },
    Validation,
};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::io::Read;

pub(super) const RAM: usize = 96 << 20;
pub(super) const MAX: usize = 4 + FRAME + 20 + RAM + RAM / 4096 * 8;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    pub job: Request,
    pub durable: bool,
    pub online: bool,
    pub linked: bool,
    pub resume: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Output {
    pub result: Reply,
    pub capture_us: u64,
    pub read_bytes: usize,
    pub reused_bytes: usize,
}

pub(super) fn encode(header: &impl Serialize, state: Option<&Checkpoint>) -> Result<Vec<u8>> {
    let mut frame = vec![0; 4];
    serde_json::to_writer(&mut frame, header)?;
    let length = frame.len() - 4;
    ensure!(length <= FRAME, Validation);
    frame[..4].copy_from_slice(&(length as u32).to_le_bytes());
    if let Some(state) = state {
        ensure!(state.memory.len() == RAM, Validation);
        // Grow once, without rounding an almost-full image up to twice its size.
        frame.try_reserve_exact(16 + state.memory.sparse_len())?;
        frame.extend_from_slice(&state.monotonic.to_le_bytes());
        frame.extend_from_slice(&state.cid.to_le_bytes());
        frame.extend_from_slice(&u32::try_from(state.max)?.to_le_bytes());
        state.memory.encode_sparse(&mut frame)?;
    }
    ensure!(frame.len() <= MAX, Validation);
    Ok(frame)
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    account: Option<Account>,
) -> Result<(T, Option<Checkpoint>)> {
    ensure!((4..=MAX).contains(&bytes.len()), Validation);
    let len = u32::from_le_bytes(bytes[..4].try_into()?) as usize;
    ensure!(len <= FRAME && len <= bytes.len() - 4, Validation);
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
    ensure!((1..=4096).contains(&max), Validation);
    let start = data;
    let memory = Memory::decode_base(&mut data, RAM, account, || Ok(start))?;
    ensure!(data.is_empty(), Validation);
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
    fn worker_rejects_truncation_trailing_state_and_oversized_header() -> Result<()> {
        let frame = encode(&42u32, None)?;
        for n in 0..frame.len() {
            assert!(decode::<u32>(&frame[..n], None).is_err());
        }
        assert_eq!(decode::<u32>(&frame, None)?.0, 42);
        let mut extra = frame;
        extra.extend_from_slice(&[0; 20]);
        assert!(decode::<u32>(&extra, None).is_err());
        extra[4 + 2 + 12] = 1;
        assert!(decode::<u32>(&extra, None)?.1.is_some());
        extra.push(1);
        assert!(decode::<u32>(&extra, None).is_err());
        assert!(decode::<u32>(&u32::MAX.to_le_bytes(), None).is_err());
        Ok(())
    }
}
