// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One immutable, flat 9P2000.L export. Paths never reach a host filesystem.
use crate::Validation;
use anyhow::{ensure, Result};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

const LIMIT: usize = 64 << 10;
const ROOT: usize = 0;
const NOT_FOUND: u32 = 2;
const INVALID: u32 = 22;
const READ_ONLY: u32 = 30;
const UNSUPPORTED: u32 = 95;

#[derive(Clone)]
pub(in crate::unkernel) struct Input {
    files: Arc<[(String, Bytes)]>,
    pub(in crate::unkernel) digest: [u8; 32],
}

impl Input {
    pub(in crate::unkernel) fn new(
        files: impl IntoIterator<Item = (String, Bytes)>,
    ) -> Result<Self> {
        let mut sorted = BTreeMap::new();
        let mut remaining = 64usize << 20;
        for (name, data) in files {
            ensure!(
                sorted.len() < 128
                    && (1..=255).contains(&name.len())
                    && !matches!(name.as_str(), "." | "..")
                    && !name.contains(['/', '\0']),
                Validation
            );
            remaining = remaining.checked_sub(data.len()).ok_or(Validation)?;
            ensure!(sorted.insert(name, data).is_none(), Validation);
        }
        ensure!(!sorted.is_empty(), Validation);
        let mut digest = Sha256::new();
        for (name, contents) in &sorted {
            digest.update((name.len() as u64).to_le_bytes());
            digest.update(name.as_bytes());
            digest.update((contents.len() as u64).to_le_bytes());
            digest.update(contents);
        }
        Ok(Self {
            files: sorted.into_iter().collect(),
            digest: digest.finalize().into(),
        })
    }
}

pub(super) struct Server {
    input: Input,
    limit: usize,
    fids: BTreeMap<u32, usize>,
    pending: Vec<u8>,
}

type Response<T> = std::result::Result<T, u32>;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Response<&'a [u8]> {
        let (bytes, tail) = self.0.split_at_checked(n).ok_or(INVALID)?;
        self.0 = tail;
        Ok(bytes)
    }

    fn word(&mut self) -> Response<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().map_err(|_| INVALID)?,
        ))
    }

    fn short(&mut self) -> Response<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().map_err(|_| INVALID)?,
        ))
    }

    fn text(&mut self) -> Response<&'a str> {
        let n = self.short()?;
        std::str::from_utf8(self.take(n as usize)?).map_err(|_| INVALID)
    }

    fn range(&mut self, limit: usize) -> Response<(usize, usize)> {
        let offset = u64::from_le_bytes(self.take(8)?.try_into().map_err(|_| INVALID)?);
        Ok((
            usize::try_from(offset).map_err(|_| INVALID)?,
            (self.word()? as usize).min(limit - 11),
        ))
    }
}

fn qid(out: &mut Vec<u8>, id: usize) {
    out.push(if id == ROOT { 0x80 } else { 0 });
    out.extend(0u32.to_le_bytes());
    out.extend((id as u64 + 1).to_le_bytes());
}

impl Server {
    pub fn new(input: Input) -> Self {
        Self {
            input,
            limit: LIMIT,
            fids: BTreeMap::new(),
            pending: Vec::new(),
        }
    }

    pub fn reset(&mut self) {
        self.fids.clear();
        self.limit = LIMIT;
        self.pending.clear();
    }

    /// A vsock transfer may contain fragments or multiple messages.
    pub fn feed(&mut self, data: &[u8], replies: &mut Vec<u8>) -> Result<()> {
        ensure!(
            self.pending.len() + data.len() <= 2 * LIMIT,
            "input request limit"
        );
        self.pending.extend_from_slice(data);
        let mut consumed = 0;
        while let Some(header) = self.pending[consumed..].get(..7) {
            let size = u32::from_le_bytes(header[..4].try_into()?) as usize;
            ensure!((7..=self.limit).contains(&size), "invalid 9p frame");
            if self.pending.len() - consumed < size {
                break;
            }
            let kind = header[4];
            let mut reply = header.to_vec();
            let body = self.pending[consumed + 7..consumed + size].to_vec();
            consumed += size;
            match self.request(kind, Reader(&body), &mut reply) {
                Ok(()) => reply[4] = kind + 1,
                Err(errno) => {
                    reply.truncate(7);
                    reply[4] = 7; // Rlerror
                    reply.extend(errno.to_le_bytes());
                }
            }
            let n = reply.len();
            ensure!(
                n <= self.limit && replies.len() + n <= 1 << 20,
                "input response limit"
            );
            reply[..4].copy_from_slice(&(n as u32).to_le_bytes());
            replies.extend(reply);
        }
        self.pending.drain(..consumed);
        Ok(())
    }

    fn bind(&mut self, fid: u32, id: usize) -> Response<()> {
        if self.fids.len() >= 512 || self.fids.contains_key(&fid) {
            return Err(INVALID);
        }
        self.fids.insert(fid, id);
        Ok(())
    }

    fn request(&mut self, kind: u8, mut input: Reader<'_>, out: &mut Vec<u8>) -> Response<()> {
        match kind {
            100 => {
                // Tversion
                let limit = input.word()? as usize;
                if limit < 4096 || input.text()? != "9P2000.L" {
                    return Err(UNSUPPORTED);
                }
                self.fids.clear();
                self.limit = limit.min(LIMIT);
                out.extend((self.limit as u32).to_le_bytes());
                out.extend(b"\x08\x009P2000.L");
                return Ok(());
            }
            104 => {
                // Tattach
                let fid = input.word()?;
                input.word()?;
                input.text()?;
                if input.text()? != "fs1" {
                    return Err(NOT_FOUND);
                }
                self.bind(fid, ROOT)?;
                qid(out, ROOT);
                return Ok(());
            }
            108 => return Ok(()), // No outstanding operations to flush.
            _ => {}
        }
        let fid = input.word()?;
        let id = *self.fids.get(&fid).ok_or(NOT_FOUND)?;
        let files = &self.input.files;
        match kind {
            110 => {
                // Twalk
                let next = input.word()?;
                let n = input.short()?;
                let destination = match n {
                    0 => id,
                    1 if id == ROOT => {
                        let name = input.text()?;
                        files
                            .binary_search_by(|entry| entry.0.as_str().cmp(name))
                            .map_err(|_| NOT_FOUND)?
                            + 1
                    }
                    _ => return Err(NOT_FOUND),
                };
                if next == fid {
                    self.fids.insert(fid, destination);
                } else {
                    self.bind(next, destination)?;
                }
                out.extend(n.to_le_bytes());
                if n > 0 {
                    qid(out, destination);
                }
            }
            24 => {
                // Tgetattr, Linux basic attributes
                let (mode, len) = if id == ROOT {
                    (0o40555u32, 0u64)
                } else {
                    (0o100444, files[id - 1].1.len() as u64)
                };
                out.extend(0x7ffu64.to_le_bytes());
                qid(out, id);
                for v in [mode, 0, 0] {
                    out.extend(v.to_le_bytes());
                }
                for v in [
                    1,
                    0,
                    len,
                    4096,
                    len.div_ceil(512),
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                ] {
                    out.extend(v.to_le_bytes());
                }
            }
            12 => {
                // Tlopen
                if input.word()? & (3 | 0o100 | 0o1000 | 0o2000) != 0 {
                    return Err(READ_ONLY);
                }
                qid(out, id);
                out.extend(0u32.to_le_bytes());
            }
            116 if id != ROOT => {
                // Tread
                let (offset, count) = input.range(self.limit)?;
                let bytes = files[id - 1].1.get(offset..).unwrap_or_default();
                let n = bytes.len().min(count);
                out.extend((n as u32).to_le_bytes());
                out.extend(&bytes[..n]);
            }
            40 if id == ROOT => {
                // Treaddir
                let (offset, count) = input.range(self.limit)?;
                let mut entries = Vec::new();
                for (i, (name, _)) in files.iter().enumerate().skip(offset) {
                    if entries.len() + 24 + name.len() > count {
                        break;
                    }
                    qid(&mut entries, i + 1);
                    entries.extend((i as u64 + 1).to_le_bytes());
                    entries.push(8); // DT_REG
                    entries.extend((name.len() as u16).to_le_bytes());
                    entries.extend(name.as_bytes());
                }
                out.extend((entries.len() as u32).to_le_bytes());
                out.extend(entries);
            }
            8 => {
                // Tstatfs
                out.extend(0x01021997u32.to_le_bytes());
                out.extend(4096u32.to_le_bytes());
                let blocks: u64 = files
                    .iter()
                    .map(|(_, data)| data.len().div_ceil(4096) as u64)
                    .sum();
                for v in [blocks, 0, 0, files.len() as u64 + 1, 0, 1] {
                    out.extend(v.to_le_bytes());
                }
                out.extend(255u32.to_le_bytes());
            }
            120 => {
                self.fids.remove(&fid);
            }
            14 | 16 | 18 | 20 | 26 | 32 | 70 | 72 | 74 | 76 | 118 | 122 => return Err(READ_ONLY),
            _ => return Err(UNSUPPORTED),
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "input_tests.rs"]
mod tests;
