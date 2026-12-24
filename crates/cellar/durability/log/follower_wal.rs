// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The first commit of each segment publishes its name and a required end
//! in state.json. Losing the segment therefore leaves a hole even if it was
//! the last one. Later commits only touch that pre-sized file. CLB1 payloads
//! grow forward and their independent checksummed end records grow backward.
//! On an existing segment the payload and descriptor reach disk before
//! either publication byte is written. A crash may leave either byte, but
//! never a published partial body. No append rewrites a prior record.
//! A fresh process scans
//! both sides and starts a new segment instead of recycling uncertain space.

use super::{
    check_follower_work, committed_batch_meta, decode_committed_batch, follower_index, mono_us,
    FollowerPersistTiming, FollowerState, FollowerStore,
};
use anyhow::{ensure, Context, Result};
use cellar_ltx::{FileSystem, HostFile};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::atomic::AtomicBool;

#[cfg(test)]
#[path = "follower_wal_tests.rs"]
mod tests;

const PAGE: u64 = 4096;
const SIZE: u64 = 4 << 20;
const RECORD: usize = 64;

// Also bounds how long a fully covered file can survive a truncate. Its
// filename provides a conservative upper bound without reading old payloads.
const SPAN: u64 = 256;

// Keep descriptor pages separate even when the length of an interrupted
// record is unknowable. This lets recovery rule out a later publication.
const DATA_END: u64 = SIZE - SPAN * PAGE;
const PUBLISHED: u8 = 1;

#[derive(Clone, Copy)]
pub(super) struct Cursor {
    first: u64,
    next: u64,
    epoch: u64,
    offset: u64,
    limit: u64,
}

impl Cursor {
    fn new(first: u64, epoch: u64) -> Self {
        Self {
            first,
            next: first,
            epoch,
            offset: 0,
            limit: SIZE,
        }
    }

    pub(super) fn required_by(self, state: FollowerState) -> bool {
        self.epoch == state.fragment_epoch
            && state.sealed_to < self.epoch
            && state.base < state.end
            && state.end.checked_add(1) == Some(self.next)
    }

    fn advance(self, last: u64, bytes: u64) -> Option<Self> {
        let limit = self.limit.checked_sub(PAGE)?;
        let offset = self
            .offset
            .checked_add(1)? // publication byte precedes the CLB1 payload
            .checked_add(bytes)?
            .checked_next_multiple_of(PAGE)?;
        if bytes == 0
            || last < self.next
            || last.checked_sub(self.first)? >= SPAN
            || offset > DATA_END
            || limit < DATA_END
        {
            return None;
        }
        Some(Self {
            offset,
            limit,
            next: last.checked_add(1)?,
            ..self
        })
    }
}

fn start(name: &str) -> Result<u64> {
    let value = name
        .strip_suffix(".wal")
        .context("invalid follower WAL name")?
        .parse::<u64>()?;
    ensure!(
        value > 0 && name == format!("{value}.wal"),
        "invalid follower WAL start"
    );
    Ok(value)
}

pub(super) fn covered(name: &str, base: u64) -> bool {
    start(name).is_ok_and(|first| first.saturating_add(SPAN - 1) <= base)
}

fn record(node: &str, leader: &str, cursor: Cursor, last: u64, bytes: &[u8]) -> [u8; RECORD] {
    let mut out = [0; RECORD];
    for (chunk, value) in out[..32].as_chunks_mut::<8>().0.iter_mut().zip([
        cursor.epoch,
        cursor.next,
        last,
        bytes.len() as u64,
    ]) {
        chunk.copy_from_slice(&value.to_le_bytes());
    }
    let mut hash = Sha256::new();
    hash.update(b"cellar-follower-wal-1");
    for identity in [node, leader] {
        hash.update((identity.len() as u64).to_le_bytes());
        hash.update(identity.as_bytes());
    }
    hash.update(cursor.first.to_le_bytes());
    hash.update(cursor.offset.to_le_bytes());
    hash.update(&out[..32]);
    hash.update(&bytes[bytes.len() - 32..]); // validated CLB1 digest
    out[32..].copy_from_slice(&hash.finalize());
    out
}

fn read(file: &mut HostFile, offset: u64, len: usize) -> Result<Vec<u8>> {
    let bytes = file.read_exact_at(offset, len)?;
    ensure!(bytes.len() == len, "short follower WAL read");
    Ok(bytes)
}

pub(super) fn read_indexed(
    fs: &dyn FileSystem,
    dir: &Path,
    meta: follower_index::BatchMeta,
) -> Result<Vec<u8>> {
    let mut file = fs.open(&dir.join(format!("{}.wal", meta.segment)))?;
    ensure!(
        file.file_len()? == SIZE && meta.bytes <= DATA_END && meta.offset <= DATA_END - meta.bytes,
        "invalid indexed follower WAL range"
    );
    read(&mut file, meta.offset, meta.bytes as usize)
}

impl FollowerStore {
    pub(super) fn scan_wal(
        &self,
        fs: &dyn FileSystem,
        leader: &str,
        name: &str,
        index: &mut follower_index::Builder<'_>,
        cancelled: Option<&AtomicBool>,
    ) -> Result<()> {
        let first = start(name)?;
        let path = self.dir(leader).join(name);
        let mut file = fs.open(&path)?;
        ensure!(
            file.file_len()? == SIZE,
            "truncated or oversized follower WAL"
        );
        let mut cursor = Cursor::new(first, 0);
        while cursor.offset < DATA_END && cursor.limit > DATA_END {
            check_follower_work(cancelled)?;
            let slot = cursor.limit - PAGE;
            let descriptor = read(&mut file, slot, RECORD + 1)?;
            let header = &descriptor[..RECORD];
            let front = read(&mut file, cursor.offset, 1)?[0];
            let back = descriptor[RECORD];
            ensure!(
                front <= PUBLISHED && back <= PUBLISHED,
                "invalid WAL publication mark"
            );
            if front == 0 && back == 0 {
                // Only the final, unpublished slot may contain a torn write.
                // A later descriptor would mean damage to an earlier slot.
                let mut at = DATA_END;
                while at < slot {
                    check_follower_work(cancelled)?;
                    let len = (slot - at).min(64 << 10);
                    ensure!(
                        read(&mut file, at, len as usize)?.iter().all(|&b| b == 0),
                        "hole in follower WAL"
                    );
                    at += len;
                }
                break;
            }
            let field = |i: usize| {
                u64::from_le_bytes(header[i..i + 8].try_into().expect("fixed WAL field"))
            };
            if cursor.offset == 0 {
                cursor.epoch = field(0);
            }
            let last = field(16);
            let size = field(24);
            let next = cursor
                .advance(last, size)
                .context("invalid follower WAL bounds")?;
            let bytes = read(&mut file, cursor.offset + 1, size as usize)?;
            let batch = decode_committed_batch(&bytes)?;
            let mut meta = committed_batch_meta(&bytes, &batch);
            ensure!(
                meta.first == cursor.next
                    && meta.last == last
                    && meta.state.fragment_epoch == cursor.epoch
                    && header == record(&self.node, leader, cursor, last, &bytes),
                "invalid follower WAL commit"
            );
            meta.segment = first;
            meta.offset = cursor.offset + 1;
            index.push(meta)?;
            cursor = next;
        }
        ensure!(
            cursor.offset != 0 && file.file_len()? == SIZE,
            "empty or changed follower WAL"
        );
        // A valid record may have survived a failed sync in the page cache.
        // Before cold recovery can re-credit it, establish the barrier again.
        if !self.logs.lock().unwrap().contains_key(leader) {
            fs.sync_all(&path)?;
        }
        Ok(())
    }

    pub(super) fn append_wal(
        &self,
        leader: &str,
        first: u64,
        state: FollowerState,
        bytes: &[u8],
    ) -> Result<Option<FollowerPersistTiming>> {
        // The caller holds the per-leader guard through all I/O. Never reuse
        // an offset after a failed write, sync, or namespace publication.
        let active = self.writers.lock().unwrap().remove(leader);
        let fresh = Cursor::new(first, state.fragment_epoch);
        let size = bytes.len() as u64;
        let Some(initial) = fresh.advance(state.end, size) else {
            return Ok(None);
        };
        let (cursor, next) = active
            .filter(|c| c.epoch == fresh.epoch && c.next == first)
            .and_then(|c| c.advance(state.end, size).map(|next| (c, next)))
            .unwrap_or((fresh, initial));
        let dir = self.dir(leader);
        let path = dir.join(format!("{}.wal", cursor.first));
        let tmp = dir.join(super::STAGED_BATCH);
        let creating = cursor.offset == 0;
        let fs = self.filesystem.as_ref();
        let started = mono_us();
        let mut file = if creating {
            match fs.metadata(&path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
                Ok(_) => anyhow::bail!("refusing to replace follower WAL"),
            }
            self.discard_staged(leader)?;
            let mut f = match fs.create_read_write(&tmp) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::Unsupported => return Ok(None),
                Err(e) => return Err(e.into()),
            };
            f.preallocate(SIZE)?;
            f
        } else {
            fs.open_read_write(&path)?
        };
        ensure!(file.file_len()? == SIZE, "wrong follower WAL size");
        file.write_all_at(cursor.offset + 1, bytes)?;
        file.write_all_at(
            next.limit,
            &record(&self.node, leader, cursor, state.end, bytes),
        )?;
        // A new segment is invisible under STAGED_BATCH until persist_timed
        // orders both files before their renames. Inside a published segment,
        // barrier the record first so either mark proves a complete body.
        let barrier = mono_us();
        if !creating {
            file.sync_all()?;
        }
        let stage_us = mono_us().saturating_sub(barrier);
        file.write_all_at(cursor.offset, &[PUBLISHED])?;
        file.write_all_at(next.limit + RECORD as u64, &[PUBLISHED])?;
        let write_us = mono_us().saturating_sub(started).saturating_sub(stage_us);
        let mut timing = if creating {
            drop(file);
            self.persist_timed(leader, state, Some(&path))?
        } else {
            let sync = mono_us();
            file.sync_all()?;
            self.cache_state(leader, state);
            FollowerPersistTiming {
                fsync_us: mono_us().saturating_sub(sync),
                ..Default::default()
            }
        };
        timing.fsync_us += stage_us;
        timing.write_us += write_us;
        self.writers.lock().unwrap().insert(leader.to_owned(), next);
        if creating {
            let _ = self.remove_entries_below(leader, state.base);
        }
        Ok(Some(timing))
    }
}
