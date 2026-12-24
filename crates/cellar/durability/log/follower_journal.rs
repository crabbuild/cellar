// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A bounded redo journal between immutable follower checkpoints.
//!
//! Two independent files each carry the entire transition. Their names and
//! initialized storage are durable before state.json authorizes use. Each
//! record starts on a fresh block. A reply requires both original handles to
//! have completed a full sync. No name changes on the steady-state path.
//! Checkpointing makes the retained rows and the new, independent end durable
//! before the pair can be discarded or reused.

use super::{
    committed_entry_bytes, decode_committed_batch, encode_committed_batch, follower_file,
    follower_state, mono_us, Entry, FollowerPersistTiming, FollowerState, FollowerStore,
    STAGED_BATCH,
};
use anyhow::{ensure, Context};
use cellar_ltx::{FileSystem, HostFile};
use sha2::{Digest, Sha256};
use std::path::Path;

#[cfg(test)]
#[path = "follower_journal_tests.rs"]
mod tests;

const NAMES: [&str; 2] = ["redo-a.log", "redo-b.log"];
const LIMIT: usize = 1024 * 1024;
const BLOCK: usize = 4096;
const MAGIC: &[u8; 4] = b"CLJ1";
const HEADER: usize = 8;
const TAG: usize = 32;
const TRAILER: usize = TAG + 1;
const COMPLETE: u8 = 0xa5;

// A zero-filled hole is evidence of loss, never the unwritten suffix.
const UNUSED: u8 = 0xf5;

// A prefix write into a previously initialized slot can reach neither the last
// byte nor a later slot. A complete but invalid image is damage, not EOF.
// One intact copy always wins over a torn copy, including a torn header.
fn interrupted(bytes: &[u8]) -> bool {
    let Some(last) = bytes.iter().rposition(|&b| b != UNUSED) else {
        return true;
    };
    if last < HEADER {
        return MAGIC.starts_with(&bytes[..(last + 1).min(MAGIC.len())]);
    }
    if !bytes.starts_with(MAGIC) {
        return false;
    }
    let len = u32::from_le_bytes(bytes[4..HEADER].try_into().expect("fixed header")) as usize;
    if len > LIMIT / 4 {
        return false;
    }
    let size = HEADER + len + TRAILER;
    size <= LIMIT / 4
        && size <= bytes.len()
        && last < size - 1
        && !bytes.chunks(BLOCK).skip(1).any(|chunk| {
            chunk.starts_with(MAGIC)
                && chunk
                    .get(HEADER..)
                    .is_some_and(|body| body.starts_with(super::COMMITTED_BATCH_MAGIC))
        })
}

#[derive(Clone, Copy)]
pub(super) struct Cursor {
    checkpoint: FollowerState,
    end: u64,
    offset: usize,
    chain: [u8; TAG],
}

impl Cursor {
    fn new(leader: &str, node: &str, checkpoint: FollowerState) -> anyhow::Result<Self> {
        let anchor = follower_state::encode_checkpoint(leader, node, checkpoint, true)?;
        Ok(Self {
            checkpoint,
            end: checkpoint.end,
            offset: 0,
            chain: Sha256::digest(anchor).into(),
        })
    }

    fn tag(&self, body: &[u8]) -> [u8; TAG] {
        let mut hash = Sha256::new();
        hash.update(self.chain);
        hash.update((self.offset as u64).to_le_bytes());
        hash.update(body);
        hash.finalize().into()
    }

    fn record(&self, body: &[u8]) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(HEADER + body.len() + TRAILER);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
        bytes.extend_from_slice(body);
        bytes.extend_from_slice(&self.tag(body));
        bytes.push(COMPLETE);
        bytes
    }

    fn advance(&mut self, body: &[u8], end: u64) {
        self.chain = self.tag(body);
        self.end = end;
        self.offset += (HEADER + body.len() + TRAILER).next_multiple_of(BLOCK);
    }

    fn verified<'a>(&self, bytes: &'a [u8]) -> Option<&'a [u8]> {
        if bytes.get(..4)? != MAGIC {
            return None;
        }
        let len = u32::from_le_bytes(bytes.get(4..HEADER)?.try_into().ok()?) as usize;
        let remaining = bytes.get(HEADER..)?;
        let body = remaining.get(..len)?;
        let tail = remaining.get(len..)?;
        (tail.get(..TAG)? == self.tag(body) && tail.get(TAG) == Some(&COMPLETE)).then_some(body)
    }

    fn recover(
        mut self,
        images: [&[u8]; 2],
        expected: Option<Cursor>,
    ) -> anyhow::Result<(FollowerState, Vec<Entry>)> {
        let mut state = self.checkpoint;
        let mut entries = Vec::new();
        while self.offset < LIMIT {
            let [left, right] = images.map(|image| &image[self.offset..]);
            let body = match (self.verified(left), self.verified(right)) {
                (Some(a), Some(b)) => {
                    ensure!(a == b, "conflicting follower journal records");
                    a
                }
                (Some(a), None) | (None, Some(a)) => a,
                (None, None) => {
                    // A torn attempt may leave a prefix. Neither a complete
                    // damaged pair nor a gap before a later frame is an EOF.
                    ensure!(
                        interrupted(left) && interrupted(right),
                        "damaged or discontinuous follower journal"
                    );
                    break;
                }
            };
            let batch = decode_committed_batch(body)?;
            ensure!(
                batch.state.fragment_epoch == state.fragment_epoch
                    && batch.state.sealed_to == state.sealed_to
                    && batch.state.base >= state.base
                    && state.end.checked_add(1) == Some(batch.entries[0].seq),
                "invalid follower journal transition"
            );
            state = batch.state;
            self.advance(body, state.end);
            entries.extend(batch.entries);
        }
        if let Some(expected) = expected {
            ensure!(
                state.end == expected.end && self.chain == expected.chain,
                "follower journal changed after acknowledgement"
            );
        }
        Ok((state, entries))
    }
}

// Sync the descriptors that did the writes, so a deferred error cannot be
// missed by reopening the paths. Scoped work always joins before returning.
fn sync_pair([a, b]: &mut [HostFile; 2]) -> std::io::Result<()> {
    std::thread::scope(|scope| {
        let first = std::thread::Builder::new().spawn_scoped(scope, || a.sync_all())?;
        let second = b.sync_all();
        first
            .join()
            .map_err(|_| std::io::Error::other("journal sync panicked"))??;
        second
    })
}

fn open_pair(fs: &dyn FileSystem, dir: &Path) -> anyhow::Result<[HostFile; 2]> {
    let open = |name: &str| -> anyhow::Result<_> {
        let mut file = fs.open_read_write(&dir.join(name))?;
        ensure!(
            file.file_len()? == LIMIT as u64,
            "follower journal size changed"
        );
        Ok(file)
    };
    Ok([open(NAMES[0])?, open(NAMES[1])?])
}

impl FollowerStore {
    // A crash can leave empty files before marker publication or spent
    // files after checkpoint publication. A valid older state.json must
    // never make a newer, live journal look like either case.
    pub(super) fn check_inactive_journal(
        fs: &dyn FileSystem,
        dir: &Path,
        checkpoint: Option<FollowerState>,
    ) -> anyhow::Result<()> {
        for name in NAMES {
            let Some(bytes) =
                follower_file::read(fs, &dir.join(name), LIMIT, "inactive follower journal")?
            else {
                continue;
            };
            let checkpoint = checkpoint.context("missing follower state beside journal")?;
            if bytes.len() < HEADER || !bytes.starts_with(MAGIC) || interrupted(&bytes) {
                continue;
            }
            let n = u32::from_le_bytes(bytes[4..HEADER].try_into().expect("fixed header")) as usize;
            let body = bytes[HEADER..]
                .get(..n)
                .context("invalid inactive follower journal")?;
            let batch = decode_committed_batch(body)?;
            ensure!(
                batch.state.fragment_epoch < checkpoint.fragment_epoch
                    || (batch.state.fragment_epoch == checkpoint.fragment_epoch
                        && batch.state.end <= checkpoint.end),
                "unaccounted follower journal suffix"
            );
        }
        Ok(())
    }

    fn start_journal(&self, leader: &str, state: FollowerState) -> anyhow::Result<Cursor> {
        let dir = self.dir(leader);
        let fs = self.filesystem.as_ref();
        // A visible prior checkpoint may have lost its final directory
        // barrier in a crash. Stabilize it before recycling old names.
        self.sync_leader_directory(leader, &dir)?;
        let initial = vec![UNUSED; LIMIT];
        for name in NAMES {
            let path = dir.join(name);
            match fs.remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
            let mut file = fs.create_read_write(&path)?;
            file.write_all_at_window(0, &initial)?;
            file.sync_all()?;
        }
        self.sync_directory(&dir)?;
        self.persist_timed(leader, state, None, true)?;
        Cursor::new(leader, &self.node, state)
    }

    // Called under the leader guard. An uncertain record write requires cold
    // recovery. A failed checkpoint retains its known end for the retry.
    pub(super) fn journal_commit(
        &self,
        leader: &str,
        previous: FollowerState,
        state: FollowerState,
        entries: &[Entry],
    ) -> anyhow::Result<Option<FollowerPersistTiming>> {
        // The protected profile accounts for each immutable batch at
        // admission. Keep that layout, as well as unrooted providers.
        if self.profile.is_some()
            || !self
                .filesystem
                .durable_root()
                .is_some_and(|root| self.root.starts_with(root))
        {
            return Ok(None);
        }
        let cost = committed_entry_bytes(entries).context("unrepresentable journal batch")?
            + 72
            + HEADER
            + TRAILER;
        if entries.is_empty() || previous.end == 0 || cost > LIMIT / 4 {
            self.checkpoint_journal(leader)?;
            return Ok(None);
        }
        let result = self.write_journal(leader, previous, state, entries, cost);
        if result.is_err()
            && self
                .journals
                .lock()
                .unwrap()
                .get(leader)
                .is_none_or(|c| c.offset != LIMIT)
        {
            self.journals.lock().unwrap().remove(leader);
            self.logs.lock().unwrap().remove(leader);
        }
        result.map(Some)
    }

    fn write_journal(
        &self,
        leader: &str,
        previous: FollowerState,
        state: FollowerState,
        entries: &[Entry],
        cost: usize,
    ) -> anyhow::Result<FollowerPersistTiming> {
        let started = mono_us();
        let mut active = self.journals.lock().unwrap().get(leader).copied();
        if active.is_some_and(|cursor| cursor.offset + cost > LIMIT) {
            self.checkpoint_journal(leader)?;
            active = None;
        }
        let mut cursor = match active {
            Some(cursor) => cursor,
            None => self.start_journal(leader, previous)?,
        };
        let ready = mono_us();
        ensure!(
            previous.end == cursor.end
                && previous.fragment_epoch == cursor.checkpoint.fragment_epoch,
            "stale follower journal"
        );
        let body = encode_committed_batch(state, entries);
        let bytes = cursor.record(&body);
        ensure!(
            matches!(follower_state::load(self.filesystem.as_ref(),&self.dir(leader).join("state.json"),leader,&self.node)?,
            Some((saved,true)) if saved==cursor.checkpoint),
            "missing or stale follower journal authority"
        );
        let mut files = open_pair(self.filesystem.as_ref(), &self.dir(leader))?;
        for file in &mut files {
            file.write_all_at_window(cursor.offset as u64, &bytes)?;
        }
        let written = mono_us();
        sync_pair(&mut files)?;
        let synced = mono_us();
        cursor.advance(&body, state.end);
        self.journals
            .lock()
            .unwrap()
            .insert(leader.to_owned(), cursor);
        self.cache_state(leader, state);
        Ok(FollowerPersistTiming {
            write_us: written.saturating_sub(ready),
            fsync_us: synced.saturating_sub(written),
            directory_us: ready.saturating_sub(started),
            rename_us: 0,
        })
    }

    pub(super) fn checkpoint_journal(&self, leader: &str) -> anyhow::Result<()> {
        let cursor = self.journals.lock().unwrap().get(leader).copied();
        if let Some(cursor) = cursor {
            // A failed publication can already have replaced state.json.
            // Force a fresh checkpoint before any further append.
            self.journals.lock().unwrap().insert(
                leader.to_owned(),
                Cursor {
                    offset: LIMIT,
                    ..cursor
                },
            );
            self.fold_journal(
                leader,
                cursor.checkpoint,
                Some(cursor),
                self.filesystem.as_ref(),
            )?;
            self.journals.lock().unwrap().remove(leader);
        }
        Ok(())
    }

    pub(super) fn fold_journal(
        &self,
        leader: &str,
        checkpoint: FollowerState,
        expected: Option<Cursor>,
        fs: &dyn FileSystem,
    ) -> anyhow::Result<FollowerState> {
        let dir = self.dir(leader);
        let read = |name: &str| -> anyhow::Result<_> {
            let image = follower_file::read(fs, &dir.join(name), LIMIT, "follower journal")?
                .context("missing follower journal")?;
            ensure!(image.len() == LIMIT, "truncated follower journal");
            Ok(image)
        };
        let cursor = Cursor::new(leader, &self.node, checkpoint)?;
        let (state, mut entries) =
            cursor.recover([&read(NAMES[0])?, &read(NAMES[1])?], expected)?;
        entries.retain(|entry| entry.seq > state.base);
        let path = if let Some(first) = entries.first() {
            let path = dir.join(format!("{}-{}.batch", first.seq, state.end));
            self.filesystem.write(
                &dir.join(STAGED_BATCH),
                &encode_committed_batch(state, &entries),
            )?;
            Some(path)
        } else {
            None
        };
        self.persist_timed(leader, state, path.as_deref(), false)?;
        for name in NAMES {
            let _ = self.filesystem.remove_file(&dir.join(name));
        }
        let _ = self.remove_entries_below(leader, state.base);
        Ok(state)
    }
}
