// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A bounded redo journal between immutable follower checkpoints.
//!
//! Two independent files each carry the entire transition. Their names and
//! initialized storage are durable before state.json authorizes use. Each
//! record starts on a fresh block. A reply requires both original handles to
//! have persisted their updates. Only after the first sync may the second
//! file publish an independent end on its own fresh block.
//! No name changes on the steady-state path.
//! Checkpointing makes the retained rows and the new, independent end durable
//! before the pair can be discarded or reused.

use super::{
    append_committed_batch, committed_entry_bytes, decode_committed_batch, encode_committed_batch,
    follower_file, follower_state, mono_us, Entry, FollowerPersistTiming, FollowerState,
    FollowerStore, COMMITTED_BATCH_OVERHEAD, STAGED_BATCH,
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

// B has one additional publication block per possible record start. No
// write to the next slot can tear an earlier end, even for tiny appends.
const SIZES: [usize; 2] = [LIMIT, 2 * LIMIT];
const END_RECORD: usize = 16 + TAG;
const PUBLICATION: usize = END_RECORD + TAG;
const BLOCK: usize = 4096;
const MAGIC: &[u8; 4] = b"CLJ1";
const HEADER: usize = 8;
const TAG: usize = 32;
const TRAILER: usize = TAG + 1;
const COMPLETE: u8 = 0xa5;

// A zero-filled hole is evidence of loss, never the unwritten suffix.
const UNUSED: u8 = 0xf5;

fn unused(bytes: &[u8]) -> bool {
    bytes.iter().all(|&byte| byte == UNUSED)
}

fn partial(bytes: &[u8], expected: &[u8]) -> bool {
    bytes.len() == expected.len()
        && bytes
            .iter()
            .zip(expected)
            .all(|(&a, &b)| a == UNUSED || a == b)
}

// A previous, valid state.json cannot conceal a newer publication even
// when the first record in both data images is unreadable.
fn check_retired(proofs: &[u8], checkpoint: FollowerState) -> anyhow::Result<()> {
    for slot in proofs.chunks(BLOCK) {
        let Some(stamp) = slot.get(..PUBLICATION) else {
            continue;
        };
        let (record, digest) = stamp.split_at(END_RECORD);
        // Initialization and a crash while publishing the last record may
        // both leave a partial block beside an inactive checkpoint.
        if unused(stamp) || Sha256::digest(record).as_slice() != digest {
            continue;
        }
        let end = u64::from_le_bytes(record[..8].try_into().expect("fixed end"));
        let epoch = u64::from_le_bytes(record[8..16].try_into().expect("fixed epoch"));
        ensure!(
            (epoch, end) <= (checkpoint.fragment_epoch, checkpoint.end),
            "unaccounted follower journal end"
        );
    }
    Ok(())
}

// Verification failures force another fold, but only an attempted
// publication can explain an inactive marker beside a live cursor.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CheckpointStatus {
    Idle,
    Verifying,
    Publishing(u64),
}

#[derive(Clone)]
pub(super) struct Cursor {
    // The exact checksummed, identity-bound bytes used to seed this chain.
    marker: std::sync::Arc<[u8]>,
    checkpoint: FollowerState,
    end: u64,
    offset: usize,
    checkpoint_status: CheckpointStatus,
    chain: [u8; TAG],
}

impl Cursor {
    fn new(leader: &str, node: &str, checkpoint: FollowerState) -> anyhow::Result<Self> {
        let anchor = follower_state::encode_checkpoint(leader, node, checkpoint, true)?;
        Ok(Self {
            checkpoint,
            end: checkpoint.end,
            offset: 0,
            checkpoint_status: CheckpointStatus::Idle,
            chain: Sha256::digest(&anchor).into(),
            marker: anchor.into(),
        })
    }

    fn matches_marker(&self, bytes: &[u8], leader: &str, node: &str) -> anyhow::Result<bool> {
        // The active cursor belongs to this leader and store. Compare the
        // newly read bytes, never just a path, file length or cached state.
        // A different JSON representation still gets full validation.
        if bytes == self.marker.as_ref() {
            return Ok(true);
        }
        let (state, journal) = follower_state::decode(bytes, leader, node)?;
        Ok(journal && state == self.checkpoint)
    }

    fn tag(&self, body: &[u8]) -> [u8; TAG] {
        let mut hash = Sha256::new();
        hash.update(self.chain);
        hash.update((self.offset as u64).to_le_bytes());
        hash.update(body);
        hash.finalize().into()
    }

    fn encode_record(
        &self,
        state: FollowerState,
        entries: &[Entry],
        cost: usize,
    ) -> (Vec<u8>, [u8; TAG]) {
        // Reuse the validated rollover size for the entire record. Both
        // journal mirrors can write this same allocation.
        let mut bytes = Vec::with_capacity(cost);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&((cost - HEADER - TRAILER) as u32).to_le_bytes());
        append_committed_batch(&mut bytes, state, entries);
        let tag = self.tag(&bytes[HEADER..]);
        bytes.extend_from_slice(&tag);
        bytes.push(COMPLETE);
        debug_assert_eq!(bytes.len(), cost);
        (bytes, tag)
    }

    fn publication(&self) -> [u8; PUBLICATION] {
        let mut proof = [0; PUBLICATION];
        proof[..8].copy_from_slice(&self.end.to_le_bytes());
        proof[8..16].copy_from_slice(&self.checkpoint.fragment_epoch.to_le_bytes());
        proof[16..END_RECORD].copy_from_slice(&self.chain);
        let checksum = Sha256::digest(&proof[..END_RECORD]);
        proof[END_RECORD..].copy_from_slice(&checksum);
        proof
    }

    fn advance(&mut self, size: usize, chain: [u8; TAG], end: u64) {
        self.chain = chain;
        self.end = end;
        self.offset += size.next_multiple_of(BLOCK);
    }

    // Before the first barrier either image may have arbitrary unwritten
    // sectors. An intact batch with a foreign chain is not a torn write.
    fn possible_tear(&self, bytes: &[u8]) -> bool {
        if !unused(&bytes[bytes.len().min(LIMIT / 4)..]) || !partial(&bytes[..4], MAGIC) {
            return false;
        }
        let n = u32::from_le_bytes(bytes[4..HEADER].try_into().expect("fixed header")) as usize;
        let Some(frame) = bytes[HEADER..].get(..n.saturating_add(TRAILER)) else {
            return true;
        };
        let (body, trailer) = frame.split_at(n);
        decode_committed_batch(body).is_err()
            || (partial(&trailer[..TAG], &self.tag(body))
                && matches!(trailer[TAG], UNUSED | COMPLETE))
    }

    fn verified<'a>(&self, bytes: &'a [u8]) -> Option<(&'a [u8], [u8; TAG])> {
        if bytes.get(..4)? != MAGIC {
            return None;
        }
        let len = u32::from_le_bytes(bytes.get(4..HEADER)?.try_into().ok()?) as usize;
        let remaining = bytes.get(HEADER..)?;
        let body = remaining.get(..len)?;
        let tail = remaining.get(len..)?;
        if tail.get(TAG) != Some(&COMPLETE) {
            return None;
        }
        let tag = self.tag(body);
        (tail[..TAG] == tag).then_some((body, tag))
    }

    fn recover(
        mut self,
        images: [&[u8]; 2],
        expected: Option<Cursor>,
    ) -> anyhow::Result<(FollowerState, Vec<Entry>)> {
        let [a, b] = images;
        ensure!(
            a.len() == SIZES[0] && b.len() == SIZES[1],
            "truncated follower journal"
        );
        let (b, proofs) = b.split_at(LIMIT);
        let mut state = self.checkpoint;
        let mut entries = Vec::new();
        while self.offset < LIMIT {
            let proof = &proofs[self.offset..];
            let [left, right] = [a, b].map(|image| &image[self.offset..]);
            let verified = if let Some((body, tag)) = self.verified(left) {
                // A byte-identical frame has the same verified tag. Compare
                // just this frame. Any different, independently valid frame
                // at this offset conflicts, even if both belong to this chain.
                let frame = &left[..HEADER + body.len() + TRAILER];
                ensure!(
                    right.starts_with(frame) || self.verified(right).is_none(),
                    "conflicting follower journal records"
                );
                Some((body, tag))
            } else {
                self.verified(right)
            };
            let Some((body, tag)) = verified else {
                // Even a partial publication means A was synced. Missing
                // both copies at or before that point is never EOF.
                ensure!(
                    unused(proof) && self.possible_tear(left) && self.possible_tear(right),
                    "damaged or discontinuous follower journal"
                );
                break;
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
            ensure!(
                HEADER + body.len() + TRAILER <= LIMIT / 4,
                "oversized journal record"
            );
            let offset = self.offset;
            self.advance(HEADER + body.len() + TRAILER, tag, state.end);
            let published = self.publication();
            let stamp = &proof[..PUBLICATION];
            // A crash in the second barrier can leave any subset of the
            // stamp. Only the last record can be uncertain. Fold it through
            // the durable checkpoint before returning any credit.
            ensure!(
                unused(&proof[PUBLICATION..self.offset - offset])
                    && (stamp == published
                        || (unused(&proof[PUBLICATION..]) && partial(stamp, &published))),
                "invalid follower journal publication"
            );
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

// Use the original descriptors so neither deferred error can be missed.
// No publication byte can reach disk before at least one complete image.
fn sync_pair(
    [a, b]: &mut [HostFile; 2],
    offset: usize,
    proof: &[u8; PUBLICATION],
    now: impl Fn() -> u64,
) -> std::io::Result<(u64, u64, u64)> {
    let first = now();
    a.sync_overwrite()?;
    let synced = now();
    b.write_all_at_window((LIMIT + offset) as u64, proof)?;
    let second = now();
    b.sync_overwrite()?;
    let done = now();
    Ok((
        synced.saturating_sub(first),
        done.saturating_sub(second),
        done,
    ))
}

// Submit the fills before waiting so the provider can overlap writeback.
// Both original handles must still complete a full sync before publication.
fn stage_fill(file: &mut HostFile, bytes: &[u8]) -> std::io::Result<()> {
    file.write_all_at_window(0, bytes)?;
    match file.start_writeback() {
        Err(error) if error.kind() == std::io::ErrorKind::Unsupported => Ok(()),
        result => result,
    }
}

fn open_pair(fs: &dyn FileSystem, dir: &Path) -> anyhow::Result<[HostFile; 2]> {
    let open = |i: usize| -> anyhow::Result<_> {
        let mut file = fs.open_read_write(&dir.join(NAMES[i]))?;
        ensure!(
            file.file_len()? == SIZES[i] as u64,
            "follower journal size changed"
        );
        Ok(file)
    };
    Ok([open(0)?, open(1)?])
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
        for (name, size) in NAMES.into_iter().zip(SIZES) {
            let Some(bytes) =
                follower_file::read(fs, &dir.join(name), size, "inactive follower journal")?
            else {
                continue;
            };
            let checkpoint = checkpoint.context("missing follower state beside journal")?;
            if let Some(proofs) = bytes.get(LIMIT..) {
                check_retired(proofs, checkpoint)?;
            }
            // A crash while creating the files can leave just the fill.
            // After a fold, the first attempt may itself have torn.
            let data = &bytes[..bytes.len().min(LIMIT)];
            if data.len() < HEADER || !data.starts_with(MAGIC) {
                continue;
            }
            let n = u32::from_le_bytes(data[4..HEADER].try_into().expect("fixed header")) as usize;
            let Some(frame) = data[HEADER..].get(..n.saturating_add(TRAILER)) else {
                continue;
            };
            if frame[n + TAG] != COMPLETE {
                continue;
            }
            let Ok(batch) = decode_committed_batch(&frame[..n]) else {
                continue;
            };
            ensure!(
                batch.state.fragment_epoch < checkpoint.fragment_epoch
                    || (batch.state.fragment_epoch == checkpoint.fragment_epoch
                        && batch.state.end <= checkpoint.end),
                "unaccounted follower journal suffix"
            );
        }
        Ok(())
    }

    fn create_pair(&self, leader: &str, dir: &Path) -> anyhow::Result<[HostFile; 2]> {
        // A visible prior checkpoint may have lost its final directory
        // barrier in a crash. Stabilize it before recycling old names.
        self.sync_leader_directory(leader, dir)?;
        let create = |name: &str| -> std::io::Result<HostFile> {
            let path = dir.join(name);
            match self.filesystem.remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            self.filesystem.create_read_write(&path)
        };
        Ok([create(NAMES[0])?, create(NAMES[1])?])
    }

    fn start_journal(
        &self,
        leader: &str,
        state: FollowerState,
        rollover: bool,
    ) -> anyhow::Result<Cursor> {
        let dir = self.dir(leader);
        let [mut a, mut b] = if rollover {
            // Do not touch either old image until its rows, inactive state
            // and directory entry are durable. The names stay linked, so a
            // crash during refill only exposes spent files beside that state.
            let (saved, _) = self
                .checkpoint_active(leader, None)?
                .context("missing follower rollover cursor")?;
            ensure!(saved == state, "unexpected follower rollover checkpoint");
            open_pair(self.filesystem.as_ref(), &dir)?
        } else {
            self.create_pair(leader, &dir)?
        };

        // Share the immutable fill across leaders instead of allocating and
        // faulting in two MiB while the append lane is waiting on each wrap.
        static FILL: std::sync::LazyLock<Vec<u8>> =
            std::sync::LazyLock::new(|| vec![UNUSED; SIZES[1]]);
        stage_fill(&mut a, &FILL[..SIZES[0]])?;
        stage_fill(&mut b, &FILL)?;
        let cursor = Cursor::new(leader, &self.node, state)?;
        self.activate_journal(leader, &cursor, [a, b], rollover)?;
        Ok(cursor)
    }

    fn activate_journal(
        &self,
        leader: &str,
        cursor: &Cursor,
        [mut a, mut b]: [HostFile; 2],
        rollover: bool,
    ) -> anyhow::Result<()> {
        self.publish_checkpoint(leader, &cursor.marker, None, || {
            a.sync_all()?;
            b.sync_all()?;
            if !rollover {
                self.sync_directory(&self.dir(leader))?;
            }
            Ok(())
        })?;
        Ok(())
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
            + COMMITTED_BATCH_OVERHEAD
            + HEADER
            + TRAILER;
        if entries.is_empty() && previous == state {
            // A warm probe already gets a fresh batch, state and directory
            // barrier from the fold. Never substitute a cached end for it.
            let Some((saved, timing)) = self.checkpoint_active(leader, None)? else {
                return Ok(None);
            };
            ensure!(saved == state, "unexpected follower probe checkpoint");
            self.discard_pair(leader);
            self.cache_state(leader, saved);
            return Ok(Some(timing));
        }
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
                .is_none_or(|c| c.checkpoint_status == CheckpointStatus::Idle)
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
        let active = self.journals.lock().unwrap().get(leader).cloned();
        let setup = active.is_none();
        let rollover = active.as_ref().is_some_and(|cursor| {
            cursor.checkpoint_status != CheckpointStatus::Idle || cursor.offset + cost > LIMIT
        });
        let mut cursor = match active {
            Some(cursor) if !rollover => cursor,
            _ => self.start_journal(leader, previous, rollover)?,
        };
        let ready = mono_us();
        ensure!(
            previous.end == cursor.end
                && previous.fragment_epoch == cursor.checkpoint.fragment_epoch,
            "stale follower journal"
        );
        let (bytes, chain) = cursor.encode_record(state, entries, cost);
        let dir = self.dir(leader);
        let marker = follower_state::read(self.filesystem.as_ref(), &dir.join("state.json"))?
            .context("missing follower journal authority")?;
        ensure!(
            cursor.matches_marker(&marker, leader, &self.node)?,
            "stale follower journal authority"
        );
        let mut files = open_pair(self.filesystem.as_ref(), &dir)?;
        for file in &mut files {
            file.write_all_at_window(cursor.offset as u64, &bytes)?;
        }
        let written = mono_us();
        let offset = cursor.offset;
        cursor.advance(bytes.len(), chain, state.end);
        let (a, b, synced) = sync_pair(&mut files, offset, &cursor.publication(), mono_us)?;
        self.latency.committed(entries.len());
        self.latency.sync_a.record(a);
        self.latency.sync_b.record(b);
        self.latency.journal.record(synced.saturating_sub(started));
        if rollover {
            self.latency.rollover.record(ready.saturating_sub(started));
        } else if setup {
            self.latency.setup.record(ready.saturating_sub(started));
        }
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

    /// Under the fragment guard, publish the verified batch and seal together.
    /// A retry may have to finish an earlier checkpoint before advancing the seal.
    pub(super) fn persist_seal(&self, leader: &str, sealed: FollowerState) -> anyhow::Result<()> {
        if let Some((saved, _)) = self.checkpoint_active(leader, Some(sealed))? {
            self.discard_pair(leader);
            self.cache_state(leader, saved);
            if saved == sealed {
                return Ok(());
            }
        }
        self.persist_timed(leader, sealed, None)?;
        self.cache_state(leader, sealed);
        Ok(())
    }

    fn checkpoint_active(
        &self,
        leader: &str,
        seal: Option<FollowerState>,
    ) -> anyhow::Result<Option<(FollowerState, FollowerPersistTiming)>> {
        let cursor = self
            .journals
            .lock()
            .unwrap()
            .get_mut(leader)
            .map(|current| {
                // A failed publication can already have replaced state.json.
                // Force a fresh checkpoint before any further append.
                let original = current.clone();
                if current.checkpoint_status == CheckpointStatus::Idle {
                    current.checkpoint_status = CheckpointStatus::Verifying;
                }
                original
            });
        let Some(cursor) = cursor else {
            return Ok(None);
        };
        let saved = self.fold_journal(
            leader,
            cursor.checkpoint,
            Some(cursor),
            seal,
            self.filesystem.as_ref(),
        )?;
        // Even a failed refill must never restore the spent cursor.
        self.journals.lock().unwrap().remove(leader);
        Ok(Some(saved))
    }

    pub(super) fn checkpoint_journal(&self, leader: &str) -> anyhow::Result<()> {
        if self.checkpoint_active(leader, None)?.is_some() {
            self.discard_pair(leader);
        }
        Ok(())
    }

    fn discard_pair(&self, leader: &str) {
        let dir = self.dir(leader);
        for name in NAMES {
            let _ = self.filesystem.remove_file(&dir.join(name));
        }
    }

    pub(super) fn recover_journal(
        &self,
        leader: &str,
        checkpoint: FollowerState,
        fs: &dyn FileSystem,
    ) -> anyhow::Result<FollowerState> {
        let (state, _) = self.fold_journal(leader, checkpoint, None, None, fs)?;
        self.discard_pair(leader);
        Ok(state)
    }

    fn fold_journal(
        &self,
        leader: &str,
        checkpoint: FollowerState,
        expected: Option<Cursor>,
        seal: Option<FollowerState>,
        fs: &dyn FileSystem,
    ) -> anyhow::Result<(FollowerState, FollowerPersistTiming)> {
        let dir = self.dir(leader);
        let read = |i: usize| -> anyhow::Result<_> {
            let image = follower_file::read(fs, &dir.join(NAMES[i]), SIZES[i], "follower journal")?
                .context("missing follower journal")?;
            Ok(image)
        };
        let cursor = Cursor::new(leader, &self.node, checkpoint)?;
        let warm = expected.as_ref().map(|active| active.checkpoint_status);
        let (mut state, mut entries) = cursor.recover([&read(0)?, &read(1)?], expected)?;
        if let Some(sealed) = seal {
            state.sealed_to = state.sealed_to.max(sealed.sealed_to);
            ensure!(
                state == sealed,
                "follower seal does not match the verified journal"
            );
        }
        if let Some(pending) = warm {
            let (saved, active) =
                follower_state::load(fs, &dir.join("state.json"), leader, &self.node)?
                    .context("missing follower checkpoint authority")?;
            if active {
                ensure!(saved == checkpoint, "changed follower checkpoint authority");
            } else {
                // A prior rename may have succeeded before the directory sync
                // failed. Republish that exact checkpoint first. A probe or
                // rollover must never overwrite a visible seal with a lower one.
                ensure!(
                    pending == CheckpointStatus::Publishing(saved.sealed_to)
                        && saved.sealed_to <= state.sealed_to,
                    "changed follower checkpoint authority"
                );
                state.sealed_to = saved.sealed_to;
                ensure!(state == saved, "changed follower checkpoint authority");
            }
        }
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
        if warm.is_some() {
            // Remember the exact target before the rename can become visible.
            self.journals
                .lock()
                .unwrap()
                .get_mut(leader)
                .context("missing follower checkpoint cursor")?
                .checkpoint_status = CheckpointStatus::Publishing(state.sealed_to);
        }
        let timing = self.persist_timed(leader, state, path.as_deref())?;
        let _ = self.remove_entries_below(leader, state.base);
        Ok((state, timing))
    }
}
