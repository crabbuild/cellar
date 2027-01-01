// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A bounded redo journal between immutable follower checkpoints.
//!
//! Two preallocated files take turns. A file keeps two copies of each record
//! and, far from both, the end that the journal had before that record. One
//! sync makes all three durable before the reply. Each record starts on a
//! fresh block, so an append cannot tear what an earlier one acknowledged.
//!
//! A record that no longer fits goes to the other file and continues the same
//! hash chain there. It may do so once a durable mark says that the other file
//! is blank and ready. state.json names the file where recovery starts, and the
//! mark leads from there to the other one. After the reply, `follower_upkeep`
//! moves the rows of a full file to a batch, blanks a spent file for its next
//! turn and publishes the last end if no further append does.

use super::{
    append_committed_batch, committed_entry_bytes, decode_committed_batch, encode_committed_batch,
    follower_file,
    follower_state::{self, JournalStart},
    mono_ms, mono_us, Entry, FollowerPersistTiming, FollowerState, FollowerStore,
    COMMITTED_BATCH_OVERHEAD, STAGED_BATCH,
};
use anyhow::{ensure, Context};
use cellule_ltx::{FileSystem, HostFile};
use sha2::{Digest, Sha256};
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, LazyLock};

#[cfg(test)]
#[path = "follower_journal_crash_tests.rs"]
mod crash_tests;
#[cfg(test)]
#[path = "follower_journal_tests.rs"]
mod tests;

const NAMES: [&str; 2] = ["redo-a.log", "redo-b.log"];
const BLOCK: usize = 4096;

/// The space for one copy of a file's records.
const LIMIT: usize = 1024 * 1024;

/// One block for each place where a record can start, and one for the end of a
/// full file. No later end can tear an earlier one.
const ENDS: usize = LIMIT + BLOCK;

/// One block for the mark that the other file is ready.
const READY: usize = LIMIT + ENDS;

// One lost or misplaced write must not reach both copies or an end, so these
// regions stay apart: the first copy, the ends, then the second copy.
const SECOND: usize = READY + BLOCK;
const SIZE: usize = SECOND + LIMIT;

/// A larger record goes to a batch of its own.
const LARGEST: usize = LIMIT / 4;

const END_RECORD: usize = 16 + TAG;
const PUBLICATION: usize = END_RECORD + TAG;
const MAGIC: &[u8; 4] = b"CLJ1";
const HEADER: usize = 8;
const TAG: usize = 32;
const TRAILER: usize = TAG + 1;
const COMPLETE: u8 = 0xa5;

// A zero-filled hole is evidence of loss, never the unwritten suffix.
const UNUSED: u8 = 0xf5;
const BLANK: [u8; BLOCK] = [UNUSED; BLOCK];
const MAX_REFILL_WRITES: usize = 8;
static INITIAL: LazyLock<Vec<u8>> = LazyLock::new(|| vec![UNUSED; SIZE]);

// Most of a file is blank or equal, so whole blocks settle most comparisons.
fn unused(bytes: &[u8]) -> bool {
    let mut blocks = bytes.chunks(BLOCK);
    blocks.all(|block| *block == BLANK[..block.len()])
}

// Keep the largest clean gaps. Once the write budget is full, bridging the
// smallest gap costs the fewest extra bytes and cannot hide a dirty block.
fn refill_ranges(image: &[u8]) -> Vec<Range<usize>> {
    let mut ranges: Vec<Range<usize>> = Vec::with_capacity(MAX_REFILL_WRITES + 1);
    for (index, block) in image.as_chunks::<BLOCK>().0.iter().enumerate() {
        if *block == BLANK {
            continue;
        }
        let start = index * BLOCK;
        if let Some(last) = ranges.last_mut().filter(|last| last.end == start) {
            last.end += BLOCK;
            continue;
        }
        ranges.push(start..start + BLOCK);
        if ranges.len() > MAX_REFILL_WRITES {
            let gap = |i: usize| ranges[i].start - ranges[i - 1].end;
            let mut closest = 1;
            for i in 2..ranges.len() {
                if gap(i) < gap(closest) {
                    closest = i;
                }
            }
            let right = ranges.remove(closest);
            ranges[closest - 1].end = right.end;
        }
    }
    ranges
}

/// Two copies agree unless they hold different data in the same place.
fn agree(left: &[u8], right: &[u8]) -> bool {
    let bytes = |(&a, &b): (&u8, &u8)| a == b || a == UNUSED || b == UNUSED;
    let mut blocks = left.chunks(BLOCK).zip(right.chunks(BLOCK));
    blocks.all(|(a, b)| a == b || a.iter().zip(b).all(bytes))
}

fn partial(bytes: &[u8], expected: &[u8]) -> bool {
    bytes.len() == expected.len()
        && bytes
            .iter()
            .zip(expected)
            .all(|(&a, &b)| a == UNUSED || a == b)
}

/// The size of the record that carries these entries.
fn record_cost(entries: &[Entry]) -> Option<usize> {
    Some(committed_entry_bytes(entries)? + COMMITTED_BATCH_OVERHEAD + HEADER + TRAILER)
}

/// A file without live rows can hold old records, or what a crash left of an
/// interrupted refill or a first append. It must not prove a later end than the
/// one that recovery found, because then an acknowledged row is missing.
fn check_spent(image: &[u8], found: FollowerState) -> anyhow::Result<()> {
    let known = |epoch: u64, end: u64| (epoch, end) <= (found.fragment_epoch, found.end);
    let ends = image.get(LIMIT..image.len().min(READY));
    for slot in ends.unwrap_or_default().chunks(BLOCK) {
        let Some(stamp) = slot.get(..PUBLICATION) else {
            continue;
        };
        let (record, digest) = stamp.split_at(END_RECORD);
        if unused(stamp) || Sha256::digest(record).as_slice() != digest {
            continue;
        }
        let end = u64::from_le_bytes(record[..8].try_into().expect("fixed end"));
        let epoch = u64::from_le_bytes(record[8..16].try_into().expect("fixed epoch"));
        ensure!(known(epoch, end), "unaccounted follower journal end");
    }
    // The first record can be newer than every end beside it.
    for copy in [0, SECOND] {
        let data = image.get(copy..).unwrap_or_default();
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
            known(batch.state.fragment_epoch, batch.state.end),
            "unaccounted follower journal suffix"
        );
    }
    Ok(())
}

/// A position in one journal file, and the state that its records produce.
#[derive(Clone)]
pub(super) struct Cursor {
    // The exact checksummed, identity-bound state.json that names this file.
    marker: Arc<[u8]>,
    checkpoint: FollowerState,
    pub(super) start: JournalStart,
    pub(super) state: FollowerState,
    offset: usize,
    pub(super) chain: [u8; TAG],
}

impl Cursor {
    fn new(
        leader: &str,
        node: &str,
        checkpoint: FollowerState,
        start: JournalStart,
    ) -> anyhow::Result<Self> {
        let marker = follower_state::encode_checkpoint(leader, node, checkpoint, Some(start))?;
        Ok(Self {
            marker: marker.into(),
            checkpoint,
            start,
            state: checkpoint,
            offset: 0,
            chain: start.chain,
        })
    }

    /// The first position of a new journal. Its chain starts from the bytes
    /// that bind the leader, the node and the state, so no record of another
    /// journal verifies in this one.
    fn first(leader: &str, node: &str, checkpoint: FollowerState) -> anyhow::Result<Self> {
        let anchor = follower_state::encode_checkpoint(leader, node, checkpoint, None)?;
        let start = JournalStart {
            file: 0,
            chain: Sha256::digest(&anchor).into(),
        };
        Self::new(leader, node, checkpoint, start)
    }

    /// The first position of the other file, which continues this one.
    fn next(&self, leader: &str, node: &str) -> anyhow::Result<Self> {
        let start = JournalStart {
            file: 1 - self.start.file,
            chain: self.chain,
        };
        Self::new(leader, node, self.state, start)
    }

    fn matches_marker(&self, bytes: &[u8], leader: &str, node: &str) -> anyhow::Result<bool> {
        // The cursor belongs to this leader and store. Compare the newly read
        // bytes, never just a path, file length or cached state. A different
        // JSON representation still gets full validation.
        if bytes == self.marker.as_ref() {
            return Ok(true);
        }
        let named = follower_state::decode(bytes, leader, node)?;
        Ok(named == (self.checkpoint, Some(self.start)))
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
        // Reuse the validated size for the entire record. Both copies come
        // from this same allocation.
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

    /// Whether at least half of this file is used.
    pub(super) fn is_half_full(&self) -> bool {
        self.offset >= LIMIT / 2
    }

    /// The proof that the journal reached this position.
    fn publication(&self) -> [u8; PUBLICATION] {
        let mut proof = [0; PUBLICATION];
        proof[..8].copy_from_slice(&self.state.end.to_le_bytes());
        proof[8..16].copy_from_slice(&self.state.fragment_epoch.to_le_bytes());
        proof[16..END_RECORD].copy_from_slice(&self.chain);
        let checksum = Sha256::digest(&proof[..END_RECORD]);
        proof[END_RECORD..].copy_from_slice(&checksum);
        proof
    }

    /// What this file says once the other one can continue it.
    fn ready_mark(&self) -> [u8; TAG] {
        let mut hash = Sha256::new();
        hash.update(b"next-file-ready-1");
        hash.update(self.start.chain);
        hash.finalize().into()
    }

    fn advance(&mut self, size: usize, chain: [u8; TAG], state: FollowerState) {
        self.chain = chain;
        self.state = state;
        self.offset += size.next_multiple_of(BLOCK);
    }

    // Until its sync, a crash can keep any sectors of either copy. An intact
    // batch with a foreign chain is not a torn write.
    fn possible_tear(&self, bytes: &[u8]) -> bool {
        let Some(header) = bytes.get(..HEADER) else {
            return bytes.is_empty();
        };
        if !unused(&bytes[bytes.len().min(LARGEST)..]) || !partial(&header[..4], MAGIC) {
            return false;
        }
        let n = u32::from_le_bytes(header[4..].try_into().expect("fixed header")) as usize;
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

    /// Follow the chain through the rest of this file. Nothing but what one
    /// interrupted append can leave may come after its last record. Return
    /// whether the other file was ready to continue this one.
    fn replay(&mut self, image: &[u8], entries: &mut Vec<Entry>) -> anyhow::Result<bool> {
        ensure!(image.len() == SIZE, "truncated follower journal");
        let (first, rest) = image.split_at(LIMIT);
        let (ends, rest) = rest.split_at(ENDS);
        let (mark, second) = rest.split_at(BLOCK);
        let (mark, padding) = mark.split_at(TAG);
        let ready = self.ready_mark();
        ensure!(
            unused(padding) && partial(mark, &ready),
            "invalid follower journal mark"
        );
        loop {
            let [left, right] = [first, second].map(|copy| &copy[self.offset..]);
            let (slot, later) = ends[self.offset..].split_at(BLOCK);
            let (stamp, padding) = slot.split_at(PUBLICATION);
            let published = self.publication();
            // The end before a record is durable with it, so only the last
            // sync can leave a part of it.
            ensure!(
                unused(padding)
                    && (stamp == published || (partial(stamp, &published) && unused(later))),
                "invalid follower journal end"
            );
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
                // A torn append leaves blank sectors, never other data. So two
                // written bytes that differ are damage and not the end.
                ensure!(
                    unused(later)
                        && self.possible_tear(left)
                        && self.possible_tear(right)
                        && agree(left, right),
                    "damaged or discontinuous follower journal"
                );
                return Ok(mark == ready);
            };
            let size = HEADER + body.len() + TRAILER;
            ensure!(size <= LARGEST, "oversized journal record");
            ensure!(
                unused(&later[..size.next_multiple_of(BLOCK) - BLOCK]),
                "invalid follower journal end"
            );
            let batch = decode_committed_batch(body)?;
            ensure!(
                batch.state.fragment_epoch == self.state.fragment_epoch
                    && batch.state.sealed_to == self.state.sealed_to
                    && batch.state.base >= self.state.base
                    && self.state.end.checked_add(1) == Some(batch.entries[0].seq),
                "invalid follower journal transition"
            );
            self.advance(size, tag, batch.state);
            entries.extend(batch.entries);
        }
    }
}

// Verification failures force another fold, but only an attempted
// publication can explain an inactive marker beside a live cursor.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CheckpointStatus {
    Idle,
    Verifying,
    Publishing(u64),
}

// Never carry a plan across upkeep jobs. The open file is the one whose
// verified bytes determined which blocks can be skipped.
pub(super) struct Refill {
    file: HostFile,
    ranges: Vec<Range<usize>>,
}

/// One leader's open journal.
pub(super) struct Journal {
    pub(super) cursor: Cursor,
    /// The full file, until a batch holds its rows and state.json moves on.
    pub(super) retired: Option<Cursor>,
    /// The other file is blank, and a durable mark in this one says so.
    pub(super) spare: bool,
    /// When the last append came, until a sync publishes its end.
    pub(super) unpublished_ms: Option<u64>,
    checkpoint_status: CheckpointStatus,
}

impl Journal {
    fn new(cursor: Cursor) -> Self {
        Self {
            cursor,
            retired: None,
            spare: false,
            unpublished_ms: None,
            checkpoint_status: CheckpointStatus::Idle,
        }
    }

    /// Upkeep or a checkpoint failed. Only a complete checkpoint may follow.
    pub(super) fn checkpoint_pending(&self) -> bool {
        self.checkpoint_status != CheckpointStatus::Idle
    }

    pub(super) fn require_checkpoint(&mut self) {
        if self.checkpoint_status == CheckpointStatus::Idle {
            self.checkpoint_status = CheckpointStatus::Verifying;
        }
    }

    /// Whether a record of this size needs nothing but its own sync.
    fn fits(&self, cost: usize) -> bool {
        cost <= LARGEST
            && !self.checkpoint_pending()
            && (self.cursor.offset + cost <= LIMIT || self.spare)
    }
}

impl FollowerStore {
    // A crash can leave blank files before marker publication or spent
    // files after checkpoint publication. A valid older state.json must
    // never make a newer, live journal look like either case.
    pub(super) fn check_inactive_journal(
        fs: &dyn FileSystem,
        dir: &Path,
        checkpoint: Option<FollowerState>,
    ) -> anyhow::Result<()> {
        for name in NAMES {
            let image =
                follower_file::read(fs, &dir.join(name), SIZE, "inactive follower journal")?;
            if let Some(image) = image {
                let checkpoint = checkpoint.context("missing follower state beside journal")?;
                check_spent(&image, checkpoint)?;
            }
        }
        Ok(())
    }

    fn open_journal(&self, leader: &str, file: usize) -> anyhow::Result<HostFile> {
        let path = self.dir(leader).join(NAMES[file]);
        let mut file = self.filesystem.open_read_write(&path)?;
        ensure!(
            file.file_len()? == SIZE as u64,
            "follower journal size changed"
        );
        Ok(file)
    }

    fn remove_journal(&self, dir: &Path, name: &str) -> std::io::Result<()> {
        match self.filesystem.remove_file(&dir.join(name)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    /// Make one file blank and durable under its name. The names stay linked
    /// from turn to turn, so a crash here only exposes a partly blank file.
    pub(super) fn blank_journal(
        &self,
        leader: &str,
        index: usize,
        refill: Option<Refill>,
    ) -> anyhow::Result<()> {
        let dir = self.dir(leader);
        let mut file = if let Some(Refill { mut file, ranges }) = refill {
            for range in ranges {
                file.write_all_at_window(range.start as u64, &INITIAL[range])?;
            }
            file
        } else {
            // After a pause or failed refill we have no verified plan.
            // Rewrite every byte, even if the name still exists.
            let mut file = match self.open_journal(leader, index) {
                Ok(file) => file,
                Err(_) => {
                    self.remove_journal(&dir, NAMES[index])?;
                    self.filesystem.create_read_write(&dir.join(NAMES[index]))?
                }
            };
            file.write_all_at_window(0, &INITIAL)?;
            file
        };
        file.sync_all()?;
        // Always, because a failed attempt can have left a name behind that is
        // not durable yet.
        Ok(self.sync_directory(&dir)?)
    }

    fn start_journal(&self, leader: &str, state: FollowerState) -> anyhow::Result<Cursor> {
        let dir = self.dir(leader);
        // A visible prior checkpoint may have lost its final directory
        // barrier in a crash. Stabilize it before recycling old names.
        self.sync_leader_directory(leader, &dir)?;
        for name in NAMES {
            self.remove_journal(&dir, name)?;
        }
        let cursor = Cursor::first(leader, &self.node, state)?;
        self.blank_journal(leader, cursor.start.file, None)?;
        self.persist_timed(leader, state, None, Some(cursor.start))?;
        Ok(cursor)
    }

    /// Whether an append at this epoch finds an open journal, and so has no
    /// state to recover or to adopt first.
    pub(super) fn journal_open(&self, leader: &str, epoch: u64) -> bool {
        let journals = self.journals.lock().unwrap();
        let journal = journals.get(leader);
        journal.is_some_and(|journal| journal.cursor.state.fragment_epoch == epoch)
    }

    /// Whether these entries need nothing but one sync of the open journal.
    /// Upkeep never takes that room away again.
    pub(super) fn journal_fits(&self, leader: &str, entries: &[Entry]) -> bool {
        let Some(cost) = record_cost(entries).filter(|_| !entries.is_empty()) else {
            return false;
        };
        let journals = self.journals.lock().unwrap();
        journals
            .get(leader)
            .is_some_and(|journal| journal.fits(cost))
    }

    // Called under the leader guard. Only entries that `journal_fits` can do
    // without the upkeep lock, so without `settled`. An uncertain record write
    // requires cold recovery. Failed upkeep and a failed checkpoint retain the
    // known end for the retry.
    pub(super) fn journal_commit(
        &self,
        leader: &str,
        previous: FollowerState,
        state: FollowerState,
        entries: &[Entry],
        settled: bool,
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
        let cost = record_cost(entries).context("unrepresentable journal batch")?;
        if entries.is_empty() && previous == state {
            // A warm probe already gets a fresh batch, state and directory
            // barrier from the fold. Never substitute a cached end for it.
            let Some((saved, timing)) = self.checkpoint_active(leader, None)? else {
                return Ok(None);
            };
            ensure!(saved == state, "unexpected follower probe checkpoint");
            self.discard_journal(leader);
            self.cache_state(leader, saved);
            return Ok(Some(timing));
        }
        if entries.is_empty() || previous.end == 0 || cost > LARGEST {
            self.checkpoint_journal(leader)?;
            return Ok(None);
        }
        let started = mono_us();
        if settled {
            self.make_room(leader, cost)?;
        }
        let result = self.write_journal(leader, previous, state, entries, cost, started);
        if result.is_err() {
            self.journals.lock().unwrap().remove(leader);
            self.logs.lock().unwrap().remove(leader);
        }
        result.map(Some)
    }

    /// Both locks are held. Re-read the chain before syncing its end, so a
    /// cached cursor cannot confirm a lost witness. A rollover or an uncertain
    /// checkpoint still needs the ordinary fold and its directory barrier.
    pub(super) fn probe_journal(
        &self,
        leader: &str,
        state: FollowerState,
    ) -> anyhow::Result<Option<FollowerPersistTiming>> {
        let cursor = {
            let journals = self.journals.lock().unwrap();
            let Some(journal) = journals.get(leader) else {
                return Ok(None);
            };
            if journal.checkpoint_pending() || journal.retired.is_some() {
                return Ok(None);
            }
            journal.cursor.clone()
        };
        let started = mono_us();
        let probe = || {
            ensure!(state == cursor.state, "stale follower probe");
            self.check_authority(leader, None, &cursor)?;
            self.reread(leader, &cursor)?;
            let verified = mono_us();
            self.write_end(leader, &cursor)?;
            Ok(Some(FollowerPersistTiming {
                directory_us: verified.saturating_sub(started),
                fsync_us: mono_us().saturating_sub(verified),
                ..Default::default()
            }))
        };
        let result = probe();
        if result.is_err() {
            self.require_checkpoint(leader);
        }
        result
    }

    /// Do the upkeep that this record cannot wait for.
    fn make_room(&self, leader: &str, cost: usize) -> anyhow::Result<()> {
        let pending = {
            let journals = self.journals.lock().unwrap();
            match journals.get(leader) {
                Some(journal) if !journal.fits(cost) => journal.checkpoint_pending(),
                _ => return Ok(()),
            }
        };
        if pending {
            return self.checkpoint_journal(leader);
        }
        let refill = self.retire(leader)?;
        self.prepare_spare(leader, refill)
    }

    /// state.json must still name this journal: the full file until upkeep has
    /// moved its rows, or the one after it.
    pub(super) fn check_authority(
        &self,
        leader: &str,
        retired: Option<&Cursor>,
        active: &Cursor,
    ) -> anyhow::Result<()> {
        let path = self.dir(leader).join("state.json");
        let marker = follower_state::read(self.filesystem.as_ref(), &path)?
            .context("missing follower journal authority")?;
        for cursor in retired.into_iter().chain([active]) {
            if cursor.matches_marker(&marker, leader, &self.node)? {
                return Ok(());
            }
        }
        anyhow::bail!("stale follower journal authority")
    }

    fn write_journal(
        &self,
        leader: &str,
        previous: FollowerState,
        state: FollowerState,
        entries: &[Entry],
        cost: usize,
        started: u64,
    ) -> anyhow::Result<FollowerPersistTiming> {
        let open = |journal: &Journal| {
            let (cursor, retired) = (&journal.cursor, &journal.retired);
            (cursor.clone(), retired.clone(), journal.spare)
        };
        let found = self.journals.lock().unwrap().get(leader).map(open);
        let setup = found.is_none();
        let (current, retired, spare) = match found {
            Some(found) => found,
            None => (self.start_journal(leader, previous)?, None, false),
        };
        ensure!(previous == current.state, "stale follower journal");
        self.check_authority(leader, retired.as_ref(), &current)?;
        let turn = current.offset + cost > LIMIT;
        ensure!(!turn || spare, "no blank follower journal file");
        let mut cursor = if turn {
            current.next(leader, &self.node)?
        } else {
            current.clone()
        };
        let mut file = self.open_journal(leader, cursor.start.file)?;
        let ready = mono_us();
        let (bytes, chain) = cursor.encode_record(state, entries, cost);
        let offset = cursor.offset;
        file.write_all_at_window(offset as u64, &bytes)?;
        file.write_all_at_window((LIMIT + offset) as u64, &cursor.publication())?;
        file.write_all_at_window((SECOND + offset) as u64, &bytes)?;
        let written = mono_us();
        // The original descriptor cannot miss a deferred write error.
        file.sync_overwrite()?;
        let synced = mono_us();
        cursor.advance(bytes.len(), chain, state);
        self.latency.committed(entries.len());
        self.latency.sync.record(synced.saturating_sub(written));
        self.latency.journal.record(synced.saturating_sub(started));
        if turn {
            self.latency.rollover.record(ready.saturating_sub(started));
        } else if setup {
            self.latency.setup.record(ready.saturating_sub(started));
        }
        {
            let mut journals = self.journals.lock().unwrap();
            let journal = journals
                .entry(leader.to_owned())
                .or_insert_with(|| Journal::new(current.clone()));
            let due = journal.due_ms();
            if turn {
                journal.retired = Some(current);
                journal.spare = false;
            }
            journal.cursor = cursor;
            journal.unpublished_ms = Some(mono_ms());
            if journal
                .due_ms()
                .is_some_and(|new| due.is_none_or(|due| new < due))
            {
                self.upkeep_due.notify_one();
            }
        }
        self.cache_state(leader, state);
        Ok(FollowerPersistTiming {
            write_us: written.saturating_sub(ready),
            fsync_us: synced.saturating_sub(written),
            directory_us: ready.saturating_sub(started),
            rename_us: 0,
        })
    }

    /// Publish the end of this position in a sync of its own.
    pub(super) fn write_end(&self, leader: &str, cursor: &Cursor) -> anyhow::Result<()> {
        let mut file = self.open_journal(leader, cursor.start.file)?;
        file.write_all_at_window((LIMIT + cursor.offset) as u64, &cursor.publication())?;
        Ok(file.sync_overwrite()?)
    }

    /// Let recovery look for records in the other file, which is blank by now.
    pub(super) fn write_ready(&self, leader: &str, cursor: &Cursor) -> anyhow::Result<()> {
        let mut file = self.open_journal(leader, cursor.start.file)?;
        file.write_all_at_window(READY as u64, &cursor.ready_mark())?;
        Ok(file.sync_overwrite()?)
    }

    /// Read a file again up to the position that its appends acknowledged.
    pub(super) fn reread(
        &self,
        leader: &str,
        expected: &Cursor,
    ) -> anyhow::Result<(Vec<Entry>, Refill)> {
        let Cursor {
            checkpoint, start, ..
        } = *expected;
        let mut cursor = Cursor::new(leader, &self.node, checkpoint, start)?;
        let mut entries = Vec::new();
        let mut file = self.open_journal(leader, start.file)?;
        // Another leader's upkeep may have the kept buffer. Then take a new one.
        let mut image = std::mem::take(&mut *self.journal_image.lock().unwrap());
        image.resize(SIZE, 0);
        file.read_exact_into_at(0, &mut image)?;
        ensure!(
            file.file_len()? == SIZE as u64,
            "follower journal size changed"
        );
        cursor.replay(&image, &mut entries)?;
        ensure!(
            cursor.state == expected.state && cursor.chain == expected.chain,
            "follower journal changed after acknowledgement"
        );
        let ranges = refill_ranges(&image);
        *self.journal_image.lock().unwrap() = image;
        Ok((entries, Refill { file, ranges }))
    }

    fn read_journal(
        &self,
        fs: &dyn FileSystem,
        leader: &str,
        file: usize,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        let path = self.dir(leader).join(NAMES[file]);
        follower_file::read(fs, &path, SIZE, "follower journal")
    }

    /// Make rows durable outside the journal together with the state that
    /// covers them. Only then can their file be blanked or removed.
    pub(super) fn publish_rows(
        &self,
        leader: &str,
        state: FollowerState,
        mut entries: Vec<Entry>,
        journal: Option<JournalStart>,
    ) -> anyhow::Result<FollowerPersistTiming> {
        let dir = self.dir(leader);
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
        let timing = self.persist_timed(leader, state, path.as_deref(), journal)?;
        let _ = self.remove_entries_below(leader, state.base);
        Ok(timing)
    }

    /// Under both locks, publish the verified batch and seal together.
    /// A retry may have to finish an earlier checkpoint before advancing the seal.
    pub(super) fn persist_seal(&self, leader: &str, sealed: FollowerState) -> anyhow::Result<()> {
        if let Some((saved, _)) = self.checkpoint_active(leader, Some(sealed))? {
            self.discard_journal(leader);
            self.cache_state(leader, saved);
            if saved == sealed {
                return Ok(());
            }
        }
        self.persist_timed(leader, sealed, None, None)?;
        self.cache_state(leader, sealed);
        Ok(())
    }

    fn checkpoint_active(
        &self,
        leader: &str,
        seal: Option<FollowerState>,
    ) -> anyhow::Result<Option<(FollowerState, FollowerPersistTiming)>> {
        let found = {
            let mut journals = self.journals.lock().unwrap();
            journals.get_mut(leader).map(|journal| {
                // A failed publication can already have replaced state.json.
                // Force a fresh checkpoint before any further append.
                let status = journal.checkpoint_status;
                journal.require_checkpoint();
                (journal.cursor.clone(), status)
            })
        };
        let Some((cursor, status)) = found else {
            return Ok(None);
        };
        // A checkpoint discards both files instead of preparing another turn.
        drop(self.retire(leader)?);
        let (entries, _) = self.reread(leader, &cursor)?;
        let mut state = cursor.state;
        if let Some(sealed) = seal {
            state.sealed_to = state.sealed_to.max(sealed.sealed_to);
            ensure!(
                state == sealed,
                "follower seal does not match the verified journal"
            );
        }
        // Verify the old authority before replacing it.
        let path = self.dir(leader).join("state.json");
        let (saved, start) =
            follower_state::load(self.filesystem.as_ref(), &path, leader, &self.node)?
                .context("missing follower checkpoint authority")?;
        if start.is_some() {
            ensure!(
                (saved, start) == (cursor.checkpoint, Some(cursor.start)),
                "changed follower checkpoint authority"
            );
        } else {
            // A prior rename may have succeeded before the directory sync
            // failed. Republish that exact checkpoint first. A probe or an
            // append must never overwrite a visible seal with a lower one.
            ensure!(
                status == CheckpointStatus::Publishing(saved.sealed_to)
                    && saved.sealed_to <= state.sealed_to,
                "changed follower checkpoint authority"
            );
            state.sealed_to = saved.sealed_to;
            ensure!(state == saved, "changed follower checkpoint authority");
        }
        // Remember the exact target before the rename can become visible.
        self.journals
            .lock()
            .unwrap()
            .get_mut(leader)
            .context("missing follower checkpoint cursor")?
            .checkpoint_status = CheckpointStatus::Publishing(state.sealed_to);
        let timing = self.publish_rows(leader, state, entries, None)?;
        self.journals.lock().unwrap().remove(leader);
        Ok(Some((state, timing)))
    }

    pub(super) fn checkpoint_journal(&self, leader: &str) -> anyhow::Result<()> {
        if self.checkpoint_active(leader, None)?.is_some() {
            self.discard_journal(leader);
        }
        Ok(())
    }

    fn discard_journal(&self, leader: &str) {
        let dir = self.dir(leader);
        for name in NAMES {
            let _ = self.remove_journal(&dir, name);
        }
    }

    pub(super) fn recover_journal(
        &self,
        leader: &str,
        checkpoint: FollowerState,
        start: JournalStart,
        fs: &dyn FileSystem,
        seal: Option<u64>,
    ) -> anyhow::Result<FollowerState> {
        let mut cursor = Cursor::new(leader, &self.node, checkpoint, start)?;
        let mut entries = Vec::new();
        let image = self.read_journal(fs, leader, start.file)?;
        let ready = cursor.replay(&image.context("missing follower journal")?, &mut entries)?;
        let other = self.read_journal(fs, leader, 1 - start.file)?;
        if ready {
            // An append may have turned to the other file, and it stays the
            // next one until state.json names it.
            cursor = cursor.next(leader, &self.node)?;
            cursor.replay(&other.context("missing follower journal")?, &mut entries)?;
        } else if let Some(other) = other {
            check_spent(&other, cursor.state)?;
        }
        // A cold seal can fence the verified tail in the same durable
        // checkpoint that retires the journal, just like a warm seal.
        let state = seal.map_or(cursor.state, |epoch| cursor.state.sealed(epoch));
        self.publish_rows(leader, state, entries, None)?;
        self.discard_journal(leader);
        Ok(state)
    }
}
