// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! How a cell's history stays short while one node keeps the cell.
//!
//! An owner publishes a level 1 file for every batch of changes, so without a
//! bound a restore reads more files with every hour that a cell stays busy.
//! [`History`] knows the files that a restore reads now. Once there are
//! [`MAX_FILES`], the newest become one file in the owner's epoch, together
//! with every older file that is not larger than everything newer. Sizes then
//! grow from the newest file to the oldest, so few files remain. How often a
//! byte is rewritten grows only with the logarithm of what the cell wrote.
//!
//! [`History::replaced`] names the files that may then go. The decision is
//! pure; the owner's order of I/O makes it safe:
//!
//! 1. It lists its epoch. A file goes only if a merged file of this listing
//!    holds all of it, at the same or a higher level. A restore never prefers
//!    the file that goes, whichever part of the deletion it sees.
//! 2. It reads `own.json`, and deletes nothing once the cell was claimed. A
//!    new owner claims first and lists afterwards, so its listing also shows
//!    the file that stays.
//! 3. It deletes. A crash in between leaves extra files, never a gap.
//!
//! Files of earlier epochs are never named. [`crate::epoch_gc`] deletes whole
//! epochs, once a restore needs none of their files. A merged file that begins
//! in an earlier epoch must not change that, even if it lands late. A restore
//! therefore takes an epoch to begin where its first own file does, and that
//! file stays until an image holds it.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};

/// The level of a file that holds a cell from its first transaction on.
pub const IMAGE_LEVEL: i32 = 9;

/// The level of a merged file that continues an older one.
pub const MERGED_LEVEL: i32 = 2;

/// How many files a restore reads before the newest of them become one.
pub const MAX_FILES: usize = 16;

/// How long a replaced file stays at least, for a reader that listed the files
/// before. The owner looks for such files now and then, so most stay longer.
pub const KEEP_REPLACED_MS: u64 = 60_000;

/// A merge takes at least these many of the newest files, whatever their sizes.
const NEWEST_FILES: usize = 8;

/// One merge reads no more files than this, since it holds a part of each in
/// memory. A longer history, for example one that grew before it had a bound,
/// becomes shorter step by step.
const MAX_SOURCES: usize = 32;

/// How long the owner waits after a deletion that failed.
const SWEEP_RETRY_MS: u64 = 5 * 60_000;

/// How long the owner remembers when it first saw a file. A file that it forgot
/// counts as new once more, which only delays a deletion.
const REMEMBER_MS: u64 = 10 * 60_000;

const LEVELS: usize = IMAGE_LEVEL as usize + 1;

/// One file of a cell's history, as its name and its size describe it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryFile {
    pub epoch: u64,
    pub level: i32,
    pub min_txid: u64,
    pub max_txid: u64,
    pub size: u64,
}

/// What identifies a file. Its size does not.
type Name = (u64, i32, u64, u64);

impl HistoryFile {
    fn name(&self) -> Name {
        (self.epoch, self.level, self.min_txid, self.max_txid)
    }
}

/// Files that become one file of the owner's epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Merge {
    /// The files to read, oldest first. The first can begin before `min_txid`.
    pub sources: Vec<HistoryFile>,
    pub level: i32,
    pub min_txid: u64,
    pub max_txid: u64,
}

impl Merge {
    /// How much the merge reads, which bounds what it writes.
    pub fn bytes(&self) -> u64 {
        total(&self.sources)
    }
}

/// The history of one cell, as the owner of one epoch knows it.
#[derive(Debug, Clone)]
pub struct History {
    epoch: u64,
    /// The first transaction that this epoch wrote.
    first: u64,
    /// What a restore reads before the level 1 files, oldest first and without
    /// a gap: merged files, and files of earlier epochs.
    older: Vec<HistoryFile>,
    /// The level 1 files of this epoch that no merged file holds.
    level_one: Vec<HistoryFile>,
    /// The first transaction that level 1 holds, or will hold.
    base: u64,
    /// Where the last level 1 file begins that a restore does not read. It can
    /// overlap others, so `level_one` begins after it.
    needless: u64,
    /// The bucket can hold more than this owner knows.
    unsure: bool,
    /// When this owner first saw a file, for the last [`REMEMBER_MS`].
    seen: HashMap<Name, u64>,
    /// When a new file last replaced others.
    replaced_ms: Option<u64>,
    /// When the next deletion is due.
    sweep_ms: Option<u64>,
}

impl History {
    /// The history of an epoch that begins now. `earlier` is what a restore
    /// reads from the epochs before it, oldest first, or nothing if the epoch
    /// opens with an image of its own.
    pub fn new(epoch: u64, earlier: Vec<HistoryFile>) -> Self {
        let first = end(&earlier) + 1;
        Self {
            epoch,
            first,
            base: first,
            older: earlier,
            level_one: Vec::new(),
            needless: 0,
            unsure: false,
            seen: HashMap::new(),
            replaced_ms: None,
            sweep_ms: None,
        }
    }

    /// The history of an epoch that opened with an image, and that this node
    /// opens again.
    pub fn reopened(epoch: u64) -> Self {
        Self {
            unsure: true,
            ..Self::new(epoch, Vec::new())
        }
    }

    /// Whether the owner has to list its epoch, for [`Self::found`].
    pub fn is_unsure(&self) -> bool {
        self.unsure
    }

    /// Whether a restore of this epoch also reads files of earlier ones.
    pub fn continues(&self) -> bool {
        self.first > 1
    }

    /// Takes over what a listing of this whole epoch shows, and of the earlier
    /// ones that it [continues](Self::continues). It can hold a file that this
    /// owner does not know, from an upload whose answer was lost or from an
    /// earlier activation, and files that such a file has replaced.
    ///
    /// Returns false, and changes nothing, if the listing does not reach as far
    /// as what this owner knows. A merge of less would hide the rest.
    pub fn found(&mut self, mut listed: Vec<HistoryFile>, now_ms: u64) -> bool {
        listed.retain(|file| {
            if file.epoch == self.epoch {
                // Level 0 is the tail that level 1 does not hold yet.
                file.level > 0
            } else {
                // An owner that lost the cell can still have written later on.
                file.max_txid < self.first
            }
        });
        let files = plan(listed.clone());
        if end(&files) < self.end() {
            return false;
        }
        let known: HashSet<_> = self.files().map(HistoryFile::name).collect();
        let new = listed.iter().filter(|file| !known.contains(&file.name()));
        self.saw(new, now_ms);
        let read: HashSet<_> = files.iter().map(HistoryFile::name).collect();
        let level_one = listed
            .iter()
            .filter(|file| file.epoch == self.epoch && file.level == 1);
        let needless = level_one.filter(|file| !read.contains(&file.name()));
        self.needless = needless.map(|file| file.min_txid).max().unwrap_or(0);
        self.level_one.clear();
        self.older = files;
        self.adopt([]);
        self.unsure = false;
        self.sweep_after(now_ms);
        true
    }

    /// Takes over more files, and keeps of all what a restore reads.
    fn adopt(&mut self, more: impl IntoIterator<Item = HistoryFile>) {
        self.older = plan(self.files().copied().chain(more).collect());
        // Level 1 is the end of it, as far as its files follow one another.
        let mut next = None;
        let level_one = self
            .older
            .iter()
            .rev()
            .take_while(|file| {
                let follows = next.is_none_or(|min| file.max_txid + 1 == min);
                next = Some(file.min_txid);
                let own = file.epoch == self.epoch && file.level == 1;
                own && follows && file.min_txid > self.needless
            })
            .count();
        self.level_one = self.older.split_off(self.older.len() - level_one);
        self.base = match (self.level_one.first(), self.older.last()) {
            (Some(first), _) => first.min_txid,
            (None, Some(last)) => last.max_txid + 1,
            (None, None) => 1,
        };
    }

    /// Where level 1 begins. Older level 1 files can still be listed, but a
    /// merged file holds them, or they overlap.
    pub fn base(&self) -> u64 {
        self.base
    }

    /// What a restore reads before this epoch's level 0, oldest first.
    pub fn files(&self) -> impl Iterator<Item = &HistoryFile> {
        self.older.iter().chain(&self.level_one)
    }

    /// The last transaction that they hold.
    fn end(&self) -> u64 {
        self.files().last().map_or(0, |last| last.max_txid)
    }

    /// Takes over what level 1 holds after a merge of level 0. `listed` can
    /// begin before the base, if another merge ended since the listing.
    /// `replaces` says whether files of level 0 may go because of it.
    pub fn set_level_one(
        &mut self,
        listed: impl IntoIterator<Item = HistoryFile>,
        replaces: bool,
        now_ms: u64,
    ) {
        let known = self.end();
        let new = listed.into_iter().filter(|file| file.max_txid > known);
        let new: Vec<_> = new.collect();
        self.saw(&new, now_ms);
        self.adopt(new);
        if replaces {
            self.sweep_after(now_ms);
        }
    }

    fn saw<'a>(&mut self, files: impl IntoIterator<Item = &'a HistoryFile>, now_ms: u64) {
        self.seen
            .retain(|_, at| at.saturating_add(REMEMBER_MS) > now_ms);
        for file in files {
            self.seen.entry(file.name()).or_insert(now_ms);
        }
    }

    /// Notes that files of this epoch may have become needless.
    pub fn sweep_after(&mut self, now_ms: u64) {
        self.replaced_ms = Some(now_ms);
        self.sweep_ms
            .get_or_insert(now_ms.saturating_add(KEEP_REPLACED_MS));
    }

    /// The files to merge now, if a restore reads too many. If they are too many
    /// for one merge, these are the neighbours among them that are smallest
    /// together, so that a merge does not read what the last one wrote.
    ///
    /// A merge that reads earlier epochs also reads their last file, so that a
    /// restore never goes back to them. And an image reaches this epoch's first
    /// transaction, because a restore looks at no earlier epoch once this one has
    /// an image. A merged file between the two would not do. If it holds what
    /// this owner wrote after it lost the cell, a restore ignores it.
    pub fn next_merge(&self) -> Option<Merge> {
        let files: Vec<_> = self.files().copied().collect();
        if self.unsure || files.len() < MAX_FILES {
            return None;
        }
        let mut from = files.len() - NEWEST_FILES;
        let mut newer = total(&files[from..]);
        while from > 0 && files[from - 1].size <= newer {
            from -= 1;
            newer = newer.saturating_add(files[from].size);
        }
        let earlier = files.iter().rposition(|file| file.epoch != self.epoch);
        let own = earlier.map_or(0, |last| last + 1);
        let image = &files[..files.len().min(MAX_SOURCES)];
        let too_short = end(image) + 1 < self.first;
        let first = from
            .max(own.saturating_sub(MAX_SOURCES))
            .max(usize::from(too_short));
        let last = from.max(files.len().saturating_sub(MAX_SOURCES));
        let part = (first..=last)
            .map(|from| from..files.len().min(from + MAX_SOURCES))
            .min_by_key(|part| total(&files[part.clone()]))?;
        // Files can overlap. The merged file starts where the older one ends.
        let older = files[..part.start].last();
        let min_txid = older.map_or(1, |older| older.max_txid + 1);
        let sources = files[part].to_vec();
        Some(Merge {
            level: if min_txid == 1 {
                IMAGE_LEVEL
            } else {
                MERGED_LEVEL
            },
            min_txid,
            max_txid: sources.last()?.max_txid,
            sources,
        })
    }

    /// Notes that `merge` is published, as a file of `size` bytes. Other files
    /// can have been published meanwhile.
    pub fn merged(&mut self, merge: &Merge, size: u64, now_ms: u64) {
        let file = HistoryFile {
            epoch: self.epoch,
            level: merge.level,
            min_txid: merge.min_txid,
            max_txid: merge.max_txid,
            size,
        };
        self.saw([&file], now_ms);
        self.adopt([file]);
        self.sweep_after(now_ms);
    }

    /// Notes that a merge failed, of level 0 or of this history. Its file can
    /// still have reached the bucket, so the owner has to look.
    pub fn merge_failed(&mut self) {
        self.unsure = true;
    }

    /// When the next deletion is due, if one is.
    pub fn sweep_ms(&self) -> Option<u64> {
        self.sweep_ms
    }

    /// Which files of `listed`, a listing of this whole epoch, may go: a merged
    /// file at the same or a higher level holds all of each, and this owner has
    /// known it for [`KEEP_REPLACED_MS`]. What the owner's next merge reads
    /// stays, and so does the file that shows where this epoch begins.
    pub fn replaced(&mut self, mut listed: Vec<HistoryFile>, now_ms: u64) -> Vec<HistoryFile> {
        let read: HashSet<_> = self.files().map(HistoryFile::name).collect();
        let merged = listed.iter().filter(|file| file.level > 0);
        self.saw(merged.filter(|file| !read.contains(&file.name())), now_ms);
        // In this order, whatever holds a file comes before it.
        listed.sort_unstable_by_key(|file| {
            (file.min_txid, Reverse(file.max_txid), Reverse(file.level))
        });
        // How far the merged files so far reach, by level, and how far those that
        // this owner has known for long enough.
        let (mut all, mut known) = ([0; LEVELS], [0; LEVELS]);
        let mut replaced = Vec::new();
        for file in listed {
            let level = usize::try_from(file.level).ok();
            let Some(level) = level.filter(|level| *level < LEVELS) else {
                continue;
            };
            let marker = self.continues() && level == 0 && file.min_txid == self.first;
            let least = if marker { IMAGE_LEVEL as usize } else { level };
            let holds = |reach: &[u64]| reach[least..].iter().any(|max| *max >= file.max_txid);
            if !read.contains(&file.name()) {
                if holds(&known) {
                    replaced.push(file);
                } else if holds(&all) {
                    // Its turn comes with the next deletion.
                    self.replaced_ms = Some(now_ms);
                }
            }
            if level > 0 {
                all[level] = all[level].max(file.max_txid);
                let at = self.seen.get(&file.name());
                if at.is_none_or(|at| settled(*at, now_ms)) {
                    known[level] = known[level].max(file.max_txid);
                }
            }
        }
        replaced
    }

    /// Notes that everything [`Self::replaced`] named at `now_ms` is deleted.
    pub fn swept(&mut self, now_ms: u64) {
        self.sweep_ms = self
            .replaced_ms
            .filter(|at| !settled(*at, now_ms))
            .map(|at| at.saturating_add(KEEP_REPLACED_MS));
    }

    /// Notes that a deletion failed. What it left is found by the next one.
    pub fn sweep_failed(&mut self, now_ms: u64) {
        self.sweep_ms = Some(now_ms.saturating_add(SWEEP_RETRY_MS));
    }
}

/// What a restore reads of `files`: the longest image, and from there on always
/// the file that reaches furthest.
fn plan(mut files: Vec<HistoryFile>) -> Vec<HistoryFile> {
    let image = files.iter().filter(|file| file.level == IMAGE_LEVEL);
    let mut plan: Vec<_> = image
        .max_by_key(|file| file.max_txid)
        .copied()
        .into_iter()
        .collect();
    let mut reach = plan.last().map_or(0, |file| file.max_txid);
    let mut next: Option<HistoryFile> = None;
    files.sort_unstable_by_key(|file| (file.min_txid, Reverse(file.level)));
    for file in files {
        if file.min_txid > reach + 1 {
            let Some(chosen) = next.take() else {
                break;
            };
            reach = chosen.max_txid;
            plan.push(chosen);
            if file.min_txid > reach + 1 {
                break;
            }
        }
        if file.max_txid > next.map_or(reach, |chosen| chosen.max_txid) {
            next = Some(file);
        }
    }
    plan.extend(next);
    plan
}

/// The last transaction of a plan.
fn end(plan: &[HistoryFile]) -> u64 {
    plan.last().map_or(0, |last| last.max_txid)
}

fn settled(at_ms: u64, now_ms: u64) -> bool {
    at_ms.saturating_add(KEEP_REPLACED_MS) <= now_ms
}

fn total(files: &[HistoryFile]) -> u64 {
    files
        .iter()
        .fold(0, |sum, file| u64::saturating_add(sum, file.size))
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;
