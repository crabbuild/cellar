// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Recover a follower from the disks that a crash can leave behind a journal.
//!
//! The model keeps no more than the completed syncs promise. Any subset of the
//! sectors written since then can survive, and so can any later change of names.
use super::*;
use crate::node_log::{append_confirms, AppendReq, SealReq, TailReq, TailResp};
use cellule_ltx::{HostDirEntry, HostDirIterator, HostFileIo, HostMetadata};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

const ROOT: &str = "/data";
const LEADER: &str = "leader/11111111111111111111111111111111/generation";
const SECTOR: usize = 512;
/// Appends that fill both journal files, after a first batch. Upkeep has a few
/// small ones to overlap each time.
const PAYLOADS: [usize; 27] = [
    16, 250_000, 600, 250_000, 16, 10_000, // more than half of the first file
    16, 250_000, 16, 250_000, 16, // which is now full to the last block
    16, 250_000, 16, 250_000, 16, 16, 16, // more than half of the second one
    250_000, 16, 250_000, // too little is left there for the next one
    250_000, 16, 16, // the first file has its second turn
    300_000, 16, 16, // too large for a journal, which starts again after it
];

type Files = BTreeMap<String, Vec<u8>>;

#[derive(Clone, Debug, PartialEq)]
enum Step {
    /// A new, empty file behind this name.
    Create(String, usize),
    Write(usize, usize, Arc<[u8]>),
    /// Everything about this file.
    SyncAll(usize),
    /// Only writes inside the extent that a full sync already covered.
    SyncOverwrite(usize),
    Stage(Vec<usize>),
    Rename(String, String),
    Remove(String),
    SyncDirectory,
    Acknowledge(u64),
    /// The disk refused a change. A sync that fails loses the writes to its
    /// file for good, as on Linux, although reads and later syncs work.
    Refuse(Option<usize>),
}

/// The follower's files, and what it asked of its disk. They stay in memory,
/// since recovering from every crash would otherwise write gigabytes.
#[derive(Default)]
struct Log {
    steps: Vec<Step>,
    journal_reads: usize,
    files: Vec<Vec<u8>>,
    names: BTreeMap<PathBuf, usize>,
    directories: BTreeSet<PathBuf>,
    /// How many more changes work before one fails.
    good: Option<usize>,
}

impl Log {
    /// Fail one change of the disk, and none after it.
    fn change(&mut self) -> io::Result<()> {
        self.attempt(None)
    }

    fn attempt(&mut self, synced: Option<usize>) -> io::Result<()> {
        self.good = match self.good {
            Some(0) => {
                self.good = None;
                self.steps.push(Step::Refuse(synced));
                return Err(io::Error::other("injected failure"));
            }
            good => good.map(|good| good - 1),
        };
        Ok(())
    }

    fn create(&mut self, path: &Path, bytes: Vec<u8>) -> usize {
        let file = self.files.len();
        self.files.push(bytes);
        self.names.insert(path.to_owned(), file);
        self.steps.push(Step::Create(name(path), file));
        file
    }

    fn file(&self, path: &Path) -> io::Result<usize> {
        let file = self.names.get(path).copied();
        file.ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

fn name(path: &Path) -> String {
    path.file_name().unwrap().to_str().unwrap().to_owned()
}

/// Record what the follower asks of its disk. The model decides what it kept.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Log>>);

impl Recorder {
    fn log(&self) -> MutexGuard<'_, Log> {
        self.0.lock().unwrap()
    }

    fn handle(&self, file: usize) -> HostFile {
        HostFile::from_io(RecordedFile {
            file,
            recorder: self.clone(),
        })
    }

    /// The files that a restarted process finds without a crash of the disk.
    fn shown(&self) -> Files {
        let log = self.log();
        let files = log.names.iter();
        files
            .map(|(path, file)| (name(path), log.files[*file].clone()))
            .collect()
    }

    /// A node that opens this disk for the first time.
    fn store(&self) -> FollowerStore {
        let mut store = FollowerStore::new(Path::new(ROOT), None, "node");
        store.filesystem = Arc::new(self.clone());
        store
    }
}

impl FileSystem for Recorder {
    fn durable_root(&self) -> Option<&Path> {
        Some(Path::new(ROOT))
    }

    fn create_read_write(&self, path: &Path) -> io::Result<HostFile> {
        let mut log = self.log();
        if log.names.contains_key(path) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        log.change()?;
        Ok(self.handle(log.create(path, Vec::new())))
    }

    fn open_read_write(&self, path: &Path) -> io::Result<HostFile> {
        self.open(path)
    }

    fn create(&self, _path: &Path) -> io::Result<HostFile> {
        Err(io::Error::other("the model does not know this file"))
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        Ok(self.handle(self.log().file(path)?))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let log = self.log();
        Ok(log.files[log.file(path)?].clone())
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        let log = self.log();
        if !log.directories.contains(path) {
            return Err(io::ErrorKind::NotFound.into());
        }
        let files = log.names.keys().map(|path| (path, false));
        let directories = log.directories.iter().map(|path| (path, true));
        let entries = files.chain(directories);
        Ok(entries
            .filter(|(entry, _)| entry.parent() == Some(path))
            .map(|(entry, is_dir)| HostDirEntry {
                path: entry.clone(),
                file_name: entry.file_name().unwrap().to_owned(),
                is_dir,
            })
            .collect())
    }

    fn read_dir_iter(&self, path: &Path) -> io::Result<HostDirIterator> {
        Ok(Box::new(self.read_dir(path)?.into_iter().map(Ok)))
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        let log = self.log();
        let is_dir = log.directories.contains(path);
        let len = if is_dir {
            0
        } else {
            log.files[log.file(path)?].len() as u64
        };
        Ok(HostMetadata {
            len,
            is_dir,
            is_file: !is_dir,
            modified_unix_millis: 0,
        })
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let mut log = self.log();
        log.change()?;
        let file = log.create(path, bytes.to_vec());
        log.steps.push(Step::Write(file, 0, bytes.into()));
        Ok(())
    }

    fn sync_all(&self, path: &Path) -> io::Result<()> {
        let mut log = self.log();
        log.change()?;
        let step = if log.directories.contains(path) {
            Step::SyncDirectory
        } else {
            Step::SyncAll(log.file(path)?)
        };
        log.steps.push(step);
        Ok(())
    }

    fn sync_staged(&self, paths: &[&Path]) -> io::Result<()> {
        let mut log = self.log();
        log.change()?;
        let files = paths.iter().map(|path| log.file(path));
        let staged = Step::Stage(files.collect::<io::Result<_>>()?);
        log.steps.push(staged);
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut log = self.log();
        log.change()?;
        let file = log.file(from)?;
        log.names.remove(from);
        log.names.insert(to.to_owned(), file);
        log.steps.push(Step::Rename(name(from), name(to)));
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let mut log = self.log();
        log.file(path)?;
        log.change()?;
        log.names.remove(path);
        log.steps.push(Step::Remove(name(path)));
        Ok(())
    }

    fn remove_dir_all(&self, _path: &Path) -> io::Result<()> {
        Err(io::Error::other("a follower keeps its session directory"))
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        let ancestors = path.ancestors().map(Path::to_owned);
        self.log().directories.extend(ancestors);
        Ok(())
    }
}

struct RecordedFile {
    file: usize,
    recorder: Recorder,
}

impl HostFileIo for RecordedFile {
    // A hint proves nothing, so the model ignores it.
    fn start_writeback(&mut self) -> io::Result<()> {
        Ok(())
    }

    fn write_all(&mut self, _: &[u8]) -> io::Result<()> {
        Err(io::Error::other("the model only knows positioned writes"))
    }

    fn write_all_at_window(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let mut log = self.recorder.log();
        // A failed write can still have changed some of the file.
        let result = log.change();
        let bytes = &bytes[..bytes.len() >> u32::from(result.is_err())];
        let write = Step::Write(self.file, offset as usize, bytes.into());
        log.steps.push(write);
        put(&mut log.files[self.file], offset as usize, bytes);
        result
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0; len];
        self.read_exact_into_at(offset, &mut bytes)?;
        Ok(bytes)
    }

    fn read_exact_into_at(&mut self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let mut log = self.recorder.log();
        if output.len() == SIZE {
            log.journal_reads += 1;
        }
        let bytes = log.files[self.file].get(offset as usize..offset as usize + output.len());
        output.copy_from_slice(bytes.ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }

    fn sync_overwrite(&mut self) -> io::Result<()> {
        let mut log = self.recorder.log();
        log.attempt(Some(self.file))?;
        log.steps.push(Step::SyncOverwrite(self.file));
        Ok(())
    }

    fn sync_all(&mut self) -> io::Result<()> {
        let mut log = self.recorder.log();
        log.attempt(Some(self.file))?;
        log.steps.push(Step::SyncAll(self.file));
        Ok(())
    }

    fn file_len(&mut self) -> io::Result<u64> {
        Ok(self.recorder.log().files[self.file].len() as u64)
    }
}

#[derive(Default)]
struct Contents {
    /// What no crash can take back.
    durable: Vec<u8>,
    pending: Vec<(usize, Arc<[u8]>)>,
    /// Any kept change of names from this one on also keeps `pending`.
    staged: Option<usize>,
}

fn put(bytes: &mut Vec<u8>, offset: usize, data: &[u8]) {
    // A sector that never landed inside a longer file reads as zeros.
    bytes.resize(bytes.len().max(offset), 0);
    let (inside, beyond) = data.split_at(data.len().min(bytes.len() - offset));
    bytes[offset..offset + inside.len()].copy_from_slice(inside);
    bytes.extend_from_slice(beyond);
}

impl Contents {
    fn settle(&mut self) {
        for (offset, data) in std::mem::take(&mut self.pending) {
            put(&mut self.durable, offset, &data);
        }
        self.staged = None;
    }

    /// Lose and keep whole writes, halves of them and scattered sectors.
    const WAYS: usize = 10;

    fn torn(&self, way: usize) -> Vec<u8> {
        let mut bytes = self.durable.clone();
        let last = self.pending.len().saturating_sub(1);
        for (write, (offset, data)) in self.pending.iter().enumerate() {
            let half = data.len().div_ceil(SECTOR).div_ceil(2);
            for (sector, chunk) in data.chunks(SECTOR).enumerate() {
                let at = offset / SECTOR + sector;
                let kept = match way {
                    0 => true,
                    1 => false,
                    2 => write == last,
                    3 => write != last,
                    4 => at.is_multiple_of(2),
                    5 => !at.is_multiple_of(2),
                    6 => sector < half,
                    7 => sector >= half,
                    _ => mix(at + way * 1_000_003).is_multiple_of(way - 5),
                };
                if kept {
                    put(&mut bytes, offset + sector * SECTOR, chunk);
                }
            }
        }
        bytes
    }
}

fn mix(value: usize) -> usize {
    let mut x = (value as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 31;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    (x ^ x >> 29) as usize
}

#[derive(Default)]
struct Disk {
    files: Vec<Contents>,
    /// The file behind each name that the disk holds for certain.
    names: BTreeMap<String, usize>,
    /// Later changes of names, each of them atomic. A crash can lose them.
    changes: Vec<Vec<(String, Option<usize>)>>,
}

impl Disk {
    /// A disk that kept exactly these files.
    fn holding(files: &Files) -> Self {
        let durable = files.values().cloned();
        Self {
            files: durable
                .map(|durable| Contents {
                    durable,
                    ..Default::default()
                })
                .collect(),
            names: files.keys().cloned().zip(0..).collect(),
            changes: Vec::new(),
        }
    }

    /// The disk after these steps, and the last append that they acknowledge.
    fn after(steps: &[Step]) -> (Self, u64) {
        let (mut disk, mut acknowledged) = (Self::default(), 0);
        for step in steps {
            disk.apply(step);
            if let Step::Acknowledge(seq) = step {
                acknowledged = *seq;
            }
        }
        (disk, acknowledged)
    }

    fn apply(&mut self, step: &Step) {
        match step {
            Step::Create(name, file) => {
                let known = self.files.len().max(file + 1);
                self.files.resize_with(known, Contents::default);
                self.changes.push(vec![(name.clone(), Some(*file))]);
            }
            Step::Write(file, offset, data) => {
                self.files[*file].pending.push((*offset, data.clone()));
            }
            Step::Stage(files) => {
                for file in files {
                    self.files[*file].staged = Some(self.changes.len());
                }
            }
            Step::Rename(from, to) => {
                let file = self.shown(|_| true)[from];
                self.changes
                    .push(vec![(from.clone(), None), (to.clone(), Some(file))]);
            }
            Step::Remove(name) => self.changes.push(vec![(name.clone(), None)]),
            Step::SyncOverwrite(file) => {
                let file = &mut self.files[*file];
                let extent = file.durable.len();
                for (offset, data) in std::mem::take(&mut file.pending) {
                    if offset + data.len() <= extent {
                        put(&mut file.durable, offset, &data);
                    } else {
                        file.pending.push((offset, data));
                    }
                }
            }
            Step::SyncAll(_) | Step::SyncDirectory => {
                for file in self.files.iter_mut().filter(|file| file.staged.is_some()) {
                    file.settle();
                }
                if let Step::SyncAll(file) = step {
                    self.files[*file].settle();
                } else {
                    self.names = self.shown(|_| true);
                    self.changes.clear();
                }
            }
            Step::Refuse(Some(file)) => self.files[*file].pending.clear(),
            Step::Refuse(None) | Step::Acknowledge(_) => {}
        }
    }

    /// The names that show if the disk kept the chosen changes.
    fn shown(&self, kept: impl Fn(usize) -> bool) -> BTreeMap<String, usize> {
        let mut names = self.names.clone();
        for (index, change) in self.changes.iter().enumerate() {
            for (name, file) in change.iter().filter(|_| kept(index)) {
                match file {
                    Some(file) => names.insert(name.clone(), *file),
                    None => names.remove(name),
                };
            }
        }
        names
    }

    /// Disks that a crash can leave. An `ordered` one never keeps a change
    /// without the ones before it. More than `most` of them are thinned out.
    fn crashes(&self, ordered: bool, most: usize) -> Vec<Files> {
        let mut choices = Vec::new();
        for kept in 0..1_usize << self.changes.len() {
            if ordered && !(kept + 1).is_power_of_two() {
                continue;
            }
            let torn = self
                .shown(|index| kept >> index & 1 == 1)
                .into_iter()
                .map(|(name, file)| {
                    let contents = &self.files[file];
                    let whole = contents.pending.is_empty()
                        || contents.staged.is_some_and(|first| kept >> first != 0);
                    (name, file, if whole { 1 } else { Contents::WAYS })
                })
                .collect::<Vec<_>>();
            let count = torn.iter().map(|(_, _, ways)| ways).product::<usize>();
            choices.extend((0..count).map(|choice| (torn.clone(), choice)));
        }
        let every = choices.len();
        let picked: BTreeSet<_> = if every <= most {
            (0..every).collect()
        } else {
            let even = (0..most / 2).map(|n| n * (every - 1) / (most / 2 - 1));
            let scattered = (0..most / 2).map(|n| mix(n + every + self.files.len()) % every);
            even.chain(scattered).collect()
        };
        picked
            .into_iter()
            .map(|index| {
                let (torn, mut choice) = choices[index].clone();
                let files = torn.into_iter().map(|(name, file, ways)| {
                    let way = choice % ways;
                    choice /= ways;
                    (name, self.files[file].torn(way))
                });
                files.collect()
            })
            .collect()
    }
}

fn entry(seq: u64) -> Entry {
    let size = PAYLOADS.get(seq as usize - 1).copied().unwrap_or(16);
    Entry {
        seq,
        cell: "cell".into(),
        cell_epoch: 1,
        txid: seq,
        bytes: vec![seq as u8; size],
    }
}

fn request(seq: u64) -> AppendReq {
    AppendReq {
        leader: LEADER.into(),
        epoch: 7,
        truncate_to: seq.saturating_sub(2),
        entries: vec![entry(seq)],
    }
}

/// What a follower asks of its disk. Upkeep has its own steps, because it can
/// overlap the appends in its window: those after the one that made it due, and
/// before the next one that takes the upkeep lock or uses the blank file.
#[derive(Clone, Default)]
struct Recording {
    appends: Vec<Step>,
    upkeep: Vec<(std::ops::Range<usize>, Step)>,
}

impl Recording {
    /// One of the orders in which the disk can see all steps.
    fn merged(&self, seed: usize) -> Vec<Step> {
        let mut steps = Vec::new();
        let mut upkeep = self.upkeep.iter().peekable();
        for (at, step) in self.appends.iter().enumerate() {
            while let Some((_, job)) = upkeep.next_if(|(window, _)| {
                let picked = mix(seed + steps.len()).is_multiple_of(3);
                window.start <= at && (window.end <= at || picked)
            }) {
                steps.push(job.clone());
            }
            steps.push(step.clone());
        }
        steps.extend(upkeep.map(|(_, job)| job.clone()));
        steps
    }
}

async fn record_appends() -> anyhow::Result<Recording> {
    let recorder = Recorder::default();
    let store = recorder.store();
    let begin = FollowerState {
        fragment_epoch: 7,
        ..Default::default()
    };
    let taken = || std::mem::take(&mut recorder.log().steps);
    let file = || {
        let journals = store.journals.lock().unwrap();
        journals
            .get(LEADER)
            .map(|journal| journal.cursor.start.file)
    };
    store.persist(LEADER, begin)?;
    let mut recording = Recording::default();
    for seq in 1..=PAYLOADS.len() as u64 {
        let fits = store.journal_fits(LEADER, &request(seq).entries);
        let before = file();
        recording.appends.extend(taken());
        let begun = recording.appends.len();
        let reply = store.append(request(seq)).await;
        ensure!(append_confirms(7, seq, &reply), "append {seq}");
        if !fits || file() != before {
            for (window, _) in &mut recording.upkeep {
                window.end = window.end.min(begun);
            }
        }
        recording.appends.extend(taken());
        // Upkeep can start before the reply arrives.
        let due = recording.appends.len();
        recording.appends.push(Step::Acknowledge(seq));
        if seq % 5 == 3 {
            store.publish_end(LEADER)?;
        }
        // Drive the burst without letting wall time turn it into a pause.
        if !store.due_upkeep(0, &BTreeSet::new()).0.is_empty() {
            store.keep_up(LEADER);
        }
        let upkeep = taken().into_iter();
        recording
            .upkeep
            .extend(upkeep.map(|step| (due..usize::MAX, step)));
    }
    Ok(recording)
}

/// A cold follower with these files.
fn restarted(files: &Files) -> anyhow::Result<(Recorder, FollowerStore, TailReq)> {
    let recorder = Recorder::default();
    let store = recorder.store();
    let directory = store.dir(LEADER);
    recorder.create_dir_all(&directory)?;
    for (name, bytes) in files {
        recorder.log().create(&directory.join(name), bytes.clone());
    }
    recorder.log().steps.clear();
    let leader = LEADER.into();
    Ok((recorder, store, TailReq { leader }))
}

/// The range that a cold follower certifies from these files, if it does. It
/// must then take and keep the next append.
async fn recover(files: &Files) -> anyhow::Result<Option<TailResp>> {
    let (recorder, store, tail) = restarted(files)?;
    let found = store.tail(&tail).await.ok();
    let found = found.filter(|found| found.range.complete);
    if let Some(next) = found.as_ref().map(|found| found.range.end + 1) {
        if next > 1 {
            let reply = store.append(request(next)).await;
            ensure!(append_confirms(7, next, &reply), "stuck before {next}");
            drop(store);
            let end = recorder.store().tail(&tail).await?.range.end;
            ensure!(end == next, "forgot {next} after recovery");
        }
    }
    Ok(found)
}

/// What a cold follower does to its disk to certify these files and take two
/// more appends.
async fn record_recovery(files: &Files) -> anyhow::Result<Vec<Step>> {
    let (recorder, store, tail) = restarted(files)?;
    let end = store.tail(&tail).await?.range.end;
    recorder.log().steps.push(Step::Acknowledge(end));
    for seq in end + 1..=end + 2 {
        let reply = store.append(request(seq)).await;
        ensure!(append_confirms(7, seq, &reply), "append {seq}");
        recorder.log().steps.push(Step::Acknowledge(seq));
    }
    let steps = std::mem::take(&mut recorder.log().steps);
    Ok(steps)
}

/// Recover from crashes at every `every`th point of `steps`. Return how many of
/// the disks a follower certified.
async fn survive(
    mut disk: Disk,
    mut acknowledged: u64,
    steps: &[Step],
    (first, every): (usize, usize),
    most: usize,
) -> anyhow::Result<u32> {
    let mut certified = 0;
    let mut seen = BTreeSet::new();
    for (point, step) in steps.iter().enumerate() {
        disk.apply(step);
        if let Step::Acknowledge(seq) = step {
            acknowledged = *seq;
        }
        if point % every != first {
            continue;
        }
        // Between two appends, only upkeep can still have a change of names.
        let settled = matches!(step, Step::Acknowledge(_)) && disk.changes.is_empty();
        for ordered in [true, false] {
            for files in disk.crashes(ordered, most) {
                let mut digest = Sha256::new();
                for (name, bytes) in &files {
                    digest.update(name.as_bytes());
                    digest.update((bytes.len() as u64).to_le_bytes());
                    // Most blocks are blank. Their places are enough.
                    let blocks = bytes.chunks(BLOCK).enumerate();
                    for (place, block) in blocks.filter(|(_, block)| !unused(block)) {
                        digest.update((place as u64).to_le_bytes());
                        digest.update(block);
                    }
                }
                let digest: [u8; 32] = digest.finalize().into();
                if !seen.insert((acknowledged, settled || ordered, digest)) {
                    continue;
                }
                let context = || {
                    let kind = format!("{step:?}").chars().take(40).collect::<String>();
                    format!("at {point} ({kind}): {:?}", files.keys())
                };
                let recovered = recover(&files).await.with_context(context)?;
                let Some(TailResp { range, entries, .. }) = recovered else {
                    // A crash can hit every follower in the same append. If each
                    // of them refused then, nobody could recover the log.
                    ensure!(!settled && !ordered, "refused {}", context());
                    continue;
                };
                ensure!(range.end >= acknowledged, "lost {}", context());
                ensure!(range.base <= (acknowledged + 1).saturating_sub(2));
                let entries = entries.iter().map(|entry| (entry.seq, entry.bytes.clone()));
                let expected = (range.base + 1..=range.end).map(entry);
                let expected = expected.map(|entry| (entry.seq, entry.bytes));
                ensure!(entries.eq(expected), "changed {}", context());
                certified += 1;
            }
        }
    }
    Ok(certified)
}

async fn in_domain<T>(
    work: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(work).await?;
    domain.shutdown().await;
    result
}

fn is_fill(step: &Step) -> bool {
    matches!(step, Step::Write(_, 0, data) if !data.is_empty() && unused(data))
}

#[tokio::test]
async fn an_append_takes_one_sync_even_when_it_turns_to_the_other_file() -> anyhow::Result<()> {
    let Recording { appends, upkeep } = in_domain(record_appends()).await?;
    let mut inline = Vec::new();
    for steps in appends.split_inclusive(|step| matches!(step, Step::Acknowledge(_))) {
        // Both copies of the record and the end before it, then one sync.
        let [Step::Write(a, ..), Step::Write(b, ..), Step::Write(c, ..), Step::SyncOverwrite(d), Step::Acknowledge(_)] =
            steps
        else {
            let Some(Step::Acknowledge(seq)) = steps.last() else {
                continue;
            };
            inline.push(*seq);
            continue;
        };
        assert!([a, b, c].iter().all(|file| *file == d));
    }
    // Two appends go to a batch, and the next one starts a journal.
    assert_eq!(inline, [1, 2, 25, 26]);
    let created = |step: &Step| matches!(step, Step::Create(name, _) if NAMES.contains(&&**name));
    let full =
        |step: &Step| matches!(step, Step::Write(_, 0, data) if data.len() == SIZE && unused(data));
    assert_eq!(appends.iter().filter(|step| full(step)).count(), 2);
    assert_eq!(appends.iter().filter(|step| created(step)).count(), 2);
    // Upkeep makes the second file, and then reuses the first one in place.
    assert_eq!(upkeep.iter().filter(|(_, step)| full(step)).count(), 1);
    assert_eq!(upkeep.iter().filter(|(_, step)| is_fill(step)).count(), 2);
    assert_eq!(upkeep.iter().filter(|(_, step)| created(step)).count(), 1);
    Ok(())
}

#[tokio::test]
async fn retirement_and_refill_share_one_journal_read() -> anyhow::Result<()> {
    in_domain(async {
        for pause in [false, true] {
            let recorder = Recorder::default();
            let store = recorder.store();
            store.persist(
                LEADER,
                FollowerState {
                    fragment_epoch: 7,
                    ..Default::default()
                },
            )?;
            for seq in 1..=18 {
                assert!(store.append(request(seq)).await.ok);
                if pause && seq == 12 {
                    // Pause just after the turn, before a spare is due.
                    let mut journals = store.journals.lock().unwrap();
                    journals.get_mut(LEADER).unwrap().unpublished_ms = Some(0);
                    drop(journals);
                    store.keep_up(LEADER);
                    assert!(store.journals.lock().unwrap()[LEADER].retired.is_none());
                }
                if !store.due_upkeep(0, &BTreeSet::new()).0.is_empty() {
                    store.keep_up(LEADER);
                }
            }
            assert!(store.journals.lock().unwrap()[LEADER].spare);
            let log = recorder.log();
            assert_eq!(log.journal_reads, 1);
            let refill = log.steps.iter().filter(|step| is_fill(step)).nth(2);
            let Some(Step::Write(_, _, bytes)) = refill else {
                anyhow::bail!("missing refill");
            };
            assert_eq!(bytes.len() == SIZE, pause);
        }
        Ok(())
    })
    .await
}

/// Each shard crashes at its own points, and upkeep overlaps in another order.
async fn no_crash_loses_an_acknowledged_append(shard: usize) -> anyhow::Result<()> {
    in_domain(async {
        let steps = record_appends().await?.merged(shard * 1000);
        let certified = survive(Disk::default(), 0, &steps, (shard, 4), 10).await?;
        assert!(certified > 100, "{certified}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn no_crash_loses_an_acknowledged_append_0() -> anyhow::Result<()> {
    no_crash_loses_an_acknowledged_append(0).await
}

#[tokio::test]
async fn no_crash_loses_an_acknowledged_append_1() -> anyhow::Result<()> {
    no_crash_loses_an_acknowledged_append(1).await
}

#[tokio::test]
async fn no_crash_loses_an_acknowledged_append_2() -> anyhow::Result<()> {
    no_crash_loses_an_acknowledged_append(2).await
}

#[tokio::test]
async fn no_crash_loses_an_acknowledged_append_3() -> anyhow::Result<()> {
    no_crash_loses_an_acknowledged_append(3).await
}

/// Crash again while the follower recovers from a first crash, or in the next
/// two appends. What it certified before the second crash must also survive.
#[tokio::test]
async fn a_second_crash_loses_nothing_either() -> anyhow::Result<()> {
    in_domain(async {
        let steps = record_appends().await?.merged(5000);
        let mut disk = Disk::default();
        let mut acknowledged = 0;
        let mut certified = 0;
        for (point, step) in steps.iter().enumerate() {
            disk.apply(step);
            if let Step::Acknowledge(seq) = step {
                acknowledged = *seq;
            }
            if point % 37 != 36 {
                continue;
            }
            let crashes = disk.crashes(true, 20);
            let files = &crashes[mix(point) % crashes.len()];
            let again = record_recovery(files).await?;
            let held = Disk::holding(files);
            certified += survive(held, acknowledged, &again, (0, 1), 4)
                .await
                .with_context(|| format!("after a first crash at {point}"))?;
        }
        assert!(certified > 100, "{certified}");
        Ok(())
    })
    .await
}

/// Append up to `last`, while the disk refuses the change after `good` others,
/// counted from the append `from`. The leader repeats a refused append.
async fn append_beside_a_failure(
    (from, good): (u64, usize),
    last: u64,
    upkeep: bool,
) -> anyhow::Result<(Recorder, FollowerStore, u32)> {
    let recorder = Recorder::default();
    let store = recorder.store();
    let begin = FollowerState {
        fragment_epoch: 7,
        ..Default::default()
    };
    store.persist(LEADER, begin)?;
    let mut refused = 0;
    for seq in 1..=last {
        if seq == from {
            recorder.log().good = Some(good);
        }
        let mut reply = store.append(request(seq)).await;
        if !append_confirms(7, seq, &reply) {
            ensure!(recorder.log().good.is_none(), "refused {seq} for no reason");
            refused += 1;
            reply = store.append(request(seq)).await;
        }
        ensure!(
            append_confirms(7, seq, &reply),
            "stuck at {seq} after {good} good changes"
        );
        recorder.log().steps.push(Step::Acknowledge(seq));
        if !upkeep {
            continue;
        }
        if seq % 5 == 3 && store.publish_end(LEADER).is_err() {
            store.require_checkpoint(LEADER);
        }
        store.keep_up(LEADER);
    }
    Ok((recorder, store, refused))
}

/// Fail one change of the disk per run. A single failure can neither lose nor
/// block anything.
#[tokio::test]
async fn one_failed_disk_request_loses_and_blocks_nothing() -> anyhow::Result<()> {
    in_domain(async {
        let end = PAYLOADS.len() as u64;
        let mut refusals = 0;
        for good in (0..).step_by(5) {
            let (recorder, _, refused) = append_beside_a_failure((1, good), end, true).await?;
            refusals += refused;
            let found = recover(&recorder.shown()).await?;
            let found = found.context("refused after a failed request")?;
            ensure!(found.range.end == end, "lost after {good} good changes");
            let entries = found.entries.iter().map(|entry| entry.seq);
            ensure!(entries.eq(found.range.base + 1..=end));
            if recorder.log().good.is_some() {
                // This run had fewer changes than that.
                break;
            }
        }
        assert!(refusals > 10, "{refusals}");
        Ok(())
    })
    .await
}

/// A failed request can leave a file or a name that looks right but is not
/// durable. Crash after the next attempt, which must not rely on it. No upkeep
/// runs, so these appends start a journal, make its second file, reuse the
/// first one, and leave the journal for a batch.
#[tokio::test]
async fn a_crash_after_a_failed_disk_request_loses_nothing() -> anyhow::Result<()> {
    in_domain(async {
        let mut certified = 0;
        for from in [2, 12, 22, 25] {
            for good in 0.. {
                let run = append_beside_a_failure((from, good), from + 1, false);
                let steps = std::mem::take(&mut run.await?.0.log().steps);
                let failed = steps
                    .iter()
                    .position(|step| matches!(step, Step::Refuse(_)));
                let Some(failed) = failed else {
                    break;
                };
                let (disk, acknowledged) = Disk::after(&steps[..failed]);
                certified += survive(disk, acknowledged, &steps[failed..], (good % 5, 5), 4)
                    .await
                    .with_context(|| format!("append {from}, after {good} good changes"))?;
            }
        }
        assert!(certified > 100, "{certified}");
        Ok(())
    })
    .await
}

/// The reply to a seal promises that the log keeps its rows and takes no more.
/// The leader's successor repeats a seal that failed.
#[tokio::test]
async fn no_crash_undoes_a_seal() -> anyhow::Result<()> {
    in_domain(async {
        let seal = SealReq {
            leader: LEADER.into(),
            epoch: 7,
        };
        let mut certified = 0;
        // The rows are in the first file, then in both, then in both again.
        for (last, cold) in [4, 14, 24]
            .into_iter()
            .flat_map(|last| [(last, false), (last, true)])
        {
            for good in 0.. {
                let none = (u64::MAX, 0);
                let (recorder, store, _) = append_beside_a_failure(none, last, false).await?;
                // A cold seal folds the journal during recovery. Exercise
                // the same torn writes and retry at that boundary too.
                let store = if cold { recorder.store() } else { store };
                let begun = recorder.log().steps.len();
                recorder.log().good = Some(good);
                let mut reply = store.seal(&seal).await;
                if reply.is_err() {
                    reply = store.seal(&seal).await;
                }
                let context = || format!("{last} appends, cold={cold}, {good} good changes");
                let reply = reply.with_context(context)?;
                ensure!((reply.fragment_epoch, reply.end) == (7, last));
                let steps = std::mem::take(&mut recorder.log().steps);
                if cold && recorder.log().good.is_some() {
                    let stages = steps[begun..]
                        .iter()
                        .filter(|step| matches!(step, Step::Stage(_)));
                    ensure!(stages.count() == 1, "cold seal republished the checkpoint");
                }
                let (mut disk, _) = Disk::after(&steps[..begun]);
                for (point, step) in (begun + 1..).zip(&steps[begun..]) {
                    disk.apply(step);
                    let replied = point == steps.len();
                    if !replied && point % 5 != good % 5 {
                        continue;
                    }
                    for files in disk.crashes(true, 6) {
                        let (_, store, tail) = restarted(&files)?;
                        let found = store.tail(&tail).await?;
                        let entries = found.entries.iter().map(|entry| entry.seq);
                        let kept = found.range.complete && entries.eq(found.range.base + 1..=last);
                        ensure!(kept, "lost at {point}: {}", context());
                        let next = store.append(request(last + 1)).await;
                        let taken = append_confirms(7, last + 1, &next);
                        ensure!(!(replied && taken), "reopened: {}", context());
                        certified += 1;
                    }
                }
                if recorder.log().good.is_some() {
                    // This seal had fewer changes than that.
                    break;
                }
            }
        }
        assert!(certified > 100, "{certified}");
        Ok(())
    })
    .await
}

/// Each barrier is needed, and the model tells when one is missing.
#[tokio::test]
async fn crashes_reveal_every_missing_or_misplaced_barrier() -> anyhow::Result<()> {
    fn skip(step: &mut Step) {
        *step = Step::Stage(Vec::new());
    }

    fn skip_file_syncs(steps: &mut [Step]) {
        let syncs = steps.iter_mut();
        syncs
            .filter(|step| matches!(step, Step::SyncAll(_)))
            .for_each(skip);
    }
    in_domain(async {
        let mut recording = record_appends().await?;
        // As late as it can, so that nothing hides what an append relies on.
        for (window, _) in &mut recording.upkeep {
            window.start = window.end;
        }
        let place = |wanted: &dyn Fn(&Step) -> bool, after: usize| {
            let later = recording.upkeep.iter().enumerate().skip(after);
            let mut found = later.filter(|(_, (_, step))| wanted(step));
            found.next().map(|(index, _)| index).context("no such step")
        };
        let is_directory = |step: &Step| *step == Step::SyncDirectory;
        let second = place(&is_fill, 0)?;
        let named = place(&is_directory, second)?;
        let refill = place(&is_fill, second + 1)?;
        // A refill can span several disjoint writes before its one full sync.
        let sync = |step: &Step| matches!(step, Step::SyncAll(_));
        let second_sync = place(&sync, second + 1)?;
        let refill_sync = place(&sync, refill + 1)?;
        ensure!(second_sync == second + 1 && second_sync < named);
        ensure!((2..=MAX_REFILL_WRITES).contains(&(refill_sync - refill)));
        let retired = place(&is_directory, named + 1)?;
        ensure!(named < retired && retired < refill, "unexpected upkeep");
        let is_mark = |step: &Step| matches!(step, Step::Write(_, READY, _));
        let mark = place(&is_mark, second)?;
        ensure!(named < mark && mark < retired, "unexpected upkeep");

        type Break<'a> = &'a dyn Fn(&mut Recording);
        let breaks: [(&str, Break); 8] = [
            ("no sync before the reply", &|broken| {
                let syncs = broken.appends.iter_mut();
                syncs
                    .filter(|step| matches!(step, Step::SyncOverwrite(_)))
                    .for_each(skip);
            }),
            ("the first file not synced", &|broken| {
                skip_file_syncs(&mut broken.appends);
            }),
            ("a blank file not synced", &|broken| {
                skip(&mut broken.upkeep[second_sync].1);
                skip(&mut broken.upkeep[refill_sync].1);
            }),
            ("the name of the second file not synced", &|broken| {
                skip(&mut broken.upkeep[named].1);
            }),
            ("the mark of the second file not synced", &|broken| {
                // An end that upkeep publishes later would sync the mark too.
                let later = broken.upkeep[mark..retired].iter_mut();
                later
                    .map(|(_, step)| step)
                    .filter(|step| matches!(step, Step::SyncOverwrite(_)))
                    .for_each(skip);
            }),
            ("no mark of the second file", &|broken| {
                skip(&mut broken.upkeep[mark].1);
            }),
            ("blanked before the batch is durable", &|broken| {
                // Move the whole refill, including both record copies.
                broken.upkeep[retired..refill_sync].rotate_right(refill_sync - refill);
            }),
            // The next record has to carry the end of this one.
            ("a record's own end in its sync", &|broken| {
                let ends = broken.appends.iter().enumerate();
                let ends = ends.filter(
                    |(_, step)| matches!(step, Step::Write(_, _, end) if end.len() == PUBLICATION),
                );
                let ends = ends.map(|(index, _)| index).collect::<Vec<_>>();
                for pair in ends.windows(2) {
                    broken.appends[pair[0]] = broken.appends[pair[1]].clone();
                }
            }),
        ];
        let intact = recording.merged(0);
        for (what, change) in breaks {
            let mut broken = recording.clone();
            change(&mut broken);
            let steps = broken.merged(0);
            // Other tests crash in the part that this one does not change.
            let pairs = steps.iter().zip(&intact);
            let same = pairs
                .take_while(|(broken, intact)| broken == intact)
                .count();
            let (disk, acknowledged) = Disk::after(&steps[..same]);
            let error = survive(disk, acknowledged, &steps[same..], (0, 1), 6);
            let error = error.await.err();
            let error = error.with_context(|| format!("missed: {what}"))?;
            eprintln!("{what}: {error:#}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn idle_probe_keeps_the_next_append_on_the_open_journal() -> anyhow::Result<()> {
    in_domain(async {
        let (recorder, store, _) = append_beside_a_failure((u64::MAX, 0), 3, false).await?;
        let mut probe = request(1);
        probe.entries.clear();
        let before = recorder.log().steps.len();
        ensure!(store.append(probe).await.ok);
        ensure!(append_confirms(7, 4, &store.append(request(4)).await));

        let steps = std::mem::take(&mut recorder.log().steps);
        let changes = &steps[before..];
        ensure!(
            changes
                .iter()
                .filter(|s| matches!(s, Step::SyncOverwrite(_)))
                .count()
                == 2
        );
        ensure!(changes
            .iter()
            .all(|s| matches!(s, Step::SyncOverwrite(_) | Step::Write(..))));
        let (disk, _) = Disk::after(&steps);
        for files in disk.crashes(true, 6) {
            let (_, store, tail) = restarted(&files)?;
            let found = store.tail(&tail).await?;
            ensure!(found.range.complete && found.range.end == 4);
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_idle_probe_cannot_credit_a_cached_end() -> anyhow::Result<()> {
    in_domain(async {
        for good in [0, 1] {
            let (recorder, store, _) = append_beside_a_failure((u64::MAX, 0), 3, false).await?;
            let mut probe = request(1);
            probe.entries.clear();
            recorder.log().good = Some(good);
            ensure!(store.append(probe).await.epoch.is_none());
            ensure!(append_confirms(7, 4, &store.append(request(4)).await));
            let (disk, _) = Disk::after(&recorder.log().steps);
            for files in disk.crashes(true, 6) {
                let (_, store, tail) = restarted(&files)?;
                let found = store.tail(&tail).await?;
                ensure!(found.range.complete && found.range.end == 4);
            }
        }
        Ok(())
    })
    .await
}
