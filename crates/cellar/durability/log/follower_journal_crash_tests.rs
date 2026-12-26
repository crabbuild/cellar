// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Recover a follower from the disks that a crash can leave behind a journal.
//!
//! The model keeps no more than the completed syncs promise. Any subset of the
//! sectors written since then can survive, and so can any later change of names.
use super::*;
use crate::node_log::{append_confirms, AppendReq, SealReq, TailReq, TailResp};
use cellar_ltx::{HostDirEntry, HostDirIterator, HostFileIo, HostMetadata};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

const ROOT: &str = "/data";
const LEADER: &str = "leader/11111111111111111111111111111111/generation";
const SECTOR: usize = 512;
/// Small and large appends that fill the journal twice, after a first batch.
const PAYLOADS: [usize; 14] = [
    16, 250_000, 600, 250_000, 250_000, 200_000, // the next one rolls over
    250_000, 16, 250_000, 250_000, 250_000, 16, // and so does this one
    250_000, 16,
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
}

/// The follower's files, and what it asked of its disk. They stay in memory,
/// since recovering from every crash would otherwise write gigabytes.
#[derive(Default)]
struct Log {
    steps: Vec<Step>,
    files: Vec<Vec<u8>>,
    names: BTreeMap<PathBuf, usize>,
    directories: BTreeSet<PathBuf>,
}

impl Log {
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
        let file = log.create(path, bytes.to_vec());
        log.steps.push(Step::Write(file, 0, bytes.into()));
        Ok(())
    }

    fn sync_all(&self, path: &Path) -> io::Result<()> {
        let mut log = self.log();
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
        let files = paths.iter().map(|path| log.file(path));
        let staged = Step::Stage(files.collect::<io::Result<_>>()?);
        log.steps.push(staged);
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut log = self.log();
        let file = log.file(from)?;
        log.names.remove(from);
        log.names.insert(to.to_owned(), file);
        log.steps.push(Step::Rename(name(from), name(to)));
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let mut log = self.log();
        log.file(path)?;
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
        let write = Step::Write(self.file, offset as usize, bytes.into());
        log.steps.push(write);
        put(&mut log.files[self.file], offset as usize, bytes);
        Ok(())
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let log = self.recorder.log();
        let bytes = log.files[self.file].get(offset as usize..offset as usize + len);
        bytes
            .map(<[u8]>::to_vec)
            .ok_or_else(|| io::ErrorKind::UnexpectedEof.into())
    }

    fn sync_overwrite(&mut self) -> io::Result<()> {
        let mut log = self.recorder.log();
        log.steps.push(Step::SyncOverwrite(self.file));
        Ok(())
    }

    fn sync_all(&mut self) -> io::Result<()> {
        let mut log = self.recorder.log();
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
    bytes.resize(bytes.len().max(offset + data.len()), 0);
    bytes[offset..offset + data.len()].copy_from_slice(data);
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

    fn apply(&mut self, step: &Step) {
        match step {
            Step::Create(name, file) => {
                assert_eq!(*file, self.files.len());
                self.files.push(Contents::default());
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
            Step::Acknowledge(_) => {}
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

async fn record_appends() -> anyhow::Result<Vec<Step>> {
    let recorder = Recorder::default();
    let store = recorder.store();
    let begin = FollowerState {
        fragment_epoch: 7,
        ..Default::default()
    };
    store.persist(LEADER, begin)?;
    for seq in 1..=PAYLOADS.len() as u64 {
        let reply = store.append(request(seq)).await;
        ensure!(append_confirms(7, seq, &reply), "append {seq}");
        recorder.log().steps.push(Step::Acknowledge(seq));
    }
    let steps = std::mem::take(&mut recorder.log().steps);
    Ok(steps)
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
        let settled = matches!(step, Step::Acknowledge(_));
        for ordered in [true, false] {
            for files in disk.crashes(ordered, most) {
                let mut digest = Sha256::new();
                for (name, bytes) in &files {
                    digest.update(name.as_bytes());
                    digest.update((bytes.len() as u64).to_le_bytes());
                    digest.update(bytes);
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
    matches!(step, Step::Write(_, _, data) if data.len() >= LIMIT)
}

#[tokio::test]
async fn appends_share_two_data_syncs_and_rollover_reuses_both_files() -> anyhow::Result<()> {
    let steps = in_domain(record_appends()).await?;
    let count = |wanted: fn(&Step) -> bool| steps.iter().filter(|step| wanted(step)).count();
    // One journal is created, and two rollovers refill its files in place.
    assert_eq!(count(is_fill), 6);
    let created = |step: &&Step| matches!(step, Step::Create(name, _) if NAMES.contains(&&**name));
    assert_eq!(steps.iter().filter(created).count(), 2);
    // The first append is a batch. Each later one takes both mirrors.
    let overwrites = count(|step| matches!(step, Step::SyncOverwrite(_)));
    assert_eq!(overwrites, 2 * (PAYLOADS.len() - 1));
    Ok(())
}

async fn no_crash_loses_an_acknowledged_append(shard: usize) -> anyhow::Result<()> {
    in_domain(async {
        let steps = record_appends().await?;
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
        let steps = record_appends().await?;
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

/// The reply to a seal promises that the log keeps its rows and takes no more.
#[tokio::test]
async fn no_crash_undoes_a_seal() -> anyhow::Result<()> {
    in_domain(async {
        let seal = SealReq {
            leader: LEADER.into(),
            epoch: 7,
        };
        let mut certified = 0;
        // Before the first rollover, and after the second one.
        for last in [4, 14] {
            let recorder = Recorder::default();
            let store = recorder.store();
            let begin = FollowerState {
                fragment_epoch: 7,
                ..Default::default()
            };
            store.persist(LEADER, begin)?;
            for seq in 1..=last {
                let reply = store.append(request(seq)).await;
                ensure!(append_confirms(7, seq, &reply), "append {seq}");
            }
            let begun = recorder.log().steps.len();
            let reply = store.seal(&seal).await?;
            ensure!((reply.fragment_epoch, reply.end) == (7, last));
            let steps = std::mem::take(&mut recorder.log().steps);
            let mut disk = Disk::default();
            for (point, step) in (1..).zip(&steps) {
                disk.apply(step);
                if point <= begun {
                    continue;
                }
                for files in disk.crashes(true, 40) {
                    let (_, store, tail) = restarted(&files)?;
                    let found = store.tail(&tail).await?;
                    let entries = found.entries.iter().map(|entry| entry.seq);
                    let kept = found.range.complete && entries.eq(found.range.base + 1..=last);
                    ensure!(kept, "lost at {point}: {step:?}");
                    let next = store.append(request(last + 1)).await;
                    let taken = append_confirms(7, last + 1, &next);
                    ensure!(point < steps.len() || !taken, "reopened after {last}");
                    certified += 1;
                }
            }
        }
        assert!(certified > 20, "{certified}");
        Ok(())
    })
    .await
}

/// Each barrier is needed, and the model tells when one is missing.
#[tokio::test]
async fn crashes_reveal_every_missing_or_misplaced_barrier() -> anyhow::Result<()> {
    in_domain(async {
        let steps = record_appends().await?;
        let without = |unwanted: &dyn Fn(usize, &Step) -> bool| {
            let kept = steps.iter().enumerate();
            let kept = kept.filter(|(index, step)| !unwanted(*index, step));
            kept.map(|(_, step)| step.clone()).collect::<Vec<_>>()
        };
        let overwrite = |step: &Step| matches!(step, Step::SyncOverwrite(_));
        // A's barrier comes right before the end that B publishes.
        let first = |index: usize, step: &Step| {
            overwrite(step) && matches!(steps[index + 1], Step::Write(..))
        };
        let second = |index: usize, step: &Step| {
            overwrite(step) && matches!(steps[index + 1], Step::Acknowledge(_))
        };
        // Both refills are synced right before the journal becomes active.
        let refill = |_: usize, step: &Step| matches!(step, Step::SyncAll(_));
        // Reuse the old files before their checkpoint is durable.
        let mut early = steps.clone();
        let end = early.iter().rposition(is_fill).unwrap() + 1;
        let start = early[..end]
            .iter()
            .rposition(|step| !is_fill(step))
            .unwrap()
            + 1;
        let checkpoint = early[..start]
            .iter()
            .rposition(|step| *step == Step::SyncDirectory)
            .unwrap();
        early[checkpoint..end].rotate_right(end - start);
        for (broken, steps) in [
            ("no first barrier", without(&first)),
            ("no second barrier", without(&second)),
            ("refill not synced", without(&refill)),
            ("refilled before the checkpoint", early),
        ] {
            let error = survive(Disk::default(), 0, &steps, (0, 1), 6).await.err();
            let error = error.with_context(|| format!("missed: {broken}"))?;
            eprintln!("{broken}: {error:#}");
        }
        Ok(())
    })
    .await
}
