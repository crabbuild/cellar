// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Recover a follower from every directory that a crash may leave behind.
//!
//! The model disk keeps no more than the syncs promise. Contents can be lost or
//! torn until they are synced, or staged before a change that the disk kept.
use super::*;
use cellar_ltx::{DirectFileSystem, FileSystem, HostDirEntry, HostFile, HostMetadata};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io;
use std::sync::atomic::AtomicBool;

const LEADER: &str = "leader/11111111111111111111111111111111/generation";
const APPENDS: u64 = 4;

/// The files of the leader's directory, by name.
type Files = BTreeMap<String, Vec<u8>>;

#[derive(Clone, Debug, PartialEq)]
enum Step {
    Write(String, Vec<u8>),
    Stage(Vec<String>),
    Rename(String, String),
    Remove(String),
    /// `None` for the leader's directory or one above it.
    Sync(Option<String>),
    Acknowledge(u64),
}

/// Record what the follower asks of its disk. The model decides what it kept.
#[derive(Default)]
struct Recorder(Mutex<Vec<Step>>, Arc<AtomicBool>);

struct AppendFile(HostFile, Arc<AtomicBool>);

impl cellar_ltx::HostFileIo for AppendFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes)
    }

    fn read_exact_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.0.read_exact_at(offset, len)
    }

    fn write_all_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all_at(offset, bytes)
    }

    fn file_len(&mut self) -> io::Result<u64> {
        self.0.file_len()
    }

    fn sync_all(&mut self) -> io::Result<()> {
        if self.1.load(Ordering::Acquire) {
            return Err(io::Error::other("injected WAL sync failure"));
        }
        self.0.sync_all()
    }
}

impl Recorder {
    fn record(&self, step: Step) {
        self.0.lock().unwrap().push(step);
    }
}

fn name(path: &Path) -> String {
    path.file_name().unwrap().to_str().unwrap().to_owned()
}

impl FileSystem for Recorder {
    fn create_read_write(&self, path: &Path) -> io::Result<HostFile> {
        DirectFileSystem.create_read_write(path)
    }

    fn open_read_write(&self, path: &Path) -> io::Result<HostFile> {
        Ok(HostFile::from_io(AppendFile(
            DirectFileSystem.open_read_write(path)?,
            self.1.clone(),
        )))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        DirectFileSystem.read(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<HostDirEntry>> {
        DirectFileSystem.read_dir(path)
    }

    fn read_dir_iter(&self, path: &Path) -> io::Result<cellar_ltx::HostDirIterator> {
        DirectFileSystem.read_dir_iter(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<HostMetadata> {
        DirectFileSystem.metadata(path)
    }

    fn create(&self, _path: &Path) -> io::Result<HostFile> {
        Err(io::Error::other("the model only knows whole files"))
    }

    fn open(&self, path: &Path) -> io::Result<HostFile> {
        DirectFileSystem.open(path)
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.record(Step::Write(name(path), bytes.to_vec()));
        DirectFileSystem.write(path, bytes)
    }

    fn sync_all(&self, path: &Path) -> io::Result<()> {
        if path.extension().is_some_and(|ext| ext == "wal") && self.1.load(Ordering::Acquire) {
            return Err(io::Error::other("injected WAL recovery sync failure"));
        }
        let is_dir = DirectFileSystem.metadata(path)?.is_dir;
        self.record(Step::Sync((!is_dir).then(|| name(path))));
        Ok(())
    }

    fn sync_staged(&self, paths: &[&Path]) -> io::Result<()> {
        self.record(Step::Stage(paths.iter().map(|path| name(path)).collect()));
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.record(Step::Rename(name(from), name(to)));
        DirectFileSystem.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.record(Step::Remove(name(path)));
        DirectFileSystem.remove_file(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.remove_dir_all(path)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        DirectFileSystem.create_dir_all(path)
    }
}

#[derive(Default)]
struct Disk {
    /// Each content that a file ever had, and what the disk owes it.
    contents: Vec<(Vec<u8>, Kept)>,
    /// The content behind each name that the disk holds for certain.
    names: BTreeMap<String, usize>,
    /// Later changes of names, each of them atomic. A crash can lose them.
    changes: Vec<Vec<(String, Option<usize>)>>,
}

#[derive(Clone, Copy)]
enum Kept {
    No,
    /// If the disk keeps any change from this one on.
    WithChange(usize),
    Yes,
}

impl Disk {
    fn after(steps: &[Step]) -> Self {
        let mut disk = Self::default();
        for step in steps {
            match step {
                Step::Write(name, bytes) => {
                    disk.changes
                        .push(vec![(name.clone(), Some(disk.contents.len()))]);
                    disk.contents.push((bytes.clone(), Kept::No));
                }
                Step::Stage(names) => {
                    for name in names {
                        let content = disk.content(name);
                        disk.contents[content].1 = Kept::WithChange(disk.changes.len());
                    }
                }
                Step::Rename(from, to) => {
                    let content = disk.content(from);
                    disk.changes
                        .push(vec![(from.clone(), None), (to.clone(), Some(content))]);
                }
                Step::Remove(name) => disk.changes.push(vec![(name.clone(), None)]),
                Step::Sync(file) => {
                    for (_, kept) in &mut disk.contents {
                        if matches!(kept, Kept::WithChange(_)) {
                            *kept = Kept::Yes;
                        }
                    }
                    if let Some(name) = file {
                        let content = disk.content(name);
                        disk.contents[content].1 = Kept::Yes;
                    } else {
                        disk.names = disk.shown(|_| true);
                        disk.changes.clear();
                    }
                }
                Step::Acknowledge(_) => {}
            }
        }
        disk
    }

    /// The names that show if the disk kept the chosen changes.
    fn shown(&self, kept: impl Fn(usize) -> bool) -> BTreeMap<String, usize> {
        let mut names = self.names.clone();
        for (index, change) in self.changes.iter().enumerate() {
            for (name, content) in change.iter().filter(|_| kept(index)) {
                match content {
                    Some(content) => names.insert(name.clone(), *content),
                    None => names.remove(name),
                };
            }
        }
        names
    }

    fn content(&self, name: &str) -> usize {
        self.shown(|_| true)[name]
    }

    /// Every directory that a crash can leave. An `ordered` disk never keeps a
    /// change without the ones before it.
    fn crashes(&self, ordered: bool) -> BTreeSet<Files> {
        let mut crashes = BTreeSet::new();
        for kept in 0..1_usize << self.changes.len() {
            if ordered && !(kept + 1).is_power_of_two() {
                continue;
            }
            let mut variants = vec![Files::new()];
            for (name, content) in self.shown(|index| kept >> index & 1 == 1) {
                let (bytes, promise) = &self.contents[content];
                let is_whole = match promise {
                    Kept::Yes => true,
                    Kept::WithChange(first) => kept >> first != 0,
                    Kept::No => false,
                };
                let lengths = [bytes.len(), bytes.len() / 2, 0];
                let lengths = &lengths[..if is_whole { 1 } else { 3 }];
                variants = variants
                    .iter()
                    .flat_map(|files| {
                        lengths.iter().map(|length| {
                            let mut files = files.clone();
                            files.insert(name.clone(), bytes[..*length].to_vec());
                            files
                        })
                    })
                    .collect();
            }
            crashes.extend(variants);
        }
        crashes
    }
}

fn entry(seq: u64) -> Entry {
    Entry {
        seq,
        cell: "cell".into(),
        cell_epoch: 1,
        txid: seq,
        bytes: vec![seq as u8; 16],
    }
}

/// Append one entry at a time. From the third on, the leader also lets go of
/// the entry before the last one.
async fn record_appends(root: &Path) -> anyhow::Result<Vec<Step>> {
    let recorder = Arc::new(Recorder::default());
    let mut store = FollowerStore::new(root, None, "witness");
    store.filesystem = recorder.clone();
    let state = FollowerState {
        fragment_epoch: 7,
        base: 0,
        end: 0,
        sealed_to: 0,
    };
    store.persist(LEADER, state)?;
    for seq in 1..=APPENDS {
        let request = AppendReq {
            leader: LEADER.into(),
            epoch: 7,
            truncate_to: seq.saturating_sub(2),
            entries: vec![entry(seq)],
        };
        anyhow::ensure!(append_confirms(7, seq, &store.append(request).await));
        recorder.record(Step::Acknowledge(seq));
    }
    let steps = recorder.0.lock().unwrap().clone();
    Ok(steps)
}

/// The range that a cold follower certifies from these files, if it does.
async fn recover(files: &Files) -> anyhow::Result<Option<TailResp>> {
    let root = tempfile::tempdir()?;
    let store = FollowerStore::new(root.path(), None, "witness");
    let directory = store.dir(LEADER);
    DirectFileSystem.create_dir_all(&directory)?;
    for (name, bytes) in files {
        DirectFileSystem.write(&directory.join(name), bytes)?;
    }
    let request = TailReq {
        leader: LEADER.into(),
    };
    let tail = store.tail(&request).await;
    Ok(tail.ok().filter(|tail| tail.range.complete))
}

async fn in_domain<T>(work: impl Future<Output = anyhow::Result<T>>) -> anyhow::Result<T> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(work).await?;
    domain.shutdown().await;
    result
}

/// Recover from every crash during `steps`, and count how often a follower
/// certified its files and refused them.
async fn recover_from_crashes(steps: &[Step]) -> anyhow::Result<(u32, u32)> {
    let (mut certified, mut refused) = (0, 0);
    for length in 0..=steps.len() {
        let done = &steps[..length];
        let acknowledged = done
            .iter()
            .filter(|step| matches!(step, Step::Acknowledge(_)))
            .count() as u64;
        let is_settled = matches!(done.last(), Some(Step::Acknowledge(_)));
        let disk = Disk::after(done);
        for ordered in [true, false] {
            for files in disk.crashes(ordered) {
                let context = || format!("after {:?}: {:?}", done.last(), files.keys());
                let Some(tail) = recover(&files).await? else {
                    // A crash can hit every follower in the same append. If each of
                    // them refused then, nobody could recover the log.
                    let is_excused = !is_settled && !ordered;
                    anyhow::ensure!(is_excused, "refused {}", context());
                    refused += 1;
                    continue;
                };
                let range = tail.range;
                anyhow::ensure!(range.end >= acknowledged, "lost {}", context());
                anyhow::ensure!(range.base <= (acknowledged + 1).saturating_sub(2));
                let entries = tail
                    .entries
                    .iter()
                    .map(|entry| (entry.seq, entry.bytes.clone()));
                let expected = (range.base + 1..=range.end)
                    .map(entry)
                    .map(|entry| (entry.seq, entry.bytes));
                anyhow::ensure!(entries.eq(expected), "changed {}", context());
                certified += 1;
            }
        }
    }
    Ok((certified, refused))
}

#[tokio::test]
async fn no_crash_loses_an_acknowledged_entry() -> anyhow::Result<()> {
    in_domain(async {
        let root = tempfile::tempdir()?;
        let steps = record_appends(root.path()).await?;
        let (certified, refused) = recover_from_crashes(&steps).await?;
        // The model must reach both answers, or it proves nothing.
        assert!(certified > 50 && refused > 0, "{certified} and {refused}");
        Ok(())
    })
    .await
}

/// Each part of an append's durability is needed, and the model tells when one is missing.
#[tokio::test]
async fn crashes_reveal_every_missing_or_misplaced_sync() -> anyhow::Result<()> {
    in_domain(async {
        let root = tempfile::tempdir()?;
        let steps = record_appends(root.path()).await?;
        let unstaged = |suffix: &str| {
            let mut steps = steps.clone();
            for step in &mut steps {
                if let Step::Stage(names) = step {
                    names.retain(|name| !name.ends_with(suffix));
                }
            }
            steps
        };
        let mut without_directory = steps.clone();
        without_directory.retain(|step| *step != Step::Sync(None));
        let named_before_its_sync = |file: &str| {
            let mut moved = Vec::<Step>::new();
            for step in &steps {
                let stage = moved
                    .iter()
                    .rposition(|step| matches!(step, Step::Stage(_)));
                match (step, stage) {
                    (Step::Rename(from, to), Some(stage)) if from == file => {
                        if let Step::Stage(names) = &mut moved[stage] {
                            let named = names.iter_mut().filter(|name| *name == from);
                            named.for_each(|name| name.clone_from(to));
                        }
                        moved.insert(stage, step.clone());
                    }
                    _ => moved.push(step.clone()),
                }
            }
            moved
        };
        let mut state_first = steps.clone();
        for pair in 1..state_first.len() {
            if matches!(
                state_first[pair - 1..=pair],
                [Step::Rename(..), Step::Rename(..)]
            ) {
                state_first.swap(pair - 1, pair);
            }
        }
        for (broken, steps, expected) in [
            ("batch not synced", unstaged(STAGED_BATCH), "refused"),
            ("state not synced", unstaged("state.json.tmp"), "refused"),
            ("directory not synced", without_directory, "lost"),
            (
                "batch named before its sync",
                named_before_its_sync(STAGED_BATCH),
                "refused",
            ),
            (
                "state named before its sync",
                named_before_its_sync("state.json.tmp"),
                "refused",
            ),
            ("state named before its batch", state_first, "refused"),
        ] {
            let error = recover_from_crashes(&steps).await.unwrap_err();
            assert!(error.to_string().starts_with(expected), "{broken}: {error}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_append_waits_for_one_staged_and_one_directory_sync() -> anyhow::Result<()> {
    in_domain(async {
        let root = tempfile::tempdir()?;
        let steps = record_appends(root.path()).await?;
        let last = steps
            .rsplitn(3, |step| matches!(step, Step::Acknowledge(_)))
            .nth(1)
            .unwrap();
        let syncs = last
            .iter()
            .filter(|step| matches!(step, Step::Stage(_) | Step::Sync(_)))
            .cloned()
            .collect::<Vec<_>>();
        let staged = vec![STAGED_BATCH.into(), "state.json.tmp".into()];
        assert_eq!(syncs, [Step::Stage(staged), Step::Sync(None)]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn wal_sync_failure_cannot_be_recredited_from_cached_bytes() -> anyhow::Result<()> {
    in_domain(async {
        let root = tempfile::tempdir()?;
        let recorder = Arc::new(Recorder::default());
        let mut store = FollowerStore::new(root.path(), None, "witness").with_fleet_storage(None);
        store.filesystem = recorder.clone();
        store.persist(
            LEADER,
            FollowerState {
                fragment_epoch: 7,
                ..Default::default()
            },
        )?;
        let request = |seq| AppendReq {
            leader: LEADER.into(),
            epoch: 7,
            truncate_to: 0,
            entries: vec![entry(seq)],
        };
        assert!(append_confirms(7, 1, &store.append(request(1)).await));
        {
            let mut steps = recorder.0.lock().unwrap();
            assert!(steps.windows(3).any(|steps| matches!(steps,
                [Step::Stage(files), Step::Rename(tmp, wal), Step::Rename(_, state)]
                if files.as_slice() == [STAGED_BATCH, "state.json.tmp"]
                    && tmp == STAGED_BATCH && wal == "1.wal" && state == "state.json"
            )));
            steps.clear();
        }
        assert!(append_confirms(7, 2, &store.append(request(2)).await));
        assert!(
            recorder.0.lock().unwrap().is_empty(),
            "steady append touched namespace or checkpoint"
        );
        recorder.1.store(true, Ordering::Release);
        for _ in 0..2 {
            let refused = store.append(request(3)).await;
            assert!(!refused.ok && refused.epoch.is_none());
        }
        recorder.1.store(false, Ordering::Release);
        assert!(append_confirms(7, 3, &store.append(request(3)).await));
        Ok(())
    })
    .await
}
