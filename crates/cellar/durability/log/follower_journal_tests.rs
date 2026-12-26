// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::node_log::{AppendReq, SealReq, TailReq};
use cellar_ltx::{DirectFileSystem, HostFileIo};
use std::{io, sync::Arc};

const LEADER: &str = "leader/11111111111111111111111111111111/generation";

fn state(end: u64) -> FollowerState {
    FollowerState {
        fragment_epoch: 7,
        end,
        ..Default::default()
    }
}

fn request(seq: u64, size: usize) -> AppendReq {
    AppendReq {
        leader: LEADER.into(),
        epoch: 7,
        truncate_to: 0,
        entries: vec![Entry {
            seq,
            cell: "test".into(),
            cell_epoch: 2,
            txid: seq,
            bytes: vec![seq as u8; size],
        }],
    }
}

fn test_domain(root: &Path) -> anyhow::Result<crate::asyncrt::ExecutionDomain> {
    let fs = Arc::new(cellar_ltx::host::RootedFileSystem::new(Arc::new(
        DirectFileSystem,
    )));
    fs.acquire_root(root)?;
    Ok(crate::asyncrt::ExecutionDomain::with_filesystem(
        tokio::runtime::Handle::current(),
        fs,
        None,
    ))
}

fn tail() -> TailReq {
    TailReq {
        leader: LEADER.into(),
    }
}

// Keep the original two-buffer framing as an independent fixture for
// recovery tests and a byte-for-byte reference for the journal writer.
impl Cursor {
    fn record(&self, body: &[u8]) -> (Vec<u8>, [u8; TAG]) {
        let tag = self.tag(body);
        let mut bytes = Vec::with_capacity(HEADER + body.len() + TRAILER);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(body.len() as u32).to_le_bytes());
        bytes.extend_from_slice(body);
        bytes.extend_from_slice(&tag);
        bytes.push(COMPLETE);
        (bytes, tag)
    }
}

#[test]
fn marker_match_requires_the_exact_journal_checkpoint() -> anyhow::Result<()> {
    let mut cursor = Cursor::new(LEADER, "node", state(1))?;
    let marker = follower_state::encode_checkpoint(LEADER, "node", state(1), true)?;
    cursor.advance(BLOCK, [1; TAG], 2);
    assert!(cursor.matches_marker(&marker, LEADER, "node")?);
    let mut spaced = marker.clone();
    spaced.push(b' ');
    assert!(cursor.matches_marker(&spaced, LEADER, "node")?);
    for (checkpoint, journal) in [(state(2), true), (state(1), false)] {
        let changed = follower_state::encode_checkpoint(LEADER, "node", checkpoint, journal)?;
        assert!(!cursor.matches_marker(&changed, LEADER, "node")?);
    }
    let other = follower_state::encode_checkpoint(LEADER, "other", state(1), true)?;
    assert!(cursor.matches_marker(&other, LEADER, "node").is_err());
    let mut corrupt = marker;
    // Still valid JSON of the same length, with a damaged checksum.
    let last_digit = corrupt.len() - 3;
    corrupt[last_digit] = if corrupt[last_digit] == b'0' {
        b'1'
    } else {
        b'0'
    };
    assert!(cursor.matches_marker(&corrupt, LEADER, "node").is_err());
    Ok(())
}

#[test]
fn direct_encoding_matches_standalone_batches_across_blocks() -> anyhow::Result<()> {
    let mut cursor = Cursor::new(LEADER, "node", state(1))?;
    for (start, sizes) in [
        (2, &[0][..]),
        (3, &[1, BLOCK, BLOCK + 1][..]),
        (6, &[64 * 1024][..]),
    ] {
        let entries: Vec<_> = sizes
            .iter()
            .enumerate()
            .flat_map(|(i, &size)| request(start + i as u64, size).entries)
            .collect();
        let end = entries.last().unwrap().seq;
        let body = encode_committed_batch(state(end), &entries);
        let cost =
            HEADER + COMMITTED_BATCH_OVERHEAD + committed_entry_bytes(&entries).unwrap() + TRAILER;
        let (record, tag) = cursor.encode_record(state(end), &entries, cost);
        assert_eq!(record.len(), cost);
        let expected = cursor.record(&body);
        assert_eq!(record, expected.0);
        assert_eq!(tag, expected.1);
        assert_eq!(cursor.verified(&record), Some(body.as_slice()));
        cursor.advance(cost, tag, end);
    }
    Ok(())
}

#[test]
fn interrupted_mirrors_preserve_the_previous_commit() -> anyhow::Result<()> {
    let begin = Cursor::new(LEADER, "node", state(1))?;
    let mut next = begin.clone();
    let body = encode_committed_batch(state(2), &request(2, 16).entries);
    let (first, _) = next.record(&body);
    next.advance(first.len(), next.tag(&body), 2);
    let (second, _) = next.record(&encode_committed_batch(state(3), &request(3, 16).entries));
    let mut image = vec![UNUSED; LIMIT];
    image[..first.len()].copy_from_slice(&first);
    let mut right = vec![UNUSED; SIZES[1]];
    right[..LIMIT].copy_from_slice(&image);
    right[LIMIT..LIMIT + PUBLICATION].copy_from_slice(&next.publication());
    for n in [
        0,
        1,
        4,
        6,
        8,
        second.len() / 2,
        second.len() - 1,
        second.len(),
    ] {
        image[next.offset..next.offset + n].copy_from_slice(&second[..n]);
        right[next.offset..next.offset + n].copy_from_slice(&second[..n]);
        let (saved, entries) = begin.clone().recover([&image, &right], None)?;
        assert_eq!(saved.end, if n == second.len() { 3 } else { 2 });
        assert_eq!(entries[0].bytes, vec![2; 16]);
    }
    image[HEADER + 2] ^= 1;
    assert_eq!(begin.clone().recover([&image, &right], None)?.0.end, 3);
    right[HEADER + 2] ^= 1;
    assert!(begin.clone().recover([&image, &right], None).is_err());
    image[..BLOCK].fill(UNUSED);
    right[..BLOCK].fill(UNUSED);
    assert!(begin.recover([&image, &right], None).is_err());
    Ok(())
}

#[test]
fn wrong_session_conflict_and_known_short_suffix_are_rejected() -> anyhow::Result<()> {
    let cursor = Cursor::new(LEADER, "node", state(1))?;
    let mut a = vec![UNUSED; LIMIT];
    let mut b = vec![UNUSED; SIZES[1]];
    let body = encode_committed_batch(state(2), &request(2, 16).entries);
    let mut expected = cursor.clone();
    expected.advance(HEADER + body.len() + TRAILER, expected.tag(&body), 2);
    assert!(cursor.clone().recover([&a, &b], Some(expected)).is_err());
    let holes = vec![0u8; SIZES[1]];
    assert!(cursor
        .clone()
        .recover([&holes[..LIMIT], &holes], None)
        .is_err());
    let (record, _) = cursor.record(&body);
    a[..record.len()].copy_from_slice(&record);
    assert!(Cursor::new(LEADER, "another", state(1))?
        .recover([&a, &b], None)
        .is_err());
    let (different, _) = cursor.record(&encode_committed_batch(state(2), &request(2, 32).entries));
    b[..different.len()].copy_from_slice(&different);
    assert!(cursor.recover([&a, &b], None).is_err());
    Ok(())
}

#[tokio::test]
async fn rollover_preserves_live_rows_and_seal_across_restart() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for n in 1..=10 {
                let mut req = request(n, 180_000);
                req.truncate_to = n.saturating_sub(5);
                assert!(store.append(req).await.ok);
            }
            let dir = store.dir(LEADER);
            assert!(store.journals.lock().unwrap()[LEADER].checkpoint.end > 1);
            let anchor = DirectFileSystem.read(&dir.join("state.json"))?;
            assert!(store.append(request(11, 8)).await.ok);
            assert_eq!(DirectFileSystem.read(&dir.join("state.json"))?, anchor);
            drop(store);
            let cold = fresh();
            let saved = cold.tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!((saved.range.base, saved.range.end), (5, 11));
            assert_eq!(saved.entries.len(), 6);
            for e in saved.entries {
                assert_eq!(
                    e.bytes,
                    vec![e.seq as u8; if e.seq == 11 { 8 } else { 180_000 }]
                );
            }
            assert!(cold.append(request(12, 8)).await.ok);
            let sealed = cold
                .seal(&SealReq {
                    leader: LEADER.into(),
                    epoch: 7,
                })
                .await?;
            assert_eq!(sealed.end, 12);
            assert!(!fresh().append(request(13, 8)).await.ok);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn seal_folds_the_journal_and_fences_restarts_with_retired_mirrors() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 8)).await.ok);
            }
            let dir = store.dir(LEADER);
            let images = NAMES.map(|name| DirectFileSystem.read(&dir.join(name)).unwrap());
            let seal = SealReq {
                leader: LEADER.into(),
                epoch: 7,
            };
            let response = store.seal(&seal).await?;
            assert_eq!((response.fragment_epoch, response.end), (7, 3));
            let batch = decode_committed_batch(&DirectFileSystem.read(&dir.join("2-3.batch"))?)?;
            assert_eq!(batch.state.sealed_to, 7);
            let (saved, active) =
                follower_state::load(&DirectFileSystem, &dir.join("state.json"), LEADER, "node")?
                    .unwrap();
            assert!(!active && saved == batch.state);
            assert!(!store.append(request(4, 8)).await.ok);
            drop(store);

            // Crash after the checkpoint directory sync, before unlinking the pair.
            for (name, bytes) in NAMES.into_iter().zip(images) {
                DirectFileSystem.write(&dir.join(name), &bytes)?;
            }
            let cold = fresh();
            assert!(!cold.append(request(4, 8)).await.ok);
            let recovered = cold.tail(&tail()).await?;
            assert!(recovered.range.complete);
            assert_eq!(recovered.entries.len(), 3);
            assert_eq!(recovered.entries[2].bytes, vec![3; 8]);
            assert_eq!(cold.seal(&seal).await?.end, 3);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn failed_seal_keeps_the_journal_recoverable_before_retry() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for seq in 1..=2 {
                assert!(store.append(request(seq, 8)).await.ok);
            }
            let dir = store.dir(LEADER);
            let marker = dir.join("state.json");
            let active = DirectFileSystem.read(&marker)?;
            let seal = SealReq {
                leader: LEADER.into(),
                epoch: 7,
            };
            let obstacle = dir.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(store.seal(&seal).await.is_err());
            assert_eq!(DirectFileSystem.read(&marker)?, active);
            assert_eq!(store.load(LEADER)?.sealed_to, 0);
            for name in NAMES {
                assert!(DirectFileSystem.metadata(&dir.join(name))?.is_file);
            }
            drop(store);
            DirectFileSystem.remove_dir_all(&obstacle)?;
            let cold = fresh();
            assert_eq!(cold.seal(&seal).await?.end, 2);
            let recovered = fresh().tail(&tail()).await?;
            assert!(recovered.range.complete);
            assert_eq!(recovered.entries[1].bytes, vec![2; 8]);
            assert!(!fresh().append(request(3, 8)).await.ok);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn missing_copy_cannot_credit_a_probe_or_a_shorter_cold_tail() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for n in 1..=3 {
                assert!(store.append(request(n, 16)).await.ok);
            }
            let path = store.dir(LEADER).join(NAMES[0]);
            let bytes = DirectFileSystem.read(&path)?;
            DirectFileSystem.remove_file(&path)?;
            assert!(store.tail(&tail()).await.is_err());
            let mut probe = request(4, 8);
            probe.entries.clear();
            assert!(store.append(probe).await.epoch.is_none());
            assert!(fresh().tail(&tail()).await.is_err());
            DirectFileSystem.write(&path, &bytes)?;
            assert_eq!(store.tail(&tail()).await?.range.end, 3);
            assert!(store.append(request(4, LIMIT / 3)).await.ok);
            assert_eq!(fresh().tail(&tail()).await?.entries.len(), 4);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

struct SyncFault {
    hint_error: Option<io::ErrorKind>,
    fail_sync: bool,
    fail_write: bool,
    calls: Arc<std::sync::Mutex<Vec<&'static str>>>,
    name: &'static str,
}

impl HostFileIo for SyncFault {
    fn sync_all(&mut self) -> io::Result<()> {
        self.calls.lock().unwrap().push(self.name);
        if self.fail_sync {
            Err(io::Error::other("injected sync failure"))
        } else {
            Ok(())
        }
    }

    fn write_all_at(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if offset == 0 {
            self.calls.lock().unwrap().push("fill");
            assert_eq!(bytes, &[UNUSED; BLOCK]);
            return Ok(());
        }
        self.calls.lock().unwrap().push("publish");
        assert_eq!(offset, (LIMIT + BLOCK) as u64);
        assert_eq!(bytes, &[1; PUBLICATION]);
        if self.fail_write {
            Err(io::Error::other("injected publication failure"))
        } else {
            Ok(())
        }
    }

    fn start_writeback(&mut self) -> io::Result<()> {
        self.calls.lock().unwrap().push("submit");
        self.hint_error.map_or(Ok(()), |kind| Err(kind.into()))
    }

    fn file_len(&mut self) -> io::Result<u64> {
        unreachable!()
    }

    fn read_exact_at(&mut self, _: u64, _: usize) -> io::Result<Vec<u8>> {
        unreachable!()
    }

    fn write_all(&mut self, _: &[u8]) -> io::Result<()> {
        unreachable!()
    }
}

#[test]
fn either_sync_failure_refuses_the_commit() {
    for fail in ["first", "publish", "second", "none"] {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut files = ["first", "second"].map(|name| {
            HostFile::from_io(SyncFault {
                hint_error: None,
                fail_sync: name == fail,
                fail_write: fail == "publish",
                calls: calls.clone(),
                name,
            })
        });
        assert_eq!(
            sync_pair(&mut files, BLOCK, &[1; PUBLICATION]).is_ok(),
            fail == "none"
        );
        let order = ["first", "publish", "second"];
        let count = order
            .iter()
            .position(|&step| step == fail)
            .map_or(3, |n| n + 1);
        assert_eq!(*calls.lock().unwrap(), &order[..count]);
    }
}

#[tokio::test]
async fn failed_checkpoint_does_not_retire_the_mirrors_or_allow_a_stale_anchor(
) -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            let dir = store.dir(LEADER);
            let path = dir.join("state.json");
            assert!(store.append(request(1, 8)).await.ok);
            let old = DirectFileSystem.read(&path)?;
            assert!(store.append(request(2, 8)).await.ok);
            let active = DirectFileSystem.read(&path)?;
            let obstacle = dir.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(store.tail(&tail()).await.is_err());
            assert!(store.append(request(3, 8)).await.epoch.is_none());
            assert_eq!(DirectFileSystem.read(&path)?, active);
            for (name, size) in NAMES.into_iter().zip(SIZES) {
                assert_eq!(DirectFileSystem.metadata(&dir.join(name))?.len, size as u64);
            }
            drop(store);
            DirectFileSystem.remove_dir_all(&obstacle)?;
            DirectFileSystem.write(&path, &old)?;
            assert!(fresh().tail(&tail()).await.is_err());
            DirectFileSystem.write(&path, &active)?;
            let recovered = fresh().tail(&tail()).await?;
            assert!(recovered.range.complete);
            assert_eq!(recovered.range.end, 2);
            assert_eq!(recovered.entries[1].bytes, vec![2; 8]);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn cold_recovery_distinguishes_torn_staging_from_published_damage() -> anyhow::Result<()> {
    #[derive(Clone, Copy, Debug)]
    enum Fault {
        TornStaging,
        TornPublication,
        LostPage,
        LostMarker,
        LostMarkers,
        LostRecords,
        WrongEnd,
        Gap,
    }
    use Fault::*;
    for fault in [
        TornStaging,
        TornPublication,
        LostPage,
        LostMarker,
        LostMarkers,
        LostRecords,
        WrongEnd,
        Gap,
    ] {
        let root = tempfile::tempdir()?;
        let domain = test_domain(root.path())?;
        let result = domain
            .run(async {
                let fresh = || FollowerStore::new(root.path(), None, "node");
                let store = fresh();
                store.persist(LEADER, state(0))?;
                for n in 1..=2 {
                    assert!(store.append(request(n, 8)).await.ok);
                }
                assert!(store.append(request(3, 4 * BLOCK)).await.ok);
                let dir = store.dir(LEADER);
                drop(store);
                for (i, name) in NAMES.into_iter().enumerate() {
                    let path = dir.join(name);
                    let image = DirectFileSystem.read(&path)?;
                    let mark = image[..LIMIT].iter().rposition(|&b| b != UNUSED).unwrap();
                    assert_eq!(image[mark], COMPLETE);
                    let mut file = DirectFileSystem.open_read_write(&path)?;
                    let proof = (LIMIT + BLOCK) as u64;
                    match fault {
                        TornStaging => {
                            // The last sector reached both files before the middle
                            // one. No end could have been issued at this point.
                            file.write_all_at((2 * BLOCK) as u64, &[UNUSED; BLOCK])?;
                            if i == 1 {
                                file.write_all_at(proof, &[UNUSED; PUBLICATION])?;
                            }
                        }
                        TornPublication if i == 1 => {
                            file.write_all_at(proof + 3, &[UNUSED; 19])?;
                            file.write_all_at((2 * BLOCK) as u64, &[UNUSED; BLOCK])?;
                        }
                        LostPage if i == 0 => file.write_all_at((2 * BLOCK) as u64, &[0; BLOCK])?,
                        LostMarker if i == 0 => file.write_all_at(mark as u64, &[0])?,
                        LostMarkers => file.write_all_at(mark as u64, &[0])?,
                        LostRecords => file.write_all_at(BLOCK as u64, &[UNUSED; 5 * BLOCK])?,
                        WrongEnd if i == 1 => file.write_all_at(proof, &2u64.to_le_bytes())?,
                        Gap => {
                            file.write_all_at(0, &[UNUSED; BLOCK])?;
                            if i == 1 {
                                file.write_all_at(LIMIT as u64, &[UNUSED; PUBLICATION])?;
                            }
                        }
                        _ => {}
                    }
                    file.sync_all()?;
                }
                let cold = fresh();
                let observed = cold.tail(&tail()).await;
                match fault {
                    LostMarkers | LostRecords | WrongEnd | Gap => {
                        assert!(observed.is_err(), "{fault:?}");
                        assert!(fresh().tail(&tail()).await.is_err(), "{fault:?}");
                    }
                    _ => {
                        let saved = observed?;
                        let end = if matches!(fault, TornStaging) { 2 } else { 3 };
                        assert!(saved.range.complete);
                        assert_eq!(saved.range.end, end);
                        assert_eq!(saved.entries.len() as u64, end);
                        for entry in saved.entries {
                            let size = if entry.seq == 3 { 4 * BLOCK } else { 8 };
                            assert_eq!(entry.bytes, vec![entry.seq as u8; size]);
                        }
                        assert!(cold.append(request(end + 1, 32)).await.ok);
                        assert_eq!(fresh().tail(&tail()).await?.range.end, end + 1);
                    }
                }
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result?;
    }
    Ok(())
}

#[test]
fn publication_survives_missing_headers_and_detects_stale_authority() -> anyhow::Result<()> {
    let begin = Cursor::new(LEADER, "node", state(1))?;
    let (record, chain) = begin.record(&encode_committed_batch(
        state(2),
        &request(2, 3 * BLOCK).entries,
    ));
    let mut next = begin.clone();
    next.advance(record.len(), chain, 2);
    let mut a = vec![UNUSED; LIMIT];
    let mut b = vec![UNUSED; SIZES[1]];
    b[LIMIT..LIMIT + PUBLICATION].copy_from_slice(&next.publication());
    assert!(begin.clone().recover([&a, &b], None).is_err());
    assert!(check_retired(&b[LIMIT..], state(1)).is_err());
    check_retired(&b[LIMIT..], state(2))?;
    // Every sector subset before publication can preserve only the
    // checkpoint or the full, verified next row.
    b[LIMIT..LIMIT + PUBLICATION].fill(UNUSED);
    for mask in 0..16 {
        for (i, chunk) in record.chunks(BLOCK).enumerate() {
            let start = i * BLOCK;
            let target = &mut a[start..start + chunk.len()];
            if mask & (1 << i) == 0 {
                target.fill(UNUSED);
            } else {
                target.copy_from_slice(chunk);
            }
        }
        b[..LIMIT].copy_from_slice(&a);
        let end = begin.clone().recover([&a, &b], None)?.0.end;
        assert_eq!(end, if mask == 15 { 2 } else { 1 });
    }
    Ok(())
}

#[test]
fn only_unsupported_writeback_can_be_ignored_during_setup() {
    for hint_error in [
        None,
        Some(io::ErrorKind::Unsupported),
        Some(io::ErrorKind::Other),
    ] {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut file = HostFile::from_io(SyncFault {
            hint_error,
            fail_sync: false,
            fail_write: false,
            calls: calls.clone(),
            name: "sync",
        });
        let result = stage_fill(&mut file, &[UNUSED; BLOCK]);
        assert_eq!(result.is_ok(), hint_error != Some(io::ErrorKind::Other));
        assert_eq!(*calls.lock().unwrap(), ["fill", "submit"]);
    }
}

#[tokio::test]
async fn active_cursor_rechecks_the_original_marker_before_writing() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let store = FollowerStore::new(root.path(), None, "node");
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 8)).await.ok);
            }
            let dir = store.dir(LEADER);
            let marker = dir.join("state.json");
            let saved = DirectFileSystem.read(&marker)?;
            let images = NAMES.map(|name| DirectFileSystem.read(&dir.join(name)).unwrap());
            // A valid marker for a different checkpoint cannot authorize this chain.
            let other = follower_state::encode_checkpoint(LEADER, "node", state(2), true)?;
            DirectFileSystem.write(&marker, &other)?;
            assert!(store.append(request(4, 8)).await.epoch.is_none());
            for (name, before) in NAMES.into_iter().zip(images) {
                assert_eq!(DirectFileSystem.read(&dir.join(name))?, before);
            }
            DirectFileSystem.write(&marker, &saved)?;
            drop(store);
            let cold = FollowerStore::new(root.path(), None, "node");
            assert_eq!(cold.tail(&tail()).await?.range.end, 3);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}
