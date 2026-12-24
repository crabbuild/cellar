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

#[test]
fn interrupted_mirrors_preserve_the_previous_commit() -> anyhow::Result<()> {
    let begin = Cursor::new(LEADER, "node", state(1))?;
    let mut next = begin;
    let body = encode_committed_batch(state(2), &request(2, 16).entries);
    let first = next.record(&body);
    next.advance(&body, 2);
    let second = next.record(&encode_committed_batch(state(3), &request(3, 16).entries));
    let mut image = vec![UNUSED; LIMIT];
    image[..first.len()].copy_from_slice(&first);
    let mut right = image.clone();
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
        let (saved, entries) = begin.recover([&image, &right], None)?;
        assert_eq!(saved.end, if n == second.len() { 3 } else { 2 });
        assert_eq!(entries[0].bytes, vec![2; 16]);
    }
    image[HEADER + 2] ^= 1;
    assert_eq!(begin.recover([&image, &right], None)?.0.end, 3);
    right[HEADER + 2] ^= 1;
    assert!(begin.recover([&image, &right], None).is_err());
    image[..BLOCK].fill(UNUSED);
    right[..BLOCK].fill(UNUSED);
    assert!(begin.recover([&image, &right], None).is_err());
    Ok(())
}

#[test]
fn wrong_session_conflict_and_known_short_suffix_are_rejected() -> anyhow::Result<()> {
    let cursor = Cursor::new(LEADER, "node", state(1))?;
    let mut a = vec![UNUSED; LIMIT];
    let mut b = a.clone();
    let body = encode_committed_batch(state(2), &request(2, 16).entries);
    let mut expected = cursor;
    expected.advance(&body, 2);
    assert!(cursor.recover([&a, &b], Some(expected)).is_err());
    let holes = vec![0u8; LIMIT];
    assert!(cursor.recover([&holes, &holes], None).is_err());
    let record = cursor.record(&body);
    a[..record.len()].copy_from_slice(&record);
    assert!(Cursor::new(LEADER, "another", state(1))?
        .recover([&a, &b], None)
        .is_err());
    let different = cursor.record(&encode_committed_batch(state(2), &request(2, 32).entries));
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

struct SyncFault(bool);

impl HostFileIo for SyncFault {
    fn sync_all(&mut self) -> io::Result<()> {
        if self.0 {
            Err(io::Error::other("injected sync failure"))
        } else {
            Ok(())
        }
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
    for a in [false, true] {
        for b in [false, true] {
            let mut files = [a, b].map(|fail| HostFile::from_io(SyncFault(fail)));
            assert_eq!(sync_pair(&mut files).is_ok(), !a && !b);
        }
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
            for name in NAMES {
                assert_eq!(
                    DirectFileSystem.metadata(&dir.join(name))?.len,
                    LIMIT as u64
                );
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
