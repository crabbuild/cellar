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
        assert_eq!(
            cursor.verified(&record),
            Some((body.as_slice(), cursor.tag(&body)))
        );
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
            assert_eq!(store.latency.sync_a.snapshot()["count"], 9);
            assert_eq!(store.latency.sync_b.snapshot()["count"], 9);
            assert_eq!(store.latency.journal.snapshot()["count"], 9);
            assert_eq!(store.latency.setup.snapshot()["count"], 1);
            assert_eq!(store.latency.rollover.snapshot()["count"], 1);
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
async fn rollover_reuses_the_pair_only_after_a_durable_checkpoint() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for seq in 1..=6 {
                assert!(store.append(request(seq, 180_000)).await.ok);
            }
            let dir = store.dir(LEADER);
            let mut pinned = open_pair(&DirectFileSystem, &dir)?;
            let old = store.journals.lock().unwrap()[LEADER].clone();
            assert_eq!(old.checkpoint.end, 1);
            let before = NAMES.map(|name| DirectFileSystem.read(&dir.join(name)).unwrap());
            // Fail publication of the inactive checkpoint on the first
            // append that would wrap. Nothing may be refilled yet.
            let obstacle = dir.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(store.append(request(7, 180_000)).await.epoch.is_none());
            for (name, image) in NAMES.into_iter().zip(before) {
                assert_eq!(DirectFileSystem.read(&dir.join(name))?, image);
            }
            DirectFileSystem.remove_dir_all(&obstacle)?;
            assert!(store.append(request(7, 180_000)).await.ok);
            let next = store.journals.lock().unwrap()[LEADER].clone();
            assert_eq!(next.checkpoint.end, 6);
            // Descriptors opened before rollover must see the new generation,
            // including a clean suffix in both images and the publication area.
            for file in &mut pinned {
                let bytes = file.read_exact_at(0, LIMIT)?;
                let start = Cursor::new(LEADER, "node", next.checkpoint)?;
                assert!(start.verified(&bytes).is_some());
                assert!(unused(&bytes[next.offset..]));
            }
            let proofs = pinned[1].read_exact_at(LIMIT as u64, LIMIT)?;
            assert_eq!(&proofs[..PUBLICATION], &next.publication());
            assert!(unused(&proofs[PUBLICATION..]));
            drop(store);
            let saved = fresh().tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!(saved.range.end, 7);
            assert_eq!(saved.entries.len(), 7);
            for entry in saved.entries {
                assert_eq!(entry.bytes, vec![entry.seq as u8; 180_000]);
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn rollover_refuses_a_substituted_marker_before_refilling() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let store = FollowerStore::new(root.path(), None, "node");
            store.persist(LEADER, state(0))?;
            for seq in 1..=6 {
                assert!(store.append(request(seq, 180_000)).await.ok);
            }
            let dir = store.dir(LEADER);
            let path = dir.join("state.json");
            let marker = DirectFileSystem.read(&path)?;
            let images = NAMES.map(|name| DirectFileSystem.read(&dir.join(name)).unwrap());
            for (end, active) in [(2, true), (5, false)] {
                let other = follower_state::encode_checkpoint(LEADER, "node", state(end), active)?;
                DirectFileSystem.write(&path, &other)?;
                assert!(store.append(request(7, 180_000)).await.epoch.is_none());
                assert_eq!(DirectFileSystem.read(&path)?, other);
                for (name, image) in NAMES.into_iter().zip(&images) {
                    assert_eq!(&DirectFileSystem.read(&dir.join(name))?, image);
                }
            }
            DirectFileSystem.write(&path, &marker)?;
            assert!(store.append(request(7, 180_000)).await.ok);
            drop(store);
            let cold = FollowerStore::new(root.path(), None, "node");
            assert_eq!(cold.tail(&tail()).await?.range.end, 7);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn retry_republishes_the_exact_inactive_checkpoint_before_reuse() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let store = FollowerStore::new(root.path(), None, "node");
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 64)).await.ok);
            }
            let dir = store.dir(LEADER);
            let obstacle = dir.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(store.checkpoint_journal(LEADER).is_err());
            DirectFileSystem.remove_dir_all(&obstacle)?;
            // Simulate the visible marker after a rename with an uncertain
            // directory sync. A marker alone cannot substitute for the rows.
            let marker = follower_state::encode_checkpoint(LEADER, "node", state(3), false)?;
            DirectFileSystem.write(&dir.join("state.json"), &marker)?;
            assert!(store.append(request(4, 64)).await.ok);
            assert_eq!(store.journals.lock().unwrap()[LEADER].checkpoint.end, 3);
            drop(store);
            let cold = FollowerStore::new(root.path(), None, "node");
            let saved = cold.tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!(saved.entries.len(), 4);
            assert_eq!(saved.range.end, 4);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn interrupted_refill_recovers_from_the_inactive_checkpoint() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            for seq in 1..=3 {
                assert!(store.append(request(seq, 64)).await.ok);
            }
            let dir = store.dir(LEADER);
            let (saved, _) = store.checkpoint_active(LEADER, None)?.unwrap();
            assert!(saved == state(3));
            assert!(!store.journals.lock().unwrap().contains_key(LEADER));
            drop(store);
            let [mut a, mut b] = open_pair(&DirectFileSystem, &dir)?;
            // A reached disk. B has torn data and a partial old publication.
            // The second old stamp remains intact.
            a.write_all_at_window(0, &vec![UNUSED; LIMIT])?;
            a.sync_all()?;
            b.write_all_at(0, &[UNUSED; HEADER / 2])?;
            b.write_all_at(LIMIT as u64, &[UNUSED; PUBLICATION / 2])?;
            b.sync_all()?;
            let cold = fresh();
            let saved = cold.tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!(saved.range.end, 3);
            assert_eq!(saved.entries.len(), 3);
            for entry in saved.entries {
                assert_eq!(entry.bytes, vec![entry.seq as u8; 64]);
            }
            assert!(cold.append(request(4, 64)).await.ok);
            assert_eq!(fresh().tail(&tail()).await?.range.end, 4);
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
async fn seal_rejects_substituted_authority_even_on_a_second_attempt() -> anyhow::Result<()> {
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
            let path = dir.join("state.json");
            let active = DirectFileSystem.read(&path)?;
            let seal = SealReq {
                leader: LEADER.into(),
                epoch: 7,
            };
            // A failed verification never reached publication. Even an
            // otherwise matching inactive checkpoint cannot explain it.
            for (saved, journal) in [(state(2), true), (state(3), false)] {
                let other = follower_state::encode_checkpoint(LEADER, "node", saved, journal)?;
                DirectFileSystem.write(&path, &other)?;
                assert!(store.seal(&seal).await.is_err());
                assert_eq!(DirectFileSystem.read(&path)?, other);
            }
            DirectFileSystem.write(&path, &active)?;
            assert_eq!(store.seal(&seal).await?.end, 3);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn uncertain_checkpoint_retries_preserve_the_exact_seal_and_grouped_rows(
) -> anyhow::Result<()> {
    for sealing in [false, true] {
        let root = tempfile::tempdir()?;
        let domain = test_domain(root.path())?;
        let result = domain
            .run(async {
                let fresh = || FollowerStore::new(root.path(), None, "node");
                let store = fresh();
                store.persist(LEADER, state(0))?;
                assert!(store.append(request(1, 8)).await.ok);
                let mut group = request(2, 8);
                group.entries.extend(request(3, 8).entries);
                assert!(store.append(group).await.ok);
                let dir = store.dir(LEADER);
                let obstacle = dir.join("state.json.tmp");
                let seal = SealReq {
                    leader: LEADER.into(),
                    epoch: 7,
                };
                DirectFileSystem.create_dir_all(&obstacle)?;
                if sealing {
                    assert!(store.seal(&seal).await.is_err());
                } else {
                    assert!(store.checkpoint_journal(LEADER).is_err());
                }
                DirectFileSystem.remove_dir_all(&obstacle)?;
                // Model a rename visible after a failed directory sync. The
                // marker alone must never suffice to certify the grouped rows.
                let marker = dir.join("state.json");
                let mut saved = state(3);
                if sealing {
                    saved.sealed_to = 7;
                }
                let bytes = follower_state::encode_checkpoint(LEADER, "node", saved, false)?;
                DirectFileSystem.write(&marker, &bytes)?;
                if sealing {
                    let mut probe = request(4, 8);
                    probe.entries.clear();
                    assert!(store.append(probe).await.epoch.is_none());
                    assert!(store.append(request(4, 8)).await.epoch.is_none());
                    assert_eq!(DirectFileSystem.read(&marker)?, bytes);
                }
                let response = store.seal(&seal).await?;
                assert_eq!((response.fragment_epoch, response.end), (7, 3));
                drop(store);
                let cold = fresh();
                assert_eq!(cold.load(LEADER)?.sealed_to, 7);
                assert!(!cold.append(request(4, 8)).await.ok);
                let recovered = cold.tail(&tail()).await?;
                assert!(recovered.range.complete);
                assert_eq!(recovered.entries.len(), 3);
                for entry in recovered.entries {
                    assert_eq!(entry.bytes, vec![entry.seq as u8; 8]);
                }
                anyhow::Ok(())
            })
            .await?;
        domain.shutdown().await;
        result?;
    }
    Ok(())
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

#[tokio::test]
async fn failed_refill_never_publishes_the_staged_active_marker() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            for failed in ["a", "b"] {
                let fresh = || FollowerStore::new(root.path(), None, "node");
                let store = fresh();
                store.persist(LEADER, state(0))?;
                let dir = store.dir(LEADER);
                let inactive = DirectFileSystem.read(&dir.join("state.json"))?;
                let cursor = Cursor::new(LEADER, "node", state(0))?;
                let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                let files = ["a", "b"].map(|name| {
                    HostFile::from_io(SyncFault {
                        hint_error: None,
                        fail_sync: name == failed,
                        fail_write: false,
                        calls: calls.clone(),
                        name,
                    })
                });
                assert!(store
                    .activate_journal(LEADER, &cursor, files, true)
                    .is_err());
                let expected = if failed == "a" {
                    &["a"][..]
                } else {
                    &["a", "b"][..]
                };
                assert_eq!(*calls.lock().unwrap(), expected);
                assert_eq!(DirectFileSystem.read(&dir.join("state.json"))?, inactive);
                assert_eq!(
                    DirectFileSystem.read(&dir.join("state.json.tmp"))?,
                    cursor.marker.as_ref()
                );
                // A crash here must use only the inactive checkpoint. The
                // active marker would require mirrors that do not exist.
                assert!(fresh().load(LEADER)? == state(0));
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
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
        let times = std::cell::RefCell::new([10, 14, 17, 23].into_iter());
        let result = sync_pair(&mut files, BLOCK, &[1; PUBLICATION], || {
            times.borrow_mut().next().unwrap()
        });
        assert_eq!(result.is_ok(), fail == "none");
        if fail == "none" {
            assert_eq!(result.unwrap(), (4, 6, 23));
        }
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

#[test]
fn publication_requires_a_recoverable_image_even_after_a_torn_write() -> anyhow::Result<()> {
    // A single barrier after publishing could expose an end before either
    // image. Recovery cannot treat that as an uncommitted, empty suffix.
    let begin = Cursor::new(LEADER, "node", state(1))?;
    let mut next = begin.clone();
    let body = encode_committed_batch(state(2), &request(2, 16).entries);
    let (record, tag) = next.record(&body);
    next.advance(record.len(), tag, 2);
    let stamp = next.publication();
    let mut left = vec![UNUSED; LIMIT];
    let mut right = vec![UNUSED; SIZES[1]];
    for length in [1, END_RECORD, PUBLICATION] {
        right[LIMIT..LIMIT + length].copy_from_slice(&stamp[..length]);
        // Both records are missing. Any publication forbids rollback.
        assert!(begin.clone().recover([&left, &right], None).is_err());
        // The actual first barrier makes A available even if B never lands.
        left[..record.len()].copy_from_slice(&record);
        let (saved, entries) = begin.clone().recover([&left, &right], None)?;
        assert_eq!(saved.end, 2);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].bytes, vec![2; 16]);
        left[..record.len()].fill(UNUSED);
    }
    Ok(())
}

#[tokio::test]
async fn contiguous_entries_share_both_barriers_and_survive_cold_recovery() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = test_domain(root.path())?;
    let result = domain
        .run(async {
            let fresh = || FollowerStore::new(root.path(), None, "node");
            let store = fresh();
            store.persist(LEADER, state(0))?;
            assert!(store.append(request(1, 8)).await.ok);
            let mut batch = request(2, 8);
            for seq in 3..=5 {
                batch.entries.extend(request(seq, 8).entries);
            }
            let reply = store.append(batch).await;
            assert!(reply.ok);
            assert_eq!(reply.end, 5);
            assert_eq!(reply.epoch, Some(7));
            assert_eq!(store.latency.sync_a.snapshot()["count"], 1);
            assert_eq!(store.latency.sync_b.snapshot()["count"], 1);
            let metrics = super::super::latency::Sender::default();
            assert!(metrics.follower.set(store.latency.clone()).is_ok());
            let snapshot = metrics.snapshot();
            assert_eq!(snapshot["follower"]["committed_entries"], 4);
            assert_eq!(snapshot["follower"]["singleton_commits"], 0);
            drop(store);
            let saved = fresh().tail(&tail()).await?;
            assert!(saved.range.complete);
            assert_eq!(saved.range.end, 5);
            assert_eq!(saved.entries.len(), 5);
            for (i, entry) in saved.entries.iter().enumerate() {
                assert_eq!(entry.seq, i as u64 + 1);
                assert_eq!(entry.bytes, vec![i as u8 + 1; 8]);
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn only_an_unchanged_warm_probe_can_reuse_the_fold_barrier() -> anyhow::Result<()> {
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
            assert!(store
                .journal_commit(LEADER, state(2), state(2), &[])?
                .is_some());
            assert!(store
                .journal_commit(LEADER, state(2), state(2), &[])?
                .is_none());
            assert_eq!(fresh().tail(&tail()).await?.range.end, 2);
            assert!(store.append(request(3, 8)).await.ok);
            let mut changed = state(3);
            changed.base = 1;
            assert!(store
                .journal_commit(LEADER, state(3), changed, &[])?
                .is_none());
            let mut probe = request(4, 8);
            probe.entries.clear();
            probe.truncate_to = 1;
            assert!(store.append(probe).await.ok);
            drop(store);
            let saved = fresh().tail(&tail()).await?;
            assert_eq!(saved.range.end, 3);
            assert_eq!(saved.range.base, 1);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}
