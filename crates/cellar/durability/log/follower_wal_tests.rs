// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::super::{AppendReq, Entry, SealReq, TailReq};
use super::*;
use cellar_ltx::DirectFileSystem;

const LEADER: &str = "leader/11111111111111111111111111111111/generation";

fn store(root: &Path) -> FollowerStore {
    FollowerStore::new(root, None, "witness").with_fleet_storage(None)
}

fn seed(s: &FollowerStore) -> Result<()> {
    s.persist(
        LEADER,
        FollowerState {
            fragment_epoch: 7,
            ..Default::default()
        },
    )
}

fn append(seq: u64, truncate_to: u64) -> AppendReq {
    AppendReq {
        leader: LEADER.to_string(),
        epoch: 7,
        truncate_to,
        entries: vec![Entry {
            seq,
            cell: "cell".into(),
            cell_epoch: 1,
            txid: seq,
            bytes: seq.to_le_bytes().to_vec(),
        }],
    }
}

fn req() -> TailReq {
    TailReq {
        leader: LEADER.into(),
    }
}

#[tokio::test]
async fn one_segment_amortizes_namespace_sync_and_cold_tail_preserves_every_entry() -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let s = store(dir.path());
            seed(&s)?;
            let root = s.dir(LEADER);
            assert!(s.append(append(1, 0)).await.ok);
            let anchor = DirectFileSystem.read(&root.join("state.json"))?;
            for seq in 2..=SPAN {
                let ack = s.append(append(seq, 0)).await;
                assert!(ack.ok);
                assert_eq!(ack.end, seq);
            }
            assert_eq!(DirectFileSystem.read(&root.join("state.json"))?, anchor);
            assert_eq!(DirectFileSystem.metadata(&root.join("1.wal"))?.len, SIZE);
            assert_eq!(DirectFileSystem.read_dir(&root)?.len(), 2);
            assert!(s.append(append(SPAN + 1, 0)).await.ok);
            assert_eq!(DirectFileSystem.metadata(&root.join("257.wal"))?.len, SIZE);
            let cold = store(dir.path());
            let tail = cold.tail(&req()).await?;
            assert!(tail.range.complete);
            assert_eq!(tail.range.end, SPAN + 1);
            assert_eq!(tail.entries.len(), SPAN as usize + 1);
            for (i, entry) in tail.entries.iter().enumerate() {
                assert_eq!(entry.bytes, (i as u64 + 1).to_le_bytes());
            }
            assert!(cold.append(append(SPAN + 2, SPAN)).await.ok);
            assert!(DirectFileSystem.metadata(&root.join("1.wal")).is_err());
            let fresh = store(dir.path());
            let tail = fresh.tail(&req()).await?;
            assert!(tail.range.complete);
            assert_eq!(tail.range.base, SPAN);
            assert_eq!(tail.entries.len(), 2);
            let seal = fresh
                .seal(&SealReq {
                    leader: LEADER.into(),
                    epoch: 7,
                })
                .await?;
            assert_eq!(seal.end, SPAN + 2);
            assert!(!store(dir.path()).append(append(SPAN + 3, SPAN)).await.ok);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn corrupt_or_missing_last_segment_never_certifies_a_shorter_tail() -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            for fault in 0..6 {
                let dir = tempfile::tempdir()?;
                let s = store(dir.path());
                seed(&s)?;
                for seq in 1..=2 {
                    assert!(s.append(append(seq, 0)).await.ok);
                }
                let path = s.dir(LEADER).join("1.wal");
                if fault == 0 {
                    DirectFileSystem.remove_file(&path)?;
                } else {
                    let mut f = DirectFileSystem.open_read_write(&path)?;
                    match fault {
                        1 => f.set_len(SIZE - 1)?,
                        2 => f.write_all_at(PAGE, &[0; 32])?,
                        3 => f.write_all_at(SIZE - 2 * PAGE, &[0; RECORD])?,
                        4 => f.write_all_at(SIZE - 2 * PAGE + 24, &u64::MAX.to_le_bytes())?,
                        _ => f.write_all_at(2 * PAGE, b"torn next record")?,
                    }
                    f.sync_all()?;
                }
                for witness in [s, store(dir.path())] {
                    assert!(!witness.tail(&req()).await.is_ok_and(|r| r.range.complete));
                    let reply = witness.append(append(2, 0)).await;
                    assert!(!reply.ok && reply.epoch.is_none());
                    assert!(!witness
                        .seal(&SealReq {
                            leader: LEADER.into(),
                            epoch: 7
                        })
                        .await
                        .is_ok_and(|r| r.fragment_epoch == 7));
                }
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn probe_that_covers_the_whole_log_forces_a_new_anchor() -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let s = store(dir.path());
            seed(&s)?;
            assert!(s.append(append(1, 0)).await.ok);
            let mut probe = append(1, 1);
            probe.entries.clear();
            assert!(s.append(probe).await.ok);
            assert!(DirectFileSystem
                .metadata(&s.dir(LEADER).join("1.wal"))
                .is_err());
            assert!(s.append(append(2, 1)).await.ok);
            DirectFileSystem.remove_file(&s.dir(LEADER).join("2.wal"))?;
            assert!(!store(dir.path()).tail(&req()).await?.range.complete);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn duplicate_and_partial_truncation_probes_keep_the_live_segment() -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let s = store(dir.path());
            seed(&s)?;
            for seq in 1..=12 {
                let base = seq - 1;
                assert!(s.append(append(seq, 0)).await.ok);
                assert!(s.append(append(seq, 0)).await.ok);
                let mut probe = append(seq, base);
                probe.entries.clear();
                assert!(s.append(probe).await.ok);
            }
            assert_eq!(DirectFileSystem.read_dir(&s.dir(LEADER))?.len(), 2);
            let cold = store(dir.path());
            let tail = cold.tail(&req()).await?;
            assert!(tail.range.complete);
            assert_eq!((tail.range.base, tail.range.end), (11, 12));
            assert_eq!(tail.entries.last().unwrap().seq, 12);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn interrupted_segment_creation_never_publishes_a_partial_wal() -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let s = store(dir.path());
            seed(&s)?;
            assert!(s.append(append(1, 0)).await.ok);
            let root = s.dir(LEADER);
            let obstacle = root.join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            // A new process starts a fresh segment. Block its checkpoint after
            // the segment write, then simulate a torn staged file at restart.
            let cold = store(dir.path());
            assert!(!cold.append(append(2, 0)).await.ok);
            assert!(DirectFileSystem.metadata(&root.join("2.wal")).is_err());
            let staged = root.join(super::super::STAGED_BATCH);
            DirectFileSystem.open_read_write(&staged)?.set_len(12)?;
            DirectFileSystem.remove_dir_all(&obstacle)?;
            let retry = store(dir.path());
            let tail = retry.tail(&req()).await?;
            assert!(tail.range.complete);
            assert_eq!(tail.range.end, 1);
            assert!(retry.append(append(2, 0)).await.ok);
            assert!(DirectFileSystem.metadata(&staged).is_err());
            assert_eq!(store(dir.path()).tail(&req()).await?.entries.len(), 2);
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn interrupted_wal_append_recovers_the_prefix_at_each_publication_cut() -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            for (front, back) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
                let dir = tempfile::tempdir()?;
                let s = store(dir.path());
                seed(&s)?;
                assert!(s.append(append(1, 0)).await.ok);
                assert!(s.append(append(2, 0)).await.ok);
                let mut file = DirectFileSystem.open_read_write(&s.dir(LEADER).join("1.wal"))?;
                let slot = SIZE - 2 * PAGE;
                file.write_all_at(PAGE, &[front])?;
                file.write_all_at(slot + RECORD as u64, &[back])?;
                let published = front != 0 || back != 0;
                if !published {
                    // Before the first barrier both sides can be arbitrarily torn.
                    file.write_all_at(PAGE + 1, &[0; 26])?;
                    file.write_all_at(slot + 24, &u64::MAX.to_le_bytes())?;
                }
                file.sync_all()?;
                let cold = store(dir.path());
                let tail = cold.tail(&req()).await?;
                assert!(tail.range.complete);
                let end = if published { 2 } else { 1 };
                assert_eq!(tail.range.end, end);
                assert_eq!(tail.entries.len() as u64, end);
                assert!(cold.append(append(end + 1, 0)).await.ok);
                let recovered = store(dir.path()).tail(&req()).await?;
                assert!(recovered.range.complete);
                assert_eq!(recovered.range.end, end + 1);
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}
