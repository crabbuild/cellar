// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::node_log::{AppendReq, Entry, FollowerState, TailReq};
use cellule_ltx::{DirectFileSystem, FileSystem as _};

const LEADER: &str = "leader/11111111111111111111111111111111/generation";

/// Run `work` beside the upkeep task of a store in a new directory.
async fn with_upkeep<F>(work: impl FnOnce(Arc<FollowerStore>, TaskGroup) -> F) -> anyhow::Result<()>
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    let root = tempfile::tempdir()?;
    let rooted = cellule_ltx::host::RootedFileSystem::new(Arc::new(DirectFileSystem));
    rooted.acquire_root(root.path())?;
    let runtime = tokio::runtime::Handle::current();
    let domain = crate::asyncrt::ExecutionDomain::with_filesystem(runtime, Arc::new(rooted), None);
    let result = domain
        .run(async {
            let store = Arc::new(FollowerStore::new(root.path(), None, "node"));
            let begin = FollowerState {
                fragment_epoch: 7,
                ..Default::default()
            };
            store.persist(LEADER, begin)?;
            let stop = StopToken::new();
            let tasks = TaskGroup::new(stop.clone());
            spawn(store.clone(), stop.clone(), &tasks);
            let result = work(store, tasks.clone()).await;
            stop.request_stop();
            tasks.join().await;
            result
        })
        .await?;
    domain.shutdown().await;
    result
}

fn entry(seq: u64, size: usize) -> Entry {
    Entry {
        seq,
        cell: "test".into(),
        cell_epoch: 2,
        txid: seq,
        bytes: vec![seq as u8; size],
    }
}

fn request(truncate_to: u64, entries: Vec<Entry>) -> AppendReq {
    AppendReq {
        leader: LEADER.into(),
        epoch: 7,
        truncate_to,
        entries,
    }
}

fn tail() -> TailReq {
    TailReq {
        leader: LEADER.into(),
    }
}

/// Wait for something that only upkeep can do.
async fn until(what: &str, done: impl Fn() -> bool) -> anyhow::Result<()> {
    let late = mono_ms() + 60_000;
    while !done() {
        ensure!(mono_ms() < late, "no upkeep: {what}");
        crate::asyncrt::sleep_until(mono_ms() + 1).await;
    }
    Ok(())
}

fn a_new_process(store: &FollowerStore) -> FollowerStore {
    FollowerStore::new(store.root.parent().unwrap(), None, "node")
}

fn count(histogram: &crate::node_log::latency::Histogram) -> u64 {
    histogram.snapshot()["count"].as_u64().unwrap()
}

#[tokio::test]
async fn turns_to_the_other_file_leave_the_reply_path() -> anyhow::Result<()> {
    with_upkeep(|store, _| async move {
        let mut seq = 0;
        for turn in 0..4 {
            for size in [8, 200_000, 200_000, 200_000, 200_000, 8] {
                seq += 1;
                let reply = store.append(request(0, vec![entry(seq, size)])).await;
                assert!(reply.ok);
                until("a blank file", || {
                    let journals = store.journals.lock().unwrap();
                    let journal = journals.get(LEADER);
                    journal.is_none_or(|journal| {
                        journal.retired.is_none() && (journal.spare || !journal.wants_spare())
                    })
                })
                .await?;
            }
            assert_eq!(count(&store.latency.rollover), turn);
        }
        // Only the first journal append had something else to wait for.
        assert_eq!(count(&store.latency.upkeep_wait), 0);
        assert_eq!(count(&store.latency.setup), 1);
        assert_eq!(count(&store.latency.retire), 3);
        assert_eq!(count(&store.latency.refill), 3);
        let cold = a_new_process(&store).tail(&tail()).await?;
        assert!(cold.range.complete);
        assert_eq!((cold.range.end, cold.entries.len() as u64), (seq, seq));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_pause_publishes_the_last_end_so_that_its_loss_shows() -> anyhow::Result<()> {
    with_upkeep(|store, _| async move {
        for seq in 1..=3 {
            assert!(store.append(request(0, vec![entry(seq, 8)])).await.ok);
        }
        until("the last end", || {
            let journals = store.journals.lock().unwrap();
            journals[LEADER].unpublished_ms.is_none()
        })
        .await?;
        the_loss_of_the_last_record_shows(&store, 3).await
    })
    .await
}

#[tokio::test]
async fn a_planned_stop_publishes_the_last_end_without_a_pause() -> anyhow::Result<()> {
    with_upkeep(|store, tasks| async move {
        for seq in 1..=3 {
            assert!(store.append(request(0, vec![entry(seq, 8)])).await.ok);
        }
        tasks.stop_token().request_stop();
        tasks.join().await;
        the_loss_of_the_last_record_shows(&store, 3).await?;
        // An open stream can still bring appends, but no upkeep follows them.
        for seq in 4..=5 {
            assert!(store.append(request(0, vec![entry(seq, 8)])).await.ok);
            the_loss_of_the_last_record_shows(&store, seq).await?;
        }
        Ok(())
    })
    .await
}

/// Recovery must refuse a copy of this log that lost its last record, because
/// the end of that record is durable.
async fn the_loss_of_the_last_record_shows(store: &FollowerStore, end: u64) -> anyhow::Result<()> {
    for lost in [true, false] {
        let copy = tempfile::tempdir_in(store.root.parent().unwrap())?;
        let cold = FollowerStore::new(copy.path(), None, "node");
        DirectFileSystem.create_dir_all(&cold.dir(LEADER))?;
        for file in DirectFileSystem.read_dir(&store.dir(LEADER))? {
            let mut bytes = DirectFileSystem.read(&file.path)?;
            if lost && file.file_name == "redo-a.log" {
                // Damage both copies of the last record. The first append went to
                // a batch, and each later one took a block of each copy.
                let blocks = bytes.chunks_mut(4096);
                let mut records = blocks.filter(|block| block.starts_with(b"CLJ1"));
                for _ in 0..2 {
                    records.nth(end as usize - 2).unwrap().fill(0xf5);
                }
                assert!(records.next().is_none());
            }
            DirectFileSystem.write(&cold.dir(LEADER).join(&file.file_name), &bytes)?;
        }
        let found = cold.tail(&tail()).await;
        if lost {
            assert!(found.is_err());
        } else {
            assert_eq!(found?.range.end, end);
        }
    }
    Ok(())
}

#[tokio::test]
async fn failed_upkeep_makes_the_next_append_check_everything() -> anyhow::Result<()> {
    with_upkeep(|store, _| async move {
        let obstacle = store.dir(LEADER).join("state.json.tmp");
        let pending = || store.journals.lock().unwrap()[LEADER].checkpoint_pending();
        for (seq, size) in [
            (1, 8),
            (2, 200_000),
            (3, 200_000),
            (4, 200_000),
            (5, 200_000),
        ] {
            assert!(store.append(request(0, vec![entry(seq, size)])).await.ok);
        }
        until("a blank file", || {
            store.journals.lock().unwrap()[LEADER].spare
        })
        .await?;
        // The turn itself works, but its rows cannot move to a batch.
        DirectFileSystem.create_dir_all(&obstacle)?;
        for seq in [6, 7] {
            let append = store.append(request(0, vec![entry(seq, 200_000)])).await;
            assert!(append.ok || pending());
        }
        until("a failure", pending).await?;
        assert!(!store.append(request(0, vec![entry(8, 8)])).await.ok);
        DirectFileSystem.remove_dir_all(&obstacle)?;
        for seq in 7..=8 {
            assert!(store.append(request(0, vec![entry(seq, 200_000)])).await.ok);
        }
        let cold = a_new_process(&store).tail(&tail()).await?;
        assert!(cold.range.complete);
        assert_eq!((cold.range.end, cold.entries.len()), (8, 8));
        Ok(())
    })
    .await
}

/// Appends of every kind race with upkeep, reads and probes.
#[tokio::test]
async fn nothing_gets_lost_beside_concurrent_upkeep() -> anyhow::Result<()> {
    const LAST: u64 = 900;

    fn size(seq: u64) -> usize {
        match seq {
            _ if seq.is_multiple_of(97) => 300_000,
            _ if seq.is_multiple_of(7) => 60_000,
            _ => (seq as usize * 37) % 5_000,
        }
    }
    with_upkeep(|store, _| async move {
        let appends = async {
            let mut seq = 0;
            while seq < LAST {
                let last = (seq + 1 + seq % 3).min(LAST);
                let entries = (seq + 1..=last).map(|seq| entry(seq, size(seq)));
                let truncate_to = seq.saturating_sub(300);
                let reply = store.append(request(truncate_to, entries.collect())).await;
                ensure!(reply.ok && reply.end == last, "refused {last}");
                seq = last;
                if seq % 50 < 3 {
                    // Long enough for the last end.
                    crate::asyncrt::sleep_until(mono_ms() + PAUSE_MS + 5).await;
                }
            }
            anyhow::Ok(())
        };
        let others = async {
            for round in 0..12 {
                crate::asyncrt::sleep_until(mono_ms() + 25).await;
                if round % 2 == 0 {
                    let found = store.tail(&tail()).await?;
                    ensure!(found.range.complete, "incomplete tail");
                } else {
                    let probe = store.append(request(0, Vec::new())).await;
                    ensure!(probe.ok, "refused probe");
                }
            }
            anyhow::Ok(())
        };
        futures_util::try_join!(appends, others)?;
        let cold = a_new_process(&store).tail(&tail()).await?;
        assert!(cold.range.complete);
        assert_eq!(cold.range.end, LAST);
        let entries = cold
            .entries
            .iter()
            .map(|entry| (entry.seq, entry.bytes.clone()));
        let expected = (cold.range.base + 1..=LAST).map(|seq| (seq, entry(seq, size(seq)).bytes));
        assert!(entries.eq(expected));
        // It must have been a race with every kind of upkeep.
        for (what, histogram) in [
            ("retire", &store.latency.retire),
            ("refill", &store.latency.refill),
            ("last end", &store.latency.last_end),
        ] {
            assert!(count(histogram) > 0, "{what}");
        }
        Ok(())
    })
    .await
}
