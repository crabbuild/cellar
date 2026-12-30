// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Group-commit admission must bound bytes as well as frame count.
use super::*;
use cellule_ltx::{DirectFileSystem, FileSystem};
use tokio::io::AsyncWriteExt as _;

const LEADER: &str = "leader/11111111111111111111111111111111/generation";

fn request(seq: u64, payload_bytes: usize) -> AppendReq {
    AppendReq {
        leader: LEADER.into(),
        epoch: 7,
        truncate_to: 0,
        entries: vec![Entry {
            seq,
            cell: "cell".into(),
            cell_epoch: 1,
            txid: seq,
            bytes: vec![0; payload_bytes],
        }],
    }
}

#[tokio::test]
async fn group_commit_returns_the_unsent_frame_at_its_byte_budget() -> anyhow::Result<()> {
    // CLE1 + seq + cell length/bytes + epoch + TXID + payload length = 38.
    // Both frames fit the wire cap individually; together their entry bytes
    // fill the 64 MiB budget. No format limit may discard the next frame.
    let mut batch = AppendBatch::new(request(1, (32 << 20) - 38));
    assert!(batch.try_push(request(2, (32 << 20) - 38)).is_ok());
    let mut next = request(3, 4);
    next.entries[0].bytes = b"next".to_vec();
    let returned = batch
        .try_push(next)
        .expect_err("group commit admitted more than 64 MiB of encoded entries");
    assert_eq!(batch.frame_count(), 2);
    assert_eq!(batch.entry_count(), 2);
    assert_eq!(returned.leader, LEADER);
    assert_eq!(returned.epoch, 7);
    assert_eq!(returned.entries[0].seq, 3);
    assert_eq!(returned.entries[0].bytes, b"next");

    let directory = tempfile::tempdir()?;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let store = FollowerStore::new(directory.path(), None, "witness");
            store.persist(
                LEADER,
                FollowerState {
                    fragment_epoch: 7,
                    base: 0,
                    end: 0,
                    sealed_to: 0,
                },
            )?;
            // Preload all three wire frames before serving. The ordered
            // reader must split this already-delivered burst at its byte
            // budget, carry the exact third frame and answer in order.
            let (mut client, server) = tokio::io::duplex(70 << 20);
            for frame in batch.frames.into_iter().chain([returned]) {
                write_frame(&mut client, &encode_append(&frame)).await?;
            }
            client.shutdown().await?;
            let receive = async {
                for end in [2, 2, 3] {
                    let payload = read_frame(&mut client)
                        .await?
                        .expect("ordered stream closed before every reply");
                    let reply: AppendResp = serde_json::from_slice(&payload)?;
                    assert!(reply.ok && reply.end == end && reply.epoch == Some(7));
                }
                anyhow::Ok(())
            };
            let (served, received) =
                futures_util::future::join(serve_log_stream(server, Arc::new(store)), receive)
                    .await;
            served?;
            received?;
            let batch_path = directory
                .path()
                .join("peerlog")
                .join(LEADER)
                .join("1-2.batch");
            assert_eq!(DirectFileSystem.metadata(&batch_path)?.len, (64 << 20) + 72);
            let cold = FollowerStore::new(directory.path(), None, "witness");
            let tail = cold
                .tail(&TailReq {
                    leader: LEADER.into(),
                })
                .await?;
            assert!(tail.range.complete);
            assert_eq!(tail.range.end, 3);
            assert_eq!(tail.entries.len(), 3);
            for (index, entry) in tail.entries[..2].iter().enumerate() {
                assert_eq!(entry.seq, index as u64 + 1);
                assert_eq!(entry.cell, "cell");
                assert_eq!(entry.bytes.len(), (32 << 20) - 38);
                assert!(entry.bytes.iter().all(|byte| *byte == 0));
            }
            assert_eq!(tail.entries[2].seq, 3);
            assert_eq!(tail.entries[2].bytes, b"next");
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

#[test]
fn group_commit_bounds_empty_frames_too() {
    let empty = || AppendReq {
        leader: LEADER.into(),
        epoch: 7,
        truncate_to: 0,
        entries: vec![],
    };
    let mut batch = AppendBatch::new(empty());
    for _ in 1..64 {
        assert!(batch.try_push(empty()).is_ok());
    }
    assert!(
        batch.try_push(empty()).is_err(),
        "public batch admission bypassed the 64-frame serve bound"
    );
    assert_eq!(batch.frame_count(), 64);
}

#[test]
fn transport_charges_survive_waiter_drop_and_release_after_the_last_copy() {
    let mut budget = work::Transport::default();
    let request = Arc::new(request(1, 4096));
    let frame = encode_append(&request).len();
    let hedge = request.clone();
    assert!(budget.reserve(&request, 2));
    drop(request);
    assert_eq!(budget.usage(), (5 * frame, 5 * frame, 1));
    drop(hedge);
    assert_eq!(budget.usage(), (0, 5 * frame, 0));
}

#[test]
fn follower_spool_refunds_only_on_removal_and_rebuilds_from_disk() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("1-1.batch");
    DirectFileSystem.write(&path, &[0; 32])?;
    // Nobody counts what a crash left of an append, so it may not stay.
    let staged = directory.path().join(STAGED_BATCH);
    DirectFileSystem.write(&staged, &[0; 64])?;
    let mut spool = work::Spool::recover(&DirectFileSystem, directory.path())?;
    assert!(DirectFileSystem.metadata(&staged).is_err());
    let second = directory.path().join("2-2.batch");
    assert!(!spool.reserve(&second, 1 << 30));
    assert!(spool.reserve(&second, (1 << 30) - 32));
    assert!(!spool.reserve(&second, u64::MAX));
    DirectFileSystem.remove_file(&path)?;
    spool.removed(&path);
    spool.removed(&path);
    assert!(spool.reserve(&second, 1 << 30));
    assert!(!spool.reserve(&path, 1));
    Ok(())
}

#[test]
fn fleet_replies_require_the_fragment_and_contiguous_end_even_on_success() {
    for ok in [true, false] {
        for epoch in [None, Some(6), Some(7), Some(8)] {
            for end in [10, 11, 12] {
                let answer = AppendSend::Answered(AppendResp { ok, epoch, end });
                assert_eq!(send_confirms(7, 11, &answer), epoch == Some(7) && end >= 11);
            }
        }
    }
}

#[test]
fn saturation_bounds_queued_and_replayed_frames_independently_of_disk() {
    let mut budget = work::Transport::default();
    let mut pending = Vec::new();
    for seq in 1..=32 {
        let req = Arc::new(request(seq, 1024));
        assert!(budget.reserve(&req, 2));
        pending.push(req);
    }
    let extra = Arc::new(request(33, 1024));
    assert!(!budget.reserve(&extra, 2));
    let (used, peak, jobs) = budget.usage();
    assert_eq!((used, jobs), (5 * 32 * encode_append(&extra).len(), 32));
    pending.pop();
    assert!(budget.reserve(&extra, 2));
    drop((pending, extra));
    assert_eq!(budget.usage(), (0, peak, 0));
    let req = Arc::new(request(1, 8 << 20));
    for _ in 0..6 {
        assert!(budget.reserve(&req, 2));
    }
    assert!(!budget.reserve(&req, 2));
    let peak = budget.usage().1;
    assert!((240 << 20..=256 << 20).contains(&peak));
    drop(req);
    assert_eq!(budget.usage(), (0, peak, 0));
}

#[tokio::test]
async fn saturation_retains_entered_work_until_domain_shutdown() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let pool = WorkPool::new(256);
    let (release, hold) = std::sync::mpsc::channel();
    let (entered, ready) = tokio::sync::oneshot::channel();
    domain
        .run(async {
            let permit = pool.reserve(256).unwrap();
            let worker = crate::asyncrt::blocking(move || {
                let _permit = permit;
                let _ = entered.send(());
                let _ = hold.recv();
            });
            let mut worker = Box::pin(worker);
            match futures_util::future::select(ready, &mut worker).await {
                futures_util::future::Either::Left((Ok(()), _)) => {}
                _ => panic!("worker exited before release"),
            }
            drop(worker);
            assert!(pool.reserve(1).is_none());
            assert_eq!(pool.sample()["bytes"], 256);
            release.send(()).unwrap();
        })
        .await?;
    domain.shutdown().await;
    let sample = pool.sample();
    assert_eq!(sample["bytes"], 0);
    assert_eq!(sample["jobs"], 0);
    assert_eq!(sample["peak"], 256);
    Ok(())
}

#[test]
fn receiver_pressure_bounds_slots_and_expires() {
    let receiver = work::Receiver::default();
    let slots = (0..32)
        .map(|_| receiver.enter().unwrap())
        .collect::<Vec<_>>();
    assert!(receiver.enter().is_none());
    assert_eq!(receiver.declined(), 1);
    receiver.completed(50, 5000, 3000);
    let spool = work::Spool::default();
    assert_eq!(receiver.sample(50, &spool), [0, 1000, 3000, 32]);
    drop(slots);
    assert_eq!(receiver.sample(5050, &spool), [0; 4]);
    assert!(receiver.enter().is_some());
}

/// Count the writes that reach the socket: each one is a system call here
/// and, without Nagle's algorithm, a packet and a wake for the peer.
struct CountWrites(tokio::io::DuplexStream, Arc<std::sync::atomic::AtomicUsize>);

impl CountWrites {
    fn count(
        &self,
        written: std::task::Poll<std::io::Result<usize>>,
    ) -> std::task::Poll<std::io::Result<usize>> {
        if written.is_ready() {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        written
    }
}

impl tokio::io::AsyncRead for CountWrites {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_read(cx, buffer)
    }
}

impl tokio::io::AsyncWrite for CountWrites {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let written = std::pin::Pin::new(&mut self.0).poll_write(cx, bytes);
        self.count(written)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        slices: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let written = std::pin::Pin::new(&mut self.0).poll_write_vectored(cx, slices);
        self.count(written)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn a_frame_and_a_burst_of_answers_each_take_one_write() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let store = FollowerStore::new(directory.path(), None, "witness");
            store.persist(
                LEADER,
                FollowerState {
                    fragment_epoch: 7,
                    base: 0,
                    end: 0,
                    sealed_to: 0,
                },
            )?;
            let writes = || Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let taken = |count: &Arc<std::sync::atomic::AtomicUsize>| {
                count.load(std::sync::atomic::Ordering::Relaxed)
            };
            let (client, server) = tokio::io::duplex(1 << 20);
            let (sent, answered) = (writes(), writes());
            let mut client = CountWrites(client, sent.clone());
            for seq in 1..=5 {
                write_frame(&mut client, &encode_append(&request(seq, 100))).await?;
            }
            assert_eq!(taken(&sent), 5, "a frame took more than one write");
            client.shutdown().await?;

            // All five frames have arrived, so one sync and one write answer them.
            serve_log_stream(CountWrites(server, answered.clone()), Arc::new(store)).await?;
            assert_eq!(taken(&answered), 1, "the answers did not share a write");
            for _ in 0..5 {
                let payload = read_frame(&mut client).await?.expect("five answers");
                let reply: AppendResp = serde_json::from_slice(&payload)?;
                assert!(reply.ok && reply.end == 5);
            }
            assert!(read_frame(&mut client).await?.is_none());
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}
