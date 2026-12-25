// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::node_log::{
    decode_append, encode_lane_append, member_lane, AppendReq, AppendResp, Entry, FollowerState,
    FollowerStore, HedgeMode, LaneTuning, LogTransport, Member, TailReq,
};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

const LEADER: &str = "leader/11111111111111111111111111111111/generation";

fn job(seq: u64) -> (LaneJob, oneshot::Receiver<Option<(String, u64)>>) {
    let (resp, rx) = oneshot::channel();
    let req = Arc::new(AppendReq {
        leader: LEADER.into(),
        epoch: 7,
        truncate_to: seq - 1,
        entries: vec![Entry {
            seq,
            cell: "cell".into(),
            cell_epoch: 3,
            txid: seq,
            bytes: seq.to_le_bytes().to_vec(),
        }],
    });
    (
        LaneJob {
            req,
            enqueued: 0,
            bytes: 8,
            resp,
        },
        rx,
    )
}

#[tokio::test]
async fn drain_keeps_the_first_incompatible_round_in_order() {
    for change in 0..4 {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut next = job(2).0;
        let req = Arc::get_mut(&mut next.req).unwrap();
        match change {
            0 => req.leader.push('b'),
            1 => req.epoch += 1,
            2 => req.entries[0].seq = 4,
            _ => req.entries.clear(),
        }
        let expected = next.req.clone();
        tx.send(job(1).0).unwrap();
        tx.send(next).unwrap();
        drop(tx);
        let mut carry = None;
        let first = LaneBatch::receive(&mut rx, &mut carry).await.unwrap();
        assert_eq!(first.entry_count(), 1);
        let second = LaneBatch::receive(&mut rx, &mut carry).await.unwrap();
        assert!(Arc::ptr_eq(&expected, &second.first.req));
        assert!(LaneBatch::receive(&mut rx, &mut carry).await.is_none());
    }
}

#[tokio::test]
async fn limits_include_wire_overhead_and_leave_the_next_round_queued() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    for n in 1..=SERVE_BATCH_FRAMES as u64 + 1 {
        tx.send(job(n).0).unwrap();
    }
    let batch = LaneBatch::receive(&mut rx, &mut None).await.unwrap();
    assert_eq!(batch.entry_count(), SERVE_BATCH_FRAMES);
    let next = rx.try_recv().unwrap();
    let cost = committed_entry_bytes(&next.req.entries).unwrap();
    assert_eq!(
        batch.extended_size(STREAM_FRAME_CAP - cost, &next),
        Some(STREAM_FRAME_CAP)
    );
    assert_eq!(
        batch.extended_size(STREAM_FRAME_CAP - cost + 1, &next),
        None
    );
    assert_eq!(batch.extended_size(usize::MAX, &next), None);
}

#[tokio::test]
async fn one_commit_recovers_all_entries_with_the_oldest_watermark() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let store = FollowerStore::new(dir.path(), None, "witness");
            store.persist(
                LEADER,
                FollowerState {
                    fragment_epoch: 7,
                    ..Default::default()
                },
            )?;
            let (tx, mut rx) = mpsc::unbounded_channel();
            for n in 1..=4 {
                tx.send(job(n).0).unwrap();
            }
            let batch = LaneBatch::receive(&mut rx, &mut None).await.unwrap();
            let body = encode_lane_append(&batch.first.req, &batch.following);
            let request = decode_append(&body)?;
            assert_eq!(request.truncate_to, 0);
            let reply = store.append(request).await;
            assert!(reply.ok && reply.end == 4 && reply.epoch == Some(7));
            drop(store);
            let cold = FollowerStore::new(dir.path(), None, "witness");
            let tail = cold
                .tail(&TailReq {
                    leader: LEADER.into(),
                })
                .await?;
            assert!(tail.range.complete);
            assert_eq!(tail.entries.len(), 4);
            for (i, entry) in tail.entries.iter().enumerate() {
                assert_eq!(entry.seq, i as u64 + 1);
                assert_eq!(entry.bytes, entry.seq.to_le_bytes());
            }
            anyhow::Ok(())
        })
        .await?;
    domain.shutdown().await;
    result
}

struct Peer {
    epoch: Option<u64>,
    end: u64,
}

impl LogTransport for Peer {
    fn post<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        path: &'a str,
        body: Vec<u8>,
        _: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            assert_eq!(path, "/peer/log/append");
            let request = decode_append(&body)?;
            assert_eq!(request.entries.len(), 3);
            Ok(serde_json::to_vec(&AppendResp {
                ok: true,
                epoch: self.epoch,
                end: self.end,
            })?
            .into())
        })
    }
}

#[tokio::test]
async fn one_shot_lane_requires_the_whole_range_and_epoch_before_credit() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    domain
        .run(async {
            for (epoch, end, expected) in [
                (Some(7), 3, true),
                (Some(7), 2, false),
                (Some(8), 4, false),
                (None, 4, false),
            ] {
                let (tx, rx) = mpsc::unbounded_channel();
                let mut replies = Vec::new();
                for n in 1..=3 {
                    let (job, reply) = job(n);
                    tx.send(job).unwrap();
                    replies.push(reply);
                }
                drop(tx);
                let window = Arc::new(super::super::StreamWindow::new(3, 24, 1));
                for _ in 0..3 {
                    window.submitted(0, 8);
                }
                assert!(!window.admit());
                member_lane(
                    Member {
                        node: "witness".into(),
                        addr: "unused".into(),
                    },
                    Arc::new(Peer { epoch, end }),
                    Arc::new(Default::default()),
                    Arc::new(Mutex::new(Default::default())),
                    LaneTuning {
                        hedge: HedgeMode::Fixed(0),
                        stream: Some((window.clone(), 0)),
                        stream_transport: false,
                    },
                    rx,
                    crate::ltx_repl::StopToken::new(),
                )
                .await;
                assert!(window.admit());
                for rx in replies {
                    assert_eq!(
                        rx.await.unwrap(),
                        expected.then(|| ("witness".to_string(), end))
                    );
                }
            }
        })
        .await?;
    domain.shutdown().await;
    Ok(())
}

#[test]
fn coalesce_only_when_every_started_lane_has_two_queued_rounds() {
    let stats = Arc::new(super::super::latency::Sender::default());
    let flow = CaptureFlow::new(2, stats.clone(), true);
    assert!(!flow.should_coalesce());
    flow.submitted(1);
    flow.submitted(2);
    assert!(!flow.should_coalesce());
    let mut pending = LaneBatch::from(job(1).0);
    pending.first.enqueued = 12;
    let mut second = job(2).0;
    second.enqueued = 19;
    pending.following.push(second);
    flow.dispatched(0, &pending, 20);
    flow.submitted(3);
    // Round 3 contains sequences 3 through 99. One large cut is one
    // queued round. An unstarted lane is not evidence of steady backlog.
    assert!(!flow.should_coalesce());
    flow.dispatched(1, &pending, 20);
    assert!(!flow.should_coalesce());
    flow.submitted(100);
    assert!(flow.should_coalesce());
    flow.dispatched(0, &LaneBatch::from(job(99).0), 21);
    assert!(!flow.should_coalesce());
    flow.submitted(101);
    assert!(flow.should_coalesce());
    let snapshot = stats.snapshot();
    let http = &snapshot["http"];
    assert_eq!(http["capture_yields"], 2);
    assert_eq!(http["oldest_queue"]["bins"][4], 2);
    assert_eq!(http["newest_queue"]["bins"][1], 2);
    assert_eq!(http["rounds"], 5);
    assert_eq!(http["entries"], 5);
    // A replacement ensemble must not inherit either lane's prior position.
    let replacement = CaptureFlow::new(2, stats.clone(), true);
    replacement.submitted(101);
    replacement.dispatched(0, &pending, 20);
    assert!(!replacement.should_coalesce());
    let windowed = CaptureFlow::new(1, stats, false);
    windowed.dispatched(0, &pending, 20);
    windowed.submitted(101);
    assert!(!windowed.should_coalesce());
}

#[tokio::test]
async fn starting_a_batch_neither_confirms_jobs_nor_discards_the_carry() {
    let flow = CaptureFlow::new(1, Default::default(), true);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (first, mut proof) = job(1);
    tx.send(first).unwrap();
    tx.send(job(3).0).unwrap();
    let mut carry = None;
    let first = LaneBatch::receive(&mut rx, &mut carry).await.unwrap();
    flow.dispatched(0, &first, 1);
    flow.submitted(3);
    assert!(flow.should_coalesce());
    assert!(matches!(
        proof.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let next = LaneBatch::receive(&mut rx, &mut carry).await.unwrap();
    assert_eq!(next.last_seq(), 3);
    drop(first);
    assert!(proof.await.is_err());
}

#[tokio::test]
async fn busy_lane_batches_three_singletons_without_granting_early_credit() {
    let flow = CaptureFlow::new(1, Default::default(), true);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let first = LaneBatch::from(job(1).0);
    flow.dispatched(0, &first, 0);
    let mut replies = Vec::new();
    for seq in 2..=4 {
        flow.submitted(seq);
        assert_eq!(flow.should_coalesce(), seq >= 3);
        let (job, response) = job(seq);
        tx.send(job).unwrap();
        replies.push(response);
    }
    assert!(flow.should_coalesce());
    let next = LaneBatch::receive(&mut rx, &mut None).await.unwrap();
    assert_eq!(next.entry_count(), 3);
    assert_eq!(next.last_seq(), 4);
    flow.dispatched(0, &next, 10);
    assert!(!flow.should_coalesce());
    for mut response in replies {
        assert!(matches!(
            response.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
}
