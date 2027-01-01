// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::node_log::{
    encode_committed_batch, serve_tail_stream, DurabilityOwner, Entry, FollowerState,
    FollowerStore, LogStreamIo, LogTransport, OwnLog,
};
use crate::{
    asyncrt,
    bucket::Bucket,
    ltx_replication::Replication,
    ownership_store::{BucketOwnership, NodeLeaseWire},
    sdk::{ExecutionDomain, LogOptions, ReplicaStorage, ReplicaStorageOptions, ReplicationOptions},
};
use anyhow::ensure;
use bytes::Bytes;
use cellule_ltx::{DirectFileSystem, FileSystem};
use std::{
    path::Path,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::sync::{Barrier, Notify, Semaphore};

#[test]
fn the_window_is_bounded_even_for_an_oversized_ensemble() {
    let ensemble = ["e", "c", "a", "d", "b"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        windows(&ensemble).collect::<Vec<_>>(),
        [vec!["a", "b"], vec!["c", "d"], vec!["e"]]
    );
    assert_eq!(windows(&BTreeSet::new()).count(), 0);
}

#[test]
fn seal_and_tail_must_agree_on_the_complete_range_and_epoch() {
    let seal = SealResp {
        base: Some(2),
        end: 5,
        fragment_epoch: 7,
        held_fragment_epoch: Some(7),
    };
    let range = TailRange {
        base: 2,
        end: 5,
        fragment_epoch: 7,
        complete: true,
    };
    let proof = |seal: &SealResp, range| classify("dead", "peer", 7, seal, range);
    assert!(matches!(proof(&seal, range), Evidence::Complete));
    for bad in [
        TailRange { base: 3, ..range },
        TailRange { end: 4, ..range },
        TailRange {
            fragment_epoch: 8,
            ..range
        },
    ] {
        assert!(matches!(proof(&seal, bad), Evidence::Undecided));
    }
    assert!(matches!(
        proof(
            &seal,
            TailRange {
                complete: false,
                ..range
            }
        ),
        Evidence::Unavailable
    ));
    assert!(matches!(
        proof(
            &SealResp {
                fragment_epoch: 0,
                ..seal
            },
            range
        ),
        Evidence::Undecided
    ));
    assert!(matches!(
        proof(
            &SealResp {
                held_fragment_epoch: Some(6),
                ..seal
            },
            range
        ),
        Evidence::Unavailable
    ));
}

// Both seals must enter together. The first member waits for the second
// member to finish sending before opening its own stream. Serial acquisition
// cannot make progress and completion-order merging picks the wrong payload.
struct Peers {
    stores: [Arc<FollowerStore>; 2],
    seals: Barrier,
    second_sent: Arc<Notify>,
    fail_first: AtomicBool,
    freeze_first: AtomicBool,
    stall: AtomicBool,
    entered: Semaphore,
    slots: Semaphore,
}

impl LogTransport for Peers {
    fn post<'a>(
        &'a self,
        node: &'a str,
        _: &'a str,
        path: &'a str,
        body: Vec<u8>,
        _: Option<Duration>,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Bytes>> + Send + 'a>> {
        Box::pin(async move {
            ensure!(path == "/peer/log/seal");
            self.seals.wait().await;
            if node == "a" && self.freeze_first.load(Ordering::Relaxed) {
                return std::future::pending().await;
            }
            let seal = self.stores[usize::from(node == "b")]
                .seal(&serde_json::from_slice(&body)?)
                .await?;
            Ok(serde_json::to_vec(&seal)?.into())
        })
    }

    fn open_stream<'a>(
        &'a self,
        node: &'a str,
        _: &'a str,
        path: &'a str,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<LogStreamIo>> + Send + 'a>> {
        Box::pin(async move {
            ensure!(path == "/peer/log/tail");
            let _slot = self.slots.try_acquire()?;
            if self.stall.load(Ordering::Relaxed) {
                self.entered.add_permits(1);
                return std::future::pending().await;
            }
            let second = node == "b";
            if !second {
                self.second_sent.notified().await;
                ensure!(!self.fail_first.load(Ordering::Relaxed), "lost sealed tail");
            }
            let (client, server) = tokio::io::duplex(4096);
            let store = self.stores[usize::from(second)].clone();
            let sent = self.second_sent.clone();
            asyncrt::try_spawn(async move {
                let result = serve_tail_stream(server, store).await;
                if second {
                    sent.notify_one();
                }
                result
            })?
            .detach();
            Ok(Box::new(client) as LogStreamIo)
        })
    }
}

fn follower(root: &Path, session: &str, name: &str, byte: u8) -> Result<Arc<FollowerStore>> {
    let path = root.join(name);
    let store = FollowerStore::new(&path, None, name);
    let state = FollowerState {
        fragment_epoch: 7,
        base: 0,
        end: 1,
        sealed_to: 0,
    };
    store.persist(session, state)?;
    let entry = Entry {
        seq: 1,
        cell: "cell".into(),
        cell_epoch: 1,
        txid: 1,
        bytes: vec![byte],
    };
    DirectFileSystem.write(
        &store.dir(session).join("1-1.batch"),
        &encode_committed_batch(state, &[entry]),
    )?;
    Ok(Arc::new(FollowerStore::new(&path, None, name)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_tails_preserve_order_proof_and_cancellation() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = directory.path();
            let bucket = Arc::new(Bucket::open_dev(&root.join("objects.sqlite"))?);
            let ownership = Arc::new(BucketOwnership::new(
                (*bucket).clone(),
                (*bucket).clone(),
                "leader".into(),
                "generation".into(),
            ));
            let lineage = ownership.prepare_lineage().await?.to_owned();
            let session = ownership.log_session()?;
            for node in ["a", "b"] {
                let lease = NodeLeaseWire {
                    discovery: None,
                    profile: None,
                    lineage: lineage.clone(),
                    node: node.into(),
                    addr: "127.0.0.1:1".into(),
                    expires_ms: u64::MAX,
                    probe_public_key: String::new(),
                    peer_protocol: crate::peer_auth::PROTOCOL_VERSION,
                    paced_handoff: false,
                    generation: "original".into(),
                    log: None,
                    load: Default::default(),
                };
                bucket
                    .put(&format!("nodes/{node}.json"), serde_json::to_vec(&lease)?)
                    .await?;
            }
            let peers = Arc::new(Peers {
                stores: [
                    follower(root, &session, "a", 1)?,
                    follower(root, &session, "b", 2)?,
                ],
                seals: Barrier::new(2),
                second_sent: Arc::default(),
                fail_first: false.into(),
                freeze_first: false.into(),
                stall: false.into(),
                entered: Semaphore::new(0),
                slots: Semaphore::new(2),
            });
            let replica = Replication::start(
                &root.join("replica"),
                ReplicaStorage::new(
                    bucket.store.clone(),
                    ReplicaStorageOptions {
                        prefix: bucket.prefix.clone(),
                        ..Default::default()
                    },
                )?,
                ReplicationOptions {
                    compaction: None,
                    ..Default::default()
                },
            )?;
            let manager = Arc::new(NodeLogManager::new(
                &session,
                bucket,
                Arc::new(OwnLog {
                    ownership,
                    nudge: Box::new(|| {}),
                    write_lock: tokio::sync::Mutex::new(()),
                }),
                replica.ltx(),
                peers.clone(),
                LogOptions::default(),
            )?);
            let mut owner = DurabilityOwner::new(manager.clone(), false);
            let result =
                asyncrt::timeout(Duration::from_secs(15), exercise(&manager, &peers)).await;
            owner.shutdown_local().await;
            result.context("follower reads failed to overlap")?
        })
        .await?;
    domain.shutdown().await;
    result
}

async fn exercise(manager: &NodeLogManager, peers: &Peers) -> Result<()> {
    let record = log_tier::LogRecord {
        epoch: 7,
        ensemble: ["a".into(), "b".into()].into(),
        tiered: 0,
        state: log_tier::LogState::Open,
        claimant: None,
        claimed_ms: None,
    };
    let budget = manager.bundle_scan_budget.acquire().await?;
    let rows = || {
        let mut rows = manager.recovery_rows();
        budget.hold_rows(&mut rows);
        rows
    };
    let (live, count) = manager
        .gather_live_members("cell", &record, &budget, rows())
        .await?;
    assert_eq!(count, 2);
    let key = ("cell".to_string(), 1, 1);
    assert_eq!(live.finish()?.next_batch()?[&key].as_ref(), &[1]);
    for peer in &peers.stores {
        assert_eq!(peer.load(&manager.session)?.sealed_to, 0);
    }
    // A member that fails or never answers leaves the other one's proof.
    for (fail, freeze) in [(false, false), (true, false), (false, true)] {
        peers.fail_first.store(fail, Ordering::Relaxed);
        peers.freeze_first.store(freeze, Ordering::Relaxed);
        let sealed = manager
            .gather_sealed_members(
                &manager.session,
                &record,
                0,
                &mut ClaimBeat::new(),
                &budget,
                rows(),
            )
            .await?;
        assert_eq!(sealed.complete, if fail || freeze { 1 } else { 2 });
        assert_eq!(sealed.inconclusive, usize::from(fail || freeze));
        assert_eq!(sealed.rows.finish()?.next_batch()?[&key].as_ref(), &[2]);
    }
    peers.freeze_first.store(false, Ordering::Relaxed);
    peers.stall.store(true, Ordering::Relaxed);
    let mut beat = ClaimBeat::new();
    let pending =
        manager.gather_sealed_members(&manager.session, &record, 0, &mut beat, &budget, rows());
    let entered = peers.entered.acquire_many(2);
    match futures_util::future::select(Box::pin(pending), Box::pin(entered)).await {
        futures_util::future::Either::Left(_) => anyhow::bail!("stalled peers completed"),
        futures_util::future::Either::Right((permit, remaining)) => {
            permit?.forget();
            assert_eq!(peers.slots.available_permits(), 0);
            drop(remaining);
        }
    }
    assert_eq!(peers.slots.available_permits(), 2);
    drop(budget);
    let _next = manager.bundle_scan_budget.acquire().await?;
    Ok(())
}
