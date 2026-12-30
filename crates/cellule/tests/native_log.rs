// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Caller-owned log transports, real follower proofs, and crash recovery.
#![allow(clippy::disallowed_methods)]
#[path = "support/log_recovery.rs"]
mod log_recovery;

#[path = "support/log_follower_loss.rs"]
mod log_follower_loss;

#[path = "support/log_follower_metadata.rs"]
mod log_follower_metadata;

#[path = "support/log_bundle_fault.rs"]
mod log_bundle_fault;

#[path = "support/log_startup_gc.rs"]
mod log_startup_gc;

#[path = "support/log_shutdown_publication.rs"]
mod log_shutdown_publication;
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use cellule::bucket::Bucket;
use cellule::ltx_repl::Shipper;
use cellule::ltx_replication::Replication;
use cellule::node_log::{
    decode_append, encode_tail_resp, serve_log_stream, serve_tail_stream, DurabilityOwner,
    FollowerStore, NodeLogManager, OwnLog, SealReq, TailReq,
};
use cellule::ownership_store::BucketOwnership;
use cellule::replication::ActivationOptions;
use cellule::sdk::{
    ExecutionDomain, HedgeMode, LogOptions, LogStreamIo, LogTransport, LogWindowOptions,
    ReplicaStorage, ReplicaStorageOptions, ReplicationOptions,
};
use cellule_logic::{CasGuard, LeaseCasOutcome, NodeLeaseRecord};
use futures_util::TryStreamExt;
use log_bundle_fault::BundleFault;
use object_store::{
    throttle::{ThrottleConfig, ThrottledStore},
    ObjectStore,
};
use std::{
    path::Path,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::mpsc;

const CELL: &str = "Account:shared-business-id";
const TTL: u64 = 1_000;

async fn lease_writer(
    domain: &ExecutionDomain,
    ownership: Arc<BucketOwnership>,
    addr: &str,
) -> Result<mpsc::UnboundedSender<()>> {
    lease_writer_with_gate(domain, ownership, addr, None).await
}

async fn lease_writer_with_gate(
    domain: &ExecutionDomain,
    ownership: Arc<BucketOwnership>,
    addr: &str,
    mut gate: Option<Arc<log_shutdown_publication::PublicationGate>>,
) -> Result<mpsc::UnboundedSender<()>> {
    let lineage = domain.run(ownership.prepare_lineage()).await??.to_owned();
    let generation = ownership.process_generation().unwrap().to_owned();
    let (send, mut receive) = mpsc::unbounded_channel();
    let addr = addr.to_owned();
    domain
        .run(async move {
            let node = addr.split(':').next().unwrap().to_owned();
            let mut record = NodeLeaseRecord {
                lineage: Some(lineage),
                node,
                addr,
                expires_ms: cellule::ownership_store::now_ms() + TTL,
                peer_protocol: cellule::peer_auth::PROTOCOL_VERSION,
                generation,
                log_state: None,
                etag: String::new(),
            };
            let mut stamped = None;
            let LeaseCasOutcome::Applied { mut etag } = ownership
                .cas_node_lease(CasGuard::Absent, &record, &mut stamped)
                .await
                .map_err(|e| e.into_error())?
            else {
                anyhow::bail!("initial lease was rejected")
            };
            cellule::asyncrt::spawn(async move {
                loop {
                    let wake = futures_util::future::select(
                        Box::pin(receive.recv()),
                        Box::pin(tokio::time::sleep(Duration::from_millis(TTL / 3))),
                    )
                    .await;
                    if matches!(wake, futures_util::future::Either::Left((None, _))) {
                        return Ok::<_, anyhow::Error>(());
                    }
                    if gate
                        .as_ref()
                        .is_some_and(|gate| gate.requested.load(Ordering::SeqCst))
                    {
                        let gate = gate.take().unwrap();
                        gate.entered.add_permits(1);
                        gate.release.acquire().await?.forget();
                    }
                    record.expires_ms = cellule::ownership_store::now_ms() + TTL;
                    let LeaseCasOutcome::Applied { etag: applied } = ownership
                        .cas_node_lease(CasGuard::Match(etag), &record, &mut stamped)
                        .await
                        .map_err(|e| e.into_error())?
                    else {
                        anyhow::bail!("lease renewal was rejected")
                    };
                    etag = applied;
                }
            })
            .detach();
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    Ok(send)
}

struct Transport {
    owner: Arc<cellule::host_services::HostServices>,
    follower_domain: Arc<ExecutionDomain>,
    follower: Arc<FollowerStore>,
    follower_node: String,
    _follower_lease: mpsc::UnboundedSender<()>,
    appends: AtomicUsize,
    streams: AtomicUsize,
}

impl LogTransport for Transport {
    fn post<'a>(
        &'a self,
        node: &'a str,
        _: &'a str,
        path: &'a str,
        body: Vec<u8>,
        _: Option<Duration>,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Bytes>> + Send + 'a>> {
        Box::pin(async move {
            assert!(Arc::ptr_eq(&self.owner, &cellule::asyncrt::services()));
            ensure!(node == self.follower_node, "unexpected peer");
            self.follower_domain
                .run(async {
                    match path {
                        "/peer/log/append" => {
                            self.appends.fetch_add(1, Ordering::SeqCst);
                            Ok(serde_json::to_vec(
                                &self.follower.append(decode_append(&body)?).await,
                            )?
                            .into())
                        }
                        "/peer/log/seal" => Ok(serde_json::to_vec(
                            &self
                                .follower
                                .seal(&serde_json::from_slice::<SealReq>(&body)?)
                                .await?,
                        )?
                        .into()),
                        _ => anyhow::bail!("unexpected log route {path}"),
                    }
                })
                .await?
        })
    }

    fn open_stream<'a>(
        &'a self,
        node: &'a str,
        _: &'a str,
        path: &'a str,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<LogStreamIo>> + Send + 'a>> {
        Box::pin(async move {
            assert!(Arc::ptr_eq(&self.owner, &cellule::asyncrt::services()));
            ensure!(
                node == self.follower_node && matches!(path, "/peer/log/stream" | "/peer/log/tail")
            );
            let tail = path == "/peer/log/tail";
            if !tail {
                self.streams.fetch_add(1, Ordering::SeqCst);
            }
            let (client, server) = tokio::io::duplex(64 * 1024);
            let follower = self.follower.clone();
            self.follower_domain
                .spawn(async move {
                    if tail {
                        serve_tail_stream(server, follower).await
                    } else {
                        serve_log_stream(server, follower).await
                    }
                })?
                .detach();
            Ok(Box::new(client) as LogStreamIo)
        })
    }
}

struct Pair {
    domain: Arc<ExecutionDomain>,
    replica: Replication,
    log: Arc<NodeLogManager>,
    owner: DurabilityOwner,
    transport: Arc<Transport>,
    bucket: Arc<Bucket>,
    session: String,
    bundle_fault: Arc<BundleFault>,
}

async fn pair(shared: &Path, directory: &Path, id: &str, policy: LogOptions) -> Result<Pair> {
    pair_with_proof(shared, directory, id, policy, None, true).await
}

async fn pair_with_proof(
    shared: &Path,
    directory: &Path,
    id: &str,
    policy: LogOptions,
    append_hold: Option<Arc<log_startup_gc::AppendHold>>,
    recruit: bool,
) -> Result<Pair> {
    pair_with_publication_gate(shared, directory, id, policy, append_hold, recruit, None).await
}

async fn pair_with_publication_gate(
    shared: &Path,
    directory: &Path,
    id: &str,
    policy: LogOptions,
    append_hold: Option<Arc<log_startup_gc::AppendHold>>,
    recruit: bool,
    gate: Option<Arc<log_shutdown_publication::PublicationGate>>,
) -> Result<Pair> {
    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let follower_domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let follower_cleanup = follower_domain.clone();
    let setup = async {
        let leader = format!("leader-{id}");
        let generation = if append_hold.is_some() {
            cellule::sdk::PeerProbeSigner::generate().public_key_hex()
        } else {
            format!("generation-{id}")
        };
        let follower_node = format!("follower-{id}");
        let mut bucket = Bucket::open_dev(shared)?;
        bucket.prefix = format!("fleets/{id}/");
        let bucket = Arc::new(bucket);
        let ownership = Arc::new(
            BucketOwnership::new(
                (*bucket).clone(),
                (*bucket).clone(),
                leader.clone(),
                generation.clone(),
            )
            .with_lease_ttl_ms(TTL),
        );
        let follower_ownership = Arc::new(
            BucketOwnership::new(
                (*bucket).clone(),
                (*bucket).clone(),
                follower_node.clone(),
                if append_hold.is_some() {
                    cellule::sdk::PeerProbeSigner::generate().public_key_hex()
                } else {
                    format!("follower-generation-{id}")
                },
            )
            .with_lease_ttl_ms(TTL),
        );
        let publish = lease_writer_with_gate(
            &domain,
            ownership.clone(),
            &format!("{leader}:1234"),
            gate.clone(),
        )
        .await?;
        let follower_lease = lease_writer(
            &follower_domain,
            follower_ownership,
            &format!("{follower_node}:1234"),
        )
        .await?;
        let follower = follower_domain
            .run(async {
                Arc::new(FollowerStore::new(
                    &directory.join(format!("follower-{id}")),
                    Some(bucket.clone()),
                    &follower_node,
                ))
            })
            .await?;
        let transport = Arc::new(Transport {
            owner: domain.services(),
            follower_domain,
            follower,
            follower_node,
            _follower_lease: follower_lease,
            appends: AtomicUsize::new(0),
            streams: AtomicUsize::new(0),
        });
        let session = ownership.log_session()?;
        let bundle_fault = BundleFault::new(
            bucket.store.clone(),
            format!("{}log/{session}/bundle/", bucket.prefix),
        );
        let mut log_bucket = (*bucket).clone();
        if append_hold.is_none() {
            log_bucket.store = bundle_fault.clone();
        }
        let bucket_proof = append_hold.is_some();
        let manager_transport: Arc<dyn LogTransport> = match append_hold {
            Some(hold) => Arc::new(log_startup_gc::HeldTransport {
                base: transport.clone(),
                hold,
            }),
            None => transport.clone(),
        };
        let prepared = domain
            .run(async {
                let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
                    bucket.store.clone(),
                    ThrottleConfig {
                        wait_put_per_call: Duration::from_secs(60),
                        ..Default::default()
                    },
                ));
                let replica = Replication::start(
                    &directory.join(format!("leader-{id}")),
                    ReplicaStorage::new(
                        store,
                        ReplicaStorageOptions {
                            prefix: bucket.prefix.clone(),
                            ..Default::default()
                        },
                    )?,
                    ReplicationOptions {
                        flush_interval: if bucket_proof {
                            Duration::from_millis(1)
                        } else {
                            Duration::from_secs(3600)
                        },
                        compaction: None,
                        hydrate_bytes_per_second: 0,
                        ..Default::default()
                    },
                )?;
                let log = Arc::new(NodeLogManager::new(
                    &session,
                    Arc::new(log_bucket),
                    Arc::new(OwnLog {
                        ownership,
                        nudge: Box::new(move || {
                            if let Some(gate) = &gate {
                                if gate.armed.swap(false, Ordering::SeqCst) {
                                    gate.requested.store(true, Ordering::SeqCst);
                                }
                            }
                            let _ = publish.send(());
                        }),
                        write_lock: tokio::sync::Mutex::new(()),
                    }),
                    replica.ltx(),
                    manager_transport,
                    policy,
                )?);
                log.recover_self().await?;
                let owner = DurabilityOwner::new(log.clone(), true);
                if recruit {
                    log.maintain().await?;
                    ensure!(log.healthy() && log.ensemble_width() == 1);
                }
                Ok::<_, anyhow::Error>((replica, log, owner))
            })
            .await;
        let (replica, log, owner) = prepared??;
        Ok::<Pair, anyhow::Error>(Pair {
            domain: domain.clone(),
            replica,
            log,
            owner,
            transport,
            bucket,
            session,
            bundle_fault,
        })
    }
    .await;
    if setup.is_err() {
        domain.shutdown().await;
        follower_cleanup.shutdown().await;
    }
    setup
}

async fn write(pair: &Pair, value: i64, fresh: bool) -> Result<()> {
    pair.domain
        .run(async {
            let activated = pair
                .replica
                .ltx()
                .activate(ActivationOptions {
                    cell: CELL,
                    epoch: 1,
                    fresh,
                    took_over: false,
                    resume_local: !fresh,
                    prior: None,
                })
                .await?;
            let connection = rusqlite::Connection::open(&activated.path)?;
            connection.execute_batch("CREATE TABLE IF NOT EXISTS accounts(value INTEGER)")?;
            connection.execute("INSERT INTO accounts VALUES (?1)", [value])?;
            drop(connection);
            let proof = tokio::time::timeout(
                Duration::from_secs(5),
                pair.replica.ltx().handoff_wait(CELL, 1),
            ).await.with_context(|| format!(
                "five-second follower proof for session={} value={value} fresh={fresh}", pair.session
            ))??;
            if proof != cellule_logic::ProofSource::Fleet {
                let tail = pair.transport.follower_domain.run(pair.transport.follower.tail(&TailReq { leader: pair.session.clone() })).await??;
                let wal = std::fs::metadata(format!("{}-wal", activated.path.display())).map(|metadata| metadata.len());
                let local = rusqlite::Connection::open_with_flags(&activated.path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                let rows: (i64, i64) = local.query_row("SELECT count(*),sum(value) FROM accounts", [], |row| Ok((row.get(0)?,row.get(1)?)))?;
                let bundles = pair.bucket.list(&format!("log/{}/", pair.session)).await?.into_iter().map(|object| object.location.to_string()).collect::<Vec<_>>();
                anyhow::ensure!(bundles.len() <= 100, "fixture bundle inventory exceeded bound");
                anyhow::bail!("real follower fsyncs must prove the write while bucket uploads are delayed: proof={proof:?}; wal={wal:?}; rows={rows:?}; follower_range={:?}; follower_entries={}; bundle_paths={bundles:?}", tail.range, tail.entries.len());
            }
            if pair.bundle_fault.refused() > 0 {
                eprintln!("FOLLOWER_ONLY_PROOF session={} refused_bundles={} proof={proof:?}", pair.session, pair.bundle_fault.refused());
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_log_hosts_prove_follower_writes_and_recover_after_leader_loss() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let shared = directory.path().join("shared-objects.sqlite");
    let a = pair(
        &shared,
        directory.path(),
        "a",
        LogOptions {
            hedge: HedgeMode::Fixed(0),
            pipeline_depth: 2,
            record_publish_timeout: Duration::from_secs(2),
            ..Default::default()
        },
    )
    .await
    .context("create first independent host")?;
    let b = pair(
        &shared,
        directory.path(),
        "b",
        LogOptions {
            hedge: HedgeMode::Fixed(0),
            window: Some(LogWindowOptions {
                max_appends: 3,
                max_bytes: 8 << 20,
            }),
            ordered_streams: true,
            record_publish_timeout: Duration::from_secs(3),
            ..Default::default()
        },
    )
    .await;
    if b.is_err() {
        a.domain.shutdown().await;
        a.transport.follower_domain.shutdown().await;
    }
    let b = b.context("create second independent host")?;
    let a_domain = a.domain.clone();
    let b_domain = b.domain.clone();
    let a_follower = a.transport.follower_domain.clone();
    let b_follower = b.transport.follower_domain.clone();
    let recovery = ExecutionDomain::new(tokio::runtime::Handle::current());
    // Preserve the original crash cut, but always join every domain before
    // this fixture's temporary directory can be removed, including on error.
    let outcome = async {
        assert_eq!(a.log.pipeline(), 2);
        assert_eq!(b.log.pipeline(), 3);
        write(&a, 11, true)
            .await
            .context("initial write on first host")?;
        write(&b, 22, true)
            .await
            .context("initial write on second host")?;
        for pair in [&a, &b] {
            pair.domain
                .run(async {
                    let objects = pair.bucket.store.list(None).try_collect::<Vec<_>>().await?;
                    ensure!(
                        !objects.iter().any(|o| o
                            .location
                            .as_ref()
                            .starts_with(&format!("{}cells/", pair.bucket.prefix))),
                        "bucket upload must not be credited as the follower proof"
                    );
                    let tail = pair
                        .transport
                        .follower_domain
                        .run(pair.transport.follower.tail(&TailReq {
                            leader: pair.session.clone(),
                        }))
                        .await??;
                    ensure!(
                        tail.range.complete && !tail.entries.is_empty(),
                        "actual follower disk must retain the LTX rows"
                    );
                    let (lease, _) = pair
                        .bucket
                        .get(&format!(
                            "nodes/{}.json",
                            pair.session.split('/').next().unwrap()
                        ))
                        .await?
                        .unwrap();
                    let lease: serde_json::Value = serde_json::from_slice(&lease)?;
                    assert!(lease.get("ownership_index_generation").is_none());
                    assert_eq!(lease["generation"], pair.session.split('/').nth(2).unwrap());
                    assert_eq!(lease["log"]["may_have_fleet_acks"], true);
                    Ok::<_, anyhow::Error>(())
                })
                .await??;
        }
        assert!(a.transport.appends.load(Ordering::SeqCst) > 0);
        assert_eq!(a.transport.streams.load(Ordering::SeqCst), 0);
        assert!(b.transport.streams.load(Ordering::SeqCst) > 0);
        assert_eq!(b.transport.appends.load(Ordering::SeqCst), 0);
        // Simulate a crashed embedded process: cancel its work without a seal or
        // a durability drain. Its follower remains alive in a separate domain.
        a.domain.shutdown().await;
        drop(a.owner);
        write(&b, 23, false)
            .await
            .context("second host write after first host crash")?;
        recovery
            .run(async {
                let replica = Replication::start(
                    &directory.path().join("recovery-a"),
                    ReplicaStorage::new(
                        a.bucket.store.clone(),
                        ReplicaStorageOptions {
                            prefix: a.bucket.prefix.clone(),
                            ..Default::default()
                        },
                    )?,
                    ReplicationOptions {
                        compaction: None,
                        ..Default::default()
                    },
                )?;
                let lease = Arc::new(
                    BucketOwnership::new(
                        (*a.bucket).clone(),
                        (*a.bucket).clone(),
                        "recovery-a".into(),
                        "recovery-generation-a".into(),
                    )
                    .with_lease_ttl_ms(TTL),
                );
                let transport = Arc::new(Transport {
                    owner: recovery.services(),
                    follower_domain: a.transport.follower_domain.clone(),
                    follower: a.transport.follower.clone(),
                    follower_node: a.transport.follower_node.clone(),
                    _follower_lease: a.transport._follower_lease.clone(),
                    appends: AtomicUsize::new(0),
                    streams: AtomicUsize::new(0),
                });
                lease.prepare_lineage().await?;
                let log = Arc::new(NodeLogManager::new(
                    &lease.log_session()?,
                    a.bucket.clone(),
                    Arc::new(OwnLog {
                        ownership: lease.clone(),
                        nudge: Box::new(|| {}),
                        write_lock: tokio::sync::Mutex::new(()),
                    }),
                    replica.ltx(),
                    transport,
                    LogOptions::default(),
                )?);
                let mut owner = DurabilityOwner::new(log.clone(), false);
                let leader = a.session.split('/').next().unwrap();
                let previous = lease.read_node_lease(leader).await?.unwrap();
                let wait = previous
                    .expires_ms
                    .saturating_sub(cellule::ownership_store::now_ms());
                tokio::time::sleep(Duration::from_millis(wait + 1)).await;
                tokio::time::timeout(Duration::from_secs(5), log.recover(&a.session))
                    .await
                    .context("five-second predecessor recovery")??;
                let snapshot = replica
                    .restore_snapshot(CELL)
                    .await?
                    .expect("the follower's committed state must restore");
                let connection = rusqlite::Connection::open(snapshot.path())?;
                assert_eq!(
                    connection
                        .query_row::<i64, _, _>("SELECT value FROM accounts", [], |r| r.get(0))?,
                    11
                );
                drop(connection);
                let (wire, _) = a
                    .bucket
                    .get(&format!("nodes/{leader}.json"))
                    .await?
                    .unwrap();
                let wire: serde_json::Value = serde_json::from_slice(&wire)?;
                assert_eq!(wire["log"]["state"], "sealed");
                owner.shutdown_local().await;
                Ok::<_, anyhow::Error>(())
            })
            .await??;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    recovery.shutdown().await;
    a_domain.shutdown().await;
    b_domain.shutdown().await;
    a_follower.shutdown().await;
    b_follower.shutdown().await;
    outcome
}

#[test]
fn unreadable_retained_bundle_cannot_be_certified_as_an_empty_fold() -> Result<()> {
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let directory = tempfile::tempdir()?;
        let mut pair = pair(
            &directory.path().join("fleet.sqlite"),
            directory.path(),
            "corrupt",
            LogOptions::default(),
        )
        .await?;
        let key = format!("log/{}/bundle/e1-00000000.ltxb", pair.session);
        let verdicts = pair
            .domain
            .run(async {
                pair.bucket
                    .put(&key, b"damaged retained bundle".to_vec())
                    .await?;
                let first = pair.log.uncovered_bundle_rows().await;
                let second = pair.log.uncovered_bundle_rows().await;
                let record = format!("log/{}.bundle-e1-00000000.ltxb.loss.json", pair.session);
                let (body, _) = pair
                    .bucket
                    .get(&record)
                    .await?
                    .context("missing corruption record")?;
                let recorded: serde_json::Value = serde_json::from_slice(&body)?;
                // A cached diagnostic is not a successful drain proof. Exercise
                // the real close caller as well as the diagnostic collector.
                let node_key = format!("nodes/{}.json", pair.session.split('/').next().unwrap());
                let (before, _) = pair.bucket.get(&node_key).await?.context("missing live node")?;
                let before: serde_json::Value = serde_json::from_slice(&before)?;
                let active = pair.log.healthy();
                pair.log.close_gracefully().await;
                let (after, _) = pair.bucket.get(&node_key).await?.context("missing node after close")?;
                let after: serde_json::Value = serde_json::from_slice(&after)?;
                ensure!(
                    pair.bucket.get(&key).await?.is_some(),
                    "a close that left the log open took a bundle"
                );
                // Remove only the injected private fixture object before joining.
                pair.bucket.delete(&key).await?;
                Ok::<_, anyhow::Error>((first.is_err(), second.is_err(), recorded,
                    active, before["log"].clone(), after["log"].clone()))
            })
            .await;
        let stopped = pair.domain.run(pair.owner.shutdown_local()).await;
        pair.domain.shutdown().await;
        pair.transport.follower_domain.shutdown().await;
        stopped?;
        let verdicts = verdicts??;
        ensure!(verdicts.3 && verdicts.4["state"] == "open",
            "fixture did not establish a real active open log before close");
        ensure!(verdicts.4 == verdicts.5,
            "production graceful close changed the folded log despite retained corruption");
        ensure!(
            verdicts.0 && verdicts.1,
            "unreadable retained bundle was certified as an empty fold, including after its loss record existed"
        );
        ensure!(
            verdicts.2["recovery_blocked"] == true,
            "corruption record permitted recovery to continue"
        );
        Ok(())
    })
}

#[test]
fn explicit_log_policy_survives_unusable_process_environment() -> Result<()> {
    let mut child = std::process::Command::new(std::env::current_exe()?);
    child.args([
        "--exact",
        "independent_log_hosts_prove_follower_writes_and_recover_after_leader_loss",
        "--nocapture",
    ]);
    for setting in [
        "CELLULE_LOG_PIPELINE",
        "CELLULE_LOG_HEDGE_MS",
        "CELLULE_LOG_WINDOW",
        "CELLULE_LOG_WINDOW_BYTES",
        "CELLULE_LOG_TRANSPORT",
        "CELLULE_LOG_EVICT_BUDGET_MS",
        "CELLULE_LOG_EVICT_SUSTAIN_MS",
        "CELLULE_LOG_EVICT_BACKSTOP_MS",
        "CELLULE_LOG_EVICT_QUARANTINE_MS",
    ] {
        child.env(setting, "unusable");
    }
    let output = child.output()?;
    ensure!(
        output.status.success(),
        "explicit log policy consulted process environment:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_construction_rejects_wrong_identity_namespace_domain_and_policy() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut pair = pair(
        &directory.path().join("objects.sqlite"),
        directory.path(),
        "validated",
        LogOptions::default(),
    )
    .await?;
    let ownership = Arc::new(BucketOwnership::new(
        (*pair.bucket).clone(),
        (*pair.bucket).clone(),
        "leader-validated".into(),
        "generation-validated".into(),
    ));
    pair.domain.run(ownership.prepare_lineage()).await??;
    let own = || {
        Arc::new(OwnLog {
            ownership: ownership.clone(),
            nudge: Box::new(|| {}),
            write_lock: tokio::sync::Mutex::new(()),
        })
    };
    pair.domain
        .run(async {
            for session in [
                "leader-validated".to_owned(),
                "leader-validated/generation-validated".to_owned(),
                format!(
                    "leader-validated/{}/wrong-generation",
                    ownership.lineage().unwrap()
                ),
                format!(
                    "wrong-node/{}/generation-validated",
                    ownership.lineage().unwrap()
                ),
                "leader-validated/ffffffffffffffffffffffffffffffff/generation-validated".to_owned(),
                "../00000000000000000000000000000001/generation-validated".to_owned(),
            ] {
                ensure!(NodeLogManager::new(
                    &session,
                    pair.bucket.clone(),
                    own(),
                    pair.replica.ltx(),
                    pair.transport.clone(),
                    LogOptions::default()
                )
                .is_err());
            }
            for options in [
                LogOptions {
                    pipeline_depth: 0,
                    ..Default::default()
                },
                LogOptions {
                    record_publish_timeout: Duration::ZERO,
                    ..Default::default()
                },
                LogOptions {
                    window: Some(LogWindowOptions {
                        max_appends: 0,
                        max_bytes: 10,
                    }),
                    ..Default::default()
                },
                LogOptions {
                    window: Some(LogWindowOptions {
                        max_appends: 2,
                        max_bytes: 0,
                    }),
                    ..Default::default()
                },
            ] {
                ensure!(NodeLogManager::new(
                    &pair.session,
                    pair.bucket.clone(),
                    own(),
                    pair.replica.ltx(),
                    pair.transport.clone(),
                    options
                )
                .is_err());
            }
            let mut wrong_bucket = (*pair.bucket).clone();
            wrong_bucket.prefix = "other-fleet/".into();
            ensure!(NodeLogManager::new(
                &pair.session,
                Arc::new(wrong_bucket),
                own(),
                pair.replica.ltx(),
                pair.transport.clone(),
                LogOptions::default()
            )
            .is_err());
            ensure!(pair.log.recover("leader-validated").await.is_err());
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    pair.transport
        .follower_domain
        .run(async {
            ensure!(NodeLogManager::new(
                &pair.session,
                pair.bucket.clone(),
                own(),
                pair.replica.ltx(),
                pair.transport.clone(),
                LogOptions::default()
            )
            .is_err());
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    pair.domain.run(pair.owner.shutdown_local()).await?;
    pair.domain.shutdown().await;
    pair.transport.follower_domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn command_line_log_policy_validates_and_is_captured_by_the_manager() -> Result<()> {
    const CHILD: &str = "CELLULE_LOG_ADAPTER_CHILD";
    if std::env::var(CHILD).as_deref() == Ok("1") {
        let options = LogOptions::from_env()?;
        assert_eq!(options.pipeline_depth, 5);
        assert_eq!(options.hedge, HedgeMode::Fixed(0));
        assert_eq!(
            options.window,
            Some(LogWindowOptions {
                max_appends: 3,
                max_bytes: 1 << 20
            })
        );
        assert!(options.ordered_streams);
        assert_eq!(options.eviction.backstop_ms, 1_000);
        let directory = tempfile::tempdir()?;
        let mut pair = pair(
            &directory.path().join("objects.sqlite"),
            directory.path(),
            "cli",
            options.clone(),
        )
        .await?;
        for (name, invalid) in [
            ("CELLULE_LOG_PIPELINE", "0"),
            ("CELLULE_LOG_HEDGE_MS", "unusable"),
            ("CELLULE_LOG_WINDOW", "unusable"),
            ("CELLULE_LOG_WINDOW_BYTES", "0"),
            ("CELLULE_LOG_TRANSPORT", "unusable"),
            ("CELLULE_LOG_EVICT_BACKSTOP_MS", "0"),
        ] {
            let previous = std::env::var(name)?;
            std::env::set_var(name, invalid);
            ensure!(LogOptions::from_env().is_err(), "accepted {name}={invalid}");
            assert_eq!(pair.log.options(), &options);
            pair.domain.run(pair.log.maintain()).await??;
            std::env::set_var(name, previous);
        }
        pair.domain.run(pair.owner.shutdown_local()).await?;
        pair.domain.shutdown().await;
        pair.transport.follower_domain.shutdown().await;
        return Ok(());
    }
    let output = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "command_line_log_policy_validates_and_is_captured_by_the_manager",
            "--nocapture",
        ])
        .env_clear()
        .env(CHILD, "1")
        .env("CELLULE_LOG_PIPELINE", "5")
        .env("CELLULE_LOG_HEDGE_MS", "0")
        .env("CELLULE_LOG_WINDOW", "3")
        .env("CELLULE_LOG_WINDOW_BYTES", "1048576")
        .env("CELLULE_LOG_TRANSPORT", "stream")
        .env("CELLULE_LOG_EVICT_BACKSTOP_MS", "1000")
        .output()?;
    ensure!(
        output.status.success(),
        "CLI log adapter failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}
