// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::super::{recruitment, LogTransport, Member, NodeLogManager, OwnLog};
use super::super::{AppendReq, AppendResp, DurabilityOwner, Entry, FollowerStore, LogOptions};
use super::super::{LEASE_CHANGED, OPEN_ATTEMPTS};
use super::*;
use crate::ownership_store::{now_ms, NodeLogWire};
use cellule_logic::log_evict::{EvictionPolicy, FollowerHealth};
use futures_util::stream::BoxStream;
use object_store::path::Path;
use object_store::{GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore};
use object_store::{PutMultipartOptions, PutOptions, PutPayload, PutResult};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};

fn deployment() -> anyhow::Result<(Profile, NodeLeaseWire)> {
    deployment_of(&["b"])
}

/// Node "a", which may take each of these followers, and the lease of node "b".
fn deployment_of(followers: &[&str]) -> anyhow::Result<(Profile, NodeLeaseWire)> {
    let width = followers.len().min(2);
    let policy = FleetDurabilityPolicy {
        revision: 1,
        minimum_followers: width,
        target_followers: width,
        distinct_zones: true,
        observation_ms: 50,
        max_rows: 10,
        max_bytes: 1024,
        max_age_ms: 100,
        nodes: std::iter::once(&"a")
            .chain(followers)
            .enumerate()
            .map(|(i, &n)| {
                (
                    n.into(),
                    FleetDisk {
                        host: n.into(),
                        zone: n.into(),
                        region: "region".into(),
                        disk: format!("{:032x}", i + 1),
                    },
                )
            })
            .collect(),
    };
    let profile = Profile {
        digest: policy.digest()?,
        policy,
        followers: FollowerPolicy::new(width, width).unwrap(),
        spool: Default::default(),
        receiver: Default::default(),
        commit_buffers: crate::replication_work::Pool::new(1),
    };
    let lease = NodeLeaseWire {
        discovery: None,
        node: "b".into(),
        addr: "worker".into(),
        profile: Some(profile.digest.clone()),
        lineage: profile.policy.nodes["b"].disk.clone(),
        peer_protocol: crate::peer_auth::PROTOCOL_VERSION,
        generation: "generation".into(),
        expires_ms: 200,
        probe_public_key: String::new(),
        paced_handoff: true,
        log: None,
        load: Default::default(),
    };
    Ok((profile, lease))
}

/// The record of a new epoch, before anything is reserved for it.
fn epoch(epoch: u64, followers: &[&str]) -> NodeLogWire {
    NodeLogWire {
        epoch,
        state: "open".into(),
        ensemble: followers.iter().map(|&node| node.into()).collect(),
        binding: None,
        tiered: 0,
        may_have_fleet_acks: false,
        claimant: None,
        claimed_ms: None,
    }
}

/// Open epoch 7 of node "a"'s log in this bucket. Returns the name under which
/// "a" leads it.
async fn open_log(bucket: &Bucket, followers: &[&str]) -> anyhow::Result<(Arc<Profile>, String)> {
    let (mut profile, mut lease) = deployment_of(followers)?;
    profile.policy.observation_ms = 60_000;
    profile.digest = profile.policy.digest()?;
    profile.commit_buffers = crate::replication_work::Pool::new(1 << 20);
    profile.policy.provision(bucket).await?;
    lease.profile = Some(profile.digest.clone());
    lease.expires_ms = u64::MAX;
    lease.load.sampled_ms = now_ms();
    let lease_of = |node: &str| {
        let mut lease = lease.clone();
        lease.node = node.into();
        lease.lineage = profile.policy.nodes[node].disk.clone();
        lease
    };
    let mut owner = lease_of("a");
    for lease in followers.iter().map(|node| lease_of(node)) {
        let key = format!("nodes/{}.json", lease.node);
        bucket.put(&key, serde_json::to_vec(&lease)?).await?;
    }
    bucket
        .put("nodes/a.json", serde_json::to_vec(&owner)?)
        .await?;
    let mut log = epoch(7, followers);
    crate::fleet_admission::prepare(bucket, &profile, "a", &owner.generation, &mut log).await?;
    owner.log = Some(log);
    bucket
        .put("nodes/a.json", serde_json::to_vec(&owner)?)
        .await?;
    let leader = format!("a/{}/{}", owner.lineage, owner.generation);
    Ok((Arc::new(profile), leader))
}

fn frame(leader: &str, seq: u64) -> AppendReq {
    AppendReq {
        leader: leader.into(),
        epoch: 7,
        truncate_to: 0,
        entries: vec![Entry {
            seq,
            cell: "cell".into(),
            cell_epoch: 1,
            txid: seq,
            bytes: vec![7; 100],
        }],
    }
}

/// A store that notes what is read. It answers the read of a disk's admission
/// record only when it has a second one to answer.
#[derive(Debug)]
struct PairedReads {
    store: Arc<dyn ObjectStore>,
    paths: std::sync::Mutex<Vec<String>>,
    pair: tokio::sync::Barrier,
}

impl PairedReads {
    fn of(bucket: &mut Bucket) -> Arc<Self> {
        let reads = Arc::new(Self {
            store: bucket.store.clone(),
            paths: Default::default(),
            pair: tokio::sync::Barrier::new(2),
        });
        bucket.store = reads.clone();
        reads
    }
}

impl std::fmt::Display for PairedReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("paired reads")
    }
}

#[async_trait::async_trait]
impl ObjectStore for PairedReads {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.store.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.paths.lock().unwrap().push(path.to_string());
        if path.as_ref().starts_with("fleet/incoming/") {
            self.pair.wait().await;
        }
        self.store.get_opts(path, options).await
    }

    async fn delete(&self, path: &Path) -> object_store::Result<()> {
        self.store.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.store.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.store.copy_if_not_exists(from, to).await
    }
}

/// The leader gives a follower a fixed time for an append, and closes the
/// ensemble when it passes. The first append of an epoch must not need more
/// round trips to a slow store than every other one.
#[tokio::test]
async fn an_append_reads_the_record_of_its_leader_once() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let mut bucket = Bucket::open_dev(&directory.path().join("objects.sqlite"))?;
            let (profile, leader) = open_log(&bucket, &["b", "c"]).await?;
            let reads = PairedReads::of(&mut bucket);
            let store = FollowerStore::new(directory.path(), Some(Arc::new(bucket)), "b")
                .with_profile(Some(&profile));
            let disk =
                |node: &str| format!("fleet/incoming/{}.json", profile.policy.nodes[node].disk);
            let expected = [disk("b"), disk("c"), "nodes/a.json".into()];
            for seq in 1..=2 {
                let appended = store.append(frame(&leader, seq));
                let limit = std::time::Duration::from_secs(10);
                let answer = crate::asyncrt::timeout(limit, appended)
                    .await
                    .context("the admission records were read one after another")?;
                assert!(answer.ok);
                let mut paths = std::mem::take(&mut *reads.paths.lock().unwrap());
                paths.sort();
                assert_eq!(paths, expected);
            }
            anyhow::Ok(())
        })
        .await;
    domain.shutdown().await;
    result?
}

/// The next renewal of the leader's lease ends a reservation. Its store
/// requests must not add up with the followers.
#[tokio::test]
async fn an_opening_reserves_its_followers_side_by_side() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let mut bucket = Bucket::open_dev(&directory.path().join("objects.sqlite"))?;
            let (profile, _) = open_log(&bucket, &["b", "c"]).await?;
            PairedReads::of(&mut bucket);
            let mut next = epoch(8, &["b", "c"]);
            let reserved =
                crate::fleet_admission::prepare(&bucket, &profile, "a", "generation", &mut next);
            let limit = std::time::Duration::from_secs(10);
            crate::asyncrt::timeout(limit, reserved)
                .await
                .context("one follower waited for the reservation of the other")??;
            ensure!(next.binding.is_some());
            Ok(())
        })
        .await;
    domain.shutdown().await;
    result?
}

/// How long an append of [`Leader`] may hang.
const BACKSTOP_MS: u64 = 100;

/// The other nodes. They refuse every append, apart from those that are silent.
#[derive(Default)]
struct Peers {
    silent: std::sync::Mutex<BTreeSet<String>>,
}

impl LogTransport for Peers {
    fn post<'a>(
        &'a self,
        node: &'a str,
        _: &'a str,
        _: &'a str,
        _: Vec<u8>,
        _: Option<std::time::Duration>,
    ) -> futures_util::future::BoxFuture<'a, anyhow::Result<bytes::Bytes>> {
        let silent = self.silent.lock().unwrap().contains(node);
        Box::pin(async move {
            ensure!(!silent, "{node} does not answer");
            let refusal = AppendResp {
                ok: false,
                end: 0,
                epoch: None,
            };
            Ok(serde_json::to_vec(&refusal)?.into())
        })
    }
}

/// The log of node "a" in a fleet with a policy.
struct Leader {
    bucket: Arc<Bucket>,
    policy: FleetDurabilityPolicy,
    manager: Arc<NodeLogManager>,
    /// As often as this says, an ordinary renewal of the lease lands between
    /// the reservation of the followers and the write that would use it.
    overtaken: Arc<AtomicUsize>,
    peers: Arc<Peers>,
}

/// Run a check on a leader that wants two followers and needs `minimum`. Only
/// the nodes in `live` have a lease.
async fn with_leader<Check: Future<Output = anyhow::Result<()>>>(
    minimum: usize,
    live: &[&str],
    check: impl FnOnce(Leader) -> Check,
) -> anyhow::Result<()> {
    use crate::ltx_replication::Replication;
    use crate::ownership_store::BucketOwnership;
    use crate::sdk::{ReplicaStorage, ReplicaStorageOptions, ReplicationOptions};
    use cellule_logic::{CasGuard, LeaseCasOutcome, NodeLeaseRecord};

    async fn renew(
        ownership: &BucketOwnership,
        guard: CasGuard,
        record: &NodeLeaseRecord,
    ) -> anyhow::Result<String> {
        let renewed = ownership.cas_node_lease(guard, record, &mut None).await;
        match renewed.map_err(|error| error.into_error())? {
            LeaseCasOutcome::Applied { etag } => Ok(etag),
            LeaseCasOutcome::Rejected => anyhow::bail!("the lease write was rejected"),
        }
    }

    let directory = tempfile::tempdir()?;
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let bucket = Arc::new(Bucket::open_dev(&directory.path().join("objects.sqlite"))?);
            let (profile, lease) = deployment_of(&["b", "c", "d", "e", "f"])?;
            let mut policy = profile.policy;
            policy.minimum_followers = minimum;
            policy.observation_ms = 60_000;
            policy.provision(&bucket).await?;
            let digest = policy.digest()?;
            for &node in live {
                let mut lease = lease.clone();
                lease.node = node.into();
                lease.lineage = policy.nodes[node].disk.clone();
                lease.profile = Some(digest.clone());
                lease.expires_ms = u64::MAX;
                lease.load.sampled_ms = now_ms();
                let key = format!("nodes/{node}.json");
                bucket.put(&key, serde_json::to_vec(&lease)?).await?;
            }

            // An operator writes the identity of a disk before the node starts.
            #[allow(clippy::disallowed_methods)]
            let provisioned =
                std::fs::write(directory.path().join("fleet-disk"), &policy.nodes["a"].disk);
            provisioned?;
            let ownership = Arc::new(BucketOwnership::new(
                (*bucket).clone(),
                (*bucket).clone(),
                "a".into(),
                "generation".into(),
            ));
            ownership
                .bind_profile(directory.path(), Some(policy.clone()), false)
                .await?;
            let record = NodeLeaseRecord {
                lineage: Some(ownership.prepare_lineage().await?.to_owned()),
                node: "a".into(),
                addr: "leader".into(),
                expires_ms: now_ms() + 60_000,
                peer_protocol: crate::peer_auth::PROTOCOL_VERSION,
                generation: "generation".into(),
                log_state: None,
                etag: String::new(),
            };
            let mut etag = renew(&ownership, CasGuard::Absent, &record).await?;

            // The writer of the lease.
            let overtaken = Arc::new(AtomicUsize::new(0));
            let (nudge, mut nudged) = tokio::sync::mpsc::unbounded_channel();
            let writer = (ownership.clone(), bucket.clone(), overtaken.clone());
            crate::asyncrt::spawn(async move {
                let (ownership, bucket, overtaken) = writer;
                while nudged.recv().await.is_some() {
                    if overtaken.load(Ordering::SeqCst) > 0 {
                        overtaken.fetch_sub(1, Ordering::SeqCst);
                        let (body, _) = bucket.get("nodes/a.json").await?.context("lease")?;
                        let mut wire: NodeLeaseWire = serde_json::from_slice(&body)?;
                        wire.expires_ms += 1;
                        let body = serde_json::to_vec(&wire)?;
                        let renewed = bucket.put_cas("nodes/a.json", body, Some(&etag)).await?;
                        etag = renewed.context("the renewal lost its guard")?;
                    }
                    etag = renew(&ownership, CasGuard::Match(etag), &record).await?;
                }
                Ok::<_, anyhow::Error>(())
            })
            .detach();

            let replica = Replication::start(
                &directory.path().join("replicas"),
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
            let peers = Arc::new(Peers::default());
            let manager = Arc::new(NodeLogManager::new(
                &ownership.log_session()?,
                bucket.clone(),
                Arc::new(OwnLog {
                    ownership,
                    nudge: Box::new(move || {
                        let _ = nudge.send(());
                    }),
                    write_lock: tokio::sync::Mutex::new(()),
                }),
                replica.ltx(),
                peers.clone(),
                LogOptions {
                    eviction: EvictionPolicy {
                        backstop_ms: BACKSTOP_MS,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )?);
            let mut owner = DurabilityOwner::new(manager.clone(), false);
            let result = check(Leader {
                bucket,
                policy,
                manager,
                overtaken,
                peers,
            })
            .await;
            owner.shutdown_local().await;
            result
        })
        .await;
    domain.shutdown().await;
    result?
}

/// A renewal of the leader's lease ends the reservation of its followers. With
/// a slow store the next pass only meets the next renewal, so one pass has to
/// start over by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_opening_that_a_renewal_overtakes_starts_over_at_once() -> anyhow::Result<()> {
    use crate::fleet_admission::Registry;

    with_leader(2, &["b", "c"], |leader| async move {
        let Leader {
            bucket,
            policy,
            manager,
            overtaken,
            ..
        } = leader;
        overtaken.store(OPEN_ATTEMPTS, Ordering::SeqCst);
        let refused = manager.maintain().await.map_err(|error| error.to_string());
        ensure!(refused == Err(LEASE_CHANGED.into()), "{refused:?}");
        ensure!(manager.ensemble_width() == 0);
        ensure!(overtaken.load(Ordering::SeqCst) == 0);

        overtaken.store(OPEN_ATTEMPTS - 1, Ordering::SeqCst);
        manager.maintain().await?;
        ensure!(manager.ensemble_width() == 2);
        let digest = policy.digest()?;
        for node in ["b", "c"] {
            let disk = &policy.nodes[node].disk;
            let (registry, _) = Registry::read(&bucket, node, disk, &digest).await?;
            ensure!(registry.incoming.len() == 1, "an ended reservation stayed");
        }
        Ok(())
    })
    .await
}

/// Each pass extends the time for which a leader may use its followers. The
/// watch makes its passes rarer when one tells it that a peer is missing, and
/// the ensemble then ran out of time between two of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_that_keeps_a_short_ensemble_does_not_slow_the_watch() -> anyhow::Result<()> {
    with_leader(1, &["b"], |leader| async move {
        for _ in 0..2 {
            leader.manager.maintain().await?;
            ensure!(leader.manager.ensemble_width() == 1);
            ensure!(!leader.manager.peer_shortfall.load(Ordering::SeqCst));
        }
        Ok(())
    })
    .await
}

/// If all followers hang, the leader may be cut off itself, and it waits for
/// one of them to answer. Followers that are gone for good never do, so it
/// takes others, but only those that answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leader_whose_followers_all_vanish_takes_others() -> anyhow::Result<()> {
    takes_others(1, &["b", "c", "d", "e"]).await
}

/// The policy names the silent one of them first, however often it is asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leader_that_needs_two_others_asks_until_both_answer() -> anyhow::Result<()> {
    takes_others(2, &["b", "c", "d", "e", "f"]).await
}

/// Both followers of a leader vanish, and one of the others is silent as well.
async fn takes_others(minimum: usize, live: &'static [&'static str]) -> anyhow::Result<()> {
    with_leader(minimum, live, |leader| async move {
        let Leader { manager, peers, .. } = leader;
        let members = || {
            let current = manager.inner.lock().unwrap().clone();
            let members = current.iter().flat_map(|current| &current.members);
            members
                .map(|member| member.node.clone())
                .collect::<BTreeSet<_>>()
        };
        manager.maintain().await?;
        let lost = members();
        ensure!(lost.len() == 2);
        let mut others: BTreeSet<_> = live.iter().map(|node| node.to_string()).collect();
        others.retain(|node| !lost.contains(node));
        peers.silent.lock().unwrap().extend(lost.clone());
        peers.silent.lock().unwrap().extend(others.pop_first());
        for node in &lost {
            manager.health.lock().unwrap().append_started(node, 0);
        }
        crate::asyncrt::sleep(std::time::Duration::from_millis(BACKSTOP_MS)).await;
        ensure!(manager.evict_gray_followers());
        manager.maintain().await?;
        ensure!(members() == lost, "it did not wait for an answer");

        let search = async {
            while members() == lost {
                crate::asyncrt::sleep(std::time::Duration::from_millis(50)).await;
                manager.maintain().await?;
            }
            anyhow::Ok(())
        };
        crate::asyncrt::timeout(std::time::Duration::from_secs(20), search)
            .await
            .context("it still waits for its lost followers")??;
        ensure!(members() == others);
        Ok(())
    })
    .await
}

#[test]
fn protected_fleet_excludes_stale_topology_and_reused_disk_names() -> anyhow::Result<()> {
    let (profile, mut lease) = deployment()?;
    let mut stale = profile.policy.clone();
    stale.nodes.get_mut("b").unwrap().zone = "old-zone".into();
    lease.load.sampled_ms = 100;
    assert_eq!(profile.expiry(&lease, 100), Some(150));
    assert_eq!(profile.expiry(&lease, 99), None);
    assert_eq!(profile.expiry(&lease, 150), None);
    lease.load.pressured = true;
    assert_eq!(profile.expiry(&lease, 101), None);
    lease.load.pressured = false;
    lease.load.draining = Some(true);
    assert_eq!(profile.expiry(&lease, 101), None);
    lease.load.draining = Some(false);
    for digest in [None, Some(stale.digest()?)] {
        lease.profile = digest;
        assert_eq!(profile.expiry(&lease, 101), None);
    }
    lease.profile = Some(profile.digest.clone());
    lease.lineage = "f".repeat(32);
    assert_eq!(profile.expiry(&lease, 101), None);
    Ok(())
}

/// Nodes "c" and "d" share a zone, so each of them needs "b" for a legal pair.
#[test]
fn a_follower_that_fails_rests_if_the_policy_can_do_without() -> anyhow::Result<()> {
    let (mut profile, mut lease) = deployment_of(&["b", "c"])?;
    let mut disk = profile.policy.nodes["c"].clone();
    disk.host = "d".into();
    disk.disk = format!("{:032x}", 4);
    profile.policy.nodes.insert("d".into(), disk);
    lease.load.sampled_ms = 100;
    let peers = ["b", "c", "d"].map(|node| {
        let mut lease = lease.clone();
        lease.node = node.into();
        lease.lineage = profile.policy.nodes[node].disk.clone();
        lease
    });
    let names = |serving: &[Member], health: &FollowerHealth, mono_ms| {
        let found = recruitment::candidates("a", &peers, &profile, serving, health, 120, mono_ms);
        found.into_keys().collect::<Vec<_>>()
    };
    let policy = EvictionPolicy::default();
    let mut health = FollowerHealth::default();
    assert_eq!(names(&[], &health, 1_000), ["b", "c", "d"]);
    health.append_failed(&policy, "c", 0, 1_000);
    assert_eq!(names(&[], &health, 1_000), ["b", "d"]);
    // Nobody can replace "b". It gets one more try at once, then every few
    // seconds.
    health.append_failed(&policy, "b", 0, 3_000);
    assert_eq!(names(&[], &health, 3_000), ["b", "c", "d"]);
    health.reset(1);
    health.append_failed(&policy, "b", 1, 4_000);
    assert_eq!(names(&[], &health, 4_000), ["c", "d"]);
    assert_eq!(names(&[], &health, 8_000), ["b", "c", "d"]);
    // A follower that serves stays, unless it cannot take appends at all.
    let serving = [Member {
        node: "b".into(),
        addr: "worker".into(),
    }];
    assert_eq!(names(&serving, &health, 4_000), ["b", "c", "d"]);
    health.append_incapable(&policy, "b", 4_000);
    assert_eq!(names(&serving, &health, 4_000), ["c", "d"]);
    Ok(())
}

#[tokio::test]
async fn an_append_that_failed_leaves_its_room_to_others() -> anyhow::Result<()> {
    use super::super::STAGED_BATCH;
    use cellule_ltx::{DirectFileSystem, FileSystem as _};
    let directory = tempfile::tempdir()?;
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let bucket = Arc::new(Bucket::open_dev(&directory.path().join("objects.sqlite"))?);
            let (profile, leader) = open_log(&bucket, &["b"]).await?;
            let store = FollowerStore::new(directory.path(), Some(bucket), "b")
                .with_profile(Some(&profile));
            let append = |seq| store.append(frame(&leader, seq));
            let files = || profile.spool.lock().unwrap().sample()["files"].clone();
            assert!(append(1).await.ok);
            assert_eq!(files(), 1);
            // A directory with this name fails the commit after the batch is written.
            let staged = store.dir(&leader).join(STAGED_BATCH);
            let obstacle = store.dir(&leader).join("state.json.tmp");
            DirectFileSystem.create_dir_all(&obstacle)?;
            assert!(!append(2).await.ok);
            assert_eq!(files(), 1);
            assert!(DirectFileSystem.metadata(&staged).is_err());
            DirectFileSystem.remove_dir_all(&obstacle)?;
            // The charge stays as long as something can still take that room.
            DirectFileSystem.create_dir_all(&staged)?;
            assert!(!append(2).await.ok);
            assert_eq!(files(), 2);
            DirectFileSystem.remove_dir_all(&staged)?;
            assert!(append(2).await.ok);
            assert_eq!(files(), 2);
            anyhow::Ok(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test]
async fn protected_fleet_freeze_races_delayed_publication_and_requires_exclusion(
) -> anyhow::Result<()> {
    use crate::fleet::management::{
        FleetClient, RaftStopProof, RetirementRequest, StopMode, StopProof, StopReceipt,
    };
    use crate::fleet_admission::{self as admission, Registry};
    let directory = tempfile::tempdir()?;
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let bucket = Bucket::open_dev(&directory.path().join("objects.sqlite"))?;
            let (profile, mut target) = deployment()?;
            profile.policy.provision(&bucket).await?;
            target.expires_ms = u64::MAX;
            let disk = &target.lineage;
            bucket
                .put("nodes/b.json", serde_json::to_vec(&target)?)
                .await?;
            let mut owner = target.clone();
            owner.node = "a".into();
            owner.lineage = profile.policy.nodes["a"].disk.clone();
            bucket
                .put("nodes/a.json", serde_json::to_vec(&owner)?)
                .await?;
            let mut log = epoch(1, &["b"]);
            let (_, first) = admission::root(&bucket, "a").await?;
            admission::prepare(&bucket, &profile, "a", "generation", &mut log).await?;
            // A renewal cancels the first request even when its reply was lost.
            owner.expires_ms -= 1;
            let renewed = bucket
                .put_cas("nodes/a.json", serde_json::to_vec(&owner)?, Some(&first))
                .await?
                .unwrap();
            assert_eq!(
                admission::predecessor(&bucket, "a", "generation", &renewed, &log).await?,
                Some(None)
            );
            admission::prepare(&bucket, &profile, "a", "generation", &mut log).await?;
            let (registry, _) = Registry::read(&bucket, "b", disk, &profile.digest).await?;
            assert_eq!(registry.incoming.len(), 1);
            let revision = registry.revision;
            let client = || {
                FleetClient::new(bucket.clone(), false)
                    .with_local_supervisor(directory.path().to_owned())
            };
            let request = |begin| {
                if begin {
                    RetirementRequest::Begin {
                        operation_id: "op".into(),
                        generation: "generation".into(),
                        disk: disk.clone(),
                        expected_revision: revision,
                    }
                } else {
                    RetirementRequest::Resume {
                        operation_id: "op".into(),
                        generation: "generation".into(),
                        disk: disk.clone(),
                        expected_revision: revision,
                    }
                }
            };
            let frozen = client().retirement("b", "operator", request(true)).await?;
            assert_eq!(frozen["step"], "Frozen");
            assert_eq!(
                client().retirement("b", "operator", request(true)).await?,
                frozen
            );
            assert!(client()
                .retirement("b", "other", request(false))
                .await
                .is_err());
            owner.log = Some(log.clone());
            let token = bucket
                .put_cas("nodes/a.json", serde_json::to_vec(&owner)?, Some(&renewed))
                .await?
                .unwrap();
            admission::verify(&bucket, &owner).await?;
            assert!(
                admission::predecessor(&bucket, "a", "generation", &token, &log)
                    .await?
                    .is_none()
            );
            log.epoch += 1;
            assert!(
                admission::prepare(&bucket, &profile, "a", "generation", &mut log)
                    .await
                    .is_err()
            );
            assert_eq!(
                client().retirement("b", "operator", request(false)).await?["step"],
                "Evacuating"
            );
            assert_eq!(
                client().retirement("b", "operator", request(false)).await?["blocked"],
                "Incoming"
            );
            owner.log.as_mut().unwrap().state = "sealed".into();
            assert!(bucket
                .put_cas("nodes/a.json", serde_json::to_vec(&owner)?, Some(&token))
                .await?
                .is_some());
            let id = frozen["retirement"]["digest"].as_str().unwrap();
            let receipt = StopReceipt {
                version: 1,
                node: "b".into(),
                generation: "generation".into(),
                operation_id: id.into(),
                requested_mode: StopMode::Handoff,
                phase: "complete".into(),
                sequence: 5,
                requested_at: 1,
                observed_at: 2,
                domain_joined: true,
                error: None,
                proof: Some(StopProof {
                    raft: RaftStopProof::NotRegistered,
                    mode: StopMode::Handoff,
                    ingress_drained: true,
                    application_work_drained: true,
                    pending_application_events: 0,
                    cells_drained: true,
                    pending_dispatches: 0,
                    log_quiesced: true,
                    local_durability_closed: true,
                    clean_reload_prepared: false,
                    drain_timed_out: false,
                    deadline_elapsed: false,
                }),
            };
            bucket
                .put(
                    &format!("management/stops/b/generation/{id}.json"),
                    serde_json::to_vec(&receipt)?,
                )
                .await?;
            assert_eq!(
                client().retirement("b", "operator", request(false)).await?["step"],
                "Drained"
            );
            assert_eq!(
                client().retirement("b", "operator", request(false)).await?["blocked"],
                "Exclusion"
            );
            let path = directory.path().join(format!("{disk}.excluded"));
            let fs = crate::asyncrt::fs();
            let proof = id.as_bytes().to_vec();
            crate::asyncrt::blocking(move || fs.write(&path, &proof)).await??;
            assert_eq!(
                client().retirement("b", "operator", request(false)).await?["step"],
                "Excluded"
            );
            let done = client().retirement("b", "operator", request(false)).await?;
            assert_eq!(done["removable"], true);
            assert_eq!(
                done,
                client().retirement("b", "operator", request(false)).await?
            );
            anyhow::Ok(())
        })
        .await;
    domain.shutdown().await;
    result??;
    Ok(())
}
