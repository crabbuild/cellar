// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
use super::*;

fn deployment() -> anyhow::Result<(Profile, NodeLeaseWire)> {
    let policy = FleetDurabilityPolicy {
        revision: 1,
        minimum_followers: 1,
        target_followers: 1,
        distinct_zones: true,
        observation_ms: 50,
        max_rows: 10,
        max_bytes: 1024,
        max_age_ms: 100,
        nodes: ["a", "b"]
            .into_iter()
            .enumerate()
            .map(|(i, n)| {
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
        followers: FollowerPolicy::new(1, 1).unwrap(),
        spool: Default::default(),
        receiver: Default::default(),
        commit_buffers: crate::replication_work::Pool::new(1),
    };
    let lease = NodeLeaseWire {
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

#[tokio::test]
async fn an_append_that_failed_leaves_its_room_to_others() -> anyhow::Result<()> {
    use super::super::{AppendReq, Entry, FollowerStore, STAGED_BATCH};
    use crate::ownership_store::{now_ms, NodeLogWire};
    use cellar_ltx::{DirectFileSystem, FileSystem as _};
    let directory = tempfile::tempdir()?;
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let bucket = Arc::new(Bucket::open_dev(&directory.path().join("objects.sqlite"))?);
            let (mut profile, mut follower) = deployment()?;
            profile.policy.observation_ms = 60_000;
            profile.digest = profile.policy.digest()?;
            profile.commit_buffers = crate::replication_work::Pool::new(1 << 20);
            profile.policy.provision(&bucket).await?;
            follower.profile = Some(profile.digest.clone());
            follower.expires_ms = u64::MAX;
            follower.load.sampled_ms = now_ms();
            let mut owner = follower.clone();
            owner.node = "a".into();
            owner.lineage = profile.policy.nodes["a"].disk.clone();
            for lease in [&follower, &owner] {
                let key = format!("nodes/{}.json", lease.node);
                bucket.put(&key, serde_json::to_vec(lease)?).await?;
            }
            let mut log = NodeLogWire {
                epoch: 7,
                state: "open".into(),
                ensemble: vec!["b".into()],
                binding: None,
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            };
            let generation = &owner.generation;
            crate::fleet_admission::prepare(&bucket, &profile, "a", generation, &mut log).await?;
            owner.log = Some(log);
            bucket
                .put("nodes/a.json", serde_json::to_vec(&owner)?)
                .await?;
            let leader = format!("a/{}/{}", owner.lineage, owner.generation);
            let profile = Arc::new(profile);
            let store = FollowerStore::new(directory.path(), Some(bucket), "b")
                .with_fleet_storage(Some(&profile));
            let append = |seq| {
                store.append(AppendReq {
                    leader: leader.clone(),
                    epoch: 7,
                    truncate_to: 0,
                    entries: vec![Entry {
                        seq,
                        cell: "cell".into(),
                        cell_epoch: 1,
                        txid: seq,
                        bytes: vec![7; 100],
                    }],
                })
            };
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
    use crate::ownership_store::NodeLogWire;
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
            let mut log = NodeLogWire {
                epoch: 1,
                state: "open".into(),
                ensemble: vec!["b".into()],
                binding: None,
                tiered: 0,
                may_have_fleet_acks: false,
                claimant: None,
                claimed_ms: None,
            };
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
