// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Roll the Foca issuer while a shared group serves writes. A lagging spare
//! has no votes but must still block switching leaves under a new root.
use super::*;
use cellule::raft::hosting::{
    FleetRequestIdentity, RaftDiscoveryMode, RaftDiscoveryPage, RaftFocaTrustChange,
};

enum Scenario {
    Issuer,
    SparseIssuer,
    Revoke { suspended: bool },
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_trust_rollout_waits_for_standby_and_preserves_quorum() -> Result<()> {
    Box::pin(scenario(
        Arc::new(fault::Store::default()),
        Scenario::Issuer,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_trust_rollout_preserves_quorum_across_sparse_partitions() -> Result<()> {
    Box::pin(scenario(
        Arc::new(fault::Store::default()),
        Scenario::SparseIssuer,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_foca_trust_rollout_waits_for_standby_and_preserves_quorum() -> Result<()> {
    Box::pin(scenario(
        Arc::new(fault::Store::around(rustfs::store("foca-trust", false)?)),
        Scenario::Issuer,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_foca_trust_rollout_preserves_quorum_across_sparse_partitions() -> Result<()> {
    Box::pin(scenario(
        Arc::new(fault::Store::around(rustfs::store(
            "foca-sparse-trust",
            false,
        )?)),
        Scenario::SparseIssuer,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_revocation_blocks_only_discovery_until_reissue() -> Result<()> {
    Box::pin(scenario(
        Arc::new(fault::Store::default()),
        Scenario::Revoke { suspended: false },
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_foca_revocation_blocks_only_discovery_until_reissue() -> Result<()> {
    Box::pin(scenario(
        Arc::new(fault::Store::around(rustfs::store("foca-revoke", false)?)),
        Scenario::Revoke { suspended: false },
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foca_suspended_voter_rejects_revoked_leaf_and_rotates_offline() -> Result<()> {
    Box::pin(scenario(
        Arc::new(fault::Store::default()),
        Scenario::Revoke { suspended: true },
    ))
    .await
}

async fn scenario(store: Arc<fault::Store>, case: Scenario) -> Result<()> {
    let application: Arc<dyn Application> = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_class(counter_class()?)?,
    );
    let partitions = if matches!(case, Scenario::SparseIssuer) {
        3u16
    } else {
        1
    };
    let mut first = Fixture::with_discovery_partitions(
        false,
        vec![(
            application.resolve_raft_class("Counter")?,
            Durability::Quorum,
        )],
        application,
        store,
        partitions.try_into()?,
    )
    .await?;
    first.discovery = Some(Arc::new(crate::discovery_issuer()?));
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        first,
        &[7],
        ArchiveSetup::Initialized,
        false,
        None,
        managed_fixture::FirstGroupSetup::Normal,
    ))
    .await?;
    let result = match case {
        Scenario::Revoke { suspended } => Box::pin(revoke(&cluster, suspended)).await,
        Scenario::Issuer => Box::pin(exercise(&cluster, [3; 4])).await,
        // The first voter and spare share a partition. Each remaining
        // voter is the only participant in its own partition.
        Scenario::SparseIssuer => Box::pin(exercise(&cluster, [1, 0, 0, 1])).await,
    };
    let joined = close(std::mem::take(&mut cluster.nodes), &cluster.hosts).await;
    cluster.fixtures[0].domain.shutdown().await;
    result?;
    joined
}

fn status(cluster: &ManagedCluster, idx: usize) -> Result<RaftDiscoveryPage> {
    RaftCellsOperator::new(&cluster.hosts[idx])
        .discovery(None, 4)?
        .context("missing discovery")
}

async fn exercise(cluster: &ManagedCluster, expected_peers: [usize; 4]) -> Result<()> {
    discover(cluster).await?;
    let seed = seed_cells(&cluster.hosts, cluster.history).await?;
    let f = &cluster.fixtures[0];
    let issuer = f.discovery.as_ref().context("issuer")?;
    let next = crate::discovery_issuer()?;
    let change = RaftFocaTrustChange::new(vec![issuer.der().clone()], vec![next.der().clone()])?;
    let [old, both, target] = change.fingerprints();
    let catalog = &f.catalog;
    let mut boots = Vec::new();
    let mut handles = Vec::new();
    let mut identities = Vec::new();
    for (fixture, host) in cluster.fixtures.iter().zip(&cluster.hosts) {
        boots.push(
            RaftCellsOperator::new(host)
                .observe_node(TIMEOUT)
                .await?
                .fleet_boot
                .context("boot")?,
        );
        handles.push(
            fixture
                .rotation
                .lock()
                .unwrap()
                .clone()
                .context("rotation handle")?,
        );
        let key = rcgen::KeyPair::generate()?;
        let cert = rcgen::CertificateParams::new(vec![fixture.spec.server_name.clone()])?
            .signed_by(&key, &next)?;
        identities.push((
            cert.der().clone(),
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()),
        ));
    }
    let cut = catalog.read(TIMEOUT).await?;
    let request = FleetRequestIdentity {
        id: [188; 16],
        operation: [189; 16],
        principal: "trust-issuer".into(),
        expected_revision: cut.revision(),
    };
    // A host cannot bypass authorization with an ordinary rotation request.
    ensure!(handles[0]
        .rotate(
            vec![next.der().clone()],
            vec![identities[0].0.clone()],
            identities[0].1.clone_key().into()
        )
        .await
        .is_err());
    ensure!(catalog.read(TIMEOUT).await?.revision() == cut.revision());
    let applied = catalog
        .begin_discovery_rollout(&cut, &request, &change, TIMEOUT)
        .await?;
    let receipt = applied.applied_revision;
    let other = FleetRequestIdentity {
        id: [190; 16],
        operation: [191; 16],
        expected_revision: receipt,
        ..request.clone()
    };
    ensure!(matches!(
        catalog
            .begin_discovery_rollout(&applied.snapshot, &other, &change, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    let roll = |i: usize| {
        handles[i].roll_trust(
            request.operation,
            change.clone(),
            vec![identities[i].0.clone()],
            identities[i].1.clone_key().into(),
        )
    };
    let voters = futures_util::future::try_join_all((0..3).map(roll));
    let standby = async {
        let overlap_revision = loop {
            let page = status(cluster, 3)?;
            if let Some(progress) = page.rollout {
                ensure!(
                    page.trust_bundle == old && page.generation == 1 && progress.participants == 4
                );
                ensure!(progress.leaves_ready == 0 && progress.retired == 0);
                if progress.overlap_ready == 3 {
                    ensure!(page.fresh);
                    ensure!(page.members.len() == expected_peers[3]);
                    ensure!(page
                        .members
                        .iter()
                        .all(|m| m.trust_stage.as_deref() == Some("overlap")));
                    break page.observed_revision;
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        };
        let leader_idx = leader(&cluster.hosts[..3], cluster.history).await?;
        verify_cells(&cluster.hosts[leader_idx], &seed, 2).await?;
        // The standby can read the last voter's publication before that
        // voter reads back its own change. Hold the spare at generation 1
        // through the write and until every voter has installed overlap.
        // Only wait for propagation. A conflicting view at the same or a
        // later revision must fail immediately, even on a non-leader.
        let mut reported_lag = [false; 3];
        let operation = hex::encode(request.operation);
        loop {
            let mut ready = 0;
            for (i, reported) in reported_lag.iter_mut().enumerate() {
                let voter = status(cluster, i)?;
                ensure!(voter.fresh && voter.rollout_steps <= 1);
                if voter.observed_revision >= overlap_revision {
                    ensure!(voter.trust_bundle == both && voter.generation == 2);
                    let stage = voter.rollout.context("missing voter rollout")?;
                    ensure!(
                        stage.operation_id == operation
                            && stage.participants == 4
                            && stage.overlap_ready == 3
                            && stage.leaves_ready == 0
                            && stage.retired == 0
                    );
                    if voter.rollout_steps == 1 {
                        ready += 1;
                        continue;
                    }
                } else {
                    ensure!(
                        (voter.generation == 1 && voter.trust_bundle == old)
                            || (voter.generation == 2 && voter.trust_bundle == both)
                    );
                }
                if !*reported {
                    eprintln!(
                        "waiting for overlap on voter {i}, leader {leader_idx}, revision {}/{overlap_revision}, generation {}, installed steps {}",
                        voter.observed_revision, voter.generation, voter.rollout_steps
                    );
                    *reported = true;
                }
            }
            if ready == 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        ensure!(status(cluster, leader_idx)?.trust_bundle == both);
        roll(3).await
    };
    let (voters, spare) = tokio::time::timeout(Duration::from_secs(50), async {
        futures_util::try_join!(voters, standby)
    })
    .await
    .with_context(|| format!("trust rollout deadline: {:?}", status(cluster, 0)))??;
    ensure!(voters == vec![4, 4, 4] && spare == 4);
    // Retry after a lost reply, including after all three renewal slots
    // have been consumed. Neither request may mint another generation.
    ensure!(tokio::time::timeout(TIMEOUT, roll(0)).await?? == 4);
    let latest = catalog.read(TIMEOUT).await?;
    ensure!(
        catalog
            .begin_discovery_rollout(&latest, &request, &change, TIMEOUT)
            .await?
            .applied_revision
            == receipt
    );
    tokio::time::timeout(TIMEOUT * 3, async {
        loop {
            let pages = (0..4)
                .map(|i| status(cluster, i))
                .collect::<Result<Vec<_>>>()?;
            if pages.iter().zip(expected_peers).all(|(p, peers)| {
                p.fresh
                    && p.generation == 4
                    && p.trust_bundle == target
                    && p.rollout.as_ref().is_some_and(|r| r.retired == 4)
                    && p.eligible_peers == peers
                    && p.remote_participants == 3 - peers
                    && p.observed_peers == peers
                    && p.exchange_age_ms.is_some() == (peers != 0)
            }) {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("new-root convergence")??;
    for (host, boot) in cluster.hosts.iter().zip(boots) {
        ensure!(
            RaftCellsOperator::new(host)
                .observe_node(TIMEOUT)
                .await?
                .fleet_boot
                == Some(boot)
        );
    }
    let idx = leader(&cluster.hosts[..3], cluster.history).await?;
    verify_cells(&cluster.hosts[idx], &seed, 3).await?;
    Ok(())
}

async fn revoke(cluster: &ManagedCluster, suspend: bool) -> Result<()> {
    discover(cluster).await?;
    let seed = seed_cells(&cluster.hosts, cluster.history).await?;
    let i = leader(&cluster.hosts[..3], cluster.history).await?;
    let fixture = &cluster.fixtures[i];
    let catalog = &fixture.catalog;
    let operator = RaftCellsOperator::new(&cluster.hosts[i]);
    let boot = operator
        .observe_node(TIMEOUT)
        .await?
        .fleet_boot
        .context("boot")?;
    if suspend {
        operator
            .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
            .await?;
        operator
            .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
            .await?;
        ensure!(status(cluster, i)?.phase == "suspended");
    }
    let before = status(cluster, i)?;
    let mut pin = [0; 32];
    hex::decode_to_slice(&before.certificate_sha256, &mut pin)?;
    let cut = catalog.read(TIMEOUT).await?;
    let request = FleetRequestIdentity {
        id: [192; 16],
        operation: [193; 16],
        principal: "trust-issuer".into(),
        expected_revision: cut.revision(),
    };
    let denied = catalog
        .revoke_discovery_certificate(&cut, &request, pin, TIMEOUT)
        .await?;
    let replay = catalog
        .revoke_discovery_certificate(&denied.snapshot, &request, pin, TIMEOUT)
        .await?;
    ensure!(replay.applied_revision == denied.applied_revision);
    ensure!(matches!(
        catalog
            .revoke_discovery_certificate(&denied.snapshot, &request, [9; 32], TIMEOUT)
            .await,
        Err(FleetCatalogError::PayloadConflict)
    ));
    tokio::time::timeout(TIMEOUT * 2, async {
        loop {
            let pages = (0..4)
                .map(|j| status(cluster, j))
                .collect::<Result<Vec<_>>>()?;
            if pages[i].phase == "revoked"
                && pages.iter().enumerate().all(|(j, p)| {
                    i == j
                        || p.fresh
                            && p.revoked_peers == 1
                            && p.members
                                .iter()
                                .any(|m| m.node == before.observer && m.revoked && !m.observed)
                })
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("discovery denial propagation")??;
    verify_cells(&cluster.hosts[i], &seed, 2).await?;
    if suspend {
        ensure!(operator
            .set_discovery_mode(RaftDiscoveryMode::Active)
            .await
            .is_err());
        ensure!(status(cluster, i)?.mode == RaftDiscoveryMode::TargetedOnly);
    }
    ensure!(status(cluster, i)?.generation == before.generation);
    let rotation = fixture
        .rotation
        .lock()
        .unwrap()
        .clone()
        .context("rotation handle")?;
    let issuer = fixture.discovery.as_ref().context("issuer")?;
    let key = rcgen::KeyPair::generate()?;
    let cert = rcgen::CertificateParams::new(vec![fixture.spec.server_name.clone()])?
        .signed_by(&key, issuer)?;
    let generation = tokio::time::timeout(
        TIMEOUT * 3,
        rotation.rotate(
            vec![issuer.der().clone()],
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        ),
    )
    .await
    .context("replacement discovery leaf")??;
    ensure!(generation == before.generation + 1);
    if suspend {
        let offline = status(cluster, i)?;
        ensure!(
            offline.phase == "suspended"
                && offline.mode == RaftDiscoveryMode::TargetedOnly
                && offline.exchange_age_ms.is_none()
        );
        operator
            .set_discovery_mode(RaftDiscoveryMode::ObserveOnly)
            .await?;
        ensure!(status(cluster, i)?.generation == generation + 1);
    }
    tokio::time::timeout(TIMEOUT * 3, async {
        loop {
            let pages = (0..4)
                .map(|j| status(cluster, j))
                .collect::<Result<Vec<_>>>()?;
            if pages[i].certificate_sha256 != before.certificate_sha256
                && pages.iter().all(|p| {
                    p.fresh
                        && p.revoked_peers == 0
                        && p.observed_peers == 3
                        && p.exchange_age_ms.is_some()
                })
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("discovery after revocation")??;
    if suspend {
        let page = status(cluster, i)?;
        ensure!(page.mode == RaftDiscoveryMode::ObserveOnly && page.suppressed_refreshes > 0);
        operator
            .set_discovery_mode(RaftDiscoveryMode::Active)
            .await?;
        ensure!(status(cluster, i)?.generation == page.generation);
    }
    ensure!(operator.observe_node(TIMEOUT).await?.fleet_boot == Some(boot));
    let idx = leader(&cluster.hosts[..3], cluster.history).await?;
    verify_cells(&cluster.hosts[idx], &seed, 3).await?;
    Ok(())
}
