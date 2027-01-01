// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Managed movement with a cold learner or a lost metadata reply.
use super::*;
use cellule::raft::hosting::{FleetMovementPhase, FleetPermitPhase, RaftCellsOperator};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn targeted_voters_resolve_a_cold_learner_after_leadership_transfer() -> Result<()> {
    Box::pin(with_cold_spare(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn targeted_learner_reaches_a_voter_it_has_never_inspected() -> Result<()> {
    Box::pin(with_cold_spare(false)).await
}

async fn with_cold_spare(transfer: bool) -> Result<()> {
    let mut first = Fixture::with_class(false, counter_class()?).await?;
    first.discovery = Some(Arc::new(crate::discovery_issuer()?));
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        first,
        &[7],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::ColdSpare,
    ))
    .await?;
    let work = Box::pin(cold_learner(&cluster, transfer)).await;
    let joined = close(std::mem::take(&mut cluster.nodes), &cluster.hosts).await;
    cluster.fixtures[0].domain.shutdown().await;
    joined?;
    work
}

async fn cold_learner(cluster: &ManagedCluster, transfer: bool) -> Result<()> {
    use cellule::raft::hosting::RaftDiscoveryMode;

    for host in &cluster.hosts {
        RaftCellsOperator::new(host)
            .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
            .await?;
    }
    let seed = seed_cells(&cluster.hosts, cluster.history).await?;
    maintenance::handoff_to(cluster, 3, 1).await?;
    let catalog = &cluster.fixtures[0].catalog;
    let controller = &cluster.hosts[1];
    let spare = cluster.fixtures[3].spec.node;
    let target = ReplacementTarget {
        source: 1,
        obsolete: 0,
        spare: 3,
    };
    let (_, execution) = Box::pin(admit_replacement(cluster, target, [210, 211], false)).await?;
    // With a handoff the new leader must find the spare. Without it the
    // learner has only seen the controller and must find the other survivor.
    if transfer {
        maintenance::handoff_to(cluster, 3, 2).await?;
    }
    let cut = catalog.read(TIMEOUT).await?;
    inspect_current(controller, spare, cut.revision()).await?;
    let deadline = tokio::time::Instant::now() + TIMEOUT * 3;
    loop {
        let remaining = deadline
            .checked_duration_since(tokio::time::Instant::now())
            .context("cold learner did not settle")?;
        let cut = catalog.read(remaining.min(TIMEOUT)).await?;
        match catalog
            .reconcile_movement(&cut, &execution, controller, remaining.min(TIMEOUT))
            .await
        {
            Ok(progress) if progress.settled => {
                ensure!(progress.phase == FleetMovementPhase::Complete);
                break;
            }
            Ok(_) | Err(FleetCatalogError::Unconfirmed) => (),
            Err(error) => return Err(error.into()),
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    maintenance::handoff_to(cluster, 0, 3).await?;
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let other = RaftCellsOperator::new(&cluster.hosts[2])
                .group(cluster.history)?
                .status()
                .await?;
            if other.leader == Some(4) {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("survivor never observed the promoted learner as leader")??;
    verify_cells(&cluster.hosts[3], &seed, 2).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_movement_retries_one_lost_leader_observation() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(lost_observation(rooted, Arc::new(fault::Store::default()))).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_managed_movement_retries_one_lost_leader_observation() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(lost_observation(
            rooted,
            Arc::new(fault::Store::around(rustfs::store(
                "movement-observation",
                rooted,
            )?)),
        ))
        .await?;
    }
    Ok(())
}

async fn lost_observation(rooted: bool, store: Arc<fault::Store>) -> Result<()> {
    let mut cluster = Box::pin(ManagedCluster::start_with_catalog_clients(
        rooted,
        &[7],
        ArchiveSetup::Initialized,
        store,
        true,
    ))
    .await?;
    let work = async {
        // The controller uses catalog client0. Member2's foreground observer
        // owns a distinct client over the same backend, so its one lost read
        // cannot block initial CAS checks, trust refresh or other peers.
        maintenance::handoff_to(&cluster, 3, 1).await?;
        let (_, source, _, _, execution) = Box::pin(reserve_replacement(&cluster, true)).await?;
        ensure!(source == 1);
        let catalog = &cluster.fixtures[0].catalog;
        let snapshot = catalog.read(TIMEOUT).await?;
        let lost = Arc::new(fault::RegistryGate::default());
        lost.armed.store(true, Ordering::Release);
        let result = fault::gate_store_read(
            cluster.fixtures[source].store.as_ref(),
            "/fleet/head".into(),
            lost.clone(),
            catalog.reconcile_movement(&snapshot, &execution, &cluster.hosts[source], TIMEOUT),
        )
        .await;
        ensure!(
            !lost.armed.load(Ordering::Acquire),
            "leader observation fault was not entered"
        );
        match result {
            Ok(progress) => {
                ensure!(progress.phase == FleetMovementPhase::Reserved && !progress.settled)
            }
            Err(FleetCatalogError::Unconfirmed) => (),
            Err(error) => return Err(error.into()),
        }
        // Unknown action delivery is not rollback proof. A fresh quorum must
        // show that this single reconciliation actually reached durable Begin;
        // another mutation request is never issued to rescue the attempt.
        let observed = RaftCellsOperator::new(&cluster.hosts[source])
            .group(cluster.history)?
            .quorum_membership(TIMEOUT)
            .await?;
        ensure!(
            observed
                .membership()
                .fleet_status()
                .is_some_and(|s| s.phase == Some(FleetPermitPhase::Seeding)),
            "one lost leader observation prevented movement Begin"
        );
        ensure!(
            catalog
                .pending_reservations(&catalog.read(TIMEOUT).await?, TIMEOUT)
                .await?
                .len()
                == 1,
            "beginning a movement released its physical debit"
        );
        ensure!(
            RaftCellsOperator::new(&cluster.hosts[3])
                .resource_usage()
                .host
                .controller
                .groups
                == 0,
            "discovery initialized a learner without activation"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let joined = close(std::mem::take(&mut cluster.nodes), &cluster.hosts).await;
    cluster.fixtures[0].domain.shutdown().await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!(
                "retained failed movement observation disk: {}",
                root.keep().display()
            );
        }
    }
    work?;
    joined
}
