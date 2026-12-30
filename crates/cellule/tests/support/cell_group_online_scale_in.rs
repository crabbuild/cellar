// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule::fleet::management::{RaftFleetBegin, RaftFleetEvacuationPhase};
use cellule::raft::hosting::LeadershipTransfer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_scale_in_reconciles_placement_and_exact_shutdown() -> Result<()> {
    qualify_departures(&[7, 8], &[2], false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_scale_in_reconciles_two_departures_under_one_parent() -> Result<()> {
    // Remove a voter and a spare. Even the empty host needs its own complete
    // verification, exact boot stop and replayable catalog receipt.
    qualify_departures(&[7, 8, 9], &[2, 5], false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_scale_in_reconciles_departing_leader() -> Result<()> {
    qualify_departures(&[7, 8], &[2], true).await
}

async fn qualify_departures(spares: &[u8], departing: &[usize], remove_leader: bool) -> Result<()> {
    let cluster = Box::pin(ManagedCluster::start(false, spares)).await?;
    let domain = cluster.fixtures[0].domain.clone();
    let result = domain
        .run(Box::pin(run(&cluster, departing, remove_leader)))
        .await;
    let joined = Box::pin(movement::close(cluster.nodes, &cluster.hosts)).await;
    domain.shutdown().await;
    result.context("scale-in execution domain")??;
    joined
}

async fn elect_departing_voter(cluster: &ManagedCluster) -> Result<u64> {
    let current = leader(&cluster.hosts[..3], cluster.history).await?;
    if current != 2 {
        let handle = RaftCellsOperator::new(&cluster.hosts[current]).group(cluster.history)?;
        let status = handle.replication_status(TIMEOUT).await?;
        handle
            .transfer_leadership(
                LeadershipTransfer {
                    target: MemberId::new(3)?,
                    expected_term: status.term,
                    expected_revision: status.membership_revision,
                },
                TIMEOUT,
            )
            .await?;
    }
    cellule::asyncrt::timeout(TIMEOUT, async {
        while leader(&cluster.hosts[..3], cluster.history).await? != 2 {
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
        let handle = RaftCellsOperator::new(&cluster.hosts[2]).group(cluster.history)?;
        Ok::<_, anyhow::Error>(handle.replication_status(TIMEOUT).await?.term.get())
    })
    .await?
}

async fn run(cluster: &ManagedCluster, departing: &[usize], remove_leader: bool) -> Result<()> {
    let seed = Box::pin(seed_cells(&cluster.hosts, cluster.history)).await?;
    movement::discover(cluster).await?;
    let f = &cluster.fixtures[0];
    let origin = &cluster.hosts[0];
    // Placement confers no application permissions. Provision the retained
    // ingress before moving, including on spares that can become leaders.
    let revision = f.catalog.read(TIMEOUT).await?.revision();
    for index in [1, 3, 4] {
        let destination = RaftCellsOperator::new(&cluster.hosts[index]);
        destination.grant_command_origin(NamespaceCommandOrigin {
            cluster: cluster.history.cluster,
            namespace: cluster.history.namespace,
            revision,
            peer: cluster.peers[0].clone(),
        })?;
        destination.grant_query_origin(NamespaceQueryOrigin {
            cluster: cluster.history.cluster,
            namespace: cluster.history.namespace,
            revision,
            peer: cluster.peers[0].clone(),
        })?;
    }
    let profile = RaftCellsOperator::new(origin)
        .observe_node(TIMEOUT)
        .await?
        .node
        .profile;
    let topology = configuration(profile.bytes_per_group);
    let replay = tempfile::tempdir()?;
    let verifier =
        managed_fixture::verifier::open(f, replay.path(), false, Default::default()).await?;
    let control = RaftFleetControl::new(
        &f.domain,
        f.catalog.clone(),
        vec![cluster.directory.clone()],
    )?
    .with_node_observer(origin.clone())
    .with_removal_verifier(verifier)?;
    let plan = RaftFleetBegin {
        catalog_id: control.catalog_id().to_owned(),
        operation_id: hex::encode([234; 16]),
        expected_revision: f.catalog.read(TIMEOUT).await?.revision(),
        keep: [0, 1, 3, 4]
            .map(|i| hex::encode(cluster.peers[i].node.bytes()))
            .to_vec(),
        policy: topology.policy.clone(),
    };
    let principal = &topology.principal;
    let departing_term = if remove_leader {
        Some(Box::pin(elect_departing_voter(cluster)).await?)
    } else {
        None
    };
    let accepted = Box::pin(control.advance_scale_in(principal, plan.clone(), TIMEOUT)).await?;
    ensure!(!accepted.all_removed && accepted.child.is_none());
    let mut other = plan.clone();
    other.keep[3] = hex::encode(cluster.peers[2].node.bytes());
    let conflict = Box::pin(control.advance_scale_in(principal, other, TIMEOUT))
        .await
        .unwrap_err();
    ensure!(conflict.code == RaftFleetFailureCode::PayloadConflict);
    let cleanup = f
        .catalog
        .start_member_cleanup_service(cluster.hosts[2].clone(), topology.movement.clone())
        .await?;
    let worker = f
        .catalog
        .start_automatic_topology_service(
            origin.clone(),
            vec![cluster.directory.clone()],
            topology.clone(),
        )
        .await?;
    let finished =
        Box::pin(control.run_scale_in(principal, plan.clone(), Duration::from_secs(50))).await;
    worker.shutdown().await;
    cleanup.shutdown().await;
    let finished = finished?;
    ensure!(finished.all_removed && finished.placement.admitted_movements == 1);
    ensure!(finished.removed.len() == departing.len());
    let replayed = Box::pin(control.advance_scale_in(principal, plan, TIMEOUT)).await?;
    ensure!(replayed.all_removed && replayed.removed.len() == departing.len());
    for (i, &index) in departing.iter().enumerate() {
        let receipt = &finished.removed[i];
        receipt.validate()?;
        ensure!(RaftCellsOperator::new(&cluster.hosts[index]).is_closed());
        ensure!(
            receipt.node_id == hex::encode(cluster.peers[index].node.bytes())
                && receipt.phase == RaftFleetEvacuationPhase::Removed
                && receipt.closure_digest.is_some()
                && replayed.removed[i].closure_digest == receipt.closure_digest
                && replayed.removed[i].stop_id == receipt.stop_id
        );
    }
    if let Some(term) = departing_term {
        let status = RaftCellsOperator::new(origin)
            .group(cluster.history)?
            .status()
            .await?;
        ensure!(status.term.get() > term && matches!(status.leader, Some(1 | 2)));
    }
    Box::pin(verify_cells(origin, &seed)).await
}
