// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Managed operator startup refuses readiness after losing quorum.

use super::*;
use cellule::raft::hosting::{
    CellGroupControllerError, CellGroupStartupError, RaftCellsOperator, RuntimeError,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_first_group_cli_admin_and_cold_quorum() -> Result<()> {
    let first = Fixture::with_class(false, counter_class()?).await?;
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        first,
        &[],
        ArchiveSetup::Initialized,
        true,
        None,
        FirstGroupSetup::Operator,
    ))
    .await?;
    let work = async {
        for (index, host) in cluster.hosts.iter().enumerate() {
            let sample = RaftCellsOperator::new(host).performance();
            ensure!(sample.available && !sample.saturated);
            for name in [
                "first_group_archive",
                "first_group_attach",
                "first_group_quorum",
            ] {
                let phase = sample
                    .operations
                    .iter()
                    .find(|phase| phase.name == name)
                    .context("startup phase")?;
                // Operator provisioning first refuses readiness on voter zero
                // while its archive registry is intentionally missing.
                let refused = u64::from(index == 0 && name == "first_group_archive");
                ensure!(
                    phase.started == 1 + refused
                        && phase.succeeded == 1
                        && phase.failed == refused
                        && phase.abandoned == 0,
                    "initial startup phase {name}: {phase:?}"
                );
            }
        }
        seed_cells(&cluster.hosts, cluster.history).await?;
        let peers = cluster.nodes.split_off(1);
        close_group_nodes(peers, &cluster.hosts[1..]).await?;
        let survivor = &cluster.hosts[0];
        tokio::time::timeout(TIMEOUT, async {
            let group = RaftCellsOperator::new(survivor).group(cluster.history)?;
            loop {
                let status = group.status().await?;
                if !status.ready && status.leader.is_none() {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .context("observe first group quorum loss")??;
        let before = RaftCellsOperator::new(survivor).performance();
        ensure!(before.available && !before.saturated);
        let readiness = RaftCellsOperator::new(survivor)
            .start_managed_namespace_first_group(
                cluster.history.cluster,
                cluster.history.namespace,
                TIMEOUT,
            )
            .await;
        ensure!(
            matches!(
                readiness,
                Err(CellGroupStartupError::Unconfirmed(
                    CellGroupControllerError::Runtime(RuntimeError::DeadlineExceeded)
                ))
            ),
            "retained attachment must refuse readiness without quorum: {readiness:?}"
        );
        ensure!(
            RaftCellsOperator::new(survivor)
                .resource_usage()
                .host
                .controller
                .groups
                == 1
        );
        let sample = RaftCellsOperator::new(survivor).performance();
        ensure!(sample.available && !sample.saturated);
        for name in [
            "first_group_archive",
            "first_group_attach",
            "first_group_quorum",
        ] {
            let phase = sample
                .operations
                .iter()
                .find(|phase| phase.name == name)
                .context("retained startup phase")?;
            let previous = before
                .operations
                .iter()
                .find(|phase| phase.name == name)
                .context("previous startup phase")?;
            let failed = u64::from(name == "first_group_quorum");
            ensure!(
                phase.started == previous.started + 1
                    && phase.succeeded == previous.succeeded + 1 - failed
                    && phase.failed == previous.failed + failed
                    && phase.abandoned == previous.abandoned,
                "retained startup phase {name}: {phase:?}"
            );
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let joined = close_group_nodes(cluster.nodes, &cluster.hosts).await;
    cluster.fixtures[0].domain.shutdown().await;
    work?;
    joined?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_nodes_refuse_requalification_and_name_open_maintenance() -> Result<()> {
    use cellule::fleet::management::{
        RaftFleetBirthResolution, RaftFleetControl, RaftFleetFailure, RaftFleetFailureCode,
        RaftFleetMaintenanceAction, RaftFleetMaintenancePhase, RaftFleetMaintenancePrepare,
        RaftFleetNodeCapacity, RaftFleetNodeDescriptor, RaftFleetNodeOperation, RaftFleetOutcome,
        RaftFleetRegisterNode,
    };
    let first = Fixture::with_class(false, counter_class()?).await?;
    let cluster = Box::pin(ManagedCluster::start_with_applications(
        first,
        &[],
        ArchiveSetup::Initialized,
        true,
        None,
        FirstGroupSetup::Operator,
    ))
    .await?;
    let work = async {
        let f = &cluster.fixtures[0];
        let catalog = Fixture::open_catalog(
            &f.domain,
            f.store.clone(),
            cluster.directory.namespace_config().cluster,
        )?;
        let control = RaftFleetControl::new(&f.domain, catalog, vec![cluster.directory.clone()])?
            .with_node_observer(cluster.hosts[0].clone());
        let before = control.inventory(64, TIMEOUT).await?;
        ensure!(before.pending_maintenance.is_none());
        let (node, process) = before
            .nodes
            .iter()
            .find_map(|node| Some((node.node.clone(), node.process.clone()?)))
            .context("a booted node")?;
        // Every node is active and qualified for its running process, so there
        // is nothing to qualify: a refusal that wrote nothing.
        let status = control.node(&node, TIMEOUT).await?;
        let refused = control
            .activate_node(
                "operator",
                &node,
                RaftFleetNodeCapacity {
                    catalog_id: status.catalog_id,
                    request_id: hex::encode([230; 16]),
                    expected_revision: status.observed_revision,
                    attestation: status.capacity.context("admitted capacity")?,
                },
                TIMEOUT,
            )
            .await
            .err()
            .context("an active node was activated again")?;
        ensure!(
            matches!(
                refused,
                RaftFleetFailure {
                    code: RaftFleetFailureCode::Conflict,
                    outcome: RaftFleetOutcome::NotSubmitted,
                    ..
                }
            ) && refused.message.contains("already qualified"),
            "{refused:?}"
        );
        // A label that a node has is as plain a refusal.
        let taken = control
            .register_node(
                "operator",
                RaftFleetRegisterNode {
                    catalog_id: before.catalog_id.clone(),
                    request_id: hex::encode([229; 16]),
                    expected_revision: before.observed_revision,
                    descriptor: RaftFleetNodeDescriptor {
                        node_id: hex::encode([228; 16]),
                        disk_id: hex::encode([227; 16]),
                        physical_host: hex::encode([226; 16]),
                        label: before.nodes[0].label.clone(),
                        server_name: "taken.cellule.internal".into(),
                        capability_digest: hex::encode([225; 32]),
                        storage_instance: None,
                    },
                },
                TIMEOUT,
            )
            .await
            .err()
            .context("a second node took the label")?;
        ensure!(
            taken.outcome == RaftFleetOutcome::NotSubmitted && taken.message.contains("label"),
            "{taken:?}"
        );
        // No topology operation has left a node out, so none may be evacuated
        // yet: a refusal that wrote nothing.
        let early = control
            .evacuate_node(
                "operator",
                &node,
                RaftFleetNodeOperation {
                    catalog_id: before.catalog_id.clone(),
                    operation_id: hex::encode([222; 16]),
                    request_id: hex::encode([221; 16]),
                    expected_revision: before.observed_revision,
                },
                TIMEOUT,
            )
            .await
            .err()
            .context("a node was evacuated before any topology operation")?;
        ensure!(
            matches!(
                early,
                RaftFleetFailure {
                    code: RaftFleetFailureCode::Conflict,
                    outcome: RaftFleetOutcome::NotSubmitted,
                    ..
                }
            ) && early.message.contains("topology operation"),
            "{early:?}"
        );
        ensure!(control.status(TIMEOUT).await?.observed_revision == before.observed_revision);
        let operation = hex::encode([231; 16]);
        control
            .prepare_node_maintenance(
                "operator",
                &node,
                RaftFleetMaintenancePrepare {
                    operation: RaftFleetNodeOperation {
                        catalog_id: before.catalog_id.clone(),
                        operation_id: operation.clone(),
                        request_id: hex::encode([232; 16]),
                        expected_revision: before.observed_revision,
                    },
                    expected_process: process.clone(),
                    grace_seconds: 30,
                    birth_resolution: RaftFleetBirthResolution::Finish,
                },
                TIMEOUT,
            )
            .await?;
        // No service runs it here, so the node is still unchanged. Only the
        // inventory says that maintenance is open, and under which ID.
        let after = control.inventory(64, TIMEOUT).await?;
        let open = after.pending_maintenance.context("open maintenance")?;
        ensure!(
            open.node_id == node
                && open.operation_id == operation
                && open.principal == "operator"
                && open.process == process
                && open.phase == RaftFleetMaintenancePhase::Requested,
            "{open:?}"
        );
        // A second maintenance cannot start over the open one, and the refusal
        // names the operation to finish first. A maintenance that is only
        // requested holds no disruption slot, so a topology operation is not
        // refused here. The park test covers a slot that is held.
        let (other, other_process) = before
            .nodes
            .iter()
            .filter(|candidate| candidate.node != node)
            .find_map(|candidate| Some((candidate.node.clone(), candidate.process.clone()?)))
            .context("a second booted node")?;
        let blocked = control
            .prepare_node_maintenance(
                "operator",
                &other,
                RaftFleetMaintenancePrepare {
                    operation: RaftFleetNodeOperation {
                        catalog_id: before.catalog_id.clone(),
                        operation_id: hex::encode([223; 16]),
                        request_id: hex::encode([224; 16]),
                        expected_revision: after.observed_revision,
                    },
                    expected_process: other_process,
                    grace_seconds: 30,
                    birth_resolution: RaftFleetBirthResolution::Finish,
                },
                TIMEOUT,
            )
            .await
            .err()
            .context("a second maintenance began over an open one")?;
        ensure!(
            blocked.code == RaftFleetFailureCode::Blocked && blocked.message.contains(&operation),
            "{blocked:?}"
        );
        // A step that the maintenance does not take is refused before any
        // write, and the refusal says why.
        for (request, names, reason) in [
            (233, process.clone(), "Nothing has run this maintenance yet"),
            (234, hex::encode([235; 16]), "this request names another"),
        ] {
            let refused = control
                .admit_node_maintenance_action(
                    "operator",
                    &node,
                    RaftFleetMaintenanceAction::Stop {
                        operation: RaftFleetNodeOperation {
                            catalog_id: before.catalog_id.clone(),
                            operation_id: operation.clone(),
                            request_id: hex::encode([request; 16]),
                            expected_revision: after.observed_revision,
                        },
                        expected_process: names,
                        stop_id: hex::encode([236; 16]),
                    },
                    TIMEOUT,
                )
                .await
                .err()
                .context("a step that nothing waits for was accepted")?;
            ensure!(
                refused.code == RaftFleetFailureCode::Conflict
                    && refused.outcome == RaftFleetOutcome::NotSubmitted
                    && refused.message.contains(reason),
                "{refused:?}"
            );
        }
        ensure!(after
            .nodes
            .iter()
            .any(|row| row.node == node && row.operation.is_none()));
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let joined = close_group_nodes(cluster.nodes, &cluster.hosts).await;
    cluster.fixtures[0].domain.shutdown().await;
    work?;
    joined?;
    Ok(())
}
