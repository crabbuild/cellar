// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real shared histories through the rooted topology owner and movement worker.
use super::*;
use cellule::fleet::management::{RaftFleetBegin, RaftFleetCancel, RaftFleetFailure};
use cellule::raft::hosting::{
    CellGroupBirthSpec, CellGroupControllerError, CellRange, FleetCatalogError,
    FleetMovementEvidence, FleetMovementExecutionRequest, FleetMovementService,
    FleetMovementServiceOptions, FleetPendingMovement, FleetPermitPhase, FleetResourceAttestation,
    FleetResourceBounds, FleetTopologyEvidence, FleetTopologyHistoryResources,
    FleetTopologyNodeResources, FleetTopologyOperation, FleetTopologyPhase, FleetTopologyPolicy,
    FleetTopologyRequest, FleetTopologyServiceInputs, InitialMember, NamespaceCommandOrigin,
    NamespaceQueryOrigin, RaftCellsOperator, RouteEpoch,
};
use cellule::raft::verification::{
    cell_groups::RangeDirectory, FleetChange, FleetMutation, FleetTable, RuntimeError,
};
use cellule::sdk::{NodeOutcome, ShutdownMode};
use std::{future::Future, pin::Pin, sync::Arc};

struct Evidence {
    hosts: Vec<RaftCells>,
    directory: RangeDirectory,
    history: GroupHistory,
    pause_joint: std::sync::atomic::AtomicBool,
    joint_ready: tokio::sync::Notify,
}

impl Evidence {
    async fn committed_joint(
        &self,
        timeout: Duration,
    ) -> std::result::Result<bool, FleetCatalogError> {
        let proof = RaftCellsOperator::new(&self.hosts[2])
            .group(self.history)
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .quorum_membership(timeout)
            .await
            .map_err(|_| FleetCatalogError::Unconfirmed)?;
        Ok(proof
            .membership()
            .fleet_status()
            .is_some_and(|status| status.phase == Some(FleetPermitPhase::Joint)))
    }

    async fn attestation(
        &self,
        node: NodeId,
        timeout: Duration,
    ) -> std::result::Result<FleetResourceAttestation, FleetCatalogError> {
        let host = self
            .hosts
            .iter()
            .find(|h| RaftCellsOperator::new(h).identity().node == node)
            .ok_or(FleetCatalogError::InventoryIncomplete)?;
        let view = RaftCellsOperator::new(host)
            .observe_node(timeout)
            .await
            .map_err(|_| FleetCatalogError::Unconfirmed)?;
        Ok(FleetResourceAttestation {
            boot: view.fleet_boot.ok_or(FleetCatalogError::Unconfirmed)?,
            profile_revision: 1,
            used: FleetResourceBounds {
                engine_slots: view.node.groups,
                durable_bytes: view.node.reserved_bytes.max(1024 * 1024),
                memory_bytes: 64 * 1024 * 1024,
            },
            evidence_digest: [71; 32],
            evidence_reference: "fixture-only/topology-attestation".into(),
        })
    }
}

impl FleetTopologyEvidence for Evidence {
    fn refresh<'a>(
        &'a self,
        operation: &'a FleetTopologyOperation,
        timeout: Duration,
    ) -> Pin<
        Box<
            dyn Future<Output = std::result::Result<FleetTopologyServiceInputs, FleetCatalogError>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let mut nodes = Vec::new();
            for host in &self.hosts {
                nodes.push(FleetTopologyNodeResources {
                    attestation: self
                        .attestation(RaftCellsOperator::new(host).identity().node, timeout)
                        .await?,
                    reserve: FleetResourceBounds {
                        engine_slots: 1,
                        durable_bytes: 32 * 1024 * 1024,
                        memory_bytes: 8 * 1024 * 1024,
                    },
                });
            }
            let view = RaftCellsOperator::new(&self.hosts[0])
                .observe_node(timeout)
                .await
                .map_err(|_| FleetCatalogError::Unconfirmed)?;
            let resident = FleetResourceBounds {
                engine_slots: 1,
                durable_bytes: view.node.profile.bytes_per_group,
                memory_bytes: 8 * 1024 * 1024,
            };
            Ok(FleetTopologyServiceInputs {
                request: FleetTopologyRequest {
                    keep: operation.keep.clone(),
                    policy: operation.policy.clone(),
                    nodes,
                    histories: vec![FleetTopologyHistoryResources {
                        group: self.history,
                        resident,
                        peak: resident,
                    }],
                },
                namespaces: vec![self.directory.clone()],
            })
        })
    }
}

impl FleetMovementEvidence for Evidence {
    fn refresh<'a>(
        &'a self,
        movement: &'a FleetPendingMovement,
        timeout: Duration,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = std::result::Result<FleetMovementExecutionRequest, FleetCatalogError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if self.pause_joint.load(Ordering::Acquire) && self.committed_joint(timeout).await? {
                self.joint_ready.notify_one();
                // The owned worker must cancel and join this read-only callback
                // on stop. No configuration action has started in this turn.
                std::future::pending::<()>().await;
            }
            Ok(FleetMovementExecutionRequest {
                reservation: movement.reservation,
                attestation: self
                    .attestation(movement.plan.replacement.node, timeout)
                    .await?,
                from_s3: true,
            })
        })
    }
}

async fn start(cluster: &ManagedCluster, evidence: Arc<Evidence>) -> Result<FleetMovementService> {
    Ok(cluster.fixtures[0]
        .catalog
        .start_topology_service(
            cluster.hosts[2].clone(),
            evidence.clone(),
            evidence,
            FleetMovementServiceOptions {
                reclaim_removed_members: false,
                interval: Duration::from_millis(50),
                retry_max_interval: Duration::from_millis(200),
                turn_timeout: TIMEOUT,
            },
        )
        .await?)
}

/// A request that was refused before any write says so, so that the operator may
/// send a new one.
pub async fn exercise_refusals(cluster: &ManagedCluster) -> Result<()> {
    fn refused<T>(result: std::result::Result<T, RaftFleetFailure>, reason: &str) -> Result<()> {
        let failure = result
            .err()
            .with_context(|| format!("accepted: {reason}"))?;
        ensure!(
            failure.code == RaftFleetFailureCode::Conflict
                && failure.outcome == RaftFleetOutcome::NotSubmitted
                && failure.message.contains(reason),
            "{failure:?}"
        );
        Ok(())
    }
    let first = &cluster.fixtures[0];
    let control = RaftFleetControl::new(
        &first.domain,
        managed_fixture::Fixture::open_catalog(
            &first.domain,
            first.store.clone(),
            cluster.history.cluster,
        )?,
        vec![cluster.directory.clone()],
    )?;
    let status = control.status(TIMEOUT).await?;
    let nodes = cluster
        .fixtures
        .iter()
        .map(|fixture| hex::encode(fixture.spec.node.bytes()))
        .collect::<Vec<_>>();
    let begin = |keep: Vec<String>| RaftFleetBegin {
        catalog_id: status.catalog_id.clone(),
        operation_id: hex::encode([231; 16]),
        expected_revision: status.observed_revision,
        keep,
        policy: FleetTopologyPolicy {
            revision: 1,
            distinct_zones: false,
            distinct_regions: false,
            max_work: 1_000_000,
        },
    };
    let mut stranger = nodes.clone();
    stranger[3] = hex::encode([238; 16]);
    refused(
        control.begin("fixture", begin(stranger), TIMEOUT).await,
        "keep set",
    )?;
    ensure!(control.status(TIMEOUT).await?.observed_revision == status.observed_revision);

    let running = control.begin("fixture", begin(nodes), TIMEOUT).await?;
    ensure!(running.phase == FleetTopologyPhase::Running);
    let revision = control.status(TIMEOUT).await?.observed_revision;
    let cancel = |request: u8, expected_revision: u64| RaftFleetCancel {
        catalog_id: status.catalog_id.clone(),
        request_id: hex::encode([request; 16]),
        expected_revision,
    };
    let elsewhere = hex::encode([232; 16]);
    refused(
        control
            .cancel("fixture", &elsewhere, cancel(233, revision), TIMEOUT)
            .await,
        "not running",
    )?;
    let operation = &running.operation_id;
    let cancelling = control
        .cancel("fixture", operation, cancel(234, revision), TIMEOUT)
        .await?;
    ensure!(cancelling.phase == FleetTopologyPhase::Cancelling);
    let settled = control.status(TIMEOUT).await?.observed_revision;
    refused(
        control
            .cancel("fixture", operation, cancel(235, settled), TIMEOUT)
            .await,
        "already requested",
    )?;
    ensure!(control.status(TIMEOUT).await?.observed_revision == settled);
    // The first cancellation is still answered for its unchanged request.
    let again = control
        .cancel("fixture", operation, cancel(234, revision), TIMEOUT)
        .await?;
    ensure!(again.phase == FleetTopologyPhase::Cancelling);
    Ok(())
}

/// A birth names the voter that it cannot use before it writes anything. A
/// split reserves its children one at a time, so a refusal of the second one
/// follows a write and cannot report that nothing was submitted.
pub async fn exercise_birth_refusals(cluster: &ManagedCluster) -> Result<()> {
    let first = &cluster.fixtures[0];
    let catalog = &first.catalog;
    // Two registered nodes that no host serves: one on the first voter's
    // machine, one on a machine of its own.
    let mut registered = Vec::new();
    for (id, host) in [
        (221_u8, first.spec.physical_host),
        (222, IncarnationId::new([222; 16])?),
    ] {
        let mut spec = first.spec.clone();
        spec.node = NodeId::new([id; 16])?;
        spec.disk = DiskLineage::new([id; 16])?;
        spec.physical_host = host;
        spec.label = format!("unserved-{id}");
        let cut = catalog.read(TIMEOUT).await?;
        catalog
            .register_node(&cut, &request(id, cut.revision()), &spec, TIMEOUT)
            .await?;
        registered.push(spec.node);
    }
    let own = [0, 1, 2].map(|index| cluster.fixtures[index].spec.node);
    let stranger = NodeId::new([238; 16])?;
    let birth = |nodes: [NodeId; 3]| -> Result<CellGroupBirthSpec> {
        Ok(CellGroupBirthSpec {
            history: GroupHistory {
                group: GroupId::new([223; 16])?,
                incarnation: IncarnationId::new([223; 16])?,
                ..cluster.history
            },
            range: CellRange::all(),
            epoch: RouteEpoch::new(2)?,
            creation: ProposalId::new([223; 16])?,
            voters: nodes
                .into_iter()
                .enumerate()
                .map(|(index, node)| {
                    Ok(InitialMember {
                        node,
                        member: MemberId::new(index as u64 + 1)?,
                    })
                })
                .collect::<Result<_>>()?,
            learners: vec![],
        })
    };
    let cut = catalog.read(TIMEOUT).await?;
    for (nodes, reason) in [
        ([own[0], own[1], stranger], "not a node of this fleet"),
        ([own[0], registered[0], own[1]], "share a physical host"),
        ([own[0], own[1], registered[1]], "not an active node"),
    ] {
        let failure = catalog
            .reserve_birth(
                &cut,
                &request(224, cut.revision()),
                &cluster.directory,
                birth(nodes)?,
                "Counter",
                TIMEOUT,
            )
            .await
            .err()
            .with_context(|| format!("reserved although a voter is {reason}"))?;
        ensure!(
            matches!(failure, FleetCatalogError::Refused(message) if message.contains(reason)),
            "{reason}: {failure:?}"
        );
        ensure!(catalog.read(TIMEOUT).await?.revision() == cut.revision());
    }

    let _seed = seed_cells(&cluster.hosts[..3], cluster.history).await?;
    let replica = leader(&cluster.hosts[..3], cluster.history).await?;
    let control = RaftFleetControl::new(
        &first.domain,
        managed_fixture::Fixture::open_catalog(
            &first.domain,
            first.store.clone(),
            cluster.history.cluster,
        )?,
        vec![cluster.directory.clone()],
    )?
    .with_node_observer(cluster.hosts[replica].clone());
    let namespace = hex::encode(cluster.history.namespace.bytes());
    let basis = control.transition_basis(&namespace, TIMEOUT).await?;
    let admission = RaftFleetTransitionAdmissionRequest {
        catalog_id: basis.catalog_id,
        namespace_id: namespace.clone(),
        operation_id: hex::encode([227; 16]),
        request_id: hex::encode([228; 16]),
        expected_fleet_revision: basis.fleet_revision,
        expected_directory_digest: basis.directory_digest,
        class: "Counter".into(),
        partition: RaftFleetTransitionPartition::Split {
            parent: RaftFleetTransitionGroup {
                group_id: hex::encode(cluster.history.group.bytes()),
                incarnation_id: hex::encode(cluster.history.incarnation.bytes()),
            },
            pivot_cell: "Counter:refused-pivot".into(),
        },
        children: [(225_u8, own), (226, [own[0], own[1], stranger])]
            .into_iter()
            .map(|(id, nodes)| RaftFleetTransitionChild {
                group: RaftFleetTransitionGroup {
                    group_id: hex::encode([id; 16]),
                    incarnation_id: hex::encode([id; 16]),
                },
                request_id: hex::encode([id; 16]),
                creation_id: hex::encode([id; 16]),
                voters: std::array::from_fn(|member| RaftFleetFirstGroupVoter {
                    node_id: hex::encode(nodes[member].bytes()),
                    member_id: member as u64 + 1,
                }),
            })
            .collect(),
    };
    let principal = request(227, basis.fleet_revision).principal;
    let failure = control
        .admit_transition(
            &principal,
            &namespace,
            &admission.operation_id,
            &admission,
            TIMEOUT,
        )
        .await
        .err()
        .context("admitted a child with a voter outside the fleet")?;
    ensure!(
        failure.code == RaftFleetFailureCode::Conflict
            && failure.outcome == RaftFleetOutcome::Unknown
            && failure.message.contains("not a node of this fleet"),
        "{failure:?}"
    );
    // The first child was reserved, so something was submitted.
    ensure!(control.status(TIMEOUT).await?.observed_revision == basis.fleet_revision + 1);
    Ok(())
}

pub async fn exercise(cluster: &mut ManagedCluster) -> Result<()> {
    exercise_inner(cluster, false, false, false).await
}

pub async fn exercise_member_return(cluster: &mut ManagedCluster) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            "off,cellule::raft::fleet_catalog::resources::execution::service::worker=debug",
        )
        .with_ansi(false)
        .with_test_writer()
        .try_init();
    exercise_inner(cluster, true, false, false).await
}

pub async fn exercise_cleanup_service(cluster: &mut ManagedCluster) -> Result<()> {
    exercise_inner(cluster, false, true, false).await
}

pub async fn exercise_retained_cleanup(cluster: &mut ManagedCluster) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            "off,cellule::raft::fleet_catalog::resources::execution::service::worker=debug",
        )
        .with_ansi(false)
        .with_test_writer()
        .try_init();
    exercise_inner(cluster, false, true, true).await
}

async fn exercise_inner(
    cluster: &mut ManagedCluster,
    collect: bool,
    managed_cleanup: bool,
    retained_cleanup: bool,
) -> Result<()> {
    let f = &cluster.fixtures[0];
    let evidence = Arc::new(Evidence {
        hosts: cluster.hosts.clone(),
        directory: cluster.directory.clone(),
        history: cluster.history,
        pause_joint: std::sync::atomic::AtomicBool::new(true),
        joint_ready: tokio::sync::Notify::new(),
    });
    let control = RaftFleetControl::new(
        &f.domain,
        // An external controller shares the backend, not the voters' single
        // client turn. Continuous S3 status reads must not monopolize the
        // installed catalog used by authenticated membership actions.
        managed_fixture::Fixture::open_catalog(
            &f.domain,
            f.store.clone(),
            cluster.history.cluster,
        )?,
        vec![cluster.directory.clone()],
    )?
    .with_node_observer(cluster.hosts[2].clone());
    // Group membership does not grant application ingress. Authorize the
    // stable origin's exact verified process on every possible destination.
    let cut = f.catalog.read(TIMEOUT).await?;
    let origin = cluster.peers[2].clone();
    for (index, host) in cluster.hosts.iter().enumerate() {
        if index == 2 {
            continue;
        }
        managed_fixture::inspect_current(host, origin.node, cut.revision()).await?;
        RaftCellsOperator::new(host).grant_command_origin(NamespaceCommandOrigin {
            cluster: cluster.history.cluster,
            namespace: cluster.history.namespace,
            revision: cut.revision(),
            peer: origin.clone(),
        })?;
        RaftCellsOperator::new(host).grant_query_origin(NamespaceQueryOrigin {
            cluster: cluster.history.cluster,
            namespace: cluster.history.namespace,
            revision: cut.revision(),
            peer: origin.clone(),
        })?;
    }
    let mut service = Some(start(cluster, evidence.clone()).await?);
    let result = run(cluster, &control, &evidence, &mut service, collect).await;
    if let Some(service) = service.take() {
        service.shutdown().await;
    }
    let seed = result?;
    if collect {
        return movement::verify_cells(&cluster.hosts[2], &seed, 5).await;
    }
    if managed_cleanup {
        Box::pin(super::cleanup::exercise(
            cluster,
            evidence,
            retained_cleanup,
        ))
        .await?;
        return movement::verify_cells(&cluster.hosts[2], &seed, 4).await;
    }
    // Placement completion is not a deletion certificate. The obsolete copies
    // stay on disk, while closing both former voters must leave a serving RF3.
    for index in [1, 0] {
        let node = cluster.nodes.remove(index);
        let host = cluster.hosts.remove(index);
        ensure!(matches!(
            node.shutdown(ShutdownMode::Preserve).await?,
            NodeOutcome::Stopped(_)
        ));
        let closure = RaftCellsOperator::new(&host).close().await?;
        ensure!(
            closure.groups_total == 1
                && closure.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers
        );
    }
    movement::verify_cells(&cluster.hosts[0], &seed, 4).await
}

async fn run(
    cluster: &ManagedCluster,
    control: &RaftFleetControl,
    evidence: &Arc<Evidence>,
    service: &mut Option<FleetMovementService>,
    collect: bool,
) -> Result<SeededCells> {
    // Admit the larger fleet before changing the keep set. A single RF3 group
    // needs no balancing move merely because three empty nodes are available.
    let mut seed = None;
    let mut outgoing = None;
    let keeps: Vec<Vec<usize>> = if collect {
        vec![(0..6).collect(), (1..6).collect(), vec![0, 1, 2, 5], vec![]]
    } else {
        vec![(0..6).collect(), (1..6).collect(), (2..6).collect()]
    };
    for (leg, keep) in keeps.into_iter().enumerate() {
        let keep = if collect && leg == 3 {
            let target = outgoing.as_ref().context("original joined target")?;
            let index = cluster
                .fixtures
                .iter()
                .position(|f| hex::encode(f.spec.node.bytes()) == *target)
                .context("original target index")?;
            vec![1, 2, index, 5]
        } else {
            keep
        };
        let status = control.status(TIMEOUT).await?;
        let request = RaftFleetBegin {
            catalog_id: status.catalog_id,
            operation_id: hex::encode([220 + leg as u8; 16]),
            expected_revision: status.observed_revision,
            keep: keep
                .iter()
                .map(|index| hex::encode(cluster.fixtures[*index].spec.node.bytes()))
                .collect(),
            policy: FleetTopologyPolicy {
                revision: leg as u64 + 1,
                distinct_zones: false,
                distinct_regions: false,
                max_work: 1_000_000,
            },
        };
        let begun = control.begin("fixture", request.clone(), TIMEOUT).await?;
        ensure!(!begun.terminal && begun.phase == FleetTopologyPhase::Running);
        // A new public control value must recover the original rooted request,
        // including its original revision, rather than inventing a new intent.
        let replacement = RaftFleetControl::new(
            &cluster.fixtures[0].domain,
            managed_fixture::Fixture::open_catalog(
                &cluster.fixtures[0].domain,
                cluster.fixtures[0].store.clone(),
                cluster.history.cluster,
            )?,
            vec![cluster.directory.clone()],
        )?;
        let replay = replacement
            .begin("fixture", request.clone(), TIMEOUT)
            .await?;
        ensure!(
            replay.operation_id == begun.operation_id
                && replay.request_id == begun.request_id
                && replay.expected_revision == request.expected_revision
                && replay.policy == request.policy
                && replay.keep == begun.keep
                && replay.applied_revision >= begun.applied_revision
        );
        let mut restarted = false;
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let current = cellule::asyncrt::select_biased! {
                    "observe committed Joint before polling topology completion";
                    _ = evidence.joint_ready.notified(), if leg == 1 && !restarted => {
                        ensure!(evidence.committed_joint(TIMEOUT).await?, "restart must occur in committed Joint");
                        if collect {
                            let cut = cluster.fixtures[0].catalog.read(TIMEOUT).await?;
                            let pending = cluster.fixtures[0].catalog.pending_movements(&cut, TIMEOUT).await?;
                            ensure!(pending.len() == 1);
                            ensure!(RaftCellsOperator::new(&cluster.hosts[0]).reclaim_removed_member(pending[0].reservation, TIMEOUT).await.is_err(), "Joint consensus cannot authorize old-member GC");
                            ensure!(RaftCellsOperator::new(&cluster.hosts[0]).observe_node(TIMEOUT).await?.node.groups == 1);
                        }

                        let refused = start(cluster, evidence.clone()).await;
                        ensure!(matches!(refused, Err(ref error) if matches!(error.downcast_ref::<FleetCatalogError>(), Some(FleetCatalogError::Overloaded))), "second worker must not bypass node ownership");
                        evidence.pause_joint.store(false, Ordering::Release);
                        service.take().context("old topology worker")?.shutdown().await;
                        *service = Some(start(cluster, evidence.clone()).await?);
                        restarted = true;
                        continue;
                    }
                    current = replacement.operation(&request.operation_id, TIMEOUT) => current,
                };
                let current = match current {
                    Ok(current) => current,
                    Err(error) if error.code == RaftFleetFailureCode::Busy => {
                        // Only the read-only status sample is retried. The
                        // enclosing operation deadline continues to run.
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    Err(error) => return Err(anyhow::Error::new(error)
                        .context(format!("topology leg {leg} status"))),
                };
                if current.terminal {
                    ensure!(current.converged && current.phase == FleetTopologyPhase::Complete);
                    ensure!(current.admitted_movements == u64::from(leg != 0));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        }).await.with_context(|| format!("topology leg {leg}, status={:?}", service.as_ref().map(FleetMovementService::status)))??;
        if leg == 1 {
            ensure!(restarted, "movement worker was not replaced during Joint");
        }
        let page = control
            .movements(&request.operation_id, None, 128, TIMEOUT)
            .await?;
        ensure!(page.entries.len() == usize::from(leg != 0));
        for entry in &page.entries {
            ensure!(
                entry.group == hex::encode(cluster.history.group.bytes())
                    && entry.incarnation == hex::encode(cluster.history.incarnation.bytes())
                    && entry.source
                        == if collect && leg == 2 {
                            outgoing.clone().context("return source")?
                        } else if collect && leg == 3 {
                            hex::encode(cluster.fixtures[0].spec.node.bytes())
                        } else {
                            hex::encode(cluster.fixtures[leg - 1].spec.node.bytes())
                        }
                    && request.keep.contains(&entry.target)
            );
        }
        let cut = cluster.fixtures[0].catalog.read(TIMEOUT).await?;
        ensure!(cluster.fixtures[0]
            .catalog
            .pending_reservations(&cut, TIMEOUT)
            .await?
            .is_empty());
        if leg == 0 {
            seed = Some(seed_cells(&cluster.hosts, cluster.history).await?);
        } else {
            movement::verify_cells(
                &cluster.hosts[2],
                seed.as_ref().context("seed")?,
                leg as u64 + 1,
            )
            .await
            .with_context(|| format!("topology leg {leg} cells"))?;
        }
        let membership = RaftCellsOperator::new(&cluster.hosts[2])
            .group(cluster.history)?
            .quorum_membership(TIMEOUT)
            .await?;
        ensure!(membership.root().route().history == cluster.history);
        if collect && leg != 0 {
            let entry = page.entries.first().context("completed movement")?;
            let reservation: [u8; 16] = hex::decode(&entry.reservation)?
                .try_into()
                .map_err(|_| anyhow::anyhow!("reservation length"))?;
            let source = cluster
                .fixtures
                .iter()
                .position(|f| hex::encode(f.spec.node.bytes()) == entry.source)
                .context("obsolete source")?;
            ensure!(
                RaftCellsOperator::new(&cluster.hosts[2])
                    .reclaim_removed_member(reservation, TIMEOUT)
                    .await
                    .is_err(),
                "surviving voter cannot collect itself from another member's completion"
            );
            let before = RaftCellsOperator::new(&cluster.hosts[source])
                .observe_node(TIMEOUT)
                .await?;
            ensure!(before.node.groups == 1);
            let before_root = cluster.fixtures[0].catalog.read(TIMEOUT).await?.revision();
            if leg == 1 {
                cluster.fixtures[0]
                    .store
                    .fail_fleet_confirmation
                    .store(true, Ordering::Release);
            }
            let mut lost_settlement = false;
            let deadline = tokio::time::Instant::now() + TIMEOUT;
            tokio::time::timeout_at(deadline, async {
                loop {
                    match RaftCellsOperator::new(&cluster.hosts[source])
                        .reclaim_removed_member(
                            reservation,
                            deadline.saturating_duration_since(tokio::time::Instant::now()),
                        )
                        .await
                    {
                        Ok(true) => return Ok::<_, anyhow::Error>(()),
                        Ok(false)
                        | Err(CellGroupControllerError::Runtime(
                            RuntimeError::NotReady | RuntimeError::Overloaded,
                        )) => tokio::time::sleep(Duration::from_millis(10)).await,
                        Err(CellGroupControllerError::Catalog(error)) if leg == 1 && !cluster.fixtures[0].store.fail_fleet_confirmation.load(Ordering::Acquire)
                            && matches!(error.as_ref(), cellule::raft::verification::CatalogError::FleetAuthority(error) if matches!(error.as_ref(), FleetCatalogError::Unconfirmed | FleetCatalogError::Storage(_))) => {
                            ensure!(!lost_settlement, "only the injected settlement confirmation may be lost");
                            ensure!(RaftCellsOperator::new(&cluster.hosts[source]).observe_node(TIMEOUT).await?.node.groups == 0);
                            ensure!(cluster.fixtures[0].catalog.read(TIMEOUT).await?.revision() == before_root + 1, "fault must follow the successful slot-settlement CAS");
                            lost_settlement = true;
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            })
            .await
            .context("joined member reclamation budget")?
            .with_context(|| format!("member reclamation leg {leg}, source {source}"))?;
            ensure!(
                leg != 1 || lost_settlement,
                "actual root CAS confirmation loss was not observed"
            );
            let settled = cluster.fixtures[0].catalog.read(TIMEOUT).await?;
            let binding = membership
                .membership()
                .fleet_status()
                .context("current fleet membership")?
                .binding
                .key()?;
            for (ordinal, key) in [
                format!("member-cleanup/{}", entry.reservation),
                format!(
                    "member-cleanup/index/{binding}/{}",
                    hex::encode(cluster.fixtures[source].spec.node.bytes())
                ),
            ]
            .into_iter()
            .enumerate()
            {
                let mut id = [245 + leg as u8; 16];
                id[0] ^= (ordinal as u8) << 7;
                let forged = FleetMutation {
                    id,
                    operation: [245 + leg as u8; 16],
                    principal: "fixture".into(),
                    expected_revision: settled.revision(),
                    changes: vec![FleetChange {
                        table: FleetTable::Operations,
                        key,
                        value: None,
                    }],
                };
                ensure!(
                    matches!(
                        cluster.fixtures[0]
                            .catalog
                            .commit(&settled, &forged, TIMEOUT)
                            .await,
                        Err(FleetCatalogError::Invalid(_))
                    ),
                    "generic mutation changed cleanup receipt/index authority"
                );
            }
            ensure!(
                RaftCellsOperator::new(&cluster.hosts[source])
                    .reclaim_removed_member(reservation, TIMEOUT)
                    .await?,
                "exact physical reclamation replay"
            );
            ensure!(
                cluster.fixtures[0].catalog.read(TIMEOUT).await?.revision() == settled.revision(),
                "settlement replay refunded twice"
            );
            let after = RaftCellsOperator::new(&cluster.hosts[source])
                .observe_node(TIMEOUT)
                .await?;
            let floor = cluster.fixtures[0]
                .catalog
                .get(
                    &settled,
                    FleetTable::Operations,
                    &format!(
                        "resource-floor/{}",
                        hex::encode(cluster.fixtures[source].spec.node.bytes())
                    ),
                    TIMEOUT,
                )
                .await?
                .context("settled member resource floor")?;
            ensure!(floor.len() >= 45 && &floor[..8] == b"CLRCAT01" && floor[8] == 64);
            let size = u32::from_be_bytes(floor[9..13].try_into()?) as usize;
            ensure!(size + 45 == floor.len());
            use sha2::Digest as _;
            ensure!(sha2::Sha256::digest(&floor[..13 + size]).as_slice() == &floor[13 + size..]);
            let floor: serde_json::Value = serde_json::from_slice(&floor[13..13 + size])?;

            ensure!(
                floor["physical"]["engine_slots"] == 0,
                "collected member slot remains charged"
            );
            ensure!(
                floor["physical"]["durable_bytes"] == 1024 * 1024,
                "collected member disk reservation remains charged"
            );
            ensure!(
                floor["physical"]["memory_bytes"]
                    .as_u64()
                    .is_some_and(|bytes| bytes >= after.startup_bounds.bounded_buffer_bytes),
                "installed memory was refunded"
            );

            ensure!(
                after.node.groups == 0,
                "obsolete engine mapping survived GC"
            );
            ensure!(
                RaftCellsOperator::new(&cluster.hosts[source])
                    .start_managed_first_group(cluster.history, TIMEOUT)
                    .await
                    .is_err(),
                "member fence allowed old genesis resurrection"
            );
            ensure!(
                RaftCellsOperator::new(&cluster.hosts[source])
                    .observe_node(TIMEOUT)
                    .await?
                    .node
                    .groups
                    == 0
            );
            eprintln!("CG11 collected obsolete source {source}, leg {leg}; groups=0; settlement revision={}", settled.revision());
            if leg == 1 {
                outgoing = Some(entry.target.clone());
            }
            if leg == 2 || leg == 3 {
                let returned_index = if leg == 2 {
                    0
                } else {
                    cluster
                        .fixtures
                        .iter()
                        .position(|f| hex::encode(f.spec.node.bytes()) == entry.target)
                        .context("returned joined target")?
                };
                let physical = RaftCellsOperator::new(&cluster.hosts[2])
                    .inspect_peer_physical_inventory(
                        cluster.fixtures[returned_index].spec.node,
                        cut.revision(),
                        TIMEOUT,
                    )
                    .await?;
                let inventory = physical.inventory.context("returned member inventory")?;
                let returned = inventory
                    .group_history(&cluster.history)
                    .context("returned shared history")?;
                ensure!(
                    returned.in_configuration() && returned.member().get() > leg as u64 + 2,
                    "return reused an obsolete member ID"
                );
                let seed = seed.as_ref().context("returned cells")?;
                for (i, (cell, original)) in seed.cells.iter().zip(&seed.receipts).enumerate() {
                    let handle = cluster.hosts[returned_index].cell(cell.clone())?;
                    let read = handle
                        .query(
                            ProposalId::new([200 + (leg * 2 + i) as u8; 16])?,
                            &handle.contract("Get")?,
                            vec![],
                            QueryOptions {
                                consistency: QueryConsistency::Linearizable,
                                routing: QueryRouting::Local,
                                timeout: TIMEOUT,
                                ..Default::default()
                            },
                        )
                        .await?;
                    ensure!(
                        read.result == ([7i64, 11][i] + leg as i64).to_be_bytes()
                            && read.version.history == original.version.history
                            && read.served_by == returned.member()
                            && read.served_by_node.node
                                == cluster.fixtures[returned_index].spec.node,
                        "returned member did not serve its own current SQL state"
                    );
                }
            }
        }

        ensure!(
            membership.configuration().voters.len() == 3
                && membership.configuration().voters_outgoing.is_empty()
        );
    }
    if collect {
        return seed.context("seeded logical cells");
    }
    let cut = cluster.fixtures[0].catalog.read(TIMEOUT).await?;
    for index in [0, 1] {
        let physical = RaftCellsOperator::new(&cluster.hosts[2])
            .inspect_peer_physical_inventory(
                cluster.fixtures[index].spec.node,
                cut.revision(),
                TIMEOUT,
            )
            .await?;
        let inventory = physical.inventory.context("obsolete member inventory")?;
        let retained = inventory
            .group_history(&cluster.history)
            .context("retained obsolete copy")?;
        ensure!(
            physical.view.node.groups == 1
                && !retained.in_configuration()
                && retained.member().get() == index as u64 + 1
        );
    }
    seed.context("seeded logical cells")
}
