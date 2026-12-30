// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The fleet slot owns the exact pre-seal directory operation.
use super::*;
use cellule::raft::hosting::{
    Catalog, CatalogError, CatalogOptions, FleetCatalogError, FleetRequestIdentity, InitialMember,
    LogOpenMode, NodeRaft, RaftCellsOperator, RaftPeerNode, ReopenedManagedCellGroupTransition,
    RuntimeError,
};
use cellule::raft::verification::{
    cell_groups::{cell_routing_key, TransitionPhase},
    FleetChange, FleetMutation, FleetTable,
};

use cellule::fleet::management::{
    RaftFleetControl, RaftFleetFailureCode, RaftFleetTransitionGroup,
    RaftFleetTransitionSealRequest, RaftFleetTransitionSourceSealRequest,
};

#[path = "cell_group_transition_diagnostics.rs"]
pub(crate) mod diagnostics;

#[path = "cell_group_transition_admission.rs"]
mod admission;

#[path = "cell_group_managed_transition_preparation.rs"]
mod preparation;

#[path = "cell_group_managed_transition_retirement.rs"]
mod retirement;

#[path = "cell_group_transition_routing.rs"]
mod routing;

#[path = "cell_group_managed_transition_merge.rs"]
pub(crate) mod merge;

#[path = "cell_group_transition_restart.rs"]
pub(crate) mod restart;

#[path = "cell_group_transition_effects.rs"]
pub(crate) mod effects;

#[path = "cell_group_disaster_effects.rs"]
pub(crate) mod disaster_effects;

#[path = "cell_group_transition_closure.rs"]
pub(crate) mod closure;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_split_plan_fences_membership_and_replays_cancellation() -> Result<()> {
    Box::pin(run_plan(
        false,
        Arc::new(fault::Store::default()),
        Decision::Cancel,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_managed_split_plan() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(fault::Store::around(rustfs::store(
            "managed-transition",
            rooted,
        )?));
        Box::pin(run_plan(rooted, store, Decision::Cancel)).await?;
    }
    Ok(())
}

pub(crate) async fn child_requires_install_and_publication(rooted: bool) -> Result<()> {
    Box::pin(run_plan(
        rooted,
        Arc::new(fault::Store::default()),
        Decision::Authorize,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_seal_catches_up_trust_with_live_response_admission() -> Result<()> {
    Box::pin(run_plan(
        false,
        Arc::new(fault::Store::default()),
        Decision::AuthorizeTrustCatchup,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_seal_catches_up_trust_with_live_response_admission_extents() -> Result<()> {
    Box::pin(run_plan(
        true,
        Arc::new(fault::Store::default()),
        Decision::AuthorizeTrustCatchup,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_managed_split_authorization() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(fault::Store::around(rustfs::store(
            "managed-transition-authorize",
            rooted,
        )?));
        Box::pin(run_plan(rooted, store, Decision::Authorize))
            .await
            .with_context(|| format!("managed split authorization, extent images={rooted}"))?;
    }
    Ok(())
}

pub(crate) async fn qualify_retirement(rooted: bool, store: Arc<fault::Store>) -> Result<()> {
    Box::pin(run_plan(rooted, store, Decision::Retirement)).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecoveryPoint {
    Disabled,
    UnpublishedParents,
    PublishedChildren,
}

enum Decision {
    Authorize,
    AuthorizeTrustCatchup,
    Retirement,
    Publication,
    Cancel,
    SplitMerge {
        recovery_barrier: RecoveryPoint,
        check_child_fence: bool,
        check_resource_bounds: bool,
    },
}

async fn run_plan(rooted: bool, store: Arc<fault::Store>, decision: Decision) -> Result<()> {
    let class = disaster_effects::class()?
        .or(effects::class()?)
        .unwrap_or(counter_class()?);
    let mut first = Fixture::with_store(rooted, class, store).await?;
    let inspection_catchup = matches!(decision, Decision::AuthorizeTrustCatchup);
    if inspection_catchup {
        let host_store = Arc::new(fault::Store::around(first.store.clone()));
        first.catalog = Fixture::open_catalog(
            &first.domain,
            host_store.clone(),
            first.declaration.namespace.cluster,
        )?;
        first.host_store = Some(host_store);
    }
    if effects::enabled() || disaster_effects::state().is_some() {
        first.effects = Some(RaftEffectOptions::default());
        // The signed inbox protocol admits requests up to 60 KiB. Keep the
        // ordinary 1 KiB SQL fixture profile unchanged for all other cases.
        first.max_input_bytes = 64 * 1024;
    }
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        first,
        &[7, 8, 9],
        ArchiveSetup::Initialized,
        inspection_catchup,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    for root in &mut cluster.roots {
        root.disable_cleanup(true);
        eprintln!(
            "retained managed transition disk: {}",
            root.path().display()
        );
    }
    // A disaster fence takes and erases the source roots. Failure diagnostics
    // have separate custody and must never recreate an erased voter directory.
    let mut diagnostic_root = tempfile::tempdir()?;
    diagnostic_root.disable_cleanup(true);
    let diagnostic_store = cluster.fixtures[0].store.clone();
    eprintln!(
        "retained managed transition diagnostics: {}",
        diagnostic_root.path().display()
    );
    let merge = matches!(decision, Decision::SplitMerge { .. });
    let publication_only = matches!(decision, Decision::Publication);
    let expected_children = match decision {
        Decision::Authorize
        | Decision::AuthorizeTrustCatchup
        | Decision::Retirement
        | Decision::Publication
        | Decision::SplitMerge { .. } => 2,
        Decision::Cancel => 0,
    };
    let result = exercise(&mut cluster, rooted, decision).await;
    if result.is_err() {
        if let Err(error) = diagnostics::observations(&cluster).await {
            eprintln!("managed transition observations failed: {error:#}");
        }
        if let Err(error) =
            diagnostics::memory(&diagnostic_store, diagnostic_root.path(), "at-failure").await
        {
            eprintln!("managed transition memory snapshot failed: {error:#}");
        }
    }
    if merge {
        let shutdown = merge::close(
            cluster.nodes,
            &cluster.hosts,
            result.as_ref().ok().copied().flatten(),
        )
        .await;
        cluster.fixtures[0].domain.shutdown().await;
        if result.is_err() || shutdown.is_err() {
            if let Err(error) =
                diagnostics::memory(&diagnostic_store, diagnostic_root.path(), "after-close").await
            {
                eprintln!("managed transition memory snapshot failed: {error:#}");
            }
        }
        result?;
        return shutdown;
    }
    let activated = result.is_ok() && expected_children > 0 && !publication_only;
    let pending_quorums = if result.is_ok() { expected_children } else { 0 };
    let mut nodes = std::mem::take(&mut cluster.nodes);
    let spares = nodes.split_off(3);
    let joined = close_group_nodes(nodes, &cluster.hosts).await;
    // Start all destination drains together. Serial shutdown can elect a
    // successor while the next voter is already draining its local apply.
    let joined_spares =
        futures_util::future::join_all(spares.into_iter().zip(&cluster.hosts[3..]).map(
            |(node, host)| {
                stop_transfer_destination(node, host, expected_children, pending_quorums, activated)
            },
        ))
        .await;
    cluster.fixtures[0].domain.shutdown().await;
    if result.is_err() || joined.is_err() || joined_spares.iter().any(Result::is_err) {
        if let Err(error) =
            diagnostics::memory(&diagnostic_store, diagnostic_root.path(), "after-close").await
        {
            eprintln!("managed transition memory snapshot failed: {error:#}");
        }
    }
    result?;
    joined?;
    for result in joined_spares {
        result?;
    }
    if publication_only {
        closure::erase_and_restore(cluster).await?;
    }
    Ok(())
}

async fn stop_transfer_destination(
    node: Node,
    host: &RaftCells,
    expected: usize,
    pending_quorums: usize,
    active: bool,
) -> Result<()> {
    let controller = RaftCellsOperator::new(host)
        .resource_usage()
        .host
        .controller;
    ensure!(matches!(
        node.shutdown(ShutdownMode::Preserve).await?,
        NodeOutcome::Stopped(_)
    ));
    let report = RaftCellsOperator::new(host).close().await?;
    ensure!(
        controller.quarantined_groups == 0,
        "transfer destination had a quarantined group before shutdown"
    );
    ensure!(
        report.groups_total == expected
            && report.groups.len() == expected
            && report.omitted_groups == 0
            && report.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers,
        "transfer destination shutdown inventory: {report:?}"
    );
    ensure!(
        report.groups.iter().all(|group| group.active == active
            && !group.failed
            && group.applied.index == group.committed),
        "expected active={active}, shutdown inventory: {report:?}"
    );
    ensure!(
        report
            .groups
            .iter()
            .filter(|group| group.applied.index.get() > 1)
            .count()
            == pending_quorums
    );
    Ok(())
}

async fn boot_archived_voter<R: AsRef<std::path::Path> + Send + 'static>(
    fixture: &Fixture,
    root: R,
    mode: LogOpenMode,
    generation: u8,
) -> Result<(R, Node, RaftCells, RaftPeerNode)> {
    let fixture = fixture.clone();
    let domain = fixture.domain.clone();
    // Keep retained boot off the transition scenario's polling stack.
    let boot = domain.spawn(Box::pin(async move {
        let (node, mut config, services) = fixture
            .start_voter(root.as_ref(), mode, generation)
            .await?;
        let result = Box::pin(async {
            crate::managed_fixture::archives::configure(&mut config);
            let peer = config.peers[0].clone();
            Box::pin(NodeRaft::new(&node).start_raft_cells(config, services))
                .await
                .map(|host| (host, peer))
                .context("open the retained voter Raft host")
        })
        .await;
        match result {
            Ok((host, peer)) => Ok((root, node, host, peer)),
            Err(error) => {
                let stopped = node.shutdown(ShutdownMode::Preserve).await;
                Err(error.context(format!(
                    "start retained voter {} at process generation {generation}, shutdown={stopped:?}",
                    fixture.spec.label
                )))
            }
        }
    }))?;
    boot.await?
}

struct PendingMerge {
    directory: RangeDirectory,
    cells: Vec<CellHistory>,
    recovery_barrier: RecoveryPoint,
    check_child_fence: bool,
}

// Finish polling the split before starting the merge. Keeping both controller
// frames on the stack leaves too little room for cold archive reads in debug
// builds. Keep both phases in the same task for the operator and effect scopes.
async fn exercise(
    cluster: &mut ManagedCluster,
    rooted: bool,
    decision: Decision,
) -> Result<Option<GroupHistory>> {
    let Some(next) = split(cluster, rooted, decision).await? else {
        return Ok(None);
    };
    merge::run(
        cluster,
        &next.directory,
        next.cells,
        rooted,
        next.recovery_barrier,
        next.check_child_fence,
    )
    .await
}

// Construct the split future outside the caller's poll frame.
fn split(
    cluster: &mut ManagedCluster,
    rooted: bool,
    decision: Decision,
) -> impl std::future::Future<Output = Result<Option<PendingMerge>>> + '_ {
    Box::pin(exercise_split(cluster, rooted, decision))
}

// The split has two independent ReadIndex barriers on each destination.
// Recheck both in one request, in reverse order, locally and over TLS.
fn recheck_children<'a>(
    cluster: &'a ManagedCluster,
    directory: &'a RangeDirectory,
    operation: ProposalId,
    children: Vec<GroupHistory>,
) -> impl std::future::Future<Output = Result<()>> + 'a {
    Box::pin(recheck_children_inner(
        cluster, directory, operation, children,
    ))
}

async fn recheck_children_inner(
    cluster: &ManagedCluster,
    directory: &RangeDirectory,
    operation: ProposalId,
    mut children: Vec<GroupHistory>,
) -> Result<()> {
    use cellule::raft::hosting::{FleetQuorumCheck, InspectionError};
    let fixture = &cluster.fixtures[0];
    let cut = fixture.catalog.read(TIMEOUT).await?;
    let basis = fixture.domain.run(directory.observe()).await??.digest();
    let source = RaftCellsOperator::new(&cluster.hosts[3]);
    ensure!(children.len() == 2 && children[0] != children[1]);
    children.reverse();
    for destination in &cluster.hosts[3..5] {
        let node = RaftCellsOperator::new(destination).identity().node;
        let mut checks = Vec::new();
        let mut previous = Vec::new();
        for history in &children {
            let auth = fixture
                .catalog
                .authorize_group(&cut, history, TIMEOUT)
                .await?;
            let row = source
                .observe_peer_fleet_membership(node, auth.clone(), cut.revision(), TIMEOUT)
                .await?;
            checks.push(FleetQuorumCheck::new(auth, row.published_cut())?);
            previous.push(row);
        }
        for invalid in [
            vec![checks[0].clone(), checks[0].clone()],
            vec![checks[1].clone(); 33],
        ] {
            ensure!(matches!(
                source
                    .recheck_fleet_memberships(
                        node,
                        operation,
                        basis,
                        invalid,
                        cut.revision(),
                        TIMEOUT
                    )
                    .await,
                Err(InspectionError::Refused)
            ));
        }
        let wrong = RaftCellsOperator::new(&cluster.hosts[5]).identity().node;
        ensure!(matches!(
            source
                .recheck_fleet_memberships(
                    wrong,
                    operation,
                    basis,
                    checks.clone(),
                    cut.revision(),
                    TIMEOUT
                )
                .await,
            Err(InspectionError::Refused)
        ));
        let fresh = source
            .recheck_fleet_memberships(node, operation, basis, checks, cut.revision(), TIMEOUT)
            .await?;
        ensure!(fresh.len() == 2);
        for ((row, earlier), history) in fresh.iter().zip(previous).zip(&children) {
            ensure!(
                row.progress().history == *history
                    && row.membership().replica().node == node
                    && row.published_cut().covers(earlier.published_cut())?
            );
        }
    }
    Ok(())
}

async fn exercise_split(
    cluster: &mut ManagedCluster,
    rooted: bool,
    decision: Decision,
) -> Result<Option<PendingMerge>> {
    let fixture = &cluster.fixtures[0];
    let fleet = &fixture.catalog;
    let directory = &cluster.directory;
    let domain = &fixture.domain;
    let scope = cluster.history;
    let merge = matches!(decision, Decision::SplitMerge { .. });
    let pivot = if merge || effects::enabled() {
        let left = cell_routing_key(scope.namespace, &CellId::new("Counter:cold-0")?);
        let right = cell_routing_key(scope.namespace, &CellId::new("Counter:cold-1")?);
        left.max(right)
    } else {
        cell_routing_key(scope.namespace, &CellId::new("managed-split-pivot")?)
    };
    let operation = ProposalId::new([231; 16])?;
    let identity = |id, revision| FleetRequestIdentity {
        operation: operation.bytes(),
        ..request(id, revision)
    };
    let (children, plan, original) = if merge {
        let admitted = Box::pin(merge::admit_operator_split(
            cluster,
            pivot.cell().as_str(),
            operation,
        ))
        .await?;
        (
            admitted.children,
            admitted.selected.plan,
            admitted.selected.request,
        )
    } else {
        let parent = domain
            .run(directory.materialize_selected_history(scope))
            .await??;
        let view = domain.run(directory.observe()).await??;
        let (left, right) = parent.route().range.split(pivot)?;
        let voters = cluster.fixtures[3..]
            .iter()
            .enumerate()
            .map(|(index, fixture)| {
                Ok(InitialMember {
                    member: MemberId::new(index as u64 + 1)?,
                    node: fixture.spec.node,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut children = Vec::new();
        for (id, range) in [(232, left), (233, right)] {
            let snapshot = fleet.read(TIMEOUT).await?;
            let reserved = fleet
                .reserve_birth(
                    &snapshot,
                    &identity(id, snapshot.revision()),
                    directory,
                    CellGroupBirthSpec {
                        history: GroupHistory {
                            group: GroupId::new([id; 16])?,
                            incarnation: IncarnationId::new([id; 16])?,
                            ..scope
                        },
                        range,
                        epoch: RouteEpoch::new(2)?,
                        creation: ProposalId::new([id; 16])?,
                        voters: voters.clone(),
                        learners: vec![],
                    },
                    "Counter",
                    TIMEOUT,
                )
                .await?;
            children.push(reserved.authorization.route().clone());
        }
        let plan = directory.prepare_split(&view, operation, parent.route(), &children)?;
        ensure!(fleet
            .reopen_managed_transition(directory, operation, TIMEOUT)
            .await?
            .is_none());
        let before = fleet.read(TIMEOUT).await?;
        let original = identity(234, before.revision());
        fixture
            .store
            .fail_fleet_confirmation
            .store(true, Ordering::Release);
        let lost = fleet
            .plan_managed_transition(&original, directory, &plan, TIMEOUT)
            .await;
        ensure!(
            matches!(lost, Err(FleetCatalogError::Storage(_))),
            "lost plan confirmation: {lost:?}"
        );
        ensure!(!fixture
            .store
            .fail_fleet_confirmation
            .load(Ordering::Acquire));
        ensure!(fleet.read(TIMEOUT).await?.revision() == before.revision() + 1);
        ensure!(domain.run(directory.active_transition()).await??.is_none());
        (children, plan, original)
    };
    restart::register(&children);
    let reopened = Fixture::open_catalog(domain, fixture.store.clone(), scope.cluster)?;
    let adapter = Catalog::new(
        fixture.store.clone(),
        CatalogOptions {
            prefix: "managed/".into(),
            ..Default::default()
        },
    )?;
    let namespace = domain
        .run(adapter.existing_namespace(fixture.declaration.namespace.clone()))
        .await??;
    let directory = RangeDirectory::new(namespace, DirectoryLimits::default())?;
    let directory = &directory;
    let recovered = reopened
        .reopen_managed_transition(directory, operation, TIMEOUT)
        .await?
        .context("reopen the exact admitted split with a fresh controller")?;
    ensure!(
        recovered.journal.as_ref().map(|journal| journal.phase())
            == merge.then_some(TransitionPhase::Planned)
    );
    ensure!(recovered.request == original && recovered.plan.encode() == plan.encode());
    drop(plan);
    let plan = &recovered.plan;
    let original = &recovered.request;
    let parent = domain
        .run(directory.materialize_selected_history(scope))
        .await??;
    let first = reopened
        .plan_managed_transition(original, directory, plan, TIMEOUT)
        .await?;
    ensure!(first.phase() == TransitionPhase::Planned);
    ensure!(
        fleet
            .plan_managed_transition(original, directory, plan, TIMEOUT)
            .await?
            == first
    );
    ensure!(matches!(
        domain
            .run(directory.authorize_transition_seal(plan))
            .await?,
        Err(CatalogError::ManagedAdmissionRequired)
    ));

    ensure!(matches!(
        reopened
            .authorize_managed_transition_seal(
                original,
                directory,
                plan,
                &cluster.hosts[0],
                TIMEOUT
            )
            .await,
        Err(FleetCatalogError::Conflict)
    ));

    let control = RaftFleetControl::new(domain, reopened.clone(), vec![directory.clone()])?;
    let mut seal_request = RaftFleetTransitionSealRequest {
        catalog_id: hex::encode(reopened.catalog_id()?),
        namespace_id: hex::encode(scope.namespace.bytes()),
        operation_id: hex::encode(operation.bytes()),
        request_id: hex::encode([237; 16]),
        plan_digest: hex::encode(plan.digest()),
        preparation_digest: hex::encode([88; 32]),
    };
    let unprepared = control
        .authorize_transition_seal(
            &original.principal,
            &seal_request.namespace_id,
            &seal_request.operation_id,
            &seal_request,
            TIMEOUT,
        )
        .await;
    ensure!(matches!(unprepared, Err(error) if error.code == RaftFleetFailureCode::Conflict));

    let check_resources = matches!(
        decision,
        Decision::SplitMerge {
            check_resource_bounds: true,
            ..
        }
    );
    let (registry, held, seeded, archived) = Box::pin(preparation::exercise(
        cluster,
        &reopened,
        directory,
        &recovered,
        &parent,
        &children,
        preparation::PreparationOptions {
            rooted,
            check_resources,
        },
    ))
    .await?;

    closure::acknowledged(&archived);
    effects::before_seal(cluster, &seeded.cells).await?;
    let cached_source = if matches!(
        decision,
        Decision::Authorize | Decision::AuthorizeTrustCatchup
    ) {
        Some(routing::prime(cluster, &seeded).await?)
    } else {
        None
    };
    let inspection = if matches!(decision, Decision::AuthorizeTrustCatchup) {
        Some(admission::hold_observer_behind_cut(&cluster.fixtures, &cluster.hosts).await?)
    } else {
        None
    };
    let admitted = fleet.read(TIMEOUT).await?;
    let other = identity(235, admitted.revision());
    let mutation = FleetMutation {
        id: other.id,
        operation: other.operation,
        expected_revision: other.expected_revision,
        principal: other.principal,
        changes: vec![FleetChange {
            table: FleetTable::Admissions,
            key: "test-membership".into(),
            value: None,
        }],
    };
    ensure!(matches!(
        fleet.commit(&admitted, &mutation, TIMEOUT).await,
        Err(FleetCatalogError::DisruptionInProgress { operation: actual }) if actual == operation.bytes()
    ));
    let cancel = identity(236, admitted.revision());
    if matches!(
        decision,
        Decision::Authorize
            | Decision::AuthorizeTrustCatchup
            | Decision::Retirement
            | Decision::Publication
            | Decision::SplitMerge { .. }
    ) {
        ensure!(matches!(
            reopened
                .authorize_managed_transition_seal(
                    &cancel,
                    directory,
                    plan,
                    &cluster.hosts[0],
                    TIMEOUT
                )
                .await,
            Err(FleetCatalogError::PayloadConflict)
        ));
        let prepared = control
            .transition_status(
                &seal_request.namespace_id,
                &seal_request.operation_id,
                TIMEOUT,
            )
            .await?;
        ensure!(prepared.phase == Some(TransitionPhase::Prepared));
        let source_request = RaftFleetTransitionSourceSealRequest {
            catalog_id: seal_request.catalog_id.clone(),
            namespace_id: seal_request.namespace_id.clone(),
            operation_id: seal_request.operation_id.clone(),
            request_id: hex::encode([177; 16]),
            plan_digest: seal_request.plan_digest.clone(),
            source: RaftFleetTransitionGroup {
                group_id: hex::encode(scope.group.bytes()),
                incarnation_id: hex::encode(scope.incarnation.bytes()),
            },
        };
        let before_authorization = control
            .seal_transition_source(
                &original.principal,
                &source_request.namespace_id,
                &source_request.operation_id,
                &source_request,
                TIMEOUT,
            )
            .await;
        ensure!(
            matches!(before_authorization, Err(error) if error.code == RaftFleetFailureCode::Conflict)
        );
        let mismatch = control
            .authorize_transition_seal(
                &original.principal,
                &seal_request.namespace_id,
                &seal_request.operation_id,
                &seal_request,
                TIMEOUT,
            )
            .await;
        ensure!(matches!(mismatch, Err(error) if error.code == RaftFleetFailureCode::Conflict));
        seal_request.preparation_digest =
            prepared.preparation_digest.context("prepared archive")?;
        let foreign = control
            .authorize_transition_seal(
                "different-operator",
                &seal_request.namespace_id,
                &seal_request.operation_id,
                &seal_request,
                TIMEOUT,
            )
            .await;
        ensure!(matches!(foreign, Err(error) if error.code == RaftFleetFailureCode::Forbidden));
        let reply = crate::managed_fixture::operator::authorize_transition_seal(
            fixture,
            directory,
            &original.principal,
            &cluster.hosts[0],
            &seal_request,
        )
        .await?;
        drop(inspection);
        ensure!(reply.request == seal_request && reply.phase == TransitionPhase::SealAuthorized);
        let replay = control
            .authorize_transition_seal(
                &original.principal,
                &seal_request.namespace_id,
                &seal_request.operation_id,
                &seal_request,
                TIMEOUT,
            )
            .await?;
        ensure!(replay == reply);
        let authorized = reopened
            .authorize_managed_transition_seal(
                original,
                directory,
                plan,
                &cluster.hosts[0],
                TIMEOUT,
            )
            .await?;
        ensure!(authorized.phase() == TransitionPhase::SealAuthorized);
        ensure!(
            authorized.preparation().map(hex::encode).as_deref()
                == Some(seal_request.preparation_digest.as_str())
        );
        ensure!(
            fleet
                .authorize_managed_transition_seal(
                    original,
                    directory,
                    plan,
                    &cluster.hosts[0],
                    TIMEOUT
                )
                .await?
                == authorized
        );
        ensure!(matches!(
            fleet
                .cancel_managed_transition(&admitted, &cancel, directory, plan, TIMEOUT)
                .await,
            Err(FleetCatalogError::Conflict)
        ));
        ensure!(fleet.read(TIMEOUT).await?.revision() == admitted.revision());
        ensure!(
            domain
                .run(directory.active_transition())
                .await??
                .context("authorized plan still owns the topology")?
                .1
                == authorized
        );
        ensure!(
            domain
                .run(directory.managed_preparation_holds(plan))
                .await??
                == vec![held.clone()]
        );
        let without_observer = control
            .seal_transition_source(
                &original.principal,
                &source_request.namespace_id,
                &source_request.operation_id,
                &source_request,
                TIMEOUT,
            )
            .await;
        ensure!(
            matches!(without_observer, Err(error) if error.code == RaftFleetFailureCode::Unsupported)
        );
        restart::checkpoint(
            cluster,
            directory,
            &recovered,
            TransitionPhase::SealAuthorized,
        )
        .await?;
        let voter = leader(&cluster.hosts[..3], scope).await?;
        let voter = &cluster.hosts[voter];
        let cut = Box::pin(crate::managed_fixture::operator::seal_transition_source(
            fixture,
            directory,
            &original.principal,
            voter,
            &source_request,
        ))
        .await?;
        let source = RaftCellsOperator::new(voter)
            .group(scope)
            .context("open the sealed source on the operator voter")?;
        let CellGroupSealOutcome::Applied(seal) = source
            .seal_managed_source(&recovered, TIMEOUT)
            .await
            .context("replay the operator source seal")?
        else {
            anyhow::bail!("operator seal lacks its durable source receipt");
        };
        ensure!(
            cut.index == seal.position().index.get()
                && cut.term == seal.position().term.get()
                && cut.authorization_digest == hex::encode(seal.authorization())
                && !source
                    .status()
                    .await
                    .context("read source status after sealing")?
                    .ready
        );
        Box::pin(preparation::verify_sealed_cut(
            cluster,
            &reopened,
            directory,
            &recovered,
            &parent,
            held.clone(),
            &seal,
        ))
        .await
        .context("verify the source cut and publish the managed children")?;
        if matches!(decision, Decision::Publication) {
            return Ok(None);
        }
        if let Some(cached) = &cached_source {
            routing::replay(cluster, cached, seeded.retry).await?;
        }
        let cells = seeded.cells.clone();
        Box::pin(preparation::verify_transferred_sql(
            cluster,
            directory,
            seeded,
            cached_source.as_ref(),
        ))
        .await
        .context("verify SQL and receipts on published children")?;
        drop(cached_source);
        restart::checkpoint(cluster, directory, &recovered, TransitionPhase::Active).await?;
        let tombstone = Box::pin(retirement::reopen_and_retire(
            cluster, directory, &recovered,
        ))
        .await
        .context("reopen and retire the sealed parent")?;
        Box::pin(preparation::verify_child_archive_coverage(
            cluster,
            directory,
            &recovered,
            tombstone,
            cells.clone(),
        ))
        .await
        .context("verify the child archive after retirement")?;
        restart::checkpoint(cluster, directory, &recovered, TransitionPhase::Retired).await?;
        effects::resume_children(cluster, directory)
            .await
            .context("resume pending deliveries on the children")?;
        if matches!(decision, Decision::Retirement) {
            recheck_children(
                cluster,
                directory,
                operation,
                children.iter().map(|r| r.history).collect(),
            )
            .await
            .context("batch both live children on the same destination boot")?;
            Box::pin(retirement::qualify_parent_cleanup(
                cluster, directory, &recovered, &registry, &held, &cells, archived,
            ))
            .await?;
        } else {
            Box::pin(retirement::park_and_release_parent(
                cluster, directory, &recovered,
            ))
            .await?;
        }
        Box::pin(preparation::verify_released_source_holds(
            cluster, directory, plan, &registry, held,
        ))
        .await?;
        effects::after_cleanup(cluster, directory)
            .await
            .context("check transferred receipts after parent cleanup")?;
        return match decision {
            Decision::SplitMerge {
                recovery_barrier,
                check_child_fence,
                ..
            } => Ok(Some(PendingMerge {
                directory: directory.clone(),
                cells,
                recovery_barrier,
                check_child_fence,
            })),
            _ => Ok(None),
        };
    }
    fixture
        .store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    let lost = fleet
        .cancel_managed_transition(&admitted, &cancel, directory, plan, TIMEOUT)
        .await;
    ensure!(matches!(lost, Err(FleetCatalogError::Storage(_))));
    ensure!(!fixture
        .store
        .fail_fleet_confirmation
        .load(Ordering::Acquire));
    ensure!(fleet.read(TIMEOUT).await?.revision() == admitted.revision() + 1);
    let cancelled = fleet
        .cancel_managed_transition(&admitted, &cancel, directory, plan, TIMEOUT)
        .await?;
    ensure!(
        fleet
            .cancel_managed_transition(&admitted, &cancel, directory, plan, TIMEOUT)
            .await?
            .applied_revision
            == cancelled.applied_revision
    );
    ensure!(
        fleet
            .plan_managed_transition(original, directory, plan, TIMEOUT)
            .await?
            .phase()
            == TransitionPhase::Cancelled
    );
    ensure!(domain.run(directory.active_transition()).await??.is_none());
    ensure!(matches!(
        reopened
            .authorize_managed_transition_seal(
                original,
                directory,
                plan,
                &cluster.hosts[0],
                TIMEOUT
            )
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    let cancelled_plan = reopened
        .reopen_managed_transition(directory, operation, TIMEOUT)
        .await?
        .context("cancelled operation must retain its exact historical receipt")?;
    ensure!(cancelled_plan.request == *original && cancelled_plan.plan.encode() == plan.encode());
    ensure!(
        cancelled_plan
            .journal
            .context("missing cancellation decision")?
            .phase()
            == TransitionPhase::Cancelled
    );
    ensure!(matches!(
        domain
            .run(directory.managed_preparation_holds(plan))
            .await?,
        Err(CatalogError::Fenced)
    ));
    ensure!(
        reopened
            .staged_managed_preparation_holds(directory, operation, TIMEOUT)
            .await?
            == Some(vec![held.clone()])
    );
    let archives = CellGroupArchivePool::new(Default::default())?;
    for _ in 0..2 {
        reopened
            .release_cancelled_preparation_holds(directory, operation, &archives, TIMEOUT)
            .await?;
    }
    preparation::verify_expired_holds(domain, directory, &registry, vec![held]).await?;
    let view = domain.run(directory.observe()).await??;
    ensure!(view.groups() == 1);
    Ok(None)
}

async fn commit_source_seal(
    voters: &[RaftCells],
    transition: &ReopenedManagedCellGroupTransition,
    history: GroupHistory,
) -> Result<GroupSourceSeal> {
    let voter = leader(voters, history).await?;
    let follower = RaftCellsOperator::new(&voters[(voter + 1) % voters.len()]).group(history)?;
    ensure!(matches!(
        follower.seal_managed_source(transition, TIMEOUT).await,
        Err(CellGroupControllerError::Runtime(RuntimeError::NotLeader))
    ));
    let source = RaftCellsOperator::new(&voters[voter]).group(history)?;
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let applied = tokio::time::timeout_at(deadline, async {
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match source.seal_managed_source(transition, remaining).await {
                Ok(CellGroupSealOutcome::Applied(seal)) => return Ok(seal),
                Ok(CellGroupSealOutcome::Accepted(_))
                | Err(CellGroupControllerError::Runtime(
                    RuntimeError::NotReady | RuntimeError::Overloaded,
                )) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(error) => return Err(error),
            }
        }
    })
    .await
    .context("managed parent did not apply its exact source seal")??;
    ensure!(applied.position().index.get() > 0 && !source.status().await?.ready);
    let CellGroupSealOutcome::Applied(replayed) =
        source.seal_managed_source(transition, TIMEOUT).await?
    else {
        anyhow::bail!("managed seal replay attempted another proposal");
    };
    ensure!(replayed == applied);
    Ok(applied)
}

pub(crate) fn qualify_split_merge(
    rooted: bool,
    store: Arc<fault::Store>,
    check_child_fence: bool,
    check_resource_bounds: bool,
) -> futures_util::future::LocalBoxFuture<'static, Result<()>> {
    Box::pin(run_plan(
        rooted,
        store,
        Decision::SplitMerge {
            recovery_barrier: RecoveryPoint::Disabled,
            check_child_fence,
            check_resource_bounds,
        },
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn managed_published_disaster_preserves_child_s3_tail() -> Result<()> {
    Box::pin(qualify_disaster(
        false,
        Arc::new(fault::Store::default()),
        RecoveryPoint::PublishedChildren,
    ))
    .await
}

/// Recover either side of the directory publication through the same managed API.
pub(crate) fn qualify_disaster(
    rooted: bool,
    store: Arc<fault::Store>,
    point: RecoveryPoint,
) -> futures_util::future::LocalBoxFuture<'static, Result<()>> {
    Box::pin(async move {
        ensure!(point != RecoveryPoint::Disabled);
        Box::pin(run_plan(
            rooted,
            store,
            Decision::SplitMerge {
                recovery_barrier: point,
                check_child_fence: false,
                check_resource_bounds: false,
            },
        ))
        .await
    })
}
