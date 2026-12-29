// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! CG-13 zero-quorum recovery of a stable managed group. No transition owns
//! the group, so the operator admits a Fleet `Recovery` slot for an exact
//! selection; the shared managed recovery stages then fence, restore, settle
//! and retire it.
use super::*;
use cellule::fleet::management::{
    RaftFleetFailure, RaftFleetStableRecoveryBasis, RaftFleetStableRecoveryRequest,
    RaftFleetTransitionGroup as Group, RaftFleetVerifiedTransitionRecovery,
};
use cellule::raft::hosting::FleetTransitionRecoveryIntent;
use cellule::raft::verification::cell_groups::CellGroupArchiveIntent;

// The shared recovery driver attaches replacement voters as the managed
// fixture principal, so the stable admission uses the same principal.
const PRINCIPAL: &str = "managed-test";

/// Erase every voter of a stable managed group after an S3 tail, then restore
/// every cell with its receipts on fresh identities through the stable path.
pub(crate) fn qualify(
    rooted: bool,
    minimum: Durability,
    store: Arc<fault::Store>,
) -> futures_util::future::LocalBoxFuture<'static, Result<()>> {
    Box::pin(async move {
        let first = Fixture::with_store_policy(rooted, counter_class()?, minimum, store).await?;
        let mut cluster = Box::pin(ManagedCluster::start_with_applications(
            first,
            &[],
            ArchiveSetup::Initialized,
            false,
            None,
            FirstGroupSetup::Normal,
        ))
        .await?;
        let result = Box::pin(exercise(&mut cluster, rooted)).await;
        // The fence owns and erases the original voters. Join whatever remains.
        let shutdown = close(std::mem::take(&mut cluster.nodes), &cluster.hosts, None).await;
        cluster.fixtures[0].domain.shutdown().await;
        if result.is_err() || shutdown.is_err() {
            for root in std::mem::take(&mut cluster.roots) {
                eprintln!("retained stable recovery disk: {}", root.keep().display());
            }
        }
        result?;
        shutdown
    })
}

async fn exercise(cluster: &mut ManagedCluster, rooted: bool) -> Result<()> {
    let seeded = Box::pin(seed_cells(&cluster.hosts, cluster.history)).await?;
    let history = cluster.history;
    let voters = &cluster.hosts[..3];
    let host = &voters[leader(voters, history).await?];
    // The shared recovery driver replays each original receipt as `Add(1)`
    // and the S3 tail as `Add(0)`, so record exactly those commands.
    let mut routed = Vec::with_capacity(seeded.cells.len());
    let mut receipts = Vec::with_capacity(seeded.cells.len());
    for (cell, seed) in seeded.cells.iter().zip([7i64, 11]) {
        let handle = host.cell(cell.clone())?;
        let receipt = handle
            .command(
                &handle.contract("Add")?,
                1i64.to_be_bytes().to_vec(),
                CommandOptions::new(CommandId::new(ClientId::new([202; 16])?, 1)?, seeded.retry),
            )
            .await?;
        ensure!(receipt.result == (seed + 1).to_be_bytes());
        routed.push((cell.clone(), seed + 1));
        receipts.push(receipt);
    }
    let handle = host.cell(seeded.cells[0].clone())?;
    let initial = handle
        .command(
            &handle.contract("Add")?,
            0i64.to_be_bytes().to_vec(),
            CommandOptions {
                durability: Durability::S3,
                ..CommandOptions::new(CommandId::new(ClientId::new([200; 16])?, 2)?, seeded.retry)
            },
        )
        .await
        .context("acknowledge an S3 tail before the disaster")?;
    ensure!(initial.result == 8i64.to_be_bytes() && initial.durability == Durability::S3);

    let fixture = &cluster.fixtures[0];
    let domain = &fixture.domain;
    let directory = cluster.directory.clone();
    let namespace = hex::encode(history.namespace.bytes());
    let control = RaftFleetControl::new(domain, fixture.catalog.clone(), vec![directory.clone()])?;
    let group = Group {
        group_id: hex::encode(history.group.bytes()),
        incarnation_id: hex::encode(history.incarnation.bytes()),
    };
    let sources = control
        .stable_recovery_sources(&namespace, std::slice::from_ref(&group), TIMEOUT)
        .await
        .context("observe stable recovery sources")?;
    ensure!(sources.groups == std::slice::from_ref(&group));
    let operation = hex::encode([226; 16]);
    let request = RaftFleetStableRecoveryRequest {
        catalog_id: control.catalog_id().into(),
        namespace_id: namespace.clone(),
        operation_id: operation.clone(),
        request_id: hex::encode([227; 16]),
        expected_revision: sources.fleet_revision,
        directory_digest: sources.directory_digest.clone(),
        groups: sources.groups.clone(),
    };
    let stale = RaftFleetStableRecoveryRequest {
        directory_digest: hex::encode([99; 32]),
        ..request.clone()
    };
    let refused =
        Box::pin(control.admit_stable_recovery(PRINCIPAL, &namespace, &stale, TIMEOUT)).await;
    ensure!(
        matches!(refused, Err(ref failure) if failure.code == RaftFleetFailureCode::Conflict),
        "a stale directory root was admitted: {refused:?}"
    );
    let before = fixture
        .catalog
        .read(TIMEOUT)
        .await
        .context("read the Fleet root before admission")?;
    ensure!(before.revision() == sources.fleet_revision && !before.disruption_held());

    // A lost admission response is reconciled by an exact retry from a cold
    // controller. It never admits a second record.
    fixture
        .store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    let unknown =
        Box::pin(control.admit_stable_recovery(PRINCIPAL, &namespace, &request, TIMEOUT)).await;
    ensure!(
        matches!(unknown, Err(ref failure) if failure.code == RaftFleetFailureCode::Unavailable),
        "lost admission confirmation: {unknown:?}"
    );
    ensure!(!fixture
        .store
        .fail_fleet_confirmation
        .load(Ordering::Acquire));
    let (fresh_catalog, fresh_directory) = reopen_merge_controller(fixture).await?;
    let fresh = RaftFleetControl::new(domain, fresh_catalog, vec![fresh_directory])?;
    let admitted = Box::pin(fresh.admit_stable_recovery(PRINCIPAL, &namespace, &request, TIMEOUT))
        .await
        .context("reconcile the lost admission")?;
    ensure!(admitted.applied_revision == before.revision() + 1);
    let replayed =
        Box::pin(control.admit_stable_recovery(PRINCIPAL, &namespace, &request, TIMEOUT))
            .await
            .context("replay the rooted admission")?;
    ensure!(replayed == admitted);
    let changed = RaftFleetStableRecoveryRequest {
        request_id: hex::encode([228; 16]),
        ..request.clone()
    };
    let conflict =
        Box::pin(control.admit_stable_recovery(PRINCIPAL, &namespace, &changed, TIMEOUT)).await;
    ensure!(
        matches!(conflict, Err(ref failure) if failure.code == RaftFleetFailureCode::PayloadConflict),
        "a changed retry was admitted: {conflict:?}"
    );
    let current = fixture.catalog.read(TIMEOUT).await?;
    ensure!(current.disruption_held() && current.revision() == admitted.applied_revision);
    let competing = RaftFleetStableRecoveryRequest {
        operation_id: hex::encode([229; 16]),
        request_id: hex::encode([230; 16]),
        expected_revision: current.revision(),
        ..request.clone()
    };
    let blocked =
        Box::pin(control.admit_stable_recovery(PRINCIPAL, &namespace, &competing, TIMEOUT)).await;
    ensure!(
        matches!(blocked, Err(ref failure) if failure.code == RaftFleetFailureCode::Blocked),
        "a second disruption was admitted: {blocked:?}"
    );

    let basis = Box::pin(control.stable_recovery_basis(&namespace, &operation, TIMEOUT))
        .await
        .context("observe the stable recovery basis")?;
    ensure!(
        basis.sources == std::slice::from_ref(&group)
            && basis.directory_digest == request.directory_digest
            && basis.admission_digest == admitted.admission_digest
    );
    let foreign =
        Box::pin(control.prepare_stable_recovery_hold("foreign-operator", &basis, &group, TIMEOUT))
            .await;
    ensure!(matches!(foreign, Err(ref failure) if failure.code == RaftFleetFailureCode::Forbidden));
    let limits = CellGroupArchiveTailLimits {
        max_operations: 2,
        max_retained_bytes: 2 * CellGroupArchiveTailLimits::default().max_retained_bytes,
        ..Default::default()
    };
    let workspace = tempfile::tempdir()?;
    let verifier =
        crate::managed_fixture::verifier::open(fixture, workspace.path(), rooted, limits).await?;
    let recovery_control = control
        .clone()
        .with_transition_preparer(verifier, preparation::recovery_pool()?);
    let missing = Box::pin(recovery_control.verify_stable_recovery_archives(
        PRINCIPAL,
        &basis,
        Vec::new(),
        TIMEOUT,
    ))
    .await;
    ensure!(matches!(missing, Err(ref failure) if failure.code == RaftFleetFailureCode::Conflict));
    let mut basis = basis;
    let mut rounds = 0;
    let (holds, verified, intent) = loop {
        // The basis pins the Fleet root, so an unrelated Fleet write between
        // these reads refuses with Conflict, as does a hold intent that a newer
        // archive registry revision expired. Observe the basis again and retry,
        // as an operator reconciles. A replaced archive descriptor for the same
        // cut also refuses verification.
        match Box::pin(stage_intent(
            &control,
            &recovery_control,
            &basis,
            &operation,
        ))
        .await
        {
            Ok(staged) => break staged,
            Err(error)
                if rounds < 4
                    && error
                        .downcast_ref::<RaftFleetFailure>()
                        .is_some_and(|failure| failure.code == RaftFleetFailureCode::Conflict) =>
            {
                rounds += 1;
                basis = Box::pin(control.stable_recovery_basis(&namespace, &operation, TIMEOUT))
                    .await
                    .context("observe the stable recovery basis again")?;
            }
            Err(error) => return Err(error.context("stage the stable recovery intent")),
        }
    };
    ensure!(verified.stable_basis() == Some(&basis) && verified.transition_basis().is_none());
    ensure!(verified.archives().len() == 1 && verified.required_voter_lineages().len() == 3);
    let manifest = verified.archives()[0].recovery().manifest();
    for cell in &seeded.cells {
        let (leaf, _) = manifest
            .pin_cell(&cell.cell)
            .context("selected stable cell")?;
        ensure!(leaf.version.history == *cell);
    }
    let renamed = Box::pin(recovery_control.stage_transition_recovery_intent(
        PRINCIPAL,
        &hex::encode([231; 16]),
        &verified,
        TIMEOUT,
    ))
    .await;
    ensure!(
        renamed.is_err(),
        "a stable intent must use its admitted operation"
    );
    ensure!(
        intent.is_stable()
            && intent.transition().is_none()
            && intent.owner_operation() == [226; 16]
            && intent.archive_holds() == holds.as_slice()
    );
    // Advance the actual S3 registry after the only staged intent. This
    // acknowledgement must survive recovery under that same operation ID.
    let tail = handle
        .command(
            &handle.contract("Add")?,
            0i64.to_be_bytes().to_vec(),
            CommandOptions {
                durability: Durability::S3,
                ..CommandOptions::new(CommandId::new(ClientId::new([201; 16])?, 1)?, seeded.retry)
            },
        )
        .await
        .context("acknowledge a late S3 tail after staging the recovery intent")?;
    let (staged, _) = manifest
        .pin_cell(&tail.version.history.cell)
        .context("staged stable tail cell")?;
    ensure!(tail.result == 8i64.to_be_bytes() && tail.durability == Durability::S3);
    ensure!(tail.version.sequence > staged.version.sequence);
    drop(recovery_control);
    domain.blocking(move || workspace.close())?.await??;
    Box::pin(recover_selected(
        cluster,
        &directory,
        SelectedDisasterRecovery {
            intent,
            principal: PRINCIPAL.into(),
            routed,
            receipts,
            value_delta: 0,
            tail: Some(tail),
            publication: None,
        },
        rooted,
    ))
    .await
}

/// Acquire one hold per admitted source, verify them and stage the intent
/// against one observed basis. The old voters still archive until the fence,
/// so an acquisition can lose its reply or deadline. That outcome is unknown,
/// so `acquire_hold` reconciles the same persisted intent.
async fn stage_intent(
    control: &RaftFleetControl,
    recovery_control: &RaftFleetControl,
    basis: &RaftFleetStableRecoveryBasis,
    operation: &str,
) -> Result<(
    Vec<CellGroupArchiveHold>,
    RaftFleetVerifiedTransitionRecovery,
    FleetTransitionRecoveryIntent,
)> {
    let mut holds = Vec::with_capacity(basis.sources.len());
    for source in &basis.sources {
        // Both intents claim the registry's next revision. Acquiring the second
        // consumes it, so the first can never allocate a hold. Its refusal is
        // definite, unlike a lost reply: the caller prepares a new intent.
        let expired =
            Box::pin(control.prepare_stable_recovery_hold(PRINCIPAL, basis, source, TIMEOUT))
                .await?;
        let intent =
            Box::pin(control.prepare_stable_recovery_hold(PRINCIPAL, basis, source, TIMEOUT))
                .await?;
        holds.push(acquire_hold(control, basis, source, &intent).await?);
        match acquire_hold(control, basis, source, &expired).await {
            Err(failure)
                if failure.code == RaftFleetFailureCode::Conflict
                    && failure.outcome == RaftFleetOutcome::NotSubmitted => {}
            // A changed Fleet root refuses before the registry with an unknown
            // outcome; the caller observes the basis again.
            Err(failure) => return Err(failure.into()),
            Ok(_) => anyhow::bail!("an expired archive hold intent was acquired"),
        }
    }
    // Verification only reads, and an identical staging retry reopens the
    // original record, so an unknown outcome is retried with the same inputs.
    let mut attempts = 0;
    let verified = loop {
        match Box::pin(recovery_control.verify_stable_recovery_archives(
            PRINCIPAL,
            basis,
            holds.clone(),
            TIMEOUT,
        ))
        .await
        {
            Ok(verified) => break verified,
            Err(failure) if failure.code == RaftFleetFailureCode::Unavailable && attempts < 3 => {
                attempts += 1;
            }
            Err(failure) => return Err(failure.into()),
        }
    };
    let mut attempts = 0;
    let intent = loop {
        match Box::pin(
            recovery_control
                .stage_transition_recovery_intent(PRINCIPAL, operation, &verified, TIMEOUT),
        )
        .await
        {
            Ok(intent) => break intent,
            Err(failure) if failure.code == RaftFleetFailureCode::Unavailable && attempts < 3 => {
                attempts += 1;
            }
            Err(failure) => return Err(failure.into()),
        }
    };
    Ok((holds, verified, intent))
}

/// Acquire or reconcile one persisted intent. A lost reply or deadline leaves
/// the allocation unknown, so retry the same intent.
async fn acquire_hold(
    control: &RaftFleetControl,
    basis: &RaftFleetStableRecoveryBasis,
    source: &Group,
    intent: &CellGroupArchiveIntent,
) -> std::result::Result<CellGroupArchiveHold, RaftFleetFailure> {
    let mut attempts = 0;
    loop {
        match Box::pin(
            control.acquire_stable_recovery_hold(PRINCIPAL, basis, source, intent, TIMEOUT),
        )
        .await
        {
            Err(failure) if failure.code == RaftFleetFailureCode::Unavailable && attempts < 4 => {
                attempts += 1;
            }
            result => return result,
        }
    }
}
