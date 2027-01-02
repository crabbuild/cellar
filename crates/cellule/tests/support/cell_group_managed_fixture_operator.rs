// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real operator CLI and admin admission for the managed fixture.

use super::*;
use cellule::fleet::management::{
    RaftFleetControl, RaftFleetFailure, RaftFleetFailureCode, RaftFleetFirstGroupPublish,
    RaftFleetFirstGroupStandby, RaftFleetOutcome, RaftFleetTransitionActivation,
    RaftFleetTransitionActivationRequest, RaftFleetTransitionAdmission,
    RaftFleetTransitionAdmissionRequest, RaftFleetTransitionArchiveVerification,
    RaftFleetTransitionBasis, RaftFleetTransitionCancel, RaftFleetTransitionChildSetup,
    RaftFleetTransitionChildSetupRequest, RaftFleetTransitionPreparation,
    RaftFleetTransitionPrepareRequest, RaftFleetTransitionPublication,
    RaftFleetTransitionPublishRequest, RaftFleetTransitionResume,
    RaftFleetTransitionResumeAcceptance, RaftFleetTransitionSealAuthorization,
    RaftFleetTransitionSealRequest, RaftFleetTransitionSourceArchive, RaftFleetTransitionSourceCut,
    RaftFleetTransitionSourceRetirement, RaftFleetTransitionSourceSeal,
    RaftFleetTransitionSourceSealRequest, RaftFleetTransitionStatus,
};
use cellule::raft::hosting::{
    CellGroupRecoveryPool, CellGroupStartupError, FleetGroupArchiveVerifier,
    FleetGroupAuthorization, RaftCellsOperator, RaftManagedFirstGroupRequest,
};
use futures_util::TryStreamExt as _;
use object_store::ObjectStore as _;
#[path = "raft_first_group_operator_cli.rs"]
mod cli;
pub use cli::CliReply;
use cli::{first_group_plan, OperatorCli, FLEET, OWNER, READER};

impl OperatorCli {
    const TRANSITION_WATCHDOG: Duration = Duration::from_secs(32);

    // Authorized transition work can use the admin handler's 25 s budget.
    // Let the CLI's 30 s HTTP deadline report an unknown outcome before
    // reaping it. Permission probes and outer operation limits stay short.
    async fn transition(&self, args: &[&str], token: &str) -> Result<CliReply> {
        self.call_with_timeout(args, token, Self::TRANSITION_WATCHDOG)
            .await
    }
}

fn operator_root() -> Result<tempfile::TempDir> {
    let mut root = tempfile::Builder::new()
        .prefix("cellule-managed-operator-")
        .tempdir()?;
    root.disable_cleanup(true);
    eprintln!("retained managed operator disk: {}", root.path().display());
    Ok(root)
}

pub(super) async fn provision(
    f: &Fixture,
    directory: &RangeDirectory,
    voter: &RaftCells,
    setup: RaftManagedFirstGroupRequest,
) -> Result<FleetGroupAuthorization> {
    let root = operator_root()?;
    let cli = open_cli(
        f,
        directory,
        root.path(),
        &setup.reservation.principal,
        None,
    )
    .await?;
    let result = exercise(f, &cli, root.path(), voter, setup).await;
    let joined = cli.close().await;
    if result.is_err() || joined.is_err() {
        eprintln!(
            "retained first-group operator disk: {}",
            root.keep().display()
        );
    }
    joined?;
    result
}

async fn open_cli(
    fixture: &Fixture,
    directory: &RangeDirectory,
    root: &Path,
    principal: &str,
    observer: Option<&RaftCells>,
) -> Result<OperatorCli> {
    let (bucket, mut control) = control(fixture, directory)?;
    if let Some(observer) = observer {
        control = control.with_node_observer(observer.clone());
    }
    OperatorCli::start(&fixture.domain, bucket, control, root, principal).await
}

fn control(fixture: &Fixture, directory: &RangeDirectory) -> Result<(Bucket, RaftFleetControl)> {
    let bucket = Bucket::from_clients(
        fixture.store.clone(),
        fixture.store.clone(),
        Arc::new(NoListing),
        StorageBackend::S3,
        "managed-component".into(),
        "tenant/".into(),
    )?;
    let catalog = Fixture::open_catalog(
        &fixture.domain,
        fixture.store.clone(),
        directory.namespace_config().cluster,
    )?;
    Ok((
        bucket,
        RaftFleetControl::new(&fixture.domain, catalog, vec![directory.clone()])?,
    ))
}

pub async fn prepare_transition(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    request: &RaftFleetTransitionPrepareRequest,
    preparer: Option<(FleetGroupArchiveVerifier, CellGroupRecoveryPool)>,
) -> Result<RaftFleetTransitionPreparation> {
    let root = operator_root()?;
    let (bucket, mut control) = control(fixture, directory)?;
    if let Some((verifier, recovery)) = preparer {
        control = control.with_transition_preparer(verifier, recovery);
    }
    let cli = OperatorCli::start(&fixture.domain, bucket, control, root.path(), principal).await?;
    let result = async {
        let plan = root.path().join("transition-prepare.json");
        std::fs::write(&plan, serde_json::to_vec(request)?)?;
        let command = [
            "transition",
            "prepare",
            &request.namespace_id,
            "--plan",
            plan.to_str()
                .context("UTF-8 transition preparation request path")?,
        ];
        let reader = cli
            .call(&command, READER)
            .await
            .context("prepare transition as read-only operator")?;
        ensure!(reader.code == 4);
        let owner = cli
            .transition(&command, OWNER)
            .await
            .context("prepare transition as owner")?;
        Ok::<_, anyhow::Error>(serde_json::from_value(owner.success()?)?)
    }
    .await;
    cli.close().await?;
    result
}

pub async fn capture_transition_source(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    request: &RaftFleetTransitionSourceSealRequest,
    preparer: (FleetGroupArchiveVerifier, CellGroupRecoveryPool),
) -> Result<RaftFleetTransitionSourceArchive> {
    let root = operator_root()?;
    let (bucket, mut control) = control(fixture, directory)?;
    control = control.with_transition_preparer(preparer.0, preparer.1);
    let cli = OperatorCli::start(&fixture.domain, bucket, control, root.path(), principal).await?;
    let result = async {
        let plan = root.path().join("transition-capture-source.json");
        std::fs::write(&plan, serde_json::to_vec(request)?)?;
        let command = [
            "transition",
            "capture-source",
            &request.namespace_id,
            "--plan",
            plan.to_str().context("UTF-8 source capture request path")?,
        ];
        ensure!(cli.call(&command, READER).await?.code == 4);
        let deadline = tokio::time::Instant::now() + OperatorCli::TRANSITION_WATCHDOG;
        let mut reply = cli.transition(&command, OWNER).await?;
        if reply.code == 5 {
            let failure: RaftFleetFailure = serde_json::from_value(reply.value["error"].clone())?;
            if failure.code == RaftFleetFailureCode::Unavailable
                && failure.outcome == RaftFleetOutcome::Unknown
            {
                // Only capture has this per-parent acquire slot. Reopen it
                // once with the same plan file and audit identity. Never
                // infer a sealed cut from the unconfirmed response.
                eprintln!("reconciling unconfirmed source capture against its original slot");
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                ensure!(!remaining.is_zero(), "source capture deadline elapsed");
                reply = cli.call_with_timeout(&command, OWNER, remaining).await?;
            }
        }
        let captured: RaftFleetTransitionSourceArchive = serde_json::from_value(reply.success()?)?;
        ensure!(&captured.request == request);
        Ok::<_, anyhow::Error>(captured)
    }
    .await;
    cli.close().await?;
    result
}

pub async fn reopen_transition_retirement(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    request: &RaftFleetTransitionSourceSealRequest,
) -> Result<RaftFleetTransitionSourceRetirement> {
    let root = operator_root()?;
    let (bucket, control) = control(fixture, directory)?;
    let cli = OperatorCli::start(&fixture.domain, bucket, control, root.path(), principal).await?;
    let result = async {
        let plan = root.path().join("transition-retire-source.json");
        std::fs::write(&plan, serde_json::to_vec(request)?)?;
        let command = [
            "transition",
            "retire-source",
            &request.namespace_id,
            "--plan",
            plan.to_str().context("UTF-8 retirement request path")?,
        ];
        ensure!(cli.call(&command, READER).await?.code == 4);
        Ok::<_, anyhow::Error>(serde_json::from_value(
            cli.transition(&command, OWNER).await?.success()?,
        )?)
    }
    .await;
    cli.close().await?;
    result
}

pub async fn verify_transition_archive(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    request: &RaftFleetTransitionPrepareRequest,
    preparer: (FleetGroupArchiveVerifier, CellGroupRecoveryPool),
    command_name: &str,
) -> Result<RaftFleetTransitionArchiveVerification> {
    let root = operator_root()?;
    let (bucket, mut control) = control(fixture, directory)?;
    control = control.with_transition_preparer(preparer.0, preparer.1);
    let cli = OperatorCli::start(&fixture.domain, bucket, control, root.path(), principal).await?;
    let result = async {
        let plan = root.path().join("transition-verify-archive.json");
        std::fs::write(&plan, serde_json::to_vec(request)?)?;
        let command = [
            "transition",
            command_name,
            &request.namespace_id,
            "--plan",
            plan.to_str()
                .context("UTF-8 archive verification request path")?,
        ];
        ensure!(cli.call(&command, READER).await?.code == 4);
        Ok::<_, anyhow::Error>(serde_json::from_value(
            cli.transition(&command, OWNER).await?.success()?,
        )?)
    }
    .await;
    cli.close().await?;
    result
}

pub async fn setup_transition_child(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    observer: &RaftCells,
    request: &RaftFleetTransitionChildSetupRequest,
    preparer: Option<(FleetGroupArchiveVerifier, CellGroupRecoveryPool)>,
) -> Result<RaftFleetTransitionChildSetup> {
    let root = operator_root()?;
    let (bucket, mut control) = control(fixture, directory)?;
    control = control.with_node_observer(observer.clone());
    if let Some((verifier, recovery)) = preparer {
        control = control.with_transition_preparer(verifier, recovery);
    }
    let cli = OperatorCli::start(&fixture.domain, bucket, control, root.path(), principal).await?;
    let result = async {
        let plan = root.path().join("transition-setup-child.json");
        std::fs::write(&plan, serde_json::to_vec(request)?)?;
        let command = [
            "transition",
            "setup-child",
            &request.namespace_id,
            "--plan",
            plan.to_str().context("UTF-8 child setup request path")?,
        ];
        ensure!(cli.call(&command, READER).await?.code == 4);
        Ok::<_, anyhow::Error>(serde_json::from_value(
            cli.transition(&command, OWNER).await?.success()?,
        )?)
    }
    .await;
    cli.close().await?;
    result
}

pub async fn transition_status(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    expected: &RaftFleetTransitionStatus,
) -> Result<()> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), principal, None).await?;
    let result = cli
        .transition(
            &[
                "transition",
                "status",
                &expected.namespace_id,
                "--operation-id",
                &expected.operation_id,
            ],
            READER,
        )
        .await;
    cli.close().await?;
    let observed: RaftFleetTransitionStatus = serde_json::from_value(result?.success()?)?;
    ensure!(observed == *expected);
    Ok(())
}

pub async fn resume_transition(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    observer: &RaftCells,
    request: &RaftFleetTransitionResume,
) -> Result<RaftFleetTransitionResumeAcceptance> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), principal, Some(observer)).await?;
    let plan = root.path().join("transition-resume.json");
    std::fs::write(&plan, serde_json::to_vec(request)?)?;
    let path = plan.to_str().context("UTF-8 transition plan path")?;
    let result = cli
        .transition(
            &[
                "transition",
                "resume",
                &request.namespace_id,
                "--plan",
                path,
            ],
            OWNER,
        )
        .await;
    cli.close().await?;
    Ok(serde_json::from_value(result?.success()?)?)
}

pub async fn admit_transition(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    request: &RaftFleetTransitionAdmissionRequest,
) -> Result<RaftFleetTransitionAdmission> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), principal, None).await?;
    let plan = root.path().join("transition-admission.json");
    std::fs::write(&plan, serde_json::to_vec(request)?)?;
    let path = plan
        .to_str()
        .context("UTF-8 transition admission plan path")?;
    let command = ["transition", "admit", &request.namespace_id, "--plan", path];
    let result = async {
        let basis: RaftFleetTransitionBasis = serde_json::from_value(
            cli.transition(&["transition", "basis", &request.namespace_id], READER)
                .await?
                .success()?,
        )?;
        ensure!(
            basis.directory_digest == request.expected_directory_digest
                && basis.fleet_revision >= request.expected_fleet_revision
        );
        ensure!(cli.call(&command, READER).await?.code == 4);
        Ok::<_, anyhow::Error>(serde_json::from_value(
            cli.transition(&command, OWNER).await?.success()?,
        )?)
    }
    .await;
    cli.close().await?;
    result
}

/// Give up an admitted split or merge through the real CLI and console. The
/// reply also holds a refusal, for the caller to check.
pub async fn cancel_transition(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    request: &RaftFleetTransitionCancel,
) -> Result<CliReply> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), principal, None).await?;
    let plan = root.path().join("transition-cancel.json");
    std::fs::write(&plan, serde_json::to_vec(request)?)?;
    let path = plan
        .to_str()
        .context("UTF-8 transition cancellation plan path")?;
    let command = [
        "transition",
        "cancel",
        &request.namespace_id,
        "--plan",
        path,
    ];
    let result = async {
        ensure!(cli.call(&command, READER).await?.code == 4);
        cli.transition(&command, OWNER).await
    }
    .await;
    cli.close().await?;
    result
}

pub async fn authorize_transition_seal(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    observer: &RaftCells,
    request: &RaftFleetTransitionSealRequest,
) -> Result<RaftFleetTransitionSealAuthorization> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), principal, Some(observer)).await?;
    let result = async {
        let plan = root.path().join("transition-seal-authorization.json");
        std::fs::write(&plan, serde_json::to_vec(request)?)?;
        let command = [
            "transition",
            "authorize-seal",
            &request.namespace_id,
            "--plan",
            plan.to_str()
                .context("UTF-8 transition authorization plan path")?,
        ];
        ensure!(cli.call(&command, READER).await?.code == 4);
        Ok::<_, anyhow::Error>(serde_json::from_value(
            cli.transition(&command, OWNER).await?.success()?,
        )?)
    }
    .await;
    let (joined, observations) = cli.close_with_seal_observations().await;
    if result.is_err() || joined.is_err() {
        let report = serde_json::json!({
            "format": 1,
            "transactional": false,
            "operation": "authorize-seal",
            "call_failed": result.is_err(),
            "close_failed": joined.is_err(),
            "observations": observations,
        });
        let retained = serde_json::to_vec_pretty(&report)
            .map_err(std::io::Error::other)
            .and_then(|bytes| {
                std::fs::write(
                    root.path().join("seal-authorization-observations.json"),
                    bytes,
                )
            });
        if retained.is_err() {
            eprintln!("managed seal observation could not be retained");
        }
    }
    // A failed close must not replace the original uncertain mutation result.
    let value = result?;
    joined?;
    Ok(value)
}

/// Verify that per-request capture survives the actual CLI/HTTP boundary.
pub async fn qualify_seal_observation(fixture: &Fixture, directory: &RangeDirectory) -> Result<()> {
    let root = operator_root()?;
    let cli = open_cli(
        fixture,
        directory,
        root.path(),
        "seal-observation-control",
        None,
    )
    .await?;
    let checked = async {
        let request = RaftFleetTransitionSealRequest {
            catalog_id: cli.catalog.clone(),
            namespace_id: hex::encode(directory.namespace_config().namespace.bytes()),
            operation_id: hex::encode([251; 16]),
            request_id: hex::encode([252; 16]),
            plan_digest: hex::encode([253; 32]),
            preparation_digest: hex::encode([254; 32]),
        };
        let plan = root.path().join("unknown-transition.json");
        std::fs::write(&plan, serde_json::to_vec(&request)?)?;
        let command = [
            "transition",
            "authorize-seal",
            &request.namespace_id,
            "--plan",
            plan.to_str().context("UTF-8 control plan")?,
        ];
        let response = cli.transition(&command, OWNER).await?;
        ensure!(response.code == 5);
        let failure: RaftFleetFailure = serde_json::from_value(response.value["error"].clone())?;
        ensure!(
            failure.code == RaftFleetFailureCode::NotFound
                && failure.outcome == RaftFleetOutcome::Unknown
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let (joined, rows) = cli.close_with_seal_observations().await;
    checked?;
    joined?;
    let rows = rows.as_array().context("seal observations")?;
    ensure!(
        rows.len() == 1
            && rows[0]["phase"] == "operator_authorization"
            && rows[0]["error_class"] == "operator_error"
    );
    Ok(())
}

pub async fn seal_transition_source(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    observer: &RaftCells,
    request: &RaftFleetTransitionSourceSealRequest,
) -> Result<RaftFleetTransitionSourceCut> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), principal, Some(observer)).await?;
    let result = async {
        let plan = root.path().join("transition-seal-source.json");
        std::fs::write(&plan, serde_json::to_vec(request)?)?;
        let command = [
            "transition",
            "seal-source",
            &request.namespace_id,
            "--plan",
            plan.to_str().context("UTF-8 source seal request path")?,
        ];
        ensure!(cli.call(&command, READER).await?.code == 4);
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let reply = cli.transition(&command, OWNER).await?;
                if reply.code == 5 {
                    let failure: RaftFleetFailure =
                        serde_json::from_value(reply.value["error"].clone())?;
                    ensure!(
                        matches!(
                            failure.code,
                            RaftFleetFailureCode::Busy | RaftFleetFailureCode::Unavailable
                        ),
                        "unexpected source seal failure: {failure:?}"
                    );
                } else {
                    let sealed: RaftFleetTransitionSourceSeal =
                        serde_json::from_value(reply.success()?)?;
                    ensure!(&sealed.request == request);
                    if let Some(cut) = sealed.applied {
                        let replay: RaftFleetTransitionSourceSeal = serde_json::from_value(
                            cli.transition(&command, OWNER).await?.success()?,
                        )?;
                        ensure!(
                            &replay.request == request && replay.applied.as_ref() == Some(&cut)
                        );
                        return Ok(cut);
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .context("operator parent seal did not apply")?
    }
    .await;
    cli.close().await?;
    result
}

pub async fn publish_transition(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    request: &RaftFleetTransitionPublishRequest,
) -> Result<RaftFleetTransitionPublication> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), principal, None).await?;
    let plan = root.path().join("transition-publication.json");
    std::fs::write(&plan, serde_json::to_vec(request)?)?;
    let path = plan
        .to_str()
        .context("UTF-8 transition publication plan path")?;
    let command = [
        "transition",
        "publish",
        &request.namespace_id,
        "--plan",
        path,
    ];
    let result = async {
        ensure!(cli.call(&command, READER).await?.code == 4);
        let value = cli.transition(&command, OWNER).await?.success()?;
        Ok::<_, anyhow::Error>(serde_json::from_value(value)?)
    }
    .await;
    cli.close().await?;
    result
}

pub async fn activate_transition_child(
    fixture: &Fixture,
    directory: &RangeDirectory,
    principal: &str,
    observer: &RaftCells,
    request: &RaftFleetTransitionActivationRequest,
) -> Result<RaftFleetTransitionActivation> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), principal, Some(observer)).await?;
    let plan = root.path().join("transition-activation.json");
    std::fs::write(&plan, serde_json::to_vec(request)?)?;
    let path = plan
        .to_str()
        .context("UTF-8 transition activation plan path")?;
    let command = [
        "transition",
        "activate",
        &request.namespace_id,
        "--plan",
        path,
    ];
    let result = async {
        ensure!(cli.call(&command, READER).await?.code == 4);
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let reply = cli.transition(&command, OWNER).await?;
                if reply.code != 5 {
                    let applied: RaftFleetTransitionActivation =
                        serde_json::from_value(reply.success()?)?;
                    if applied.applied.is_some() {
                        return Ok::<_, anyhow::Error>(applied);
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .context("operator did not confirm the child activation")?
    }
    .await;
    cli.close().await?;
    result
}

async fn exercise(
    f: &Fixture,
    cli: &OperatorCli,
    root: &Path,
    voter: &RaftCells,
    setup: RaftManagedFirstGroupRequest,
) -> Result<FleetGroupAuthorization> {
    let history = setup.group.history;
    let plan = first_group_plan(&cli.catalog, setup)?;
    let namespace = &plan.namespace_id;
    let url = &cli.url;
    let confirmation_id = hex::encode([61; 16]);
    let confirmation_revision = plan.expected_revision + 1;
    let observed: RaftFleetFirstGroupStandby = serde_json::from_value(
        cli.call(&["first-group", "standby", namespace], READER)
            .await?
            .success()?,
    )?;
    ensure!(observed.standby == plan.standby);
    let plan_path = root.join("plan.json");
    std::fs::write(&plan_path, serde_json::to_vec(&plan)?)?;
    let path = plan_path.to_str().context("UTF-8 plan path")?;
    let reserve = ["first-group", "reserve", namespace, "--plan", path];
    let revision = confirmation_revision.to_string();
    let publish = [
        "first-group",
        "publish",
        namespace,
        "--plan",
        path,
        "--request-id",
        &confirmation_id,
        "--expected-revision",
        &revision,
    ];

    let archive_id = hex::encode([62; 16]);
    let archive_revision = (confirmation_revision + 1).to_string();
    let archive = [
        "first-group",
        "archive",
        namespace,
        "--plan",
        path,
        "--request-id",
        &archive_id,
        "--expected-revision",
        &archive_revision,
    ];
    let apply_path = root.join("setup.json");
    let mut setup = serde_json::json!({
        "reservation": plan,
        "publication": {
            "request_id": confirmation_id,
            "expected_revision": confirmation_revision,
        },
        "archive": {
            "request_id": confirmation_id,
            "expected_revision": confirmation_revision + 1,
        },
    });
    let apply = [
        "first-group",
        "apply",
        namespace,
        "--plan",
        apply_path.to_str().context("UTF-8 setup path")?,
    ];
    std::fs::write(&apply_path, serde_json::to_vec(&setup)?)?;
    ensure!(cli.call(&apply, OWNER).await?.code == 2);
    ensure!(cli.revision().await? == plan.expected_revision);
    setup["archive"]["request_id"] = serde_json::Value::String(archive_id.clone());
    std::fs::write(&apply_path, serde_json::to_vec(&setup)?)?;
    ensure!(cli.call(&archive, READER).await?.code == 4);
    ensure!(cli.call(&archive, OWNER).await?.code == 3);
    let denied = cli.call(&reserve, READER).await?;
    ensure!(denied.code == 4);
    let early = cli.call(&publish, OWNER).await?;
    ensure!(early.code == 3);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == plan.expected_revision);
    ensure!(cli.revision().await? == plan.expected_revision);

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?;
    let foreign_namespace = hex::encode([77; 16]);
    for (fleet, namespace, status) in [
        (
            "foreign-fleet",
            namespace.as_str(),
            reqwest::StatusCode::FORBIDDEN,
        ),
        (
            FLEET,
            foreign_namespace.as_str(),
            reqwest::StatusCode::BAD_REQUEST,
        ),
    ] {
        let response = client
            .post(format!(
                "{url}/api/v1/fleets/{fleet}/raft/namespaces/{namespace}/first-group/reserve"
            ))
            .bearer_auth(OWNER)
            .json(&plan)
            .send()
            .await?;
        ensure!(
            response.status() == status,
            "foreign fleet or namespace route"
        );
    }
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == plan.expected_revision);

    let reservation = cli.call(&reserve, OWNER).await?.success()?;
    ensure!(reservation["stage"] == "reserved");
    ensure!(cli.call(&reserve, OWNER).await?.success()? == reservation);
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == confirmation_revision);

    let mut forged_plan = plan.clone();
    forged_plan.group_id = hex::encode([125; 16]);
    let forged = client
        .post(format!(
            "{url}/api/v1/fleets/{FLEET}/raft/namespaces/{namespace}/first-group/publish"
        ))
        .bearer_auth(OWNER)
        .json(&RaftFleetFirstGroupPublish {
            plan: forged_plan,
            request_id: hex::encode([126; 16]),
            expected_revision: confirmation_revision,
        })
        .send()
        .await?;
    ensure!(
        forged.status() == reqwest::StatusCode::CONFLICT,
        "forged group confirmation: {}",
        forged.status()
    );
    let failure = forged.json::<serde_json::Value>().await?;
    ensure!(failure["error"]["code"] == "conflict");
    ensure!(cli.call(&reserve, OWNER).await?.success()? == reservation);

    let mut changed = plan.clone();
    changed.publication_id = hex::encode([126; 16]);
    let changed_path = root.join("changed.json");
    std::fs::write(&changed_path, serde_json::to_vec(&changed)?)?;
    let altered = cli
        .call(
            &[
                "first-group",
                "reserve",
                namespace,
                "--plan",
                changed_path.to_str().context("UTF-8 plan path")?,
            ],
            OWNER,
        )
        .await?;
    ensure!(altered.code == 3 && altered.value["error"]["code"] == "payload_conflict");
    ensure!(f.catalog.read(TIMEOUT).await?.revision() == confirmation_revision);

    f.store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    let lost = cli.call(&apply, OWNER).await?;
    ensure!(lost.code == 5 && lost.value["error"]["outcome"] == "unknown");
    ensure!(lost.value["error"]["message"]
        .as_str()
        .is_some_and(|message| message.starts_with("First group publish stage.")));
    ensure!(!f.store.fail_fleet_confirmation.load(Ordering::Acquire));
    let selected = cli.call(&publish, OWNER).await?.success()?;
    ensure!(selected["stage"] == "published");
    // A reader who asks for a standby now is told why there is none.
    let taken = cli
        .call(&["first-group", "standby", namespace], READER)
        .await?;
    ensure!(
        taken.code == 3
            && taken.value["error"]["message"]
                == "This namespace already has groups, so no first group can be planned for it.",
        "standby of a published namespace: {}",
        taken.value
    );
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.revision() == confirmation_revision + 1);

    // Lose the fleet CAS reply and its first confirmation read after the
    // archive intent commits. The active initializer must reconcile it.
    f.store
        .fail_fleet_confirmation
        .store(true, Ordering::Release);
    let archive_receipt = cli.call(&archive, OWNER).await?.success()?;
    ensure!(!f.store.fail_fleet_confirmation.load(Ordering::Acquire));
    ensure!(!f.store.fail_fleet_read.load(Ordering::Acquire));
    ensure!(archive_receipt["stage"] == "archive_initialized");
    let writes = f.store.registry_writes.load(Ordering::Acquire);
    ensure!(cli.call(&archive, OWNER).await?.success()? == archive_receipt);
    let completed_revision = cli.revision().await?;
    let replay = cli.call(&apply, OWNER).await?.success()?;
    ensure!(
        replay["reservation"] == reservation
            && replay["publication"] == selected
            && replay["archive"] == archive_receipt
    );
    ensure!(cli.revision().await? == completed_revision);
    ensure!(f.store.registry_writes.load(Ordering::Acquire) == writes);
    let changed_id = hex::encode([63; 16]);
    let mut competing = archive;
    competing[6] = &changed_id;
    let conflict = cli.call(&competing, OWNER).await?;
    ensure!(conflict.code == 3 && conflict.value["error"]["code"] == "payload_conflict");

    // The fixture owns its store prefix and no voter has attached yet. Remove
    // its one registry while retaining the fleet intent and archive identity.
    let registry = f
        .store
        .list(None)
        .try_filter(|meta| {
            let is_registry = meta.location.as_ref().contains("/cell-group-archives/")
                && meta.location.as_ref().ends_with("/ownership/registry");
            std::future::ready(is_registry)
        })
        .try_collect::<Vec<_>>()
        .await?;
    let [registry] = registry.as_slice() else {
        anyhow::bail!("one archive registry must exist before activation");
    };
    let key = &registry.location;
    let bytes = f.store.get(key).await?.bytes().await?;
    f.store.delete(key).await?;
    let replay = cli.call(&archive, OWNER).await?;
    ensure!(replay.code == 5 && replay.value["error"]["outcome"] == "unknown");
    ensure!(matches!(
        f.store.head(key).await,
        Err(object_store::Error::NotFound { .. })
    ));
    let readiness = RaftCellsOperator::new(voter)
        .start_managed_first_group(history, Duration::from_millis(250))
        .await;
    ensure!(matches!(readiness, Err(CellGroupStartupError::Refused(_))));
    ensure!(
        RaftCellsOperator::new(voter)
            .observe_node(TIMEOUT)
            .await?
            .node
            .groups
            == 0
    );
    ensure!(matches!(
        f.store.head(key).await,
        Err(object_store::Error::NotFound { .. })
    ));
    f.store.put(key, bytes.into()).await?;
    ensure!(cli.call(&archive, OWNER).await?.success()? == archive_receipt);

    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.revision() == confirmation_revision + 2);
    Ok(f.catalog.authorize_group(&cut, &history, TIMEOUT).await?)
}

/// Exercise the reader grant and the shipped CLI over the actual admin router.
pub async fn discovery(
    fixture: &Fixture,
    directory: &RangeDirectory,
    observer: &RaftCells,
) -> Result<()> {
    let root = operator_root()?;
    let cli = open_cli(
        fixture,
        directory,
        root.path(),
        "fixture-owner",
        Some(observer),
    )
    .await?;
    let result = async {
        let status = cli
            .call(&["discovery", "status"], READER)
            .await?
            .success()?;
        ensure!(status["generation"] == 2 && status["fresh"] == true);
        ensure!(status["missing_growth_deferred"] == 0);
        ensure!(status["partition"] == 0 && status["partitions"] == 1);
        ensure!(status["remote_participants"] == 0 && status["eligible_peers"] == 3);
        ensure!(status["mode"] == "active" && status["suppressed_refreshes"] == 0);
        ensure!(
            status["last_renewal"] == "certificate_rotation" && status["automatic_renewals"] == 0
        );
        let client = reqwest::Client::builder()
            .timeout(TIMEOUT)
            .no_proxy()
            .build()?;
        let url = format!("{}/api/v1/fleets/{FLEET}/raft/discovery/metrics", cli.url);
        ensure!(client.get(&url).send().await?.status().is_client_error());
        let metrics = client
            .get(&url)
            .bearer_auth(READER)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        for sample in [
            "trust_fresh 1",
            "targeted_only 0",
            "observe_only 0",
            "suppressed_refreshes_total 0",
            "partition 0",
            "partitions 1",
            "remote_participants 0",
            "eligible_peers 3",
            "renewals_total 1",
            "automatic_renewals_total 0",
            "renewal_samples_total 0",
            "missing_requests_total 0",
            "missing_failures_total 0",
            "missing_deferred_total 0",
            "missing_growth_deferred_total 0",
            "recent_exchange 1",
        ] {
            ensure!(metrics
                .lines()
                .any(|row| row == format!("cellule_raft_discovery_{sample}")));
        }
        let count = |key: &str| -> Result<u64> {
            let prefix = format!("cellule_raft_discovery_{key}_total ");
            Ok(metrics
                .lines()
                .find_map(|line| line.strip_prefix(&prefix))
                .with_context(|| format!("missing counter {key}"))?
                .parse()?)
        };
        ensure!(count("proposed_refreshes")? > 0);
        ensure!(count("feed_requests")? >= count("feed_replies")?);
        ensure!(metrics.lines().any(|row| matches!(
            row,
            "cellule_raft_discovery_backoff 0" | "cellule_raft_discovery_backoff 1"
        )));
        let mut sample_total = 0u64;
        let mut scrape_total = 0u64;
        for key in [
            "inbound_errors",
            "inbound_timeouts",
            "outbound_errors",
            "outbound_timeouts",
        ] {
            sample_total += status["connection_failures"][key]
                .as_u64()
                .context("connection outcome")?;
            scrape_total += count(key)?;
        }
        ensure!(Some(sample_total) == status["failed_connections"].as_u64());
        ensure!(scrape_total == count("failed_connections")? && scrape_total >= sample_total);
        ensure!(!metrics.contains(status["observer"].as_str().context("observer")?));
        let members = cli
            .call(&["discovery", "members", "--limit", "1"], READER)
            .await?
            .success()?;
        ensure!(members["members"].as_array().is_some_and(|v| v.len() == 1));
        let cursor = members["next_cursor"]
            .as_str()
            .context("discovery page cursor")?;
        let next = cli
            .call(&["discovery", "members", "--cursor", cursor], READER)
            .await?
            .success()?;
        ensure!(next["members"].as_array().is_some_and(|v| v.len() == 2));
        let diagnosis = cli
            .call(&["discovery", "diagnose"], READER)
            .await?
            .success()?;
        ensure!(diagnosis["recommendation"].is_string());
        Box::pin(change_discovery_policy(&cli, root.path(), &diagnosis)).await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    cli.close().await?;
    result
}

fn discovery_plan(page: &serde_json::Value, id: u8, mode: &str) -> serde_json::Value {
    serde_json::json!({
        "catalog_id": page["catalog_id"],
        "observer": page["observer"],
        "expected_revision": page["observed_revision"],
        "mode_basis": page["mode_basis"],
        "mode": mode,
        "request_id": hex::encode([id;16]),
        "reason": "verify discovery fallback",
    })
}

// Exercise the deployed binary and audit store. The enclosing test seeds
// actual cell writes before these changes, then replaces a voter and verifies
// the cells and archive after repair.
async fn change_discovery_policy(
    cli: &OperatorCli,
    root: &Path,
    original: &serde_json::Value,
) -> Result<()> {
    let path = root.join("discovery-mode.json");
    let args = [
        "discovery",
        "set-mode",
        "--plan",
        path.to_str().context("plan path")?,
    ];
    let plan = discovery_plan;
    let write = |value: &serde_json::Value| -> Result<()> {
        std::fs::write(&path, serde_json::to_vec(value)?)?;
        Ok(())
    };
    let read = || async { cli.call(&["discovery", "status"], READER).await?.success() };
    let first = plan(original, 81, "observe_only");
    write(&first)?;
    ensure!(cli.call(&args, READER).await?.code == 4);
    ensure!(cli.call(&args, OWNER).await?.code == 4);
    ensure!(cli.call(&args, cli::DISCOVERY).await?.success()? == first);
    let observed = read().await?;
    ensure!(observed["mode"] == "observe_only" && observed["generation"] == original["generation"]);
    let activate = plan(&observed, 82, "active");
    write(&activate)?;
    ensure!(cli.call(&args, cli::DISCOVERY).await?.success()? == activate);
    let active = read().await?;
    ensure!(active["mode"] == "active" && active["mode_basis"] != original["mode_basis"]);
    // Returning to the original mode must not make an old sample usable.
    write(&plan(original, 83, "targeted_only"))?;
    ensure!(cli.call(&args, cli::DISCOVERY).await?.code == 3);
    write(&first)?;
    ensure!(cli.call(&args, cli::DISCOVERY).await?.success()? == first);
    ensure!(read().await?["mode"] == "active");
    write(&plan(&active, 81, "targeted_only"))?;
    ensure!(cli.call(&args, cli::DISCOVERY).await?.code == 3);
    let mut wrong = plan(&active, 84, "targeted_only");
    wrong["observer"] = hex::encode([99; 16]).into();
    write(&wrong)?;
    ensure!(cli.call(&args, cli::DISCOVERY).await?.code == 3);
    let suspend = plan(&active, 85, "targeted_only");
    write(&suspend)?;
    ensure!(cli.call(&args, cli::DISCOVERY).await?.success()? == suspend);
    let suspended = read().await?;
    ensure!(suspended["mode"] == "targeted_only" && suspended["phase"] == "suspended");
    ensure!(suspended["generation"] == original["generation"]);
    let resume = plan(&suspended, 86, "active");
    write(&resume)?;
    ensure!(
        cli.call_with_timeout(&args, cli::DISCOVERY, Duration::from_secs(32))
            .await?
            .success()?
            == resume
    );
    let current = read().await?;
    ensure!(current["mode"] == "active" && current["generation"] == 3);
    ensure!(current["last_renewal"] == "resume" && current["automatic_renewals"] == 0);
    // A lost acknowledgement of suspension cannot stop a resumed owner.
    write(&suspend)?;
    ensure!(cli.call(&args, cli::DISCOVERY).await?.success()? == suspend);
    ensure!(read().await?["mode"] == "active");
    let store = cellule_admin::AuditStore::open(&root.join("first-group-audit.sqlite"))?;
    let audit = store.list(FLEET)?;
    ensure!(audit.len() == 6);
    ensure!(audit.iter().all(|r| r.action == "raft_discovery_mode"
        && r.actor == "discovery-operator"
        && r.target.ends_with("verify discovery fallback")));
    ensure!(audit.iter().filter(|r| r.status == "accepted").count() == 4);
    ensure!(audit.iter().filter(|r| r.status == "not_submitted").count() == 2);
    Ok(())
}

/// Suspend and attempt an early resume while isolation is pending. After
/// removal, issue a separate resume against the newly observed revision.
pub async fn repair_discovery(
    fixture: &Fixture,
    directory: &RangeDirectory,
    observer: &RaftCells,
    revision: u64,
    during_repair: bool,
) -> Result<()> {
    let op = RaftCellsOperator::new(observer);
    tokio::time::timeout(TIMEOUT * 2, async {
        loop {
            let page = op.discovery(None, 1)?.context("missing repair observer")?;
            if page.fresh && page.observed_revision >= revision {
                ensure!(page.observed_revision == revision);
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .context("waiting for repair observer trust")??;
    let root = tempfile::tempdir()?;
    let cli = open_cli(
        fixture,
        directory,
        root.path(),
        "fixture-owner",
        Some(observer),
    )
    .await?;
    let result = async {
        let path = root.path().join("discovery-mode.json");
        let args = [
            "discovery",
            "set-mode",
            "--plan",
            path.to_str().context("plan path")?,
        ];
        let read = || async { cli.call(&["discovery", "status"], READER).await?.success() };
        let page = read().await?;
        ensure!(page["observed_revision"] == revision && page["fresh"] == true);
        ensure!(page["disruption_held"] == during_repair);
        let id = op.identity().node.bytes()[0];
        let plan = if during_repair {
            ensure!(page["mode"] == "active");
            discovery_plan(&page, 100 + id, "targeted_only")
        } else {
            ensure!(page["mode"] == "targeted_only");
            discovery_plan(&page, 120 + id, "active")
        };
        std::fs::write(&path, serde_json::to_vec(&plan)?)?;
        ensure!(
            cli.call_with_timeout(&args, cli::DISCOVERY, Duration::from_secs(32))
                .await?
                .success()?
                == plan
        );
        if during_repair {
            let paused = read().await?;
            ensure!(paused["phase"] == "suspended" && paused["disruption_held"] == true);
            let early = discovery_plan(&paused, 110 + id, "active");
            std::fs::write(&path, serde_json::to_vec(&early)?)?;
            let reply = cli.call(&args, cli::DISCOVERY).await?;
            let failure: RaftFleetFailure = serde_json::from_value(reply.value["error"].clone())?;
            ensure!(
                reply.code == 4
                    && failure.code == RaftFleetFailureCode::Blocked
                    && failure.outcome == RaftFleetOutcome::NotSubmitted,
                "{failure:?}"
            );
            ensure!(read().await?["mode_basis"] == paused["mode_basis"]);
        }
        Ok(())
    }
    .await;
    cli.close().await?;
    result
}

pub async fn await_hold(
    fixture: &Fixture,
    directory: &RangeDirectory,
    previous: Option<&str>,
) -> Result<String> {
    let (_, control) = control(fixture, directory)?;
    tokio::time::timeout(TIMEOUT * 6, async {
        loop {
            if let Some(hold) = control.status(TIMEOUT).await?.automation_hold {
                if Some(hold.hold_id.as_str()) != previous {
                    ensure!(hold.reviewed_revision.is_none());
                    ensure!(hold.failures[0].node == "05".repeat(16));
                    ensure!(hold.failures[1].node == "06".repeat(16));
                    return Ok(hold.hold_id);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("waiting for a durable overlapping-failure hold")?
}

pub async fn controller(
    fixture: &Fixture,
    directory: &RangeDirectory,
    observer: &RaftCells,
) -> Result<cellule::fleet::management::RaftFleetController> {
    let (_, control) = control(fixture, directory)?;
    let status = control
        .with_node_observer(observer.clone())
        .status(TIMEOUT)
        .await?;
    let view = status
        .controller
        .context("missing registered recovery worker")?;
    view.validate()?;
    Ok(view)
}

pub async fn probe_status(
    fixture: &Fixture,
    directory: &RangeDirectory,
    observer: &RaftCells,
    running: bool,
) -> Result<()> {
    let root = operator_root()?;
    let cli = open_cli(
        fixture,
        directory,
        root.path(),
        "probe-reader",
        Some(observer),
    )
    .await?;
    let result = async {
        let status = cli.call(&["status"], READER).await?.success()?;
        let view = &status["controller"];
        let metrics = reqwest::Client::builder()
            .timeout(TIMEOUT)
            .no_proxy()
            .build()?
            .get(format!(
                "{}/api/v1/fleets/{FLEET}/raft/status/metrics",
                cli.url
            ))
            .bearer_auth(READER)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        if !running {
            ensure!(view.is_null());
            ensure!(metrics.contains("cellule_raft_controller_observed 0"));
            ensure!(!metrics.contains("cellule_raft_controller_round_age_ms"));
            return Ok::<_, anyhow::Error>(());
        }
        let node = hex::encode(RaftCellsOperator::new(observer).identity().node.bytes());
        // A dispatched isolation can already have removed a boot from the
        // active probe set. Check both transports against the catalog.
        let (_, control) = control(fixture, directory)?;
        let inventory = control.inventory(1, TIMEOUT).await?;
        ensure!(inventory.nodes.len() == 4);
        let active = inventory
            .nodes
            .iter()
            .filter(|peer| {
                peer.node != node
                    && peer.state == cellule::raft::hosting::FleetNodeState::Active
                    && peer.process.is_some()
                    && !peer.isolated
            })
            .count();
        ensure!(active > 0 && view["observer"] == node);
        ensure!(
            view["active_peers"] == active,
            "CLI returned {} active peers, catalog has {active}",
            view["active_peers"]
        );
        ensure!(view["clean_elapsed_ms"].is_null());
        ensure!(metrics.contains("cellule_raft_controller_observed 1"));
        ensure!(metrics
            .lines()
            .any(|line| line == format!("cellule_raft_controller_active_peers {active}")));
        ensure!(!metrics.contains(&node));
        Ok(())
    }
    .await;
    cli.close().await?;
    result
}

pub async fn review_hold(fixture: &Fixture, directory: &RangeDirectory, id: &str) -> Result<()> {
    let root = operator_root()?;
    let cli = open_cli(fixture, directory, root.path(), "hold-reviewer", None).await?;
    let result = async {
        let status = cli.call(&["status"], READER).await?.success()?;
        ensure!(status["automation_hold"]["hold_id"] == id);
        let client = reqwest::Client::builder()
            .timeout(TIMEOUT)
            .no_proxy()
            .build()?;
        let url = format!("{}/api/v1/fleets/{FLEET}/raft/status/metrics", cli.url);
        ensure!(client.get(&url).send().await?.status().is_client_error());
        let read_metrics = || async {
            client
                .get(&url)
                .bearer_auth(READER)
                .send()
                .await?
                .error_for_status()?
                .text()
                .await
        };
        let metrics = read_metrics().await?;
        ensure!(
            !metrics.contains(id) && metrics.contains("cellule_raft_automation_review_pending 1")
        );

        let revision = status["observed_revision"].as_u64().context("revision")?;
        let expected = revision.to_string();
        let request = "ac".repeat(16);
        let mut command = [
            "operation",
            "review-hold",
            id,
            "--request-id",
            &request,
            "--expected-revision",
            &expected,
        ];
        ensure!(cli.call(&command, READER).await?.code == 4);
        let receipt = cli.call(&command, OWNER).await?.success()?;
        ensure!(receipt["applied_revision"] == revision + 1);
        ensure!(cli.call(&command, OWNER).await?.success()? == receipt);
        let different = "ad".repeat(16);
        command[4] = &different;
        ensure!(cli.call(&command, OWNER).await?.code != 0);
        let status = cli.call(&["status"], READER).await?.success()?;
        let metrics = read_metrics().await?;
        ensure!(
            metrics.contains("cellule_raft_automation_held 1")
                && metrics.contains("cellule_raft_automation_review_pending 0")
        );
        ensure!(status["automation_hold"]["reviewed_revision"] == revision + 1);
        ensure!(status["automation_hold"]["hold_id"] == id);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    cli.close().await?;
    result
}

pub async fn await_release(
    fixture: &Fixture,
    directory: &RangeDirectory,
    id: &str,
    service: &cellule::raft::hosting::FleetMovementService,
    observer: &RaftCells,
) -> Result<()> {
    let (_, control) = control(fixture, directory)?;
    let control = control.with_node_observer(observer.clone());
    let mut observed_progress = false;
    tokio::time::timeout(Duration::from_secs(350), async {
        loop {
            ensure!(service.status().running);
            let status = control.status(TIMEOUT).await?;
            let Some(hold) = status.automation_hold else {
                ensure!(
                    observed_progress,
                    "reviewed hold released without visible probe progress"
                );
                return Ok(());
            };
            ensure!(hold.hold_id == id && hold.reviewed_revision.is_some());
            if let Some(view) = status.controller {
                if view.clean_elapsed_ms.is_some_and(|elapsed| elapsed > 0) {
                    ensure!(
                        view.matches_control && view.round_age_ms.is_some_and(|age| age <= 5000)
                    );
                    observed_progress = true;
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await
    .with_context(|| format!("clean window did not complete: {:?}", service.status()))?
}
