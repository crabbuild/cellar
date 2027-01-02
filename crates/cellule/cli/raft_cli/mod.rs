// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// This module is an explicit process boundary for environment, files and exit.
#![allow(clippy::disallowed_methods)]
//! Human operator commands use authenticated management, not bucket listing.
mod first_group;
mod http;
mod lifecycle;
mod maintenance;
mod nodes;
mod options;
mod park;
use crate::fleet::management::{
    RaftFleetAcceptance, RaftFleetFailure, RaftFleetFailureCode, RaftFleetFirstGroupStage,
    RaftFleetMovements, RaftFleetOperation, RaftFleetOutcome, RaftFleetStatus,
    RaftFleetTransitionActivation, RaftFleetTransitionAdmission,
    RaftFleetTransitionArchiveVerification, RaftFleetTransitionBasis,
    RaftFleetTransitionCancellation, RaftFleetTransitionChildSetup,
    RaftFleetTransitionChildSetupResult, RaftFleetTransitionChildStep,
    RaftFleetTransitionPreparation, RaftFleetTransitionPublication,
    RaftFleetTransitionResumeAcceptance, RaftFleetTransitionSealAuthorization,
    RaftFleetTransitionSourceArchive, RaftFleetTransitionSourceRetirement,
    RaftFleetTransitionSourceSeal, RaftFleetTransitionStatus,
};
use serde_json::{json, Value};
use std::time::Duration;

type Result<T> = std::result::Result<T, RaftFleetFailure>;

fn invalid(message: &str) -> RaftFleetFailure {
    RaftFleetFailure::invalid(message)
}

fn unavailable() -> RaftFleetFailure {
    RaftFleetFailure {
        code: RaftFleetFailureCode::Unavailable,
        outcome: RaftFleetOutcome::Unknown,
        message:
            "The management call was not confirmed; retain the exact request for reconciliation."
                .into(),
    }
}

/// Execute in an application execution domain. This function never exits the
/// embedding process and does not automatically retry a mutation.
pub async fn run(arguments: Vec<String>) -> Result<Value> {
    let options = options::parse(arguments)?;
    execute(&options).await
}

async fn execute(options: &options::Options) -> Result<Value> {
    use options::Action;
    let client = http::Client::new(options)?;
    let timeout = Duration::from_secs(30);
    match &options.action {
        Action::Park(action, request) => park::execute(&client, action, request).await,
        Action::FirstGroupStandby(namespace) => {
            let catalog = options
                .catalog_id
                .as_deref()
                .ok_or_else(|| invalid("missing catalog ID"))?;
            first_group::standby(&client, catalog, namespace, timeout).await
        }
        Action::FirstGroupReserve(plan) => first_group::reserve(&client, plan).await,
        Action::FirstGroupApply(plan) => first_group::apply(&client, plan, timeout).await,
        Action::FirstGroupPublish(request) => {
            first_group::mutate(
                &client,
                request,
                "publish",
                RaftFleetFirstGroupStage::Published,
            )
            .await
        }
        Action::FirstGroupArchive(request) => {
            first_group::mutate(
                &client,
                request,
                "archive",
                RaftFleetFirstGroupStage::ArchiveInitialized,
            )
            .await
        }
        Action::GrantMaintenance(node, request) => {
            maintenance::submit_action(&client, node, request, options.wait, options.timeout).await
        }
        Action::MaintenanceStatus(operation) => {
            maintenance::status(
                &client,
                options
                    .catalog_id
                    .as_deref()
                    .ok_or_else(|| invalid("missing catalog ID"))?,
                operation,
                options.wait,
                options.timeout,
            )
            .await
        }
        Action::PrepareMaintenance(node, request) => {
            maintenance::submit(
                &client,
                node,
                &request.operation,
                request.as_ref(),
                false,
                options.wait,
                options.timeout,
            )
            .await
        }
        Action::CancelMaintenance(node, request) => {
            maintenance::submit(
                &client,
                node,
                &request.operation,
                request.as_ref(),
                true,
                options.wait,
                options.timeout,
            )
            .await
        }
        Action::EvacuationStatus(operation) => {
            lifecycle::status(&client, options.catalog_id.as_deref(), operation, timeout).await
        }
        Action::Evacuate(node, request) => {
            lifecycle::execute(
                &client,
                lifecycle::Scope {
                    node,
                    catalog: &request.catalog_id,
                    request: &request.request_id,
                    operation: &request.operation_id,
                    revision: request.expected_revision,
                    verb: "evacuate",
                    process: None,
                    stop: None,
                    fence: None,
                },
                request.as_ref(),
                false,
                options.timeout,
            )
            .await
        }
        Action::PrepareRemoval(node, request) => {
            lifecycle::execute(
                &client,
                lifecycle::Scope {
                    node,
                    catalog: &request.catalog_id,
                    request: &request.request_id,
                    operation: &request.operation_id,
                    revision: request.expected_revision,
                    verb: "prepare-removal",
                    process: None,
                    stop: None,
                    fence: None,
                },
                request.as_ref(),
                options.wait,
                options.timeout,
            )
            .await
        }
        Action::StopNode(node, request) => {
            lifecycle::execute(
                &client,
                lifecycle::Scope {
                    node,
                    catalog: &request.operation.catalog_id,
                    request: &request.operation.request_id,
                    operation: &request.operation.operation_id,
                    revision: request.operation.expected_revision,
                    verb: "stop",
                    process: Some(&request.expected_process),
                    stop: Some(&request.operation.request_id),
                    fence: None,
                },
                request.as_ref(),
                false,
                options.timeout,
            )
            .await
        }
        Action::RemoveNode(node, request) => {
            lifecycle::execute(
                &client,
                lifecycle::Scope {
                    node,
                    catalog: &request.operation.catalog_id,
                    request: &request.operation.request_id,
                    operation: &request.operation.operation_id,
                    revision: request.operation.expected_revision,
                    verb: "remove",
                    process: None,
                    stop: Some(&request.stop_id),
                    fence: None,
                },
                request.as_ref(),
                options.wait,
                options.timeout,
            )
            .await
        }
        Action::CancelEvacuation(node, request) => {
            lifecycle::execute(
                &client,
                lifecycle::Scope {
                    node,
                    catalog: &request.operation.catalog_id,
                    request: &request.operation.request_id,
                    operation: &request.operation.operation_id,
                    revision: request.operation.expected_revision,
                    verb: "cancel-evacuation",
                    process: request.expected_process.as_deref(),
                    stop: None,
                    fence: request.fence_id.as_deref(),
                },
                request.as_ref(),
                false,
                options.timeout,
            )
            .await
        }
        Action::NodeStatus(node) => {
            nodes::status(&client, options.catalog_id.as_deref(), node, timeout).await
        }
        Action::NodeRegister(request) => nodes::register(&client, request).await,
        Action::NodeCapacity(node, request, activate) => {
            nodes::capacity(&client, node, request, *activate).await
        }
        Action::Discovery(verb, cursor, limit) => {
            let mut page = client
                .get::<crate::raft::hosting::RaftDiscoveryPage>(
                    "discovery",
                    cursor.as_deref(),
                    Some(*limit),
                    timeout,
                )
                .await?;
            check_catalog(options.catalog_id.as_deref(), &page.catalog_id)?;
            if page.observed_revision == 0
                || page.generation == 0
                || page.partition >= page.partitions
                || (page.partitions == 1 && page.remote_participants != 0)
                || page.members.len() > *limit
                || page.observed_peers > page.eligible_peers
                || page.rollout.as_ref().is_some_and(|r| {
                    r.overlap_ready > r.participants
                        || r.leaves_ready > r.overlap_ready
                        || r.retired > r.leaves_ready
                        || r.managed_inbound_recent.is_some() != r.managed_outbound_recent.is_some()
                        || (r.managed_inbound_recent.is_some()
                            && (!page.fresh || r.retired == r.leaves_ready))
                })
                || page.feed_replies > page.feed_requests
                || page.renewal_samples > page.feed_requests
                || page.missing_requests > page.feed_requests - page.renewal_samples
                || page.missing_failures > page.missing_requests
                || page.missing_failures > page.failed_connections
                || page
                    .missing_growth_deferred
                    .is_some_and(|count| count > page.missing_deferred)
            {
                return Err(unavailable());
            }
            if verb != "members" {
                page.members.clear();
                page.next_cursor = None;
            }
            let mut value = serde_json::to_value(&page).map_err(|_| unavailable())?;
            if verb == "diagnose" {
                value["recommendation"] = serde_json::Value::from(page.recommendation());
            }
            Ok(value)
        }
        Action::DiscoveryMode(request) => {
            let accepted = client
                .post::<crate::fleet::management::RaftFleetDiscoveryChange>(
                    "discovery/mode",
                    request.as_ref(),
                )
                .await?;
            if &accepted != request.as_ref() {
                return Err(unavailable());
            }
            serde_json::to_value(accepted).map_err(|_| unavailable())
        }
        Action::ReviewHold(request) => {
            let receipt = client
                .post::<crate::fleet::management::RaftFleetAutomationReceipt>(
                    "automation-hold/review",
                    request,
                )
                .await?;
            if receipt.request != *request
                || receipt.applied_revision != request.expected_revision + 1
            {
                return Err(unavailable());
            }
            serde_json::to_value(receipt).map_err(|_| unavailable())
        }
        Action::Status => {
            let view = client
                .get::<RaftFleetStatus>("status", None, None, timeout)
                .await?;
            check_catalog(options.catalog_id.as_deref(), &view.catalog_id)?;
            if view.observed_revision == 0 || view.active.as_ref().is_some_and(|v| v.terminal) {
                return Err(unavailable());
            }
            if let Some(controller) = &view.controller {
                controller.validate().map_err(|_| unavailable())?;
                if controller.clean_elapsed_ms.is_some()
                    && view
                        .automation_hold
                        .as_ref()
                        .and_then(|hold| hold.reviewed_revision)
                        .is_none()
                {
                    return Err(unavailable());
                }
            }
            for operation in view.active.iter().chain(view.placement.iter()) {
                operation.validate().map_err(|_| unavailable())?;
                check_catalog(Some(&view.catalog_id), &operation.catalog_id)?;
                if operation.observed_revision != view.observed_revision {
                    return Err(unavailable());
                }
            }
            serde_json::to_value(view).map_err(|_| unavailable())
        }
        Action::TransitionStatus(namespace, operation) => {
            let view = client
                .get::<RaftFleetTransitionStatus>(
                    &format!("namespaces/{namespace}/transitions/{operation}"),
                    None,
                    None,
                    timeout,
                )
                .await?;
            check_catalog(options.catalog_id.as_deref(), &view.catalog_id)?;
            if view.namespace_id != *namespace
                || view.operation_id != *operation
                || view.observed_fleet_revision == 0
            {
                return Err(unavailable());
            }
            serde_json::to_value(view).map_err(|_| unavailable())
        }
        Action::TransitionBasis(namespace) => {
            let basis = client
                .get::<RaftFleetTransitionBasis>(
                    &format!("namespaces/{namespace}/transition-basis"),
                    None,
                    None,
                    timeout,
                )
                .await?;
            check_catalog(options.catalog_id.as_deref(), &basis.catalog_id)?;
            check_catalog(None, &basis.directory_digest)?;
            if basis.namespace_id != *namespace
                || basis.fleet_revision == 0
                || basis.directory_revision == 0
            {
                return Err(unavailable());
            }
            serde_json::to_value(basis).map_err(|_| unavailable())
        }
        Action::TransitionAdmit(request) => {
            let path = format!(
                "namespaces/{}/transitions/{}/admit",
                request.namespace_id, request.operation_id,
            );
            let admitted = client
                .post::<RaftFleetTransitionAdmission>(&path, request.as_ref())
                .await?;
            check_catalog(None, &admitted.plan_digest)?;
            if admitted.request_id != request.request_id
                || admitted.operation_id != request.operation_id
            {
                return Err(unavailable());
            }
            serde_json::to_value(admitted).map_err(|_| unavailable())
        }
        Action::TransitionPrepare(request) => {
            use crate::raft::cell_groups::TransitionPhase;
            let path = format!(
                "namespaces/{}/transitions/{}/prepare",
                request.namespace_id, request.operation_id,
            );
            let prepared = client
                .post::<RaftFleetTransitionPreparation>(&path, request.as_ref())
                .await?;
            if prepared.request != **request
                || matches!(
                    prepared.phase,
                    TransitionPhase::Planned | TransitionPhase::Cancelled
                )
                || options::validate_catalog(&prepared.preparation_digest).is_err()
            {
                return Err(unavailable());
            }
            serde_json::to_value(prepared).map_err(|_| unavailable())
        }
        Action::TransitionSeal(request) => {
            use crate::raft::cell_groups::TransitionPhase;
            let path = format!(
                "namespaces/{}/transitions/{}/authorize-seal",
                request.namespace_id, request.operation_id,
            );
            let authorized = client
                .post::<RaftFleetTransitionSealAuthorization>(&path, request.as_ref())
                .await?;
            if authorized.request != **request
                || matches!(
                    authorized.phase,
                    TransitionPhase::Planned
                        | TransitionPhase::Prepared
                        | TransitionPhase::Cancelled
                )
            {
                return Err(unavailable());
            }
            serde_json::to_value(authorized).map_err(|_| unavailable())
        }
        Action::TransitionSealSource(request) => {
            let path = format!(
                "namespaces/{}/transitions/{}/seal-source",
                request.namespace_id, request.operation_id,
            );
            let sealed = client
                .post::<RaftFleetTransitionSourceSeal>(&path, request.as_ref())
                .await?;
            if sealed.request != **request
                || sealed.applied.as_ref().is_some_and(|cut| {
                    cut.index == 0
                        || cut.term == 0
                        || options::validate_catalog(&cut.authorization_digest).is_err()
                })
            {
                return Err(unavailable());
            }
            serde_json::to_value(sealed).map_err(|_| unavailable())
        }
        Action::TransitionRetireSource(request) => {
            use crate::raft::cell_groups::TransitionPhase;
            let path = format!(
                "namespaces/{}/transitions/{}/retire-source",
                request.namespace_id, request.operation_id,
            );
            let retired = client
                .post::<RaftFleetTransitionSourceRetirement>(&path, request.as_ref())
                .await?;
            if retired.request != **request
                || !matches!(
                    retired.phase,
                    TransitionPhase::Active | TransitionPhase::Retired
                )
                || retired
                    .applied
                    .as_ref()
                    .is_some_and(|position| position.index == 0 || position.term == 0)
                || (retired.phase == TransitionPhase::Retired && retired.applied.is_none())
            {
                return Err(unavailable());
            }
            serde_json::to_value(retired).map_err(|_| unavailable())
        }
        Action::TransitionCaptureSource(request) => {
            let path = format!(
                "namespaces/{}/transitions/{}/capture-source",
                request.namespace_id, request.operation_id,
            );
            let captured = client
                .post::<RaftFleetTransitionSourceArchive>(&path, request.as_ref())
                .await?;
            if captured.request != **request
                || captured.sealed.index == 0
                || captured.sealed.term == 0
                || options::validate_catalog(&captured.sealed.authorization_digest).is_err()
            {
                return Err(unavailable());
            }
            serde_json::to_value(captured).map_err(|_| unavailable())
        }
        Action::TransitionSetupChild(request) => {
            let path = format!(
                "namespaces/{}/transitions/{}/setup-child",
                request.namespace_id, request.operation_id,
            );
            let setup = client
                .post::<RaftFleetTransitionChildSetup>(&path, request.as_ref())
                .await?;
            let matches_step = match (request.step, &setup.result) {
                (
                    RaftFleetTransitionChildStep::Install,
                    RaftFleetTransitionChildSetupResult::Installed {
                        member,
                        node_id,
                        disk_lineage,
                        storage_instance,
                    },
                ) => {
                    *member > 0
                        && [node_id, disk_lineage, storage_instance]
                            .into_iter()
                            .all(|id| options::validate_id(id).is_ok())
                }
                (
                    RaftFleetTransitionChildStep::Attach,
                    RaftFleetTransitionChildSetupResult::Attached,
                ) => true,
                (
                    RaftFleetTransitionChildStep::InitializeArchive,
                    RaftFleetTransitionChildSetupResult::ArchiveInitialized,
                ) => true,
                (
                    RaftFleetTransitionChildStep::Quorum,
                    RaftFleetTransitionChildSetupResult::Quorum { index, term, phase },
                ) => {
                    use crate::raft::cell_groups::TransitionPhase;
                    *index > 1
                        && *term > 1
                        && matches!(
                            phase,
                            TransitionPhase::Sealed
                                | TransitionPhase::Installed
                                | TransitionPhase::Archived
                        )
                }
                _ => false,
            };
            if setup.request != **request || !matches_step {
                return Err(unavailable());
            }
            serde_json::to_value(setup).map_err(|_| unavailable())
        }
        Action::TransitionVerifyArchive(request)
        | Action::TransitionVerifyChildArchives(request) => {
            use crate::raft::cell_groups::TransitionPhase;
            let child_archives =
                matches!(&options.action, Action::TransitionVerifyChildArchives(_));
            let command = if child_archives {
                "verify-child-archives"
            } else {
                "verify-archive"
            };
            let path = format!(
                "namespaces/{}/transitions/{}/{command}",
                request.namespace_id, request.operation_id,
            );
            let verified = client
                .post::<RaftFleetTransitionArchiveVerification>(&path, request.as_ref())
                .await?;
            let valid_phase = match verified.phase {
                TransitionPhase::Active | TransitionPhase::Retired => true,
                TransitionPhase::Archived | TransitionPhase::Published => !child_archives,
                _ => false,
            };
            if verified.request != **request
                || !valid_phase
                || options::validate_catalog(&verified.archive_digest).is_err()
            {
                return Err(unavailable());
            }
            serde_json::to_value(verified).map_err(|_| unavailable())
        }
        Action::TransitionPublish(request) => {
            let path = format!(
                "namespaces/{}/transitions/{}/publish",
                request.namespace_id, request.operation_id,
            );
            let published = client
                .post::<RaftFleetTransitionPublication>(&path, request.as_ref())
                .await?;
            check_catalog(None, &published.tree_digest)?;
            check_catalog(None, &published.publication_digest)?;
            if published.request != **request || published.directory_revision == 0 {
                return Err(unavailable());
            }
            serde_json::to_value(published).map_err(|_| unavailable())
        }
        Action::TransitionActivate(request) => {
            use crate::raft::cell_groups::TransitionPhase;
            let path = format!(
                "namespaces/{}/transitions/{}/activate",
                request.namespace_id, request.operation_id,
            );
            let accepted = client
                .post::<RaftFleetTransitionActivation>(&path, request.as_ref())
                .await?;
            if accepted.request != **request
                || !matches!(
                    accepted.phase,
                    TransitionPhase::Published | TransitionPhase::Active
                )
                || accepted
                    .applied
                    .is_some_and(|position| position.index <= 1 || position.term <= 1)
                || (accepted.phase == TransitionPhase::Active && accepted.applied.is_none())
            {
                return Err(unavailable());
            }
            serde_json::to_value(accepted).map_err(|_| unavailable())
        }
        Action::TransitionResume(request) => {
            let path = format!(
                "namespaces/{}/transitions/{}/resume",
                request.namespace_id, request.operation_id,
            );
            let accepted = client
                .post::<RaftFleetTransitionResumeAcceptance>(&path, request.as_ref())
                .await?;
            if accepted.request != **request
                || Some(accepted.applied_revision) != request.expected_revision.checked_add(1)
                || accepted.observed_fleet_revision < accepted.applied_revision
            {
                return Err(unavailable());
            }
            serde_json::to_value(accepted).map_err(|_| unavailable())
        }
        Action::TransitionCancel(request) => {
            let path = format!(
                "namespaces/{}/transitions/{}/cancel",
                request.namespace_id, request.operation_id,
            );
            let cancelled = client
                .post::<RaftFleetTransitionCancellation>(&path, request.as_ref())
                .await?;
            if cancelled.request != **request
                || cancelled.applied_revision <= request.expected_revision
                || cancelled.observed_fleet_revision < cancelled.applied_revision
            {
                return Err(unavailable());
            }
            serde_json::to_value(cancelled).map_err(|_| unavailable())
        }
        Action::Operation(id) => {
            let view = client
                .get::<RaftFleetOperation>(&format!("operations/{id}"), None, None, timeout)
                .await?;
            view.validate().map_err(|_| unavailable())?;
            check_catalog(options.catalog_id.as_deref(), &view.catalog_id)?;
            if view.operation_id != *id {
                return Err(unavailable());
            }
            serde_json::to_value(view).map_err(|_| unavailable())
        }
        Action::Progress(id, cursor, limit) => {
            let page = client
                .get::<RaftFleetMovements>(
                    &format!("operations/{id}/movements"),
                    cursor.as_deref(),
                    Some(*limit),
                    timeout,
                )
                .await?;
            check_catalog(options.catalog_id.as_deref(), &page.catalog_id)?;
            if page.operation_id != *id
                || page.observed_revision == 0
                || page.entries.len() > *limit
            {
                return Err(unavailable());
            }
            serde_json::to_value(page).map_err(|_| unavailable())
        }
        Action::Wait(id) => serde_json::to_value(
            http::wait(
                &client,
                id,
                options
                    .catalog_id
                    .as_deref()
                    .ok_or_else(|| invalid("missing catalog ID"))?,
                options.timeout,
                false,
            )
            .await?,
        )
        .map_err(|_| unavailable()),
        Action::Begin(request) => {
            let accepted = client
                .post::<RaftFleetAcceptance>("operations", request)
                .await?;
            accepted.operation.validate().map_err(|_| unavailable())?;
            check_catalog(Some(&request.catalog_id), &accepted.operation.catalog_id)?;
            if accepted.request_id != request.operation_id
                || accepted.operation.operation_id != request.operation_id
            {
                return Err(unavailable());
            }
            if options.wait {
                serde_json::to_value(
                    http::wait(
                        &client,
                        &request.operation_id,
                        &request.catalog_id,
                        options.timeout,
                        false,
                    )
                    .await?,
                )
                .map_err(|_| unavailable())
            } else {
                serde_json::to_value(accepted).map_err(|_| unavailable())
            }
        }
        Action::Cancel(id, request) => {
            let accepted = client
                .post::<RaftFleetAcceptance>(&format!("operations/{id}/cancel"), request)
                .await?;
            accepted.operation.validate().map_err(|_| unavailable())?;
            check_catalog(Some(&request.catalog_id), &accepted.operation.catalog_id)?;
            if accepted.request_id != request.request_id || accepted.operation.operation_id != *id {
                return Err(unavailable());
            }
            if options.wait {
                serde_json::to_value(
                    http::wait(&client, id, &request.catalog_id, options.timeout, true).await?,
                )
                .map_err(|_| unavailable())
            } else {
                serde_json::to_value(accepted).map_err(|_| unavailable())
            }
        }
    }
}

/// Dedicated `cellule` process entry. The runtime/domain drop before termination;
/// library users call `run` and receive a typed result instead.
pub(crate) fn entry(arguments: Vec<String>) -> ! {
    use crate::cli_output::{Format, Output};
    if arguments
        .iter()
        .any(|a| matches!(a.as_str(), "--help" | "-h"))
        || arguments.first().is_some_and(|a| a == "help")
        || arguments.get(1).is_some_and(|a| a == "help")
    {
        let result = Output::new(Format::Text).line(format_args!("{}", options::HELP));
        std::process::exit(if result.is_ok() { 0 } else { 5 });
    }
    let json_output = arguments.iter().any(|a| a == "--json");
    let result = match options::parse(arguments) {
        Err(error) => Err(error),
        Ok(options) => {
            rustls::crypto::ring::default_provider()
                .install_default()
                .ok();
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Err(_) => Err(unavailable()),
                Ok(runtime) => runtime.block_on(async {
                    let domain =
                        crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
                    let result = domain
                        .run(execute(&options))
                        .await
                        .map_err(|_| unavailable())
                        .and_then(|r| r);
                    domain.shutdown().await;
                    result
                }),
            }
        }
    };
    let code = match result {
        Ok(value) => {
            let result = Output::new(if json_output {
                Format::Json
            } else {
                Format::Text
            })
            .row(&Record(value));
            if result.is_ok() {
                0
            } else {
                crate::note!("Unable to write the command result.");
                5
            }
        }
        Err(error) => {
            if json_output {
                if Output::new(Format::Json)
                    .row(&Record(json!({"error":error,"phase":null,"terminal":null})))
                    .is_err()
                {
                    crate::note!("Unable to write the command result.");
                }
            } else {
                crate::note!("{error}");
            }
            error.exit_code()
        }
    };
    std::process::exit(code)
}

struct Record(Value);

impl crate::cli_output::Record for Record {
    fn json(&self) -> Value {
        self.0.clone()
    }

    fn text(&self) -> std::borrow::Cow<'_, str> {
        std::borrow::Cow::Owned(format!("{:#}", self.0))
    }
}

fn catalog_mismatch() -> RaftFleetFailure {
    RaftFleetFailure { code: RaftFleetFailureCode::Conflict, outcome: RaftFleetOutcome::Unknown,
    message: "The response belongs to another catalog generation; the retained operation was not confirmed.".into() }
}

fn check_catalog(expected: Option<&str>, actual: &str) -> Result<()> {
    let mut digest = [0; 32];
    if actual.len() != 64
        || hex::decode_to_slice(actual, &mut digest).is_err()
        || hex::encode(digest) != actual
        || digest == [0; 32]
    {
        return Err(unavailable());
    }
    if expected.is_some_and(|expected| expected != actual) {
        return Err(catalog_mismatch());
    }
    Ok(())
}
