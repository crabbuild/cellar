// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Human authorization and durable audit precede rooted fleet dispatch.
use crate::{
    api::ApiError,
    audit::{AuditPayloadConflict, Begin},
    Console, Permission, Principal,
};
use axum::{
    extract::{rejection::JsonRejection, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Extension, Json,
};
use cellule::fleet::management::{
    RaftFleetAcceptance, RaftFleetBegin, RaftFleetCancel, RaftFleetControl, RaftFleetFailure,
    RaftFleetFailureCode, RaftFleetOutcome, RaftFleetTransitionActivationRequest,
    RaftFleetTransitionAdmissionRequest, RaftFleetTransitionCancel,
    RaftFleetTransitionChildSetupRequest, RaftFleetTransitionPrepareRequest,
    RaftFleetTransitionPublishRequest, RaftFleetTransitionResume, RaftFleetTransitionSealRequest,
    RaftFleetTransitionSourceSealRequest,
};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

pub(super) const TIMEOUT: Duration = Duration::from_secs(25);

/// A body that the parser refused. The operator wrote it, so say what it was.
pub(super) fn unreadable(what: &str, rejected: JsonRejection) -> RaftFleetFailure {
    RaftFleetFailure::invalid(&format!("{what}: {}", rejected.body_text()))
}

pub(super) fn failure(value: RaftFleetFailure) -> Response {
    use RaftFleetFailureCode as C;
    let status = match value.code {
        C::InvalidInput => StatusCode::BAD_REQUEST,
        C::Conflict | C::PayloadConflict => StatusCode::CONFLICT,
        C::Blocked => StatusCode::LOCKED,
        C::Limit | C::Busy => StatusCode::TOO_MANY_REQUESTS,
        C::NotFound => StatusCode::NOT_FOUND,
        C::Unsupported => StatusCode::NOT_IMPLEMENTED,
        C::WaitTimeout => StatusCode::REQUEST_TIMEOUT,
        C::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        C::AuthRequired => StatusCode::UNAUTHORIZED,
        C::Forbidden => StatusCode::FORBIDDEN,
    };
    (
        status,
        Json(json!({"error":value,"phase":null,"terminal":null})),
    )
        .into_response()
}

pub(super) fn backend<'a>(
    console: &'a Console,
    fleet: &str,
) -> Result<&'a RaftFleetControl, RaftFleetFailure> {
    console
        .fleets
        .get(fleet)
        .and_then(|f| f.client.raft_fleet())
        .ok_or_else(RaftFleetFailure::unsupported)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DiscoveryQuery {
    cursor: Option<String>,
    limit: Option<usize>,
}

pub(crate) async fn discovery(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(fleet): Path<String>,
    Query(query): Query<DiscoveryQuery>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    Ok(
        match backend(&console, &fleet).and_then(|control| {
            control.discovery(query.cursor.as_deref(), query.limit.unwrap_or(64))
        }) {
            Ok(page) => Json(page).into_response(),
            Err(error) => failure(error),
        },
    )
}

/// A local policy is not a journaled topology mutation. A retry can recover
/// the original acknowledgement, but must never issue the command again.
pub(crate) async fn discovery_mode(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(fleet): Path<String>,
    body: Result<Json<cellule::fleet::management::RaftFleetDiscoveryChange>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetDiscovery)?;
    let Ok(Json(request)) = body else {
        return Ok(failure(RaftFleetFailure::invalid(
            "invalid discovery change",
        )));
    };
    if let Err(error) = request.validate() {
        return Ok(failure(error));
    }
    let Ok(bytes) = serde_json::to_vec(&request) else {
        return Ok(failure(RaftFleetFailure::invalid(
            "invalid discovery change",
        )));
    };
    let mut audit = match console.audit.begin(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!(
            "raft/discovery/{}/{:?}/revision/{} {}",
            request.observer, request.mode, request.expected_revision, request.reason
        ),
        "raft_discovery_mode",
        &hex_digest(&bytes),
    ) {
        Ok(Begin::Existing(previous)) => {
            return Ok(match previous.status.as_str() {
                "accepted" => (StatusCode::ACCEPTED, Json(request)).into_response(),
                "not_submitted" => failure(RaftFleetFailure {
                    code: RaftFleetFailureCode::Conflict,
                    outcome: RaftFleetOutcome::NotSubmitted,
                    message: "The original change was refused. Inspect the observer again.".into(),
                }),
                _ => failure(RaftFleetFailure {
                    code: RaftFleetFailureCode::Unavailable,
                    outcome: RaftFleetOutcome::Unknown,
                    message: "The original request is unconfirmed. Inspect the observer again."
                        .into(),
                }),
            });
        }
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => control.change_discovery_mode(&request, TIMEOUT).await,
        Err(error) => Err(error),
    };
    finish(&console, &mut audit, result.map(|()| request))
}

/// Scrape one observer directly. Use scrape-target labels for fleet and zone.
/// No identities, boot generations or error strings become series labels.
pub(crate) async fn discovery_metrics(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(fleet): Path<String>,
) -> Result<Response, ApiError> {
    use std::fmt::Write as _;
    principal.require(&fleet, Permission::MetadataRead)?;
    let page = match backend(&console, &fleet).and_then(|control| control.discovery(None, 1)) {
        Ok(page) => page,
        Err(error) => return Ok(failure(error)),
    };
    let mut text = String::new();
    let mut metric = |key: &str, kind: &str, value: u64| {
        let _ = writeln!(
            text,
            "# TYPE cellule_raft_discovery_{key} {kind}\ncellule_raft_discovery_{key} {value}"
        );
    };
    use cellule::raft::hosting::RaftDiscoveryMode;
    metric(
        "targeted_only",
        "gauge",
        u64::from(page.mode == RaftDiscoveryMode::TargetedOnly),
    );
    metric(
        "observe_only",
        "gauge",
        u64::from(page.mode == RaftDiscoveryMode::ObserveOnly),
    );
    metric(
        "proposed_refreshes_total",
        "counter",
        page.proposed_refreshes,
    );
    metric(
        "suppressed_refreshes_total",
        "counter",
        page.suppressed_refreshes,
    );
    metric("trust_fresh", "gauge", u64::from(page.fresh));
    metric("trust_age_milliseconds", "gauge", page.trust_age_ms);
    metric(
        "active",
        "gauge",
        u64::from(page.fresh && page.phase == "active"),
    );
    metric("partition", "gauge", u64::from(page.partition));
    metric("partitions", "gauge", u64::from(page.partitions));
    metric(
        "remote_participants",
        "gauge",
        page.remote_participants as u64,
    );
    metric("eligible_peers", "gauge", page.eligible_peers as u64);
    metric(
        "revoked",
        "gauge",
        u64::from(page.fresh && page.phase == "revoked"),
    );
    metric("revoked_peers", "gauge", page.revoked_peers as u64);
    metric("observed_peers", "gauge", page.observed_peers as u64);
    metric(
        "recent_exchange",
        "gauge",
        u64::from(page.exchange_age_ms.is_some_and(|age| age <= 30_000)),
    );
    if let Some(rollout) = page.rollout {
        metric("rollout_participants", "gauge", rollout.participants as u64);
        metric(
            "rollout_overlap_ready",
            "gauge",
            rollout.overlap_ready as u64,
        );
        metric("rollout_leaves_ready", "gauge", rollout.leaves_ready as u64);
        metric("rollout_retired", "gauge", rollout.retired as u64);
        metric(
            "rollout_paused",
            "gauge",
            u64::from(rollout.paused_for_disruption),
        );
        if let (Some(inbound), Some(outbound)) = (
            rollout.managed_inbound_recent,
            rollout.managed_outbound_recent,
        ) {
            metric(
                "rollout_managed_inbound_recent",
                "gauge",
                u64::from(inbound),
            );
            metric(
                "rollout_managed_outbound_recent",
                "gauge",
                u64::from(outbound),
            );
        }
    }
    metric("rollout_steps_total", "counter", page.rollout_steps);
    metric("renewals_total", "counter", page.renewals);
    metric(
        "automatic_renewals_total",
        "counter",
        page.automatic_renewals,
    );
    metric(
        "failed_connections_total",
        "counter",
        page.failed_connections,
    );
    let failures = page.connection_failures;
    metric("inbound_errors_total", "counter", failures.inbound_errors);
    metric(
        "inbound_timeouts_total",
        "counter",
        failures.inbound_timeouts,
    );
    metric("outbound_errors_total", "counter", failures.outbound_errors);
    metric(
        "outbound_timeouts_total",
        "counter",
        failures.outbound_timeouts,
    );
    metric("rejected_frames_total", "counter", page.rejected_frames);
    metric("dropped_frames_total", "counter", page.dropped_frames);
    metric("feed_requests_total", "counter", page.feed_requests);
    metric("feed_replies_total", "counter", page.feed_replies);
    metric("renewal_samples_total", "counter", page.renewal_samples);
    metric("missing_requests_total", "counter", page.missing_requests);
    metric("missing_failures_total", "counter", page.missing_failures);
    metric("missing_deferred_total", "counter", page.missing_deferred);
    if let Some(count) = page.missing_growth_deferred {
        metric("missing_growth_deferred_total", "counter", count);
    }
    metric("backoff", "gauge", u64::from(page.backoff_reason.is_some()));
    Ok((
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        text,
    )
        .into_response())
}

/// Scrape the catalog independently of any local discovery observer. A failed
/// read must fail the scrape so an outage cannot look like a cleared hold.
pub(crate) async fn status_metrics(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(fleet): Path<String>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    let control = match backend(&console, &fleet) {
        Ok(control) => control,
        Err(error) => return Ok(failure(error)),
    };
    let status = match control.status(TIMEOUT).await {
        Ok(status) => status,
        Err(error) => return Ok(failure(error)),
    };
    let held = u8::from(status.automation_hold.is_some());
    let pending = u8::from(
        status
            .automation_hold
            .is_some_and(|h| h.reviewed_revision.is_none()),
    );
    let mut text = format!(
        "# TYPE cellule_raft_automation_held gauge\ncellule_raft_automation_held {held}\n\
         # TYPE cellule_raft_automation_review_pending gauge\ncellule_raft_automation_review_pending {pending}\n"
    );
    append_controller_metrics(&mut text, status.controller.as_ref());
    Ok((
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        text,
    )
        .into_response())
}

// Emit no synthetic zero ages or counts when there is no local sample. Keep
// identities and operation IDs in the authorized status response only.
fn append_controller_metrics(
    text: &mut String,
    controller: Option<&cellule::fleet::management::RaftFleetController>,
) {
    use std::fmt::Write as _;
    let mut gauge = |key: &str, value: u64| {
        let _ = writeln!(
            text,
            "# TYPE cellule_raft_controller_{key} gauge\ncellule_raft_controller_{key} {value}"
        );
    };
    gauge("observed", u64::from(controller.is_some()));
    let Some(view) = controller else {
        return;
    };
    gauge("matches_control", u64::from(view.matches_control));
    gauge(
        "consecutive_round_failures",
        u64::from(view.consecutive_round_failures),
    );
    for (name, count) in [
        ("active_peers", view.active_peers),
        ("healthy_peers", view.healthy),
        ("suspect_peers", view.suspect),
        ("unavailable_peers", view.unavailable),
        ("unknown_peers", view.unknown),
    ] {
        gauge(name, count as u64);
    }
    if let Some(age) = view.round_age_ms {
        gauge("round_age_ms", age);
    }
    if let Some(elapsed) = view.clean_elapsed_ms {
        gauge("clean_elapsed_ms", elapsed);
    }
    if let Some(witness) = &view.witness {
        gauge("witness_failures", u64::from(witness.failures));
        gauge("witness_age_ms", witness.age_ms);
    }
    if let Some(repair) = &view.repair {
        gauge("verified_histories", repair.verified_histories);
        gauge("total_histories", repair.total_histories);
    }
}

pub(crate) async fn status(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(fleet): Path<String>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    Ok(match backend(&console, &fleet) {
        Ok(control) => match control.status(TIMEOUT).await {
            Ok(value) => Json(value).into_response(),
            Err(error) => failure(error),
        },
        Err(error) => failure(error),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InventoryQuery {
    limit: Option<usize>,
}

pub(crate) async fn inventory(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(fleet): Path<String>,
    Query(query): Query<InventoryQuery>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    Ok(match backend(&console, &fleet) {
        Ok(control) => match control.inventory(query.limit.unwrap_or(256), TIMEOUT).await {
            Ok(value) => Json(value).into_response(),
            Err(error) => failure(error),
        },
        Err(error) => failure(error),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CellsQuery {
    start: Option<u32>,
    limit: Option<u16>,
}

pub(crate) async fn cells(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, group)): Path<(String, String)>,
    Query(query): Query<CellsQuery>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    let (start, limit) = (query.start.unwrap_or(0), query.limit.unwrap_or(100));
    Ok(match backend(&console, &fleet) {
        Ok(control) => match control.cells(&group, start, limit, TIMEOUT).await {
            Ok(value) => Json(value).into_response(),
            Err(error) => failure(error),
        },
        Err(error) => failure(error),
    })
}

pub(crate) async fn operation(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, operation)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    Ok(match backend(&console, &fleet) {
        Ok(control) => match control.operation(&operation, TIMEOUT).await {
            Ok(value) => Json(value).into_response(),
            Err(error) => failure(error),
        },
        Err(error) => failure(error),
    })
}

pub(crate) async fn transition(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    Ok(match backend(&console, &fleet) {
        Ok(control) => match control
            .transition_status(&namespace, &operation, TIMEOUT)
            .await
        {
            Ok(value) => Json(value).into_response(),
            Err(error) => failure(error),
        },
        Err(error) => failure(error),
    })
}

pub(crate) async fn transition_basis(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    Ok(match backend(&console, &fleet) {
        Ok(control) => match control.transition_basis(&namespace, TIMEOUT).await {
            Ok(value) => Json(value).into_response(),
            Err(error) => failure(error),
        },
        Err(error) => failure(error),
    })
}

pub(crate) async fn admit_transition(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionAdmissionRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition admission",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition admission",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/admit"),
        "raft_transition_admit",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .admit_transition(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish_with_status(&console, &mut audit, result, "admitted")
}

pub(crate) async fn prepare_transition(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionPrepareRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition preparation",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition preparation",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/prepare"),
        "raft_transition_prepare",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .prepare_transition(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish_with_status(&console, &mut audit, result, "prepared")
}

pub(crate) async fn verify_transition_archive(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(selector): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionPrepareRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    verify_archive(&console, principal, selector, body, false).await
}

pub(crate) async fn verify_transition_child_archives(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(selector): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionPrepareRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    verify_archive(&console, principal, selector, body, true).await
}

async fn verify_archive(
    console: &Console,
    principal: Principal,
    (fleet, namespace, operation): (String, String, String),
    body: Result<Json<RaftFleetTransitionPrepareRequest>, JsonRejection>,
    child_archives: bool,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transfer archive verification",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transfer archive verification",
            )))
        }
    };
    let (path, action) = if child_archives {
        (
            "verify-child-archives",
            "raft_transition_verify_child_archives",
        )
    } else {
        ("verify-archive", "raft_transition_verify_archive")
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/{path}"),
        action,
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(console, &fleet) {
        Ok(control) if child_archives => {
            control
                .verify_transition_child_archives(
                    &principal.id,
                    &namespace,
                    &operation,
                    &request,
                    TIMEOUT,
                )
                .await
        }
        Ok(control) => {
            control
                .verify_transition_archive(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish_with_status(console, &mut audit, result, "archive_verified")
}

pub(crate) async fn authorize_transition_seal(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionSealRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition seal authorization",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition seal authorization",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/authorize-seal"),
        "raft_transition_authorize_seal",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .authorize_transition_seal(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish_with_status(&console, &mut audit, result, "seal_authorized")
}

pub(crate) async fn seal_transition_source(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionSourceSealRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition source seal",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition source seal",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/seal-source"),
        "raft_transition_seal_source",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .seal_transition_source(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish(&console, &mut audit, result)
}

pub(crate) async fn retire_transition_source(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionSourceSealRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition source retirement",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition source retirement",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/retire-source"),
        "raft_transition_retire_source",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .retire_transition_source(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish(&console, &mut audit, result)
}

pub(crate) async fn capture_transition_source(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionSourceSealRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition source capture",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition source capture",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/capture-source"),
        "raft_transition_capture_source",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .capture_transition_source(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish_with_status(&console, &mut audit, result, "source_captured")
}

pub(crate) async fn setup_transition_child(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionChildSetupRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition child setup",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition child setup",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/setup-child"),
        "raft_transition_setup_child",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .setup_transition_child(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish(&console, &mut audit, result)
}

pub(crate) async fn publish_transition(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionPublishRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition publication",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition publication",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/publish"),
        "raft_transition_publish",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .publish_transition(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish_with_status(&console, &mut audit, result, "published")
}

pub(crate) async fn activate_transition_child(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionActivationRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => return Ok(failure(unreadable("invalid child activation", rejected))),
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid child activation",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/activate"),
        "raft_transition_activate",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .activate_transition_child(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    let status = if result.as_ref().is_ok_and(|value| value.applied.is_some()) {
        "applied"
    } else {
        "accepted"
    };
    finish_with_status(&console, &mut audit, result, status)
}

pub(crate) async fn cancel_transition(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionCancel>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetCancel)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid transition cancellation",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition cancellation",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}/cancel"),
        "raft_transition_cancel",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .cancel_transition(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish(&console, &mut audit, result)
}

pub(crate) async fn resume_transition(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation)): Path<(String, String, String)>,
    body: Result<Json<RaftFleetTransitionResume>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => return Ok(failure(unreadable("invalid transition resume", rejected))),
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid transition resume",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/namespaces/{namespace}/transitions/{operation}"),
        "raft_transition_resume",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .resume_transition(&principal.id, &namespace, &operation, &request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish_with_status(&console, &mut audit, result, "completed")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
    cursor: Option<String>,
    #[serde(default = "page_limit")]
    limit: usize,
}

fn page_limit() -> usize {
    64
}

pub(crate) async fn movements(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, operation)): Path<(String, String)>,
    Query(page): Query<Page>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    Ok(match backend(&console, &fleet) {
        Ok(control) => match control
            .movements(&operation, page.cursor.as_deref(), page.limit, TIMEOUT)
            .await
        {
            Ok(value) => Json(value).into_response(),
            Err(error) => failure(error),
        },
        Err(error) => failure(error),
    })
}

pub(super) fn audit_failure(error: anyhow::Error) -> Response {
    if error.downcast_ref::<AuditPayloadConflict>().is_some() {
        failure(RaftFleetFailure {
            code: RaftFleetFailureCode::PayloadConflict,
            outcome: RaftFleetOutcome::NotSubmitted,
            message: "The audit request ID already has a different canonical payload.".into(),
        })
    } else {
        failure(RaftFleetFailure {
            code: RaftFleetFailureCode::Unavailable,
            outcome: RaftFleetOutcome::Unknown,
            message: "The operation audit could not be verified; reconcile the exact request."
                .into(),
        })
    }
}

pub(crate) async fn begin(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(fleet): Path<String>,
    body: Result<Json<RaftFleetBegin>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let request = match body {
        Ok(Json(request)) => match request.canonicalize() {
            Ok(request) => request,
            Err(error) => return Ok(failure(error)),
        },
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid topology request",
            )))
        }
    };
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid topology request",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.operation_id),
        &fleet,
        &principal.id,
        "raft/topology",
        "raft_topology",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let reconciled = matches!(audit, Begin::Existing(_));
    let result = match backend(&console, &fleet) {
        Ok(control) => control.begin(&principal.id, request.clone(), TIMEOUT).await,
        Err(error) => Err(error),
    };
    finish(
        &console,
        &mut audit,
        result.map(|operation| RaftFleetAcceptance {
            request_id: request.operation_id,
            operation,
            reconciled,
        }),
    )
}

pub(crate) async fn cancel(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, operation)): Path<(String, String)>,
    body: Result<Json<RaftFleetCancel>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetCancel)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => {
            return Ok(failure(unreadable(
                "invalid cancellation request",
                rejected,
            )))
        }
    };
    if let Err(error) = request.validate(&operation) {
        return Ok(failure(error));
    }
    let fingerprint = match serde_json::to_vec(&(operation.clone(), &request)) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "invalid cancellation request",
            )))
        }
    };
    let mut audit = match console.audit.begin_attempt(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/topology/{operation}"),
        "raft_topology_cancel",
        &fingerprint,
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let reconciled = matches!(audit, Begin::Existing(_));
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .cancel(&principal.id, &operation, request.clone(), TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish(
        &console,
        &mut audit,
        result.map(|operation| RaftFleetAcceptance {
            request_id: request.request_id,
            operation,
            reconciled,
        }),
    )
}

pub(super) fn hex_digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) fn finish<T: serde::Serialize>(
    console: &Console,
    audit: &mut Begin,
    result: Result<T, RaftFleetFailure>,
) -> Result<Response, ApiError> {
    finish_with_status(console, audit, result, "accepted")
}

pub(super) fn finish_with_status<T: serde::Serialize>(
    console: &Console,
    audit: &mut Begin,
    result: Result<T, RaftFleetFailure>,
    success_status: &str,
) -> Result<Response, ApiError> {
    let (Begin::Started(operation) | Begin::Existing(operation)) = audit;
    // The audit describes dispatch, not convergence. Even a historical success
    // is rechecked by the backend rather than replayed as an empty audit handle.
    let status = match &result {
        Ok(_) => success_status,
        Err(error) if error.outcome == RaftFleetOutcome::NotSubmitted => "not_submitted",
        Err(_) => "outcome_unknown",
    };
    if let Err(error) = console.audit.finish(operation, status) {
        return Ok(audit_failure(error));
    }
    Ok(match result {
        Ok(value) => (StatusCode::ACCEPTED, Json(value)).into_response(),
        Err(error) => failure(error),
    })
}

pub(crate) async fn review_hold(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(fleet): Path<String>,
    body: Result<Json<cellule::fleet::management::RaftFleetAutomationReview>, JsonRejection>,
) -> Result<Response, ApiError> {
    principal.require(&fleet, Permission::FleetTopology)?;
    let Ok(Json(request)) = body else {
        return Ok(failure(RaftFleetFailure::invalid(
            "invalid automation review",
        )));
    };
    if let Err(error) = request.validate() {
        return Ok(failure(error));
    }
    let Ok(bytes) = serde_json::to_vec(&request) else {
        return Ok(failure(RaftFleetFailure::invalid(
            "invalid automation review",
        )));
    };
    let mut audit = match console.audit.begin(
        &format!("raft-{}-{}", request.catalog_id, request.request_id),
        &fleet,
        &principal.id,
        &format!("raft/automation-hold/{}", request.hold_id),
        "raft_automation_review",
        &hex_digest(&bytes),
    ) {
        Ok(value) => value,
        Err(error) => return Ok(audit_failure(error)),
    };
    let result = match backend(&console, &fleet) {
        Ok(control) => {
            control
                .review_automation_hold(&principal.id, request, TIMEOUT)
                .await
        }
        Err(error) => Err(error),
    };
    finish(&console, &mut audit, result)
}
