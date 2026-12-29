// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Generation-bound private management. Human permission checks belong to the
//! management host; this listener accepts only authenticated fleet requests.
use super::*;
use crate::fleet::management::{NodeAction, NodeRequest};

pub(super) async fn handle(
    request: Request<Incoming>,
    app: AppHandle,
    shutdown: mpsc::UnboundedSender<ShutdownMode>,
) -> HttpReply {
    let (parts, body) = request.into_parts();
    let body = match collect_limited_body(body, MAX_PEER_CONTROL_BODY_BYTES).await {
        Ok(body) => body,
        Err(error) => return peer_response(refused_body("management", error)),
    };
    let path = parts
        .uri
        .path_and_query()
        .map_or(parts.uri.path(), |path| path.as_str());
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        path,
        &parts.headers,
        &body,
        app.peer_auth.source(),
    ) {
        return peer_response(refused_signature(error));
    }
    if parts.method != hyper::Method::POST {
        return refuse(StatusCode::METHOD_NOT_ALLOWED, "POST required");
    }
    let request: NodeRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(_) => return refuse(StatusCode::BAD_REQUEST, "invalid management request"),
    };
    let services = crate::asyncrt::services();
    if services.actor_process_generation() != Some(request.generation.as_str()) {
        return refuse(
            StatusCode::CONFLICT,
            "node generation changed; refresh before continuing",
        );
    }
    let managed = match services.raft_lifecycle().managed() {
        Ok(managed) => managed,
        Err(_) => {
            return refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                "node lifecycle unavailable",
            )
        }
    };
    match request.action {
        NodeAction::FleetStop { request } => {
            let reporter = match services.raft_lifecycle().stop_reporter() {
                Ok(Some(reporter)) => reporter,
                _ => return refuse(StatusCode::CONFLICT, "no managed fleet stop service"),
            };
            match reporter
                .submit(*request, std::time::Duration::from_secs(30))
                .await
            {
                Ok(accepted) => reply(
                    StatusCode::ACCEPTED,
                    serde_json::json!({"result":{"guard":accepted,"propagation":"guard_admitted","physical_closure":"unconfirmed"}}),
                ),
                Err(error) => reply(
                    StatusCode::CONFLICT,
                    serde_json::json!({"error":error.to_string()}),
                ),
            }
        }
        NodeAction::Stop { operation_id, mode } => {
            if managed {
                return refuse(
                    StatusCode::CONFLICT,
                    "managed Raft hosts require an exact fleet stop/fence request",
                );
            }
            let Some(operations) = services.node_operations() else {
                return refuse(
                    StatusCode::CONFLICT,
                    "this host has no durable stop reporter",
                );
            };
            // The node keeps the one stop that it may carry out. Whatever fails
            // here refuses this request unless it is that stop.
            let failed = |status, error: &str| {
                let refused = !operations.reserved_for(&operation_id);
                reply(status, crate::refusal::body(error, refused))
            };
            if app.is_draining() || !app.healthy().await {
                return failed(
                    StatusCode::CONFLICT,
                    "node is not serving; inspect the stop receipt",
                );
            }
            match operations.begin(&operation_id, mode).await {
                Ok(receipt) => {
                    if shutdown.send(mode.into()).is_err() {
                        return failed(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "node driver unavailable; inspect the stop receipt",
                        );
                    }
                    reply(
                        StatusCode::ACCEPTED,
                        serde_json::json!({"result":{"receipt":receipt,"propagation":"drain_requested"}}),
                    )
                }
                Err(error) => failed(StatusCode::CONFLICT, &error.to_string()),
            }
        }
        NodeAction::Cells { after, limit } => {
            if !(1..=100).contains(&limit)
                || after
                    .as_deref()
                    .is_some_and(|scope| !cellule_logic::cell::valid_cell_scope(scope))
            {
                return reply(
                    StatusCode::BAD_REQUEST,
                    serde_json::json!({"error":"invalid cell page"}),
                );
            }
            match app.owned_cells(after, limit).await {
                Ok(page) => reply(
                    StatusCode::OK,
                    serde_json::json!({"result":{"node":app.peer_auth.source(),"generation":request.generation,"authoritative":app.healthy().await,"observed_at":now_ms(),"next_cursor":page.next_cursor,"items":page.items.into_iter().map(|cell|serde_json::json!({"scope":cell.scope,"epoch":cell.epoch,"phase":cell.phase,"active_requests":cell.active_requests,"alarm_at":cell.alarm_at_ms,"alarm_firing":cell.alarm_firing})).collect::<Vec<_>>()}}),
                ),
                Err(_) => reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    serde_json::json!({"error":"node actor unavailable"}),
                ),
            }
        }
        NodeAction::State => {
            let deployment=app.runtime.as_ref().map(|runtime| {
                let generation=runtime.generation();
                serde_json::json!({"version":generation.version(),"prefix":generation.prefix(),"generation":generation.id(),"application":generation.script_name(),"cron_revision":generation.cron_revision(),"cron_expressions":generation.primary_crons})
            });
            reply(
                StatusCode::OK,
                serde_json::json!({"result":{
                    "node":app.peer_auth.source(),"generation":request.generation,
                    "authoritative":app.healthy().await,"fleet_ready":app.fleet_ready.load(std::sync::atomic::Ordering::Acquire),
                    "draining":app.is_draining(),"public_in_flight":app.public_in_flight(),
                    "deployment":deployment,"observed_at":now_ms(),
                    "durability":app.durability_sample().await.ok(),
                    "capabilities":{"balancing":services.node_load().is_some(),"reload":!app.reload.is_closed(),"stop":services.node_operations().is_some() && !managed,"fleet_stop":managed}
                }}),
            )
        }
        NodeAction::PauseBalancing | NodeAction::ResumeBalancing => {
            if app.is_draining() || !app.healthy().await {
                return refuse(StatusCode::CONFLICT, "node is not serving");
            }
            let paused = matches!(request.action, NodeAction::PauseBalancing);
            if !crate::ownership_store::set_rebalance_paused(paused) {
                return refuse(StatusCode::CONFLICT, "node publishes no fleet lease");
            }
            reply(
                StatusCode::OK,
                serde_json::json!({"result":{"node":app.peer_auth.source(),"generation":request.generation,"requested_paused":paused,"propagation":"awaiting_lease_publication"}}),
            )
        }
        NodeAction::Evict { scope, epoch } => {
            if !cellule_logic::cell::valid_cell_scope(&scope) {
                return refuse(StatusCode::BAD_REQUEST, "invalid cell scope");
            }
            match app.evict_at_epoch(scope.clone(), epoch).await {
                Ok(result) => reply(
                    StatusCode::OK,
                    serde_json::json!({"result":{"node":app.peer_auth.source(),"generation":request.generation,"scope":scope,"epoch":epoch,"completed":true,"outcome":match result {cellule_logic::EvictSuccess::Evicted=>"evicted",cellule_logic::EvictSuccess::AlreadyAbsent=>"already_absent"}}}),
                ),
                Err(error) => reply(StatusCode::CONFLICT, eviction_failed(error)),
            }
        }
        NodeAction::Reload => {
            if app.is_draining() || !app.healthy().await {
                return refuse(StatusCode::CONFLICT, "node is not serving");
            }
            let (send, receive) = tokio::sync::oneshot::channel();
            if app
                .reload
                .send(ReloadRequest {
                    force: true,
                    reply: Some(send),
                })
                .is_err()
            {
                return refuse(StatusCode::CONFLICT, "this host has no deployment watcher");
            }
            match crate::asyncrt::timeout(std::time::Duration::from_secs(30), receive).await {
                Ok(Ok(ReloadOutcome::Adopted {
                    generation,
                    version,
                    prefix,
                })) => reply(
                    StatusCode::OK,
                    serde_json::json!({"result":{"outcome":"adopted","generation":generation,"version":version,"prefix":prefix}}),
                ),
                Ok(Ok(ReloadOutcome::Unchanged {
                    generation,
                    version,
                })) => reply(
                    StatusCode::OK,
                    serde_json::json!({"result":{"outcome":"unchanged","generation":generation,"version":version}}),
                ),
                Ok(Ok(ReloadOutcome::Failed {
                    error, untouched, ..
                })) => reply(StatusCode::CONFLICT, crate::refusal::body(error, untouched)),
                _ => reply(
                    StatusCode::GATEWAY_TIMEOUT,
                    serde_json::json!({"error":"reload outcome unknown; inspect deployment before retrying"}),
                ),
            }
        }
    }
}

/// Only a refused eviction left the cell alone. A cancelled one can have
/// restarted it.
fn eviction_failed(error: cellule_logic::EvictError) -> serde_json::Value {
    let refused = matches!(error, cellule_logic::EvictError::Refused(_));
    let mut body = crate::refusal::body(error.reason(), refused);
    body["kind"] = error.kind().into();
    body
}

fn reply(status: StatusCode, value: serde_json::Value) -> HttpReply {
    peer_response(response(status, value.to_string()))
}

/// Refuses an action that did not begin.
fn refuse(status: StatusCode, reason: &str) -> HttpReply {
    peer_response(refused(status, reason))
}

/// Called only after the runtime route authenticates the complete path/body.
/// Reuse the normal cancellable RPC driver; fetch would arm a legacy cron owner.
pub(super) async fn cron_history(app: AppHandle, scope: String, body: Vec<u8>) -> HttpReply {
    let result = async {
        anyhow::ensure!(body.len() <= 4096, "cron history query exceeds 4 KiB");
        let query: crate::application::cron::HistoryQuery = serde_json::from_slice(&body)?;
        query.validate()?;
        if crate::daemon::uses_raft_cron(&app, &scope) {
            let service = crate::asyncrt::services()
                .raft_lifecycle()
                .application_service()?;
            return service
                .cron_history(
                    &scope,
                    body,
                    std::time::Duration::from_millis(app.operation_deadline_ms),
                )
                .await;
        }
        let (reply, receive) = oneshot::channel();
        let (cancel_tx, cancel) = oneshot::channel();
        let _hangup = HangUp(Some(cancel_tx));
        dispatch_rpc_call(
            app,
            RpcCallReq {
                reservation: None,
                parent_cancellation: None,
                signal: None,
                deadline_ms: None,
                authority: None,
                request_id: Some(crate::engine_api::next_request_id()),
                cancel: Some(cancel),
                scope,
                name: None,
                method: "__cronHistory".into(),
                args: crate::engine_api::RpcData::Json(String::from_utf8(body)?),
                reply,
            },
        )
        .await;
        let value = receive.await.context("cron history RPC dropped")??;
        let crate::engine_api::RpcData::Json(value) = value else {
            anyhow::bail!("cron history RPC did not return JSON");
        };
        Ok::<_, anyhow::Error>(serde_json::from_str::<serde_json::Value>(&value)?)
    }
    .await;
    match result {
        Ok(value) => response(
            StatusCode::OK,
            serde_json::json!({"result":value}).to_string(),
        ),
        Err(error) => response(
            StatusCode::BAD_REQUEST,
            serde_json::json!({"error":error.to_string()}).to_string(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule_logic::{EvictCancellation, EvictError, EvictFailure, EvictRefusal};

    #[test]
    fn only_a_refused_eviction_left_the_cell_alone() {
        for (error, kind, refused) in [
            (
                EvictError::Refused(EvictRefusal::CellActive),
                "refused",
                true,
            ),
            (
                EvictError::Cancelled(EvictCancellation::Activity),
                "cancelled",
                false,
            ),
            (EvictError::Failed(EvictFailure::ReplyLost), "failed", false),
        ] {
            let body = eviction_failed(error);
            assert_eq!(body["kind"], kind);
            assert_eq!(crate::refusal::proven(&body), refused, "{body}");
        }
    }
}
