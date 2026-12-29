// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Operator entrances answer a Raft-hosted class from its group, never from a
//! bucket-owned actor for the same scope.
use super::*;

/// Whether the active compiled deployment hosts the scope's class in Raft.
pub(super) fn hosted(app: &AppHandle, scope: &str) -> anyhow::Result<bool> {
    use crate::application::consensus::RegistrationError;
    let class = scope.split_once(':').map_or(scope, |(class, _)| class);
    let Some(runtime) = app.runtime.as_ref() else {
        return Ok(false);
    };
    for application in runtime.generation().native_applications.values() {
        match application.resolve_raft_class(class) {
            Ok(_) => return Ok(true),
            Err(RegistrationError::UnknownClass(_) | RegistrationError::UnsupportedFactory(_)) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(false)
}

/// One operator inspection of a Raft-hosted cell's quorum-proven image.
pub(super) async fn operator_query(
    app: &AppHandle,
    scope: String,
    request: crate::application::consensus::native_operator_query::OperatorQuery,
) -> anyhow::Result<serde_json::Value> {
    let deadline = crate::asyncrt::mono_ms().saturating_add(app.operation_deadline_ms);
    crate::asyncrt::services()
        .raft_lifecycle()
        .application_service()?
        .operator_query(scope, request, deadline)
        .await
}

/// One event, catalog or source operator RPC through the node's shared
/// group owner.
pub(super) async fn event_operator(
    app: &AppHandle,
    authority: crate::application::consensus::native_event_rpc::Authority,
    scope: String,
    name: Option<String>,
    method: &str,
    args: crate::engine_api::RpcData,
) -> anyhow::Result<crate::engine_api::RpcData> {
    let deadline = crate::asyncrt::mono_ms().saturating_add(crate::host_rpc::event_budget_ms(
        method,
        &args,
        app.operation_deadline_ms,
    ));
    crate::asyncrt::services()
        .raft_lifecycle()
        .application_service()?
        .event_operator(authority, scope, name, method, args, deadline)
        .await
}
