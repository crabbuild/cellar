// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Peer-authenticated KV uses the same admitted group owner as SDK ingress.

use super::{response, AppHandle, HttpReply, StatusCode};
use crate::application::consensus::{CellDispatchError, CommandFailure};
use crate::application::kv;
use serde_json::{json, Value};

/// This is called after the private entrance verifies the exact method, path
/// and body. An unavailable Raft owner never selects ordinary Fleet execution.
pub(super) async fn dispatch_authenticated(
    app: &AppHandle,
    method: &hyper::Method,
    scope: &str,
    name: Option<&str>,
    body: &[u8],
    deadline: u64,
) -> Option<HttpReply> {
    let parsed = serde_json::from_slice::<Value>(body);
    let needs_raft = parsed.as_ref().is_ok_and(|body| {
        body.get("request_identity").is_some()
            || matches!(
                body["op"].as_str(),
                Some("edit-history" | "edit-identified")
            )
    });
    let unavailable = || {
        response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"identified KV edits require a shared group","outcome":"unknown"})
                .to_string(),
        )
    };
    let Some(runtime) = app.runtime.as_ref() else {
        return needs_raft.then(unavailable);
    };
    let generation = runtime.generation();
    let mut raft = false;
    for application in generation.native_applications.values() {
        use crate::application::consensus::RegistrationError;
        match application.resolve_raft_class(crate::deploy::KV_CLASS) {
            Ok(_) => raft = true,
            Err(RegistrationError::UnknownClass(_) | RegistrationError::UnsupportedFactory(_)) => {}
            Err(error) => {
                return Some(response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    serde_json::json!({"error":error.to_string(),"outcome":"unknown"}).to_string(),
                ))
            }
        }
    }
    if !raft {
        return needs_raft.then(unavailable);
    }
    if method != hyper::Method::POST {
        return Some(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "KV operator requires POST",
        ));
    }
    let input = (|| -> anyhow::Result<_> {
        crate::application::consensus::native_rpc::validate_identity(
            "cellar-kv-service",
            crate::deploy::KV_CLASS,
            scope,
            name,
        )?;
        let mut body = parsed.map_err(|_| anyhow::anyhow!("KV_ERROR: invalid request body"))?;
        let identity = body
            .as_object_mut()
            .and_then(|body| body.remove("request_identity"))
            .map(serde_json::from_value::<kv::EditIdentity>)
            .transpose()?;
        if body["op"] == "edit-identified" {
            anyhow::ensure!(
                identity.is_some() && body["externalValue"].is_null(),
                "KV_ERROR: an identified edit requires its request identity and original value"
            );
            body["op"] = json!("edit");
        } else {
            anyhow::ensure!(
                identity.is_none(),
                "KV_ERROR: request identity requires edit-identified"
            );
        }
        Ok((body, identity))
    })();
    let (body, identity) = match input {
        Ok(input) => input,
        Err(error) => {
            return Some(response(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"error":error.to_string()}).to_string(),
            ))
        }
    };
    let result = async {
        let services = crate::asyncrt::services();
        let owner = services.raft_lifecycle().application_service()?;
        let mut call_scope = crate::host_rpc::CallScope::default()
            .with_reply_limit(super::MAX_PEER_PROTOCOL_BODY_BYTES);
        let args = if body["op"] == "edit-history" {
            let history = owner.resolve_kv_history(scope, kv::raft_wire::remaining(deadline)?).await?;
            return Ok(json!({"history":history.as_ref().map(crate::raft::cell_groups::cell_image_history_digest)}));
        } else if let Some(identity) = identity {
            let history = owner
                .resolve_kv_history(scope, kv::raft_wire::remaining(deadline)?)
                .await?
                .ok_or(crate::application::consensus::CommandFailure::WrongIncarnation)?;
            let identity = identity.bind(history)?;
            let input_limit = owner.kv_wire_input_limit(scope, kv::raft_wire::PREPARE)?;
            let prepared = kv::raft_wire::PreparedEdit::new(&identity, name, body, input_limit)?;
            if let Some(reply) = owner.lookup_kv_edit(name, &identity, &prepared.args, deadline).await? {
                return kv::raft_wire::expand_admin(&owner, scope, reply, deadline).await;
            }
            let args = prepared.publish(&owner, &identity, deadline).await?;
            call_scope.kv_put_identity = Some(identity);
            args
        } else {
            kv::raft_wire::stage_admin(&owner, scope, name, body, deadline).await?
        };
        let admitted = services
            .admit_outbound_rpc(scope, name, kv::OPERATOR, &args)
            .ok_or(crate::application::consensus::CommandFailure::Overloaded)?;
        drop(args);
        let reply = owner.kv_operator(admitted, call_scope, deadline).await?;
        kv::raft_wire::expand_admin(&owner, scope, reply, deadline).await
    }
    .await;
    Some(match result {
        Ok(value) => response(
            StatusCode::OK,
            serde_json::json!({"result":value}).to_string(),
        ),
        Err(error) if error.is::<cellar_native::rpc::RemoteError>() => response(
            StatusCode::BAD_REQUEST,
            serde_json::json!({"error":error.to_string()}).to_string(),
        ),
        Err(error)
            if error
                .downcast_ref::<std::sync::Arc<CellDispatchError>>()
                .and_then(|error| error.refusal())
                == Some(&CommandFailure::CommandConflict) =>
        {
            response(
                StatusCode::CONFLICT,
                json!({"error":"CommandConflict"}).to_string(),
            )
        }
        Err(error) => response(
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({"error":format!("{error:#}"),"outcome":"unknown"}).to_string(),
        ),
    })
}
