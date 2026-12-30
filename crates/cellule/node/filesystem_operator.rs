// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Peer-authenticated read-only filesystem browsing. A Raft class answers from
//! a quorum-proven image of its group; any other class answers from its owner.
use super::*;
use crate::filesystem_state::{FilesystemReply, FilesystemRequest, MAX_REQUEST_BYTES};

pub(super) async fn handle(app: &AppHandle, request: Request<Incoming>) -> HttpReply {
    match checked(app, request).await {
        Ok(reply) => reply,
        Err(error) => {
            tracing::debug!(error = format!("{error:#}"), "filesystem browsing failed");
            peer_response(response(
                StatusCode::SERVICE_UNAVAILABLE,
                serde_json::json!({"error":"filesystem browsing unavailable"}).to_string(),
            ))
        }
    }
}

async fn checked(app: &AppHandle, request: Request<Incoming>) -> anyhow::Result<HttpReply> {
    let scope = request
        .uri()
        .path()
        .strip_prefix("/filesystem/")
        .unwrap_or_default()
        .to_owned();
    if request.method() != hyper::Method::POST
        || request.uri().query().is_some()
        || !cellule_logic::cell::valid_cell_scope(&scope)
        || !scope.contains(':')
    {
        return Ok(peer_response(response(
            StatusCode::BAD_REQUEST,
            "invalid filesystem browsing request",
        )));
    }
    let path = request.uri().path().to_owned();
    let headers = request.headers().clone();
    let body = match collect_limited_body(request.into_body(), MAX_REQUEST_BYTES).await {
        Ok(body) => body,
        Err(error) => return Ok(peer_response(body_read_error("filesystem browsing", error))),
    };
    if let Err(error) = app.peer_auth.verify(
        &hyper::Method::POST,
        &path,
        &headers,
        &body,
        app.peer_auth.source(),
    ) {
        return Ok(peer_response(response(error.status(), error.message())));
    }
    let browse: FilesystemRequest = match serde_json::from_slice(&body)
        .map_err(anyhow::Error::from)
        .and_then(|browse: FilesystemRequest| browse.validate().map(|()| browse))
    {
        Ok(browse) => browse,
        Err(error) => {
            return Ok(peer_response(response(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"error":error.to_string()}).to_string(),
            )))
        }
    };
    let reply: FilesystemReply = if super::raft_route::hosted(app, &scope)? {
        use crate::application::consensus::native_operator_query::OperatorQuery;
        serde_json::from_value(
            super::raft_route::operator_query(
                app,
                scope,
                OperatorQuery::Filesystem { request: browse },
            )
            .await?,
        )?
    } else {
        owner_reply(app, scope, &browse).await?
    };
    Ok(peer_response(response(
        StatusCode::OK,
        serde_json::to_vec(&serde_json::json!({"result":reply}))?,
    )))
}

async fn owner_reply(
    app: &AppHandle,
    scope: String,
    browse: &FilesystemRequest,
) -> anyhow::Result<FilesystemReply> {
    let authority = crate::runtime::rpc_authority::StateAuthority::filesystem(scope.clone())?;
    let (reply, receiver) = oneshot::channel();
    let call = RpcCallReq {
        reservation: None,
        parent_cancellation: None,
        signal: None,
        deadline_ms: None,
        method: authority.method().into(),
        authority: Some(crate::runtime::RpcAuthority::State(authority)),
        request_id: Some(crate::engine_api::next_request_id()),
        cancel: None,
        scope,
        name: None,
        args: crate::application::encode_rpc(&cellule_native::clone::StructuredValue::from_json(
            serde_json::to_value(browse)?,
        )?)?,
        reply,
    };
    let (_, result) =
        futures_util::future::join(super::dispatch_rpc_call(app.clone(), call), receiver).await;
    let data = result??;
    anyhow::ensure!(
        data.payload_bytes() <= crate::filesystem_state::MAX_REPLY_BYTES + 1024,
        "encoded filesystem reply exceeds bounds"
    );
    let value = crate::application::decode_rpc_result(&data)?.to_json()?;
    let reply = value
        .get("result")
        .ok_or_else(|| anyhow::anyhow!("filesystem owner browsing unavailable"))?
        .clone();
    Ok(serde_json::from_value(reply)?)
}
