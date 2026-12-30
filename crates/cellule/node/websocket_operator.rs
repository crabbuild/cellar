// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Peer-authenticated read-only WebSocket session inventory. Only a shared
//! group replicates hibernatable session rows; a bucket-owned actor holds its
//! sessions in process and is refused rather than reported empty.
use super::*;

const MAX_REQUEST_BYTES: usize = 1024;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    #[serde(default)]
    after: Option<String>,
    limit: usize,
}

pub(super) async fn handle(app: &AppHandle, request: Request<Incoming>) -> HttpReply {
    match checked(app, request).await {
        Ok(reply) => reply,
        Err(error) => {
            tracing::debug!(error = format!("{error:#}"), "WebSocket inventory failed");
            peer_response(response(
                StatusCode::SERVICE_UNAVAILABLE,
                serde_json::json!({"error":"WebSocket session inventory unavailable"}).to_string(),
            ))
        }
    }
}

async fn checked(app: &AppHandle, request: Request<Incoming>) -> anyhow::Result<HttpReply> {
    let scope = request
        .uri()
        .path()
        .strip_prefix("/websockets/")
        .unwrap_or_default()
        .to_owned();
    if request.method() != hyper::Method::POST
        || request.uri().query().is_some()
        || !cellule_logic::cell::valid_cell_scope(&scope)
        || !scope.contains(':')
    {
        return Ok(peer_response(response(
            StatusCode::BAD_REQUEST,
            "invalid WebSocket inventory request",
        )));
    }
    let path = request.uri().path().to_owned();
    let headers = request.headers().clone();
    let body = match collect_limited_body(request.into_body(), MAX_REQUEST_BYTES).await {
        Ok(body) => body,
        Err(error) => return Ok(peer_response(body_read_error("WebSocket inventory", error))),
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
    use crate::application::consensus::native_operator_query::OperatorQuery;
    let query = match serde_json::from_slice::<Page>(&body)
        .map_err(anyhow::Error::from)
        .and_then(|page| {
            let query = OperatorQuery::WebSockets {
                after: page.after,
                limit: page.limit,
            };
            query.validate().map(|()| query)
        }) {
        Ok(query) => query,
        Err(error) => {
            return Ok(peer_response(response(
                StatusCode::BAD_REQUEST,
                serde_json::json!({"error":error.to_string()}).to_string(),
            )))
        }
    };
    if !super::raft_route::hosted(app, &scope)? {
        return Ok(peer_response(response(
            StatusCode::BAD_REQUEST,
            serde_json::json!({"error":"only shared-group cells replicate WebSocket sessions"})
                .to_string(),
        )));
    }
    let reply = super::raft_route::operator_query(app, scope, query).await?;
    Ok(peer_response(response(
        StatusCode::OK,
        serde_json::to_vec(&serde_json::json!({"result":reply}))?,
    )))
}
