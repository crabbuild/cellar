// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Authenticated observations and origin grants for the managed guest standby.

use super::Observer;
use crate::{
    configuration::{Mode, INITIAL_VOTERS, TIMEOUT},
    managed,
};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::sync::Arc;

async fn membership(
    State(observer): State<Arc<Observer>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    observer.authorize(&headers)?;
    let local = observer.local_identity()?;
    let namespace = observer
        .config
        .target
        .namespaces()
        .iter()
        .copied()
        .find(|candidate| candidate.name() == namespace)
        .ok_or(StatusCode::BAD_REQUEST)?;
    let history = namespace
        .group()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let group = observer
        .service
        .group(history)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let proof = group
        .quorum_membership(TIMEOUT)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let replica = proof.replica();
    if (replica.node, replica.disk, replica.process) != (local.node, local.disk, local.process)
        || replica.scope != history
        || proof.membership().fleet_status().is_none()
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let configuration = proof.configuration();
    Ok(Json(json!({
        "namespace": namespace.name(),
        "group": hex::encode(history.group.bytes()),
        "incarnation": hex::encode(history.incarnation.bytes()),
        "node": hex::encode(replica.node.bytes()),
        "member": replica.member.get(),
        "term": proof.barrier().term.get(),
        "index": proof.barrier().index.get(),
        "revision": proof.membership().revision().get(),
        "voters": configuration.voters,
        "outgoing": configuration.voters_outgoing,
        "learners": configuration.learners,
        "learners_next": configuration.learners_next,
    })))
}

async fn grant_origin(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    observer.authorize(&headers)?;
    observer.local_identity()?;
    let config = &observer.config;
    if config.mode != Mode::Managed || config.is_standby() {
        return Err(StatusCode::NOT_FOUND);
    }
    let result = async {
        let node = config.node(INITIAL_VOTERS)?;
        let catalog = config.fleet(&observer.domain)?;
        let revision = catalog.read(TIMEOUT).await?.revision();
        managed::grant_origins(
            &observer.service,
            node,
            revision,
            config.target.namespaces(),
        )
        .await
    }
    .await;
    result.map_err(|error| {
        tracing::warn!(%error, "guest standby origin grant unavailable");
        StatusCode::SERVICE_UNAVAILABLE
    })?;
    Ok(Json(json!({"granted": true})))
}

pub(super) fn routes() -> Router<Arc<Observer>> {
    Router::new()
        .route("/membership/{namespace}", get(membership))
        .route("/fixture/standby-origin", post(grant_origin))
}
