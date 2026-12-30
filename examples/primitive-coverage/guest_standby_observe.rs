// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Authenticated group controls and origin grants for the managed guest standby.

use super::Observer;
use crate::{
    configuration::{Mode, Namespace, INITIAL_VOTERS, TIMEOUT},
    managed,
};
use axum::{
    extract::{DefaultBodyLimit, FromRequest, Path, Request, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cellule::raft::hosting::{
    CellGroupObservation, LeadershipTransfer, RaftCellsOperator, RaftGroupHandle,
};
use cellule::sdk::consensus::{MemberId, NodeIdentity};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

fn managed_group(
    observer: &Observer,
    namespace: &str,
    headers: &HeaderMap,
) -> Result<(Namespace, RaftGroupHandle, NodeIdentity), StatusCode> {
    observer.authorize(headers)?;
    if observer.config.mode != Mode::Managed || observer.config.voters.len() != INITIAL_VOTERS + 1 {
        return Err(StatusCode::NOT_FOUND);
    }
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
    let group = RaftCellsOperator::new(&observer.service)
        .group(history)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok((namespace, group, local))
}

async fn membership(
    State(observer): State<Arc<Observer>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    let (namespace, group, local) = managed_group(&observer, &namespace, &headers)?;
    let proof = group
        .quorum_membership(TIMEOUT)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let replica = proof.replica();
    if replica.node_identity() != local
        || replica.scope != group.history()
        || replica.member.get() != observer.config.slot as u64 + 1
        || proof.membership().fleet_status().is_none()
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let configuration = proof.configuration();
    let history = group.history();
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

async fn observe_group(
    observer: &Observer,
    group: &RaftGroupHandle,
    local: NodeIdentity,
    timeout: Duration,
) -> Result<CellGroupObservation, StatusCode> {
    let observed = group
        .observe(timeout)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if observed.replica.node_identity() != local
        || observed.replica.scope != group.history()
        || observed.replica.member.get() != observer.config.slot as u64 + 1
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok(observed)
}

async fn topology(
    State(observer): State<Arc<Observer>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    let (namespace, group, local) = managed_group(&observer, &namespace, &headers)?;
    // A local sample is available even without a quorum. It grants no authority.
    let observed = observe_group(&observer, &group, local, TIMEOUT).await?;
    let history = group.history();
    // The shared leader schedule reads the history's parts by name.
    Ok(Json(json!({
        "slot": observer.config.slot,
        "namespace": namespace.name(),
        "group": hex::encode(history.group.bytes()),
        "incarnation": hex::encode(history.incarnation.bytes()),
        "history": format!(
            "{}/{}/{}",
            namespace.name(),
            hex::encode(history.group.bytes()),
            hex::encode(history.incarnation.bytes()),
        ),
        "member": observed.replica.member.get(),
        "leader": observed.status.leader,
        "term": observed.status.term.get(),
        "membership_revision": observed.membership_revision.get(),
        "ready": observed.status.ready,
        "applied": observed.status.applied.index.get(),
        "committed": observed.status.committed.get(),
        "cells": observed.cells,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer {
    member: u64,
    term: u64,
    revision: Option<u64>,
}

async fn transfer(
    State(observer): State<Arc<Observer>>,
    Path(namespace): Path<String>,
    request: Request,
) -> Result<(StatusCode, Json<Value>), StatusCode> {
    let (_, group, local) = managed_group(&observer, &namespace, request.headers())?;
    let Json(request) = Json::<Transfer>::from_request(request, &observer)
        .await
        .map_err(|error| error.status())?;
    if request.term == 0 || request.member > observer.config.voters.len() as u64 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let target = MemberId::new(request.member).map_err(|_| StatusCode::BAD_REQUEST)?;
    observer
        .domain
        .run(async {
            let deadline = cellule::asyncrt::instant() + TIMEOUT;
            let observed = observe_group(&observer, &group, local, TIMEOUT).await?;
            if !observed.status.ready
                || observed.status.leader != Some(observed.replica.member.get())
                || observed.status.term.get() != request.term
                || request
                    .revision
                    .is_some_and(|revision| revision != observed.membership_revision.get())
            {
                return Err(StatusCode::CONFLICT);
            }
            // The owner rechecks term, revision and caught-up incoming membership.
            group
                .transfer_leadership(
                    LeadershipTransfer {
                        target,
                        expected_term: observed.status.term,
                        expected_revision: observed.membership_revision,
                    },
                    deadline.saturating_duration_since(cellule::asyncrt::instant()),
                )
                .await
                .map_err(|error| {
                    tracing::warn!(%error, "guest leadership transfer unavailable");
                    StatusCode::SERVICE_UNAVAILABLE
                })
        })
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)??;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"term": request.term, "member": request.member})),
    ))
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
        .route("/observe/{namespace}", get(topology))
        .route(
            "/transfer/{namespace}",
            post(transfer).layer(DefaultBodyLimit::max(1024)),
        )
        .route("/fixture/standby-origin", post(grant_origin))
}
