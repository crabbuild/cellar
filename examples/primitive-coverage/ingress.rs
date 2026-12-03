// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The application-owned listener for canonical commands and observation.
//!
//! `POST /sdk/{cell}/{operation}` sends one canonical command to a probe cell
//! with the caller's command identity and optional budget: a lost reply is
//! reconciled by sending the same identity again, which replays the original
//! receipt. `POST
//! /enroll/{cell}` creates a probe cell, and `GET /observe` reports this
//! voter's replica of each namespace group. `POST /leadership/{namespace}`
//! asks the current leader to hand off to a caught-up incoming voter.
//! During managed startup,
//! `POST /capacity` returns this voter's capacity attestation for the limits
//! the runner verified.
use crate::configuration::{Config, Namespace, PROBE, TIMEOUT};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cellar::sdk::consensus::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subtle::ConstantTimeEq as _;

pub struct Ingress {
    pub cells: Mutex<Option<RaftCells>>,
    /// The started host, before its groups serve: capacity admission must
    /// observe every voter before any first group exists.
    pub startup: Mutex<Option<RaftCells>>,
    node: NodeId,
    token: Arc<str>,
    durability: Durability,
    slot: usize,
    namespaces: [Namespace; 2],
    deployment: Value,
}

type Reply = (StatusCode, Json<Value>);

impl Ingress {
    pub fn new(config: &Config, token: Arc<str>) -> anyhow::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            cells: Mutex::new(None),
            startup: Mutex::new(None),
            node: config.node(config.slot)?,
            token,
            durability: config.durability()?,
            slot: config.slot,
            namespaces: config.namespaces(),
            deployment: json!({
                "mode": match config.mode {
                    crate::configuration::Mode::Managed => "managed",
                    crate::configuration::Mode::Unmanaged => "unmanaged",
                },
                "image": config.image,
                "minimum": config.minimum,
            }),
        }))
    }

    fn authorized(&self, headers: &HeaderMap) -> Result<(), Reply> {
        let mut values = headers.get_all("authorization").iter();
        let authorized = match (values.next(), values.next()) {
            (Some(value), None) => bool::from(
                value
                    .as_bytes()
                    .ct_eq(format!("Bearer {}", self.token).as_bytes()),
            ),
            _ => false,
        };
        authorized
            .then_some(())
            .ok_or_else(|| failure(StatusCode::UNAUTHORIZED, "unauthorized", false))
    }

    fn service(&self, headers: &HeaderMap) -> Result<RaftCells, Reply> {
        self.authorized(headers)?;
        match self.cells.lock().ok().and_then(|cells| cells.clone()) {
            Some(service) if !service.is_closed() => Ok(service),
            _ => Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Raft groups are starting",
                false,
            )),
        }
    }
}

fn failure(status: StatusCode, message: &str, ambiguous: bool) -> Reply {
    (
        status,
        Json(json!({"failure": message, "ambiguous": ambiguous})),
    )
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok();
    values.next().is_none().then_some(value).flatten()
}

/// The probe cell's logical history. Names are restricted to `p0` and `p1`.
pub fn probe(name: &str) -> anyhow::Result<CellHistory> {
    anyhow::ensure!(matches!(name, "p0" | "p1"), "unknown probe cell");
    Ok(CellHistory {
        cluster: crate::configuration::cluster()?,
        namespace: Namespace::Probe.id()?,
        cell: CellId::new(format!("{PROBE}:{name}"))?,
        incarnation: IncarnationId::new([9; 16])?,
    })
}

/// The caller's total budget for one command, `x-command-timeout-ms`, at
/// most a minute. Without it the SDK's default applies. A command to an
/// S3-minimum namespace waits for archive coverage of its source checkpoint,
/// each dependent binding call and its own receipt.
fn budget(headers: &HeaderMap) -> anyhow::Result<Option<Duration>> {
    header(headers, "x-command-timeout-ms")
        .map(|value| -> anyhow::Result<Duration> {
            let millis: u64 = value.parse()?;
            anyhow::ensure!(
                (1..=60_000).contains(&millis),
                "command timeout out of range"
            );
            Ok(Duration::from_millis(millis))
        })
        .transpose()
}

fn command_id(headers: &HeaderMap) -> anyhow::Result<(CommandId, u64)> {
    let id = header(headers, "x-command-id").ok_or_else(|| anyhow::anyhow!("x-command-id"))?;
    let (client, sequence) = id
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("command ID is CLIENT_HEX:SEQUENCE"))?;
    let mut bytes = [0; 16];
    hex::decode_to_slice(client, &mut bytes)?;
    let retry = header(headers, "x-retry-until-ms")
        .ok_or_else(|| anyhow::anyhow!("x-retry-until-ms"))?
        .parse()?;
    Ok((
        CommandId::new(ClientId::new(bytes)?, sequence.parse()?)?,
        retry,
    ))
}

fn durability(value: Durability) -> &'static str {
    match value {
        Durability::Quorum => "quorum",
        Durability::S3 => "s3",
    }
}

async fn command(
    State(ingress): State<Arc<Ingress>>,
    Path((name, operation)): Path<(String, String)>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let prepared = (|| -> anyhow::Result<_> {
        let cell = service.cell(probe(&name)?)?;
        let contract = cell.contract(&operation)?;
        let (id, retry) = command_id(&headers)?;
        let mut options = CommandOptions::new(id, retry);
        options.durability = ingress.durability;
        if let Some(timeout) = budget(&headers)? {
            options.timeout = timeout;
        }
        Ok((cell, contract, options))
    })();
    let (cell, contract, options) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => return failure(StatusCode::BAD_REQUEST, &format!("{error:#}"), false),
    };
    match cell.command(&contract, body.to_vec(), options).await {
        Ok(receipt) => match serde_json::from_slice::<Value>(&receipt.result) {
            Ok(result) => (
                StatusCode::OK,
                Json(json!({
                    "result": result,
                    "durability": durability(receipt.durability),
                    "sequence": receipt.version.sequence.get(),
                })),
            ),
            Err(error) => failure(StatusCode::BAD_GATEWAY, &error.to_string(), false),
        },
        Err(error) => failure(
            if error.ambiguous {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            },
            &format!("{:?}", error.cause),
            error.ambiguous,
        ),
    }
}

async fn enroll(
    State(ingress): State<Arc<Ingress>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let prepared = (|| -> anyhow::Result<_> {
        let creation =
            header(&headers, "x-creation-id").ok_or_else(|| anyhow::anyhow!("x-creation-id"))?;
        let mut bytes = [0; 16];
        hex::decode_to_slice(creation, &mut bytes)?;
        let timeout = budget(&headers)?.unwrap_or(TIMEOUT);
        Ok((
            service.cell(probe(&name)?)?,
            ProposalId::new(bytes)?,
            timeout,
        ))
    })();
    let (cell, creation, timeout) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => return failure(StatusCode::BAD_REQUEST, &format!("{error:#}"), false),
    };
    let request = CellEnrollmentRequest {
        creation,
        durability: ingress.durability,
    };
    match cell.enroll(request, timeout).await {
        Ok(_) => (StatusCode::OK, Json(json!({"enrolled": name}))),
        Err(error) => failure(
            if error.ambiguous {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            },
            &format!("{:?}", error.cause),
            error.ambiguous,
        ),
    }
}

async fn observe(State(ingress): State<Arc<Ingress>>, headers: HeaderMap) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let mut groups = Vec::new();
    for namespace in ingress.namespaces {
        let observed = async {
            let history = namespace.group()?;
            let observed = service.group(history)?.observe(TIMEOUT).await?;
            Ok::<_, anyhow::Error>(json!({
                "namespace": namespace.name(),
                "class": namespace.class(),
                "group": hex::encode(history.group.bytes()),
                "incarnation": hex::encode(history.incarnation.bytes()),
                "member": observed.replica.member.get(),
                "term": observed.status.term.get(),
                "membership_revision": observed.membership_revision.get(),
                "leader": observed.status.leader,
                "ready": observed.status.ready,
                "applied": observed.status.applied.index.get(),
                "committed": observed.status.committed.get(),
                "cells": observed.cells,
            }))
        }
        .await;
        match observed {
            Ok(group) => groups.push(group),
            Err(error) => {
                return failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &format!("{error:#}"),
                    false,
                )
            }
        }
    }
    (
        StatusCode::OK,
        Json(json!({
            "slot": ingress.slot,
            "deployment": ingress.deployment,
            "node": hex::encode(service.identity().node.bytes()),
            "groups": groups,
        })),
    )
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TransferRequest {
    target: u64,
    expected_term: u64,
    expected_revision: u64,
}

async fn transfer_leadership(
    State(ingress): State<Arc<Ingress>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(request): Json<TransferRequest>,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let Some(namespace) = ingress
        .namespaces
        .into_iter()
        .find(|namespace| namespace.name() == name)
    else {
        return failure(StatusCode::NOT_FOUND, "unknown namespace", false);
    };
    let Ok(target) = MemberId::new(request.target) else {
        return failure(StatusCode::BAD_REQUEST, "invalid target member", false);
    };
    let group = match namespace
        .group()
        .and_then(|history| Ok(service.group(history)?))
    {
        Ok(group) => group,
        Err(error) => {
            return failure(
                StatusCode::SERVICE_UNAVAILABLE,
                &format!("{error:#}"),
                false,
            )
        }
    };
    let transfer = LeadershipTransfer {
        target,
        expected_term: Term::new(request.expected_term),
        expected_revision: LogIndex::new(request.expected_revision),
    };
    match group.transfer_leadership(transfer, TIMEOUT).await {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(json!({"target": request.target})),
        ),
        Err(
            error @ (RuntimeError::NotLeader | RuntimeError::NotReady | RuntimeError::Invalid(_)),
        ) => failure(StatusCode::CONFLICT, &format!("{error:?}"), false),
        Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, &format!("{error:?}"), true),
    }
}

async fn capacity(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Json(request): Json<crate::managed::CapacityRequest>,
) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    let Some(service) = ingress.startup.lock().ok().and_then(|cells| cells.clone()) else {
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "the host is starting",
            false,
        );
    };
    match crate::managed::attestation(&service, ingress.node, request).await {
        Ok(attestation) => match serde_json::to_value(attestation) {
            Ok(value) => (StatusCode::OK, Json(value)),
            Err(error) => failure(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string(), false),
        },
        Err(error) => failure(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("{error:#}"),
            false,
        ),
    }
}

pub fn router(ingress: Arc<Ingress>) -> Router {
    Router::new()
        .route("/sdk/{cell}/{operation}", post(command))
        .route("/enroll/{cell}", post(enroll))
        .route("/observe", get(observe))
        .route("/leadership/{namespace}", post(transfer_leadership))
        .route("/capacity", post(capacity))
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024))
        .with_state(ingress)
}
