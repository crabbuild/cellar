// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The voter process: FleetCare's public listener, the runner's operations
//! listener and, on the console slot, the fleet operator API.
//!
//! The operations listener answers `/capacity`, `/performance` and
//! `/resources` once the
//! host has rooted its boot, and `/observe` with 503 until every first group
//! is served, which tells the runner it may start the next voter or seed the
//! application.
use super::configuration::{Config, TIMEOUT};
use super::{managed, Namespace};
use crate::config::{AppConfig, SCRIPT, VERSION};
use anyhow::{Context as _, Result};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cellule::raft::hosting::{HostRaft, RaftCellsOperator};
use cellule::sdk::{consensus::*, ExecutionDomain, Host};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use subtle::ConstantTimeEq as _;

struct Operations {
    token: String,
    node: NodeId,
    slot: usize,
    /// Set once the host has rooted this boot; capacity admission needs it.
    startup: Mutex<Option<RaftCells>>,
    /// Set once every first group is served.
    cells: Mutex<Option<RaftCells>>,
}

type Reply = (StatusCode, Json<Value>);

fn failure(status: StatusCode, error: impl std::fmt::Display) -> Reply {
    (status, Json(json!({"error": error.to_string()})))
}

impl Operations {
    fn authorized(&self, headers: &HeaderMap) -> Result<(), Reply> {
        let mut values = headers.get_all("authorization").iter();
        let presented = values.next().map(|value| value.as_bytes());
        let expected = format!("Bearer {}", self.token);
        match presented {
            Some(value)
                if values.next().is_none() && bool::from(value.ct_eq(expected.as_bytes())) =>
            {
                Ok(())
            }
            _ => Err(failure(StatusCode::UNAUTHORIZED, "operator token required")),
        }
    }

    fn slot(&self, slot: &Mutex<Option<RaftCells>>) -> Option<RaftCells> {
        slot.lock().ok().and_then(|cells| cells.clone())
    }
}

async fn plan(State(operations): State<Arc<Operations>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = operations.authorized(&headers) {
        return reply;
    }
    match super::plan() {
        Ok(plan) => (StatusCode::OK, Json(plan)),
        Err(error) => failure(StatusCode::INTERNAL_SERVER_ERROR, format!("{error:#}")),
    }
}

async fn capacity(
    State(operations): State<Arc<Operations>>,
    headers: HeaderMap,
    Json(request): Json<managed::CapacityRequest>,
) -> Reply {
    if let Err(reply) = operations.authorized(&headers) {
        return reply;
    }
    let Some(service) = operations.slot(&operations.startup) else {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "the host is starting");
    };
    match managed::attestation(&service, operations.node, request).await {
        Ok(attestation) => match serde_json::to_value(attestation) {
            Ok(value) => (StatusCode::OK, Json(value)),
            Err(error) => failure(StatusCode::INTERNAL_SERVER_ERROR, error),
        },
        Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, format!("{error:#}")),
    }
}

async fn observe(State(operations): State<Arc<Operations>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = operations.authorized(&headers) {
        return reply;
    }
    let Some(service) = operations.slot(&operations.cells) else {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "first groups are starting");
    };
    let mut groups = Vec::new();
    for namespace in Namespace::ALL {
        match observe_group(&service, namespace).await {
            Ok(group) => groups.push(group),
            Err(error) => return failure(StatusCode::SERVICE_UNAVAILABLE, format!("{error:#}")),
        }
    }
    (
        StatusCode::OK,
        Json(json!({
            "slot": operations.slot,
            "node": hex::encode(RaftCellsOperator::new(&service).identity().node.bytes()),
            "process": hex::encode(RaftCellsOperator::new(&service).identity().process.bytes()),
            "groups": groups,
        })),
    )
}

/// This node's Raft performance counters, including admission refusals.
async fn performance(State(operations): State<Arc<Operations>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = operations.authorized(&headers) {
        return reply;
    }
    let Some(service) = operations.slot(&operations.startup) else {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "the host is starting");
    };
    match serde_json::to_value(RaftCellsOperator::new(&service).performance()) {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => failure(StatusCode::INTERNAL_SERVER_ERROR, error),
    }
}

/// This node's bounded resource gauges, as Prometheus text.
async fn resources(State(operations): State<Arc<Operations>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = operations.authorized(&headers) {
        return reply;
    }
    let Some(service) = operations.slot(&operations.startup) else {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "the host is starting");
    };
    let usage = RaftCellsOperator::new(&service)
        .resource_usage()
        .prometheus();
    (StatusCode::OK, Json(json!({ "prometheus": usage })))
}

async fn observe_group(service: &RaftCells, namespace: Namespace) -> Result<Value> {
    let history = namespace.group()?;
    let observed = RaftCellsOperator::new(service)
        .group(history)?
        .observe(TIMEOUT)
        .await?;
    Ok(json!({
        "namespace": namespace.name(),
        "class": namespace.class(),
        "group": hex::encode(history.group.bytes()),
        "member": observed.replica.member.get(),
        "term": observed.status.term.get(),
        "leader": observed.status.leader,
        "ready": observed.status.ready,
        "applied": observed.status.applied.index.get(),
        "committed": observed.status.committed.get(),
        "cells": observed.cells,
    }))
}

fn router(operations: Arc<Operations>) -> Router {
    Router::new()
        .route("/plan", get(plan))
        .route("/capacity", post(capacity))
        .route("/observe", get(observe))
        .route("/performance", get(performance))
        .route("/resources", get(resources))
        .with_state(operations)
}

fn lock<T>(mutex: &Mutex<T>) -> Result<std::sync::MutexGuard<'_, T>> {
    mutex
        .lock()
        .map_err(|_| anyhow::anyhow!("voter state poisoned"))
}

/// Run one voter until the host stops. Node options (`--data-dir`,
/// `--listen`, `--bucket`, ...) are the ordinary daemon's.
pub fn serve() -> Result<()> {
    let config = Arc::new(Config::from_env()?);
    let application = Arc::new(AppConfig::from_env()?);
    // Operator work and the auxiliary listeners outlive the daemon's own
    // runtime, which `run_until` owns, so they run on this one.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let domain = Arc::new(ExecutionDomain::new(runtime.handle().clone()));
    let operations = Arc::new(Operations {
        token: config.token()?,
        node: config.node(config.slot)?,
        slot: config.slot,
        startup: Mutex::new(None),
        cells: Mutex::new(None),
    });
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let servers = Arc::new(Mutex::new(Vec::new()));
    let declarations = Arc::new(Mutex::new(Vec::new()));
    let factory = application.clone();
    let graph = crate::deployment::raft_graph(&application);
    let declared = crate::deployment::declared_manifest(&graph)?;
    let host = Host::local(graph).register(SCRIPT, VERSION, move || {
        crate::application::raft_application(factory.clone())
    })?;
    let prepare = {
        let (config, domain, declarations) = (config.clone(), domain.clone(), declarations.clone());
        move |native| async move {
            let (cells, bound) = managed::prepare(config, domain, native).await?;
            *lock(&declarations)? = bound;
            Ok(cells)
        }
    };
    let bind = {
        let (config, domain, servers) = (config.clone(), domain.clone(), servers.clone());
        let declared = declared.clone();
        let handle = runtime.handle().clone();
        move |service: RaftCells| async move {
            let serve = |address, router: Router| -> Result<()> {
                let listener = std::net::TcpListener::bind(address)
                    .with_context(|| format!("bind {address}"))?;
                listener.set_nonblocking(true)?;
                let mut stopping = stopping.clone();
                #[allow(clippy::disallowed_methods)]
                let task = handle.spawn(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)?;
                    axum::serve(listener, router)
                        .with_graceful_shutdown(async move {
                            let _ = stopping.changed().await;
                        })
                        .await
                });
                lock(&servers)?.push(task);
                Ok(())
            };
            *lock(&operations.startup)? = Some(service.clone());
            serve(config.operations, router(operations.clone()))?;
            if let Some(console) = &config.console {
                let declarations = lock(&declarations)?.clone();
                let router = managed::console(
                    &config,
                    console,
                    &domain,
                    &service,
                    &declarations,
                    declared.clone(),
                )
                .await?;
                serve(console.listen, router)?;
            }
            managed::start(&config, &domain, &service).await?;
            *lock(&operations.cells)? = Some(service);
            Ok(())
        }
    };
    let result = HostRaft::new(host)
        .raft_cells_with_startup(SCRIPT, prepare, bind)?
        .run_until(std::future::pending());
    let _ = stop.send(true);
    let tasks = std::mem::take(&mut *lock(&servers)?);
    let joined = runtime.block_on(async {
        let mut joined = Ok(());
        for task in tasks {
            let served = task
                .await
                .map_err(anyhow::Error::from)
                .and_then(|served| served.map_err(anyhow::Error::from));
            joined = joined.and(served);
        }
        domain.shutdown().await;
        joined
    });
    result.and(joined)
}

/// Declare the fleet, its namespaces and the voters once, before any voter
/// starts. The application first admits the cell-group deployment, which
/// pins the SQL, KV, Queue, workflow and cron service definitions.
pub fn provision() -> Result<()> {
    let config = Config::from_env()?;
    let application = Arc::new(AppConfig::from_env()?);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let registry = crate::application::raft_application(application.clone())?;
        registry.validate_deployment(&crate::deployment::raft_graph(&application).primary)?;
        managed::provision(&config, registry).await
    })
}
