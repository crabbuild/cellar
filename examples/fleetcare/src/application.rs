// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::config::*;
use crate::contracts::Command;
use crate::{asynchronous, state};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    http::Response, Application, Cell, Context, HandlerFuture, Invocation, Output, Registry,
};
use serde_json::{json, Value};
use std::sync::Arc;

pub fn response(context: &Context, value: Value) -> Result<Output> {
    Ok(Output::Http(
        Response::from_json(&value)?.into_http(context)?,
    ))
}

pub fn class(kind: &str) -> Result<&'static str> {
    match kind {
        "devices" => Ok("Device"),
        "books" => Ok("WorkOrderBook"),
        "inventory" => Ok("Inventory"),
        _ => anyhow::bail!("unknown entity kind"),
    }
}

pub fn entity_name(tenant: usize, id: usize) -> String {
    format!("tenant-{tenant}/entity-{id}")
}

pub fn stub(
    context: &Context,
    tenant: usize,
    kind: &str,
    id: usize,
) -> Result<cellule::sdk::cells::Stub> {
    context.exported_namespace(class(kind)?)?.get(
        &context
            .exported_namespace(class(kind)?)?
            .id_from_name(&entity_name(tenant, id)),
    )
}

/// The entity classes, in manifest order.
pub const ENTITY_CLASSES: [&str; 3] = ["Device", "WorkOrderBook", "Inventory"];

struct Entity {
    config: Arc<AppConfig>,
    class: String,
    tenant: usize,
    entity: usize,
    /// Shared cell groups retain hibernating sessions only on devices and run
    /// no code loader, so ordinary subscriptions and diagnostics are refused.
    shared: bool,
    ordinary_subscriptions: std::sync::Mutex<std::collections::BTreeSet<u64>>,
}

impl Entity {
    fn notify(&self, context: &Context) -> Result<()> {
        if self.shared && self.class != "Device" {
            return Ok(());
        }
        crate::subscriptions::broadcast(context, &self.ordinary_subscriptions)
    }
}

impl Cell for Entity {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let storage = context.storage()?;
            let identity = context.identity().context("missing cell identity")?;
            let scope = identity.scope.clone();
            // Only the cell-group deployment declares the work-order stream.
            let events = (self.shared && self.class == "WorkOrderBook")
                .then(|| context.stream::<crate::events::WorkOrderEvent>(crate::events::BINDING))
                .transpose()?;
            let key = state::EntityKey {
                class: &self.class,
                tenant: self.tenant,
                entity: self.entity,
                scope: &scope,
                events: events.as_ref(),
            };
            match event {
                Invocation::Alarm { .. } => {
                    state::process_deadlines(
                        &storage,
                        &self.config,
                        &self.class,
                        self.tenant,
                        &scope,
                        cellule::asyncrt::wall_ms(),
                    )?;
                    self.notify(&context)?;
                    asynchronous::flush(&context, &self.config, self.tenant).await?;
                    state::schedule(
                        &storage,
                        &self.config,
                        &self.class,
                        cellule::asyncrt::wall_ms(),
                    )?;
                    Ok(Output::Done)
                }
                Invocation::CellRpc { method, args } => {
                    let value = cellule::sdk::decode_rpc(&args)?.to_json()?;
                    if method == "command" {
                        let command: Command = serde_json::from_value(value)?;
                        let (receipt, replay) = state::apply(
                            &storage,
                            &self.config,
                            key,
                            &command,
                            cellule::asyncrt::wall_ms(),
                        )?;
                        if receipt.accepted && !replay {
                            self.notify(&context)?;
                        }
                        Ok(Output::Rpc(cellule::sdk::encode_rpc(
                            &cellule::sdk::clone::StructuredValue::from_json(
                                json!({"receipt": receipt, "replay": replay}),
                            )?,
                        )?))
                    } else {
                        ensure!(method == "read", "unknown RPC method");
                        Ok(Output::Rpc(cellule::sdk::encode_rpc(
                            &cellule::sdk::clone::StructuredValue::from_json(state::audit(
                                &storage,
                            )?)?,
                        )?))
                    }
                }
                Invocation::Fetch(request) => {
                    let url = url::Url::parse(&request.url)?;
                    let path = url.path();
                    if path.ends_with("/ws") {
                        ensure!(
                            self.class == "Device" && request.method == "GET",
                            "only device GET supports subscriptions"
                        );
                        return crate::subscriptions::upgrade(
                            &context,
                            self.tenant,
                            &request,
                            (!self.shared).then_some(&self.ordinary_subscriptions),
                        );
                    }
                    if let Some((_, case)) = path.rsplit_once("/diagnostics/") {
                        ensure!(
                            self.class == "Device" && !self.shared,
                            "only devices on the fleet host expose technician diagnostics"
                        );
                        return crate::diagnostics::cell(&context, self.tenant, case).await;
                    }
                    let mut value = if request.method == "POST" {
                        let bytes = request.into_body_reader(&context)?.bytes(&context).await?;
                        ensure!(bytes.len() <= 66_560, "command body exceeds limit");
                        let command: Command = serde_json::from_slice(&bytes)?;
                        let (receipt, replay) = state::apply(
                            &storage,
                            &self.config,
                            key,
                            &command,
                            cellule::asyncrt::wall_ms(),
                        )?;
                        if receipt.accepted && !replay {
                            self.notify(&context)?;
                        }
                        // Shared-group commands refuse background work outside
                        // workflow turns; their committed alarm flushes instead.
                        if self.config.asynchronous && !self.shared {
                            let config = self.config.clone();
                            let child = context.clone();
                            let tenant = self.tenant;
                            context.wait_until(async move {
                                // Alarm/outbox is authoritative. An acceleration
                                // failure is retained for the alarm's next retry.
                                let _ = asynchronous::flush(&child, &config, tenant).await;
                                Ok(())
                            })?;
                        }
                        json!({"receipt": receipt, "replay": replay})
                    } else {
                        ensure!(request.method == "GET", "use GET or POST");
                        if path.contains("/receipts/") {
                            let id = path.rsplit('/').next().context("missing receipt ID")?;
                            json!({"receipt": state::receipt(&storage, id)?})
                        } else if path.ends_with("/history") {
                            let after = url
                                .query_pairs()
                                .find(|(k, _)| k == "after")
                                .map(|(_, v)| v.parse::<u64>())
                                .transpose()?
                                .unwrap_or(0);
                            let (_, rows, _) = storage.sql(
                                "SELECT version,command_id,snapshot_json FROM changes WHERE version>?1 ORDER BY version LIMIT 100",
                                &[json!(after)])?;
                            json!({"rows": rows, "version": state::state(&storage)?["version"]})
                        } else if path.contains("/orders/") {
                            json!({"order": state::order(&storage, path.rsplit('/').next().unwrap_or(""))?})
                        } else if path.contains("/reservations/") {
                            json!({"reservation": state::reservation(&storage, path.rsplit('/').next().unwrap_or(""))?})
                        } else if path.ends_with("/audit") {
                            state::audit(&storage)?
                        } else {
                            json!({"state": state::state(&storage)?})
                        }
                    };
                    value["owner"] = json!(self.config.node.as_ref());
                    value["scope"] = json!(scope);
                    value["epoch"] = json!(identity.epoch);
                    response(&context, value)
                }
                Invocation::WebSocketOpen { .. } => Ok(Output::Done),
                Invocation::WebSocketClose { id, .. } => {
                    self.ordinary_subscriptions.lock().unwrap().remove(&id);
                    Ok(Output::Done)
                }
                Invocation::WebSocketMessage { id, data } => {
                    crate::subscriptions::message(&context, id, data)
                }
                _ => anyhow::bail!("unsupported entity event"),
            }
        })
    }
}

/// The stateless entrypoint shared by both hosts. Diagnostics name a code
/// loader binding, which only the fleet-host deployment declares.
fn registry(config: Arc<AppConfig>, diagnostics: bool) -> Registry {
    Registry::new(move |context, invocation| {
        let config = config.clone();
        Box::pin(async move {
            match invocation {
                Invocation::Queue(batch) => asynchronous::consume(context, config, batch).await,
                Invocation::Scheduled(_) => {
                    asynchronous::reconcile(&context, &config).await?;
                    Ok(Output::Done)
                }
                Invocation::Fetch(request) => {
                    root_fetch(context, config, request, diagnostics).await
                }
                _ => anyhow::bail!("unsupported application event"),
            }
        })
    })
}

async fn root_fetch(
    context: Context,
    config: Arc<AppConfig>,
    request: cellule::sdk::Request,
    diagnostics: bool,
) -> Result<Output> {
    let allowed = request.headers.iter().any(|(key, value)| {
        key.eq_ignore_ascii_case("authorization") && value == &format!("Bearer {}", config.token)
    });
    if !allowed {
        return Ok(Output::Http(
            Response::new(401, "application authentication required", Vec::new())
                .into_http(&context)?,
        ));
    }
    let url = url::Url::parse(&request.url)?;
    if url.path() == "/metadata" {
        return response(
            &context,
            json!({
                "application": SCRIPT, "version": VERSION, "profile": config.profile,
                "counts": config.profile.counts(), "node": config.node.as_ref(), "asynchronous": config.asynchronous,
                "host": if diagnostics { "fleet" } else { "cell-groups" }
            }),
        );
    }
    if url.path() == "/manifest" {
        return response(&context, manifest(&context, &config)?);
    }
    if url.path().starts_with("/system/") {
        return asynchronous::system(&context, &config, request).await;
    }
    if url.path().starts_with("/attachments/") {
        return crate::attachments::handle(&context, &config, request).await;
    }
    if let Some(case) = url.path().strip_prefix("/diagnostics/") {
        ensure!(diagnostics, "diagnostics are not deployed on cell groups");
        return crate::diagnostics::root(&context, &config, case).await;
    }
    let parts: Vec<_> = url.path().trim_matches('/').split('/').collect();
    ensure!(
        parts.len() >= 4 && parts[0] == "api",
        "use /api/TENANT/KIND/ID"
    );
    let tenant = parts[1].parse::<usize>()?;
    let id = parts[3].parse::<usize>()?;
    config.validate_target(tenant, parts[2], id)?;
    let mut result = stub(&context, tenant, parts[2], id)?
        .fetch(&context, request)
        .await?;
    result
        .headers
        .push(("x-fleetcare-ingress".into(), config.node.to_string()));
    Ok(Output::Http(result))
}

fn entity(
    config: &Arc<AppConfig>,
    kind: &'static str,
    identity: &cellule::sdk::CellIdentity,
    shared: bool,
) -> Result<Arc<dyn Cell>> {
    let name = identity
        .name
        .as_deref()
        .context("entity requires a stable business name")?;
    let mut parts = name.split('/');
    let tenant = parts
        .next()
        .context("missing tenant")?
        .strip_prefix("tenant-")
        .context("invalid tenant identity")?
        .parse()?;
    let entity = parts
        .next()
        .context("missing entity")?
        .strip_prefix("entity-")
        .context("invalid entity identity")?
        .parse()?;
    Ok(Arc::new(Entity {
        config: config.clone(),
        class: kind.into(),
        tenant,
        entity,
        shared,
        ordinary_subscriptions: Default::default(),
    }))
}

fn raft_digest(label: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(format!("fleetcare/raft/v1/{label}").as_bytes()).into()
}

/// One entity class on shared cell groups. Commands and reads are retained
/// cell RPCs; HTTP requests are buffered fetch commands; deadlines and outbox
/// retries are durable alarms; devices keep hibernating subscription sessions.
pub fn raft_class(kind: &'static str) -> Result<cellule::sdk::RaftClass> {
    let mut class = cellule::sdk::RaftClass::new(kind, 1, state::schema_digest(kind))?
        .initializer(raft_digest(&format!("{kind}/initializer")), move |_, tx| {
            state::initialize(&tx.storage()?, kind)
        })?
        .cell_rpc("command", raft_digest(&format!("{kind}/command")))?
        .cell_rpc("read", raft_digest(&format!("{kind}/read")))?
        .cell_fetch(raft_digest(&format!("{kind}/fetch")))?
        .durable_callbacks()?;
    if kind == "Device" {
        class = class.cell_websockets()?;
    }
    if kind == "Inventory" {
        class = class.filesystem(cellule::sdk::filesystem::Policy::default())?;
    }
    Ok(class)
}

/// FleetCare on shared Raft cell groups: the entity classes, the Dispatch
/// workflow and the SQL, KV, Queue and cron services each own a namespace.
/// The Reports service, diagnostics and containers stay on the fleet host.
pub fn raft_application(config: Arc<AppConfig>) -> Result<Arc<dyn Application>> {
    let mut registry = registry(config.clone(), false)
        .raft_primitives()?
        .raft_event_stream(crate::events::definition())?;
    for kind in ENTITY_CLASSES {
        let config = config.clone();
        registry = registry.raft_cell(raft_class(kind)?, move |_, identity| {
            entity(&config, kind, identity, true)
        })?;
    }
    registry = registry.raft_workflow(
        "Dispatch",
        raft_digest("workflow/dispatch"),
        move |context, event, steps| asynchronous::dispatch(context, config.clone(), event, steps),
    )?;
    Ok(Arc::new(registry))
}

pub fn application(config: Arc<AppConfig>) -> Result<Arc<dyn Application>> {
    let mut registry = registry(config.clone(), true);
    registry = registry.entrypoint("Reports", |context, invocation| Box::pin(async move {
        match invocation {
            Invocation::Fetch(request) => response(&context, json!({"service":"Reports", "props":cellule::sdk::clone::decode(&request.entrypoint.context("missing report entrypoint")?.props)?.to_json()?})),
            Invocation::Rpc { .. } => Ok(Output::Bytes(cellule::sdk::clone::encode(
                &cellule::sdk::clone::StructuredValue::from_json(json!({"service":"Reports"}))?)?)),
            _ => anyhow::bail!("unsupported report service event"),
        }
    }))?;
    for kind in ENTITY_CLASSES {
        let config = config.clone();
        registry = registry.cell(kind, move |context, identity| {
            state::initialize(&context.storage()?, kind)?;
            entity(&config, kind, identity, false)
        })?;
    }
    registry = registry.workflow("Dispatch", move |context, event, steps| {
        asynchronous::dispatch(context, config.clone(), event, steps)
    })?;
    registry = registry.cell("Diagnostic", |_, _| {
        Ok(Arc::new(crate::diagnostics::Diagnostic))
    })?;
    Ok(Arc::new(registry))
}

fn manifest(context: &Context, config: &AppConfig) -> Result<Value> {
    let counts = config.profile.counts();
    let mut entries = Vec::with_capacity(counts.total());
    for tenant in 0..counts.tenants {
        for (kind, n) in [
            ("devices", counts.devices),
            ("books", counts.books),
            ("inventory", counts.inventory),
        ] {
            for id in 0..counts.in_tenant(n, tenant) {
                entries.push(json!({"kind": kind, "tenant": tenant, "id": id,
                    "scope": stub(context, tenant, kind, id)?.id().scope(),
                    "path": format!("/api/{tenant}/{kind}/{id}")}));
            }
        }
        for partition in 0..3 {
            entries.push(json!({"kind": "sql", "tenant": tenant, "id": partition,
                "scope": cellule::engine_api::sql_cell_scope(&sql_identity(tenant, partition)),
                "path": format!("/system/sql/{tenant}/{partition}")}));
        }
        entries.push(json!({"kind": "kv", "tenant": tenant, "id": 0,
            "scope": cellule::engine_api::kv_cell_scope(&kv_identity(tenant), 0),
            "path": format!("/system/kv/{tenant}/0")}));
        for slot in 0..counts.workflows / counts.tenants {
            let id = workflow_id(tenant, slot);
            entries.push(json!({"kind": "workflow", "tenant": tenant, "id": slot,
                "scope": cellule::engine_api::workflow_cell_scope(SCRIPT, "dispatch", &id),
                "path": format!("/system/workflow/{tenant}/{slot}")}));
        }
    }
    for pair in 0..counts.queues / 2 {
        for dead in [false, true] {
            entries.push(
                json!({"kind": if dead { "dlq" } else { "queue" }, "tenant": pair * 2, "id": pair,
                "scope": cellule::engine_api::queue_cell_scope(&queue_identity(pair, dead)),
                "path": format!("/system/{}/{pair}/0", if dead { "dlq" } else { "queue" })}),
            );
        }
    }
    entries.push(json!({"kind": "cron", "tenant": 0, "id": 0,
        "scope": cellule_logic::cron::reserved_cell(SCRIPT), "path": "/system/cron/0/0"}));
    ensure!(entries.len() == counts.total(), "manifest count mismatch");
    Ok(json!({"profile": config.profile, "count": entries.len(), "cells": entries}))
}
