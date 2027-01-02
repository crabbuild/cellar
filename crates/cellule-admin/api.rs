// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Management-server static assets are outside every node execution domain.
#![allow(clippy::disallowed_methods)]

use crate::{
    audit::{self, Begin, OperationQuery},
    Console, Fleet, Permission, Principal,
};
use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode, Uri},
    response::{IntoResponse, Response},
    Extension, Json,
};
use base64::Engine;
use cellule::fleet::management::{
    FailedChange, FilesystemRequest, PageRequest, QueueAction, WorkflowAction,
};
use cellule::sdk::consensus::{CellCommandError, CellDispatchError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(crate) struct ApiError(StatusCode, String);

impl ApiError {
    pub(crate) fn forbidden() -> Self {
        Self(
            StatusCode::FORBIDDEN,
            "You do not have access to this operation.".into(),
        )
    }

    pub(crate) fn unauthorized() -> Self {
        Self(
            StatusCode::UNAUTHORIZED,
            "Sign in with a dashboard access token.".into(),
        )
    }
}

/// What to tell the operator about a failed call. A cell in a shared group that
/// cannot take one reports its whole dispatch history, which belongs in logs.
pub(crate) fn failure_message(error: &anyhow::Error) -> String {
    error
        .chain()
        .find_map(dispatch_cause)
        .and_then(unanswered)
        .map_or_else(|| error.to_string(), str::to_owned)
}

/// The dispatch failure behind a command or a read.
fn dispatch_cause<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a CellDispatchError> {
    if let Some(failed) = error.downcast_ref::<Arc<CellCommandError>>() {
        return Some(failed.cause.as_ref());
    }
    if let Some(failed) = error.downcast_ref::<CellCommandError>() {
        return Some(failed.cause.as_ref());
    }
    error
        .downcast_ref::<Arc<CellDispatchError>>()
        .map(Arc::as_ref)
        .or_else(|| error.downcast_ref::<CellDispatchError>())
}

fn unanswered(cause: &CellDispatchError) -> Option<&'static str> {
    if cause.is_not_leader() {
        Some("The cell's group has no leader that answers.")
    } else if cause.is_not_ready() {
        Some("The cell's replica is not ready yet.")
    } else if cause.is_deadline_exceeded() {
        Some("The cell's group did not answer in time.")
    } else if cause.is_overloaded() {
        Some("The cell's group is overloaded.")
    } else {
        None
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(value: anyhow::Error) -> Self {
        Self(StatusCode::BAD_REQUEST, failure_message(&value))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}

fn fleet<'a>(
    console: &'a Console,
    principal: &Principal,
    id: &str,
    permission: Permission,
) -> Result<&'a Fleet, ApiError> {
    principal.require(id, permission)?;
    console.fleets.get(id).ok_or_else(ApiError::forbidden)
}

pub(crate) async fn session(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
) -> Json<Value> {
    Json(
        json!({"user": principal.id, "fleets": console.fleets.values().filter(|fleet| principal.allows(&fleet.info.id, Permission::MetadataRead)).map(|fleet| &fleet.info).collect::<Vec<_>>(), "grants": principal.grants}),
    )
}

pub(crate) async fn services(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(page): Query<PageRequest>,
) -> Result<
    Json<cellule::fleet::management::Page<cellule::fleet::management::ServiceReport>>,
    ApiError,
> {
    let client = &fleet(&console, &principal, &id, Permission::MetadataRead)?.client;
    Ok(Json(client.service_topology(page).await?))
}

pub(crate) async fn nodes(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(page): Query<PageRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        serde_json::to_value(
            fleet(&console, &principal, &id, Permission::MetadataRead)?
                .client
                .nodes(page)
                .await?,
        )
        .map_err(anyhow::Error::from)?,
    ))
}

pub(crate) async fn node(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((id, node)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        serde_json::to_value(
            fleet(&console, &principal, &id, Permission::MetadataRead)?
                .client
                .node(&node)
                .await?,
        )
        .map_err(anyhow::Error::from)?,
    ))
}

pub(crate) async fn probe(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((id, node)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        fleet(&console, &principal, &id, Permission::MetadataRead)?
            .client
            .probe(&node)
            .await?,
    ))
}

pub(crate) async fn cells(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(page): Query<PageRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        serde_json::to_value(
            fleet(&console, &principal, &id, Permission::MetadataRead)?
                .client
                .cells(page)
                .await?,
        )
        .map_err(anyhow::Error::from)?,
    ))
}

pub(crate) async fn cell(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((id, scope)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        serde_json::to_value(
            fleet(&console, &principal, &id, Permission::MetadataRead)?
                .client
                .cell(&scope)
                .await?,
        )
        .map_err(anyhow::Error::from)?,
    ))
}

pub(crate) async fn filesystem(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((id, scope)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let client = &fleet(&console, &principal, &id, Permission::DataRead)?.client;
    if !cellule_logic::cell::valid_cell_scope(&scope) || !scope.contains(':') {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid filesystem observation scope".into(),
        ));
    }
    let sample = client.filesystem(&scope).await.map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "Filesystem observation unavailable".into(),
        )
    })?;
    Ok(Json(
        serde_json::to_value(sample).map_err(anyhow::Error::from)?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FilesystemCellsQuery {
    class: String,
    cursor: Option<String>,
    limit: Option<usize>,
}

pub(crate) async fn filesystem_cells(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(query): Query<FilesystemCellsQuery>,
) -> Result<Json<Value>, ApiError> {
    let page = fleet(&console, &principal, &id, Permission::MetadataRead)?
        .client
        .filesystem_cells(&query.class, query.cursor, query.limit.unwrap_or(50))
        .await?;
    Ok(Json(
        serde_json::to_value(page).map_err(anyhow::Error::from)?,
    ))
}

pub(crate) async fn filesystem_browse(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((id, scope)): Path<(String, String)>,
    Json(request): Json<FilesystemRequest>,
) -> Result<Json<Value>, ApiError> {
    let client = &fleet(&console, &principal, &id, Permission::DataRead)?.client;
    if !cellule_logic::cell::valid_cell_scope(&scope) || !scope.contains(':') {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid filesystem browsing scope".into(),
        ));
    }
    request
        .validate()
        .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
    let reply = client
        .filesystem_browse(&scope, &request)
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "Filesystem browsing unavailable".into(),
            )
        })?;
    Ok(Json(
        serde_json::to_value(reply).map_err(anyhow::Error::from)?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WebSocketSessionsQuery {
    after: Option<String>,
    limit: Option<usize>,
}

pub(crate) async fn websocket_sessions(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((id, scope)): Path<(String, String)>,
    Query(query): Query<WebSocketSessionsQuery>,
) -> Result<Json<Value>, ApiError> {
    let client = &fleet(&console, &principal, &id, Permission::DataRead)?.client;
    let limit = query.limit.unwrap_or(50);
    if !cellule_logic::cell::valid_cell_scope(&scope)
        || !scope.contains(':')
        || !(1..=100).contains(&limit)
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid WebSocket session scope or page limit".into(),
        ));
    }
    let page = client
        .websocket_sessions(&scope, query.after, limit)
        .await
        .map_err(|error| {
            const REFUSAL: &str = "only shared-group cells replicate WebSocket sessions";
            if format!("{error:#}").contains(REFUSAL) {
                ApiError(StatusCode::BAD_REQUEST, REFUSAL.into())
            } else {
                ApiError(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "WebSocket session inventory unavailable".into(),
                )
            }
        })?;
    Ok(Json(page))
}

pub(crate) async fn applications(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(page): Query<PageRequest>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        serde_json::to_value(
            fleet(&console, &principal, &id, Permission::MetadataRead)?
                .client
                .applications(page)
                .await?,
        )
        .map_err(anyhow::Error::from)?,
    ))
}

pub(crate) async fn application(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((id, name)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        serde_json::to_value(
            fleet(&console, &principal, &id, Permission::MetadataRead)?
                .client
                .application(&name)
                .await?,
        )
        .map_err(anyhow::Error::from)?,
    ))
}

pub(crate) async fn operations(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(query): Query<OperationQuery>,
) -> Result<Json<Value>, ApiError> {
    fleet(&console, &principal, &id, Permission::MetadataRead)?;
    let reader = console.clone();
    let page = console
        .domain
        .blocking(move || reader.audit.page(&id, &query))
        .map_err(anyhow::Error::from)?
        .await
        .map_err(anyhow::Error::from)??;
    Ok(Json(
        serde_json::to_value(page).map_err(anyhow::Error::from)?,
    ))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ResourceRequest {
    application: String,
    binding: String,
    operation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_identity: Option<String>,
    command: ResourceAction,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum ResourceAction {
    Workflow {
        instance: String,
        command: WorkflowAction,
        expected_generation: Option<String>,
    },
    WorkflowList {
        cursor: Option<String>,
    },
    SqlMigrations {
        table: String,
        after: u64,
    },
    Sql {
        sql: String,
        #[serde(default = "read_only")]
        readonly: bool,
    },
    KvList {
        #[serde(default)]
        prefix: String,
        #[serde(default)]
        after: String,
    },
    KvGet {
        key: String,
    },
    KvPut {
        key: String,
        value_base64: String,
        metadata: Option<Value>,
        expiration_ttl: Option<u64>,
    },
    KvDelete {
        key: String,
    },
    KvEdit {
        key: String,
        edit: cellule::fleet::management::KvEdit,
    },
    KvDeleteIf {
        key: String,
        condition: cellule::fleet::management::RevisionCondition,
    },
    Queue {
        operation: QueueAction,
        limit: u32,
    },
    BlobList {
        #[serde(default)]
        prefix: String,
        cursor: Option<String>,
        delimiter: Option<String>,
    },
    BlobHead {
        key: String,
    },
    BlobGet {
        key: String,
    },
    BlobDelete {
        key: String,
    },
}

fn read_only() -> bool {
    true
}

impl ResourceAction {
    fn permission(&self) -> Permission {
        match self {
            Self::Workflow { command, .. } if command.is_read() => Permission::DataRead,
            Self::WorkflowList { .. } => Permission::DataRead,
            Self::SqlMigrations { .. }
            | Self::Sql { readonly: true, .. }
            | Self::KvList { .. }
            | Self::KvGet { .. }
            | Self::Queue {
                operation: QueueAction::Info | QueueAction::Peek,
                ..
            }
            | Self::BlobList { .. }
            | Self::BlobHead { .. }
            | Self::BlobGet { .. } => Permission::DataRead,
            _ => Permission::DataWrite,
        }
    }

    /// What the audit log calls this change. "queue" and "workflow" each cover
    /// several changes, so their label also names the one that was made.
    fn label(&self) -> anyhow::Result<String> {
        let command = serde_json::to_value(self)?;
        let action = command["action"].as_str().unwrap_or("operation");
        Ok(
            match command["operation"]
                .as_str()
                .or(command["command"]["operation"].as_str())
            {
                Some(operation) => format!("{action}_{operation}"),
                None => action.into(),
            },
        )
    }

    fn kind(&self) -> &str {
        match self {
            Self::Sql { .. } | Self::SqlMigrations { .. } => "sql",
            Self::Workflow { .. } | Self::WorkflowList { .. } => "workflow",
            Self::Queue { .. } => "queue",
            Self::BlobList { .. }
            | Self::BlobHead { .. }
            | Self::BlobGet { .. }
            | Self::BlobDelete { .. } => "blob_bucket",
            _ => "kv",
        }
    }
}

/// The log keeps the ID, so it takes nothing but one. The cell applies its own,
/// narrower limits.
fn valid_instance(id: &str) -> bool {
    (1..=256).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c))
}

pub(crate) async fn resource_action(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Json(request): Json<ResourceRequest>,
) -> Result<Json<Value>, ApiError> {
    let fleet = fleet(&console, &principal, &id, request.command.permission())?;
    if let ResourceAction::KvEdit { key, .. } | ResourceAction::KvDeleteIf { key, .. } =
        &request.command
    {
        principal.require(&id, Permission::DataRead)?;
        if request.expected_identity.is_none() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "Conditional KV edits require the inspected namespace identity.".into(),
            ));
        }
        if key.is_empty() || key.len() > 512 {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "key must contain 1–512 bytes".into(),
            ));
        }
    }
    match &request.command {
        ResourceAction::KvEdit { edit, .. } => {
            edit.validate()
                .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
        }
        ResourceAction::KvDeleteIf { condition, .. } => {
            condition
                .validate()
                .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
        }
        _ => {}
    }
    // Writable SQL can return arbitrary rows as well as changing data.
    if matches!(
        request.command,
        ResourceAction::Sql {
            readonly: false,
            ..
        }
    ) {
        principal.require(&id, Permission::DataRead)?;
    }
    let app = fleet.client.application(&request.application).await?;
    let binding = app
        .bindings
        .iter()
        .find(|binding| binding.name == request.binding && binding.kind == request.command.kind())
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "Resource binding not found.".into()))?;
    if request
        .expected_identity
        .as_ref()
        .is_some_and(|identity| *identity != binding.identity)
    {
        return Err(ApiError(StatusCode::CONFLICT, "This binding now targets another resource. Copy your draft before reopening the workspace.".into()));
    }
    let mut operation = if request.command.permission() == Permission::DataWrite {
        let fingerprint = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&request).map_err(anyhow::Error::from)?)
        );
        let mut target = format!("{}/{}", app.name, binding.name);
        if let ResourceAction::Workflow { instance, .. } = &request.command {
            if !valid_instance(instance) {
                return Err(ApiError(
                    StatusCode::BAD_REQUEST,
                    "invalid workflow instance ID".into(),
                ));
            }
            target = format!("{target}/{instance}");
        }
        match console.audit.begin(
            &request.operation_id,
            &id,
            &principal.id,
            &target,
            &request.command.label()?,
            &fingerprint,
        )? {
            Begin::Started(operation) => Some(operation),
            Begin::Existing(operation) => {
                return Ok(Json(json!({"operation": operation, "replayed": true})))
            }
        }
    } else {
        None
    };
    let result = match request.command {
        ResourceAction::Workflow {
            instance,
            command,
            expected_generation,
        } => {
            fleet
                .client
                .workflow(
                    &app.name,
                    binding,
                    &instance,
                    command,
                    expected_generation.as_deref(),
                )
                .await
        }
        ResourceAction::WorkflowList { cursor } => fleet
            .client
            .workflow_instances(
                &app.name,
                &binding.name,
                PageRequest {
                    cursor,
                    limit: Some(20),
                    prefix: None,
                },
            )
            .await
            .and_then(|page| serde_json::to_value(page).map_err(Into::into)),
        ResourceAction::SqlMigrations { table, after } => {
            fleet
                .client
                .sql_migrations(&binding.identity, &table, after)
                .await
        }
        ResourceAction::Sql { sql, readonly } => {
            fleet.client.sql(&binding.identity, &sql, readonly).await
        }
        ResourceAction::KvList { prefix, after } => {
            fleet
                .client
                .kv_list(&binding.identity, &prefix, &after)
                .await
        }
        ResourceAction::KvGet { key } => fleet.client.kv_inspect(&binding.identity, &key).await,
        ResourceAction::KvPut {
            key,
            value_base64,
            metadata,
            expiration_ttl,
        } => match base64::engine::general_purpose::STANDARD.decode(value_base64) {
            Ok(bytes) => {
                fleet
                    .client
                    .kv_put(&binding.identity, &key, bytes, metadata, expiration_ttl)
                    .await
            }
            Err(_) => Err(FailedChange::NotSubmitted
                .with(anyhow::anyhow!("Value must use valid base64 encoding"))),
        },
        ResourceAction::KvDelete { key } => fleet.client.kv_delete(&binding.identity, &key).await,
        ResourceAction::KvEdit { key, edit } => {
            fleet.client.kv_edit(&binding.identity, &key, edit).await
        }
        ResourceAction::KvDeleteIf { key, condition } => {
            fleet
                .client
                .kv_delete_if(&binding.identity, &key, condition)
                .await
        }
        ResourceAction::Queue { operation, limit } => {
            fleet
                .client
                .queue(&binding.identity, operation, limit)
                .await
        }
        ResourceAction::BlobList {
            prefix,
            cursor,
            delimiter,
        } => {
            fleet
                .client
                .blob_list(
                    &binding.identity,
                    &prefix,
                    cursor.as_deref(),
                    delimiter.as_deref(),
                )
                .await
        }
        ResourceAction::BlobHead { key } => fleet.client.blob_head(&binding.identity, &key).await,
        ResourceAction::BlobGet { key } => {
            fleet.client.blob_download(&binding.identity, &key).await
        }
        ResourceAction::BlobDelete { key } => {
            fleet.client.blob_delete(&binding.identity, &key).await
        }
    };
    let result = match &mut operation {
        Some(operation) => {
            let status = match &result {
                Ok(value) if value["conflict"] == true => "rejected",
                Ok(_) => "succeeded",
                Err(error) => audit::failed(error),
            };
            console.audit.record(operation, status, result)
        }
        None => result,
    };
    match result {
        Ok(value) if value["conflict"] == true => Err(ApiError(StatusCode::CONFLICT, "This key changed or expired after it was inspected. Reload the latest value before saving or deleting.".into())),
        Ok(value) => Ok(Json(json!({"result": value, "operation": operation}))),
        Err(error) => Ok(Json(
            json!({"error": failure_message(&error), "operation": operation}),
        )),
    }
}

pub(crate) async fn asset(State(console): State<Arc<Console>>, uri: Uri) -> Response {
    if uri.path().starts_with("/api/") {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error":"API route not found"})),
        )
            .into_response();
    }
    let relative = uri.path().trim_start_matches('/');
    if relative.split('/').any(|part| part == "..") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let root = match tokio::fs::canonicalize(&console.assets).await {
        Ok(root) => root,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "Console assets unavailable. Run npm ci && npm run build in packages/console/.",
            )
                .into_response()
        }
    };
    let candidate = root.join(if relative.is_empty() {
        "index.html"
    } else {
        relative
    });
    let path = match tokio::fs::canonicalize(candidate).await {
        Ok(path) if path.starts_with(&root) => path,
        Ok(_) => return StatusCode::NOT_FOUND.into_response(),
        Err(_) if !relative.contains('.') => root.join("index.html"),
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let content_type = match path.extension().and_then(|v| v.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript",
        Some("css") => "text/css",
        Some("svg") => "image/svg+xml",
        Some("woff2") => "font/woff2",
        Some("png") => "image/png",
        _ => "application/octet-stream",
    };
    // The build puts a hash of the content in these names, so a file never changes.
    // The page that names them must stay fresh, or an upgrade would not arrive.
    let cache = if path.starts_with(root.join("assets")) {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    match tokio::fs::read(path).await {
        Ok(bytes) => ([(header::CONTENT_TYPE, content_type), (header::CACHE_CONTROL, cache), (header::CONTENT_SECURITY_POLICY, "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"), (header::X_CONTENT_TYPE_OPTIONS, "nosniff")], bytes).into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule::raft::hosting::RuntimeError;
    use cellule::raft::verification::cell_groups::{dispatch_error, DispatchFault};
    use cellule::sdk::consensus::{ClientId, CommandId};

    #[test]
    fn a_cell_that_cannot_take_a_call_is_reported_in_a_sentence() {
        let failed = |fault| {
            let failed = CellCommandError {
                command: CommandId::new(ClientId::new([1; 16]).unwrap(), 1).unwrap(),
                ambiguous: false,
                cause: Box::new(dispatch_error(DispatchFault::Runtime(fault))),
            };
            anyhow::Error::from(Arc::new(failed)).context("Raft target attempt 1 started")
        };
        assert_eq!(
            failure_message(&failed(RuntimeError::NotLeader)),
            "The cell's group has no leader that answers."
        );
        assert_eq!(
            failure_message(&failed(RuntimeError::DeadlineExceeded)),
            "The cell's group did not answer in time."
        );
        // A read carries the same cause without a command.
        let read = Arc::new(dispatch_error(DispatchFault::Runtime(
            RuntimeError::NotLeader,
        )));
        assert_eq!(
            failure_message(&anyhow::Error::from(read)),
            "The cell's group has no leader that answers."
        );
        // Every other failure keeps its own words.
        assert_eq!(
            failure_message(&anyhow::anyhow!("SQL_ERROR: no such table: orders")),
            "SQL_ERROR: no such table: orders"
        );
    }
}
