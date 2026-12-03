// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The application under test: one registered Raft class for the `sdk` path,
//! a native fetch handler and an Axum router on the same public listener.
use crate::configuration::{Binding, PROBE, SCRIPT};
use crate::kv;
use crate::sql::{self, Request};
use anyhow::{Context as _, Result};
use cellar::engine_api::{HttpResponse, RpcData, WorkerConfigOptions};
use cellar::fleet::LoadedDeployment;
use cellar::sdk::{
    consensus::*, Application, Cell, CellIdentity, Context, DeploymentGraph, HandlerFuture,
    Invocation, Output, RaftClass, Registry,
};
use futures_util::TryStreamExt as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use subtle::ConstantTimeEq as _;

/// Request bodies stay small; every operation is a short scripted step.
const MAX_BODY: usize = 16 * 1024;

pub fn deployment(binding: Binding) -> DeploymentGraph {
    let (sql_bindings, kv_bindings) = match binding {
        Binding::Sql => (
            vec![
                ("DB0".into(), "primitive/d0".into()),
                ("DB1".into(), "primitive/d1".into()),
            ],
            vec![],
        ),
        Binding::Kv => (
            vec![],
            vec![
                ("CACHE0".into(), "primitive/k0".into()),
                ("CACHE1".into(), "primitive/k1".into()),
            ],
        ),
    };
    DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        script_name: SCRIPT.into(),
        version: crate::configuration::VERSION.into(),
        prefix: SCRIPT.into(),
        options: WorkerConfigOptions {
            src: String::new(),
            script_name: SCRIPT.into(),
            do_classes: vec![PROBE.into(), binding.namespace().class().into()],
            bindings: vec![],
            blob_bindings: vec![],
            sql_bindings,
            kv_bindings,
            queue_bindings: vec![],
            stream_bindings: vec![],
            queue_consumers: vec![],
            workflow_bindings: vec![],
            vars: vec![],
            node: SCRIPT.into(),
            modules: vec![],
            compat: Default::default(),
        },
        asset_binding: None,
        loader_bindings: vec![],
        assets: None,
        services: vec![],
        crons: vec![],
        cron_revision: None,
        containers: vec![],
        fence_image: None,
        container_images: vec![],
    })
}

fn digest(label: &str) -> [u8; 32] {
    Sha256::digest(format!("cellar-primitive-coverage/{label}").as_bytes()).into()
}

/// The `sdk` path's class: each scripted operation is a JSON cell RPC,
/// so its result is retained in the command receipt.
pub fn probe(binding: Binding) -> Result<RaftClass> {
    let mut class = RaftClass::new(PROBE, 1, digest("schema"))?
        .initializer(digest("initializer"), |_, _| Ok(()))?;
    let operations: &[&str] = match binding {
        Binding::Sql => &sql::OPERATIONS,
        Binding::Kv => kv::OPERATIONS,
    };
    for &operation in operations {
        class = class.json_cell_rpc(operation, digest(operation))?;
    }
    Ok(class)
}

/// A probe cell runs the same operations as the stateless handlers.
struct Probe(Binding);

impl Cell for Probe {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc {
                method,
                args: RpcData::Json(input),
            } = invocation
            else {
                anyhow::bail!("probe cells accept JSON cell RPC only")
            };
            if self.0 == Binding::Kv {
                let request: kv::Request = serde_json::from_str(&input)?;
                request.validate("sdk", &method)?;
                let result = kv::execute(&context, &request).await?;
                return Ok(Output::Rpc(RpcData::Json(
                    json!({"ok": result}).to_string(),
                )));
            }
            let request: Request = serde_json::from_str(&input)?;
            anyhow::ensure!(
                request.operation == method && request.path == "sdk",
                "probe request names another operation or path"
            );
            // A typed SQL refusal is the operation's committed result here, so
            // a retry with the same command identity replays it. An unresolved
            // binding call fails the command, which the caller retries with
            // its original identity.
            let result = match sql::execute(&context, &request).await {
                Ok(value) => json!({"ok": value}),
                Err(error) => match sql::classify(error) {
                    sql::Failure::Refused(refusal) => json!({"refused": refusal}),
                    sql::Failure::Unresolved(message) => anyhow::bail!(message),
                },
            };
            Ok(Output::Rpc(RpcData::Json(result.to_string())))
        })
    }
}

pub struct App {
    native: Arc<Registry>,
    axum: Arc<cellar_axum::AxumApplication>,
}

impl Application for App {
    fn uses_raft_primitives(&self) -> bool {
        self.native.uses_raft_primitives()
    }

    fn validate_configuration(&self, options: &WorkerConfigOptions) -> Result<()> {
        self.native.validate_configuration(options)
    }

    fn validate_deployment(&self, deployment: &LoadedDeployment) -> Result<()> {
        self.native.validate_deployment(deployment)
    }

    fn supports_cell(&self, class: &str) -> bool {
        self.native.supports_cell(class)
    }

    fn create_cell(&self, context: Context, identity: &CellIdentity) -> Result<Arc<dyn Cell>> {
        self.native.create_cell(context, identity)
    }

    fn resolve_raft_class(
        &self,
        class: &str,
    ) -> std::result::Result<Arc<RaftClass>, RegistrationError> {
        self.native.resolve_raft_class(class)
    }

    fn resolve_raft_namespace(
        &self,
        namespace: &NamespaceConfig,
        class: &str,
    ) -> std::result::Result<Arc<RaftClass>, RegistrationError> {
        self.native.resolve_raft_namespace(namespace, class)
    }

    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        match &invocation {
            Invocation::Fetch(request) if path(&request.url).starts_with("/axum/") => {
                self.axum.clone().invoke(context, invocation)
            }
            _ => self.native.clone().invoke(context, invocation),
        }
    }
}

fn path(url: &str) -> String {
    url.parse::<axum::http::Uri>()
        .map(|uri| uri.path().to_owned())
        .unwrap_or_default()
}

pub fn application(token: Arc<str>, binding: Binding) -> Result<Arc<dyn Application>> {
    let bearer = token.clone();
    let native = Arc::new(
        Registry::new(move |context, invocation| {
            Box::pin(native_request(context, invocation, bearer.clone(), binding))
        })
        .raft_primitives()?
        .raft_cell(probe(binding)?, move |_, _| Ok(Arc::new(Probe(binding))))?,
    );
    let router = axum::Router::new()
        .fallback(axum_request)
        .layer(axum::Extension(token))
        .layer(axum::Extension(binding));
    let axum = Arc::new(cellar_axum::AxumApplication::with_application(
        router,
        native.clone(),
    ));
    Ok(Arc::new(App { native, axum }))
}

fn authorized(headers: &[(String, String)], token: &str) -> bool {
    let mut values = headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("authorization"));
    let Some((_, value)) = values.next() else {
        return false;
    };
    values.next().is_none()
        && bool::from(value.as_bytes().ct_eq(format!("Bearer {token}").as_bytes()))
}

/// Serve the selected binding from its native or Axum route. A typed SQL
/// refusal returns its family, message and cause. Unresolved dispatches
/// preserve their failure category instead of reporting a successful write.
async fn respond(
    context: &Context,
    adapter: &str,
    url: &str,
    body: &[u8],
    binding: Binding,
) -> (u16, Value) {
    let route = path(url);
    let operation = (|| -> Result<&str> {
        anyhow::ensure!(
            context.identity().is_none(),
            "bindings use the stateless entrypoint"
        );
        anyhow::ensure!(body.len() <= MAX_BODY, "request body too large");
        route
            .strip_prefix(&format!("/{adapter}/{}/", binding.namespace().name()))
            .context("unknown route")
    })();
    let operation = match operation {
        Ok(operation) => operation,
        Err(error) => return (400, json!({"error": format!("{error:#}")})),
    };
    if binding == Binding::Kv {
        let request = (|| -> Result<_> {
            let request: kv::Request = serde_json::from_slice(body)?;
            request.validate(adapter, operation)?;
            Ok(request)
        })();
        return match request {
            Err(error) => (400, json!({"error": format!("{error:#}")})),
            Ok(request) => match kv::execute(context, &request).await {
                Ok(value) => (200, json!({"ok": value})),
                Err(error) => (503, json!({"unresolved": format!("{error:#}")})),
            },
        };
    }
    let result = (|| -> Result<_> {
        let request: Request = serde_json::from_slice(body)?;
        // Any path's state may be read here, as an independent observation.
        anyhow::ensure!(
            request.operation == operation && (request.path == adapter || operation == "state"),
            "request names another operation or path"
        );
        Ok(request)
    })();
    match result {
        Err(error) => (400, json!({"error": format!("{error:#}")})),
        Ok(request) => match sql::execute(context, &request).await {
            Ok(value) => (200, json!({"ok": value})),
            Err(error) => match sql::classify(error) {
                sql::Failure::Refused(refusal) => (422, json!({"refused": refusal})),
                sql::Failure::Unresolved(message) => (503, json!({"unresolved": message})),
            },
        },
    }
}

async fn native_request(
    context: Context,
    invocation: Invocation,
    token: Arc<str>,
    binding: Binding,
) -> Result<Output> {
    let Invocation::Fetch(request) = invocation else {
        anyhow::bail!("HTTP invocation required")
    };
    let (status, body) = if !authorized(&request.headers, &token) {
        (401, json!({"error": "unauthorized"}))
    } else if request.method != "POST" {
        (405, json!({"error": "use POST"}))
    } else {
        let body = context
            .take_body(request.body)?
            .try_concat()
            .await
            .map_err(anyhow::Error::msg)?;
        respond(&context, "native", &request.url, &body, binding).await
    };
    Ok(Output::Http(HttpResponse {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(&body)?,
        stream: None,
        websocket: None,
        write_position: None,
        observed_position: None,
    }))
}

async fn axum_request(
    cellar_axum::CellContext(context): cellar_axum::CellContext,
    axum::Extension(token): axum::Extension<Arc<str>>,
    axum::Extension(binding): axum::Extension<Binding>,
    method: axum::http::Method,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> (axum::http::StatusCode, axum::Json<Value>) {
    let headers: Vec<_> = headers
        .iter()
        .filter_map(|(name, value)| Some((name.to_string(), value.to_str().ok()?.to_owned())))
        .collect();
    let (status, body) = if !authorized(&headers, &token) {
        (401, json!({"error": "unauthorized"}))
    } else if method != axum::http::Method::POST {
        (405, json!({"error": "use POST"}))
    } else {
        respond(&context, "axum", &uri.to_string(), &body, binding).await
    };
    (
        axum::http::StatusCode::from_u16(status).unwrap_or(axum::http::StatusCode::BAD_GATEWAY),
        axum::Json(body),
    )
}
