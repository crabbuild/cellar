// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The Raft SDK probe, native fetch handler, and Axum router share one public
//! listener. The forwarded capacity diagnostic registers a second cell class.
use crate::configuration::{
    worker_options, Config, Namespace, Target, FORWARDED_CAPACITY_CLASS, PROBE, SCRIPT,
};
use crate::events;
use crate::kv;
use crate::queue;
use crate::sql::{self, Request};
use crate::{binding_capacity, case12, container_outbound, container_port};
use anyhow::{Context as _, Result};
use cellule::engine_api::{HttpResponse, RpcData, WorkerConfigOptions};
use cellule::fleet::LoadedDeployment;
use cellule::sdk::{
    consensus::*, containers::supervise, Application, Cell, CellIdentity, Context, DeploymentGraph,
    HandlerFuture, Invocation, Output, RaftClass, Registry,
};
use cellule_container::controller::NativeContainerAdapter;
use futures_util::TryStreamExt as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::net::Ipv4Addr;
use std::{future::Future, sync::Arc, time::Instant};
use subtle::ConstantTimeEq as _;

/// Request bodies stay small; every operation is a short scripted step.
const MAX_BODY: usize = 16 * 1024;

pub(crate) fn binding_fingerprint(operation: &str, input: &[u8]) -> Option<String> {
    (tracing::enabled!(target: "cellule::primitive::sdk_binding", tracing::Level::DEBUG)
        && (sql::OPERATIONS.contains(&operation) || kv::OPERATIONS.contains(&operation)))
    .then(|| hex::encode(Sha256::digest(input)))
}

async fn trace_binding<T, E>(
    operation: &str,
    input: &str,
    work: impl Future<Output = std::result::Result<T, E>>,
) -> std::result::Result<T, E> {
    let Some(body_sha256) = binding_fingerprint(operation, input.as_bytes()) else {
        return work.await;
    };
    let started = Instant::now();
    tracing::debug!(target: "cellule::primitive::sdk_binding",
        phase = "callback_entered", %operation, %body_sha256);
    let result = work.await;
    tracing::debug!(target: "cellule::primitive::sdk_binding",
        phase = "callback_finished", %operation, %body_sha256,
        success = result.is_ok(), elapsed_ms = started.elapsed().as_millis() as u64);
    result
}

pub fn deployment(
    config: &Config,
    outbound: bool,
    assets: Option<cellule::sdk::AssetResolver>,
) -> DeploymentGraph {
    let target = config.target;
    let target_class = if config.binding_capacity_forwarded {
        FORWARDED_CAPACITY_CLASS
    } else {
        target.namespace().class()
    };
    let (sql_bindings, kv_bindings) = match target {
        Target::Sql if !config.binding_capacity_forwarded => (
            vec![
                ("DB0".into(), "primitive/d0".into()),
                ("DB1".into(), "primitive/d1".into()),
            ],
            vec![],
        ),
        Target::Kv => (
            vec![],
            vec![
                ("KV0".into(), "primitive/k0".into()),
                ("KV1".into(), "primitive/k1".into()),
            ],
        ),
        Target::Sql | Target::Queue | Target::Events => (vec![], vec![]),
    };
    let mut graph = DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        script_name: SCRIPT.into(),
        version: crate::configuration::VERSION.into(),
        prefix: SCRIPT.into(),
        options: WorkerConfigOptions {
            do_classes: vec![PROBE.into(), target_class.into()],
            sql_bindings,
            kv_bindings,
            queue_bindings: if target == Target::Queue {
                queue::producer_bindings()
            } else {
                vec![]
            },
            ..worker_options(SCRIPT)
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
    });
    if config.binding_capacity {
        let capacity_class = if config.binding_capacity_forwarded {
            target_class
        } else {
            PROBE
        };
        graph
            .primary
            .options
            .bindings
            .push((binding_capacity::BINDING.into(), capacity_class.into()));
    }
    if let Some(occupancy) = config.occupancy.filter(|_| target == Target::Events) {
        let primary = &mut graph.primary;
        // The stream and catalog classes are reserved and fleet-wide; the
        // script exports only the probe, as event applications do.
        primary.options.do_classes = vec![PROBE.into()];
        primary.event_streams = events::deployed(occupancy, config.selection);
        primary.options.stream_bindings = events::stream_bindings(occupancy);
    }
    if target == Target::Queue {
        graph.cohosted = [Namespace::Queue, Namespace::DeadLetter]
            .into_iter()
            .map(queue::deployment)
            .collect();
    }
    if config.case12_peer.is_some() {
        graph.primary.loader_bindings.push(case12::LOADER.into());
        graph.primary.asset_binding = Some(case12::ASSETS.into());
        graph.primary.assets = assets;
    }
    if outbound {
        graph.primary.services.push((
            container_outbound::SERVICE_BINDING.into(),
            container_outbound::SERVICE.into(),
            None,
        ));
        graph.cohosted.push(container_outbound::deployment());
    }
    graph
}

pub(crate) fn digest(label: &str) -> [u8; 32] {
    Sha256::digest(format!("cellule-primitive-coverage/{label}").as_bytes()).into()
}

fn capacity_target_operations(class: RaftClass) -> Result<RaftClass> {
    Ok(class
        .json_cell_rpc(binding_capacity::SEED, digest(binding_capacity::SEED))?
        .cell_rpc(binding_capacity::HOLD, digest(binding_capacity::HOLD))?
        .query(
            binding_capacity::STATE,
            digest(binding_capacity::STATE),
            |query, _| binding_capacity::state(&query.storage()),
        )?)
}

/// The `sdk` path's class: each scripted operation is a JSON cell RPC,
/// so its result is retained in the command receipt.
fn probe(
    target: Target,
    adapter: Option<Arc<NativeContainerAdapter>>,
    binding_capacity: Option<&binding_capacity::Cut>,
    case12: bool,
    effects: Option<&Arc<events::Effects>>,
) -> Result<RaftClass> {
    let mut class = RaftClass::new(PROBE, 1, digest("schema"))?
        .initializer(digest("initializer"), |_, _| Ok(()))?;
    let operations: &[&str] = match target {
        Target::Sql => &sql::OPERATIONS,
        Target::Kv => &kv::OPERATIONS,
        Target::Queue => queue::OPERATIONS,
        Target::Events => &[],
    };
    for &operation in operations {
        class = class.json_cell_rpc(operation, digest(operation))?;
    }
    if let Some(effects) = effects {
        class = events::register(class, effects)?;
    }
    if case12 {
        class = case12::register(class)?;
    }
    if let Some(cut) = binding_capacity {
        class = class.json_cell_rpc(binding_capacity::RELAY, digest(binding_capacity::RELAY))?;
        if !cut.forwarded {
            class = capacity_target_operations(class)?;
        }
    }
    if let Some(adapter) = adapter {
        class = class
            .container_adapter(adapter)?
            .json_cell_rpc(container_port::OPERATION, digest(container_port::OPERATION))?
            .cell_fetch(digest("container-cell-fetch"))?
            .durable_callbacks()?
            .cell_websockets()?
            .query(
                container_port::SOCKET_STATE,
                digest(container_port::SOCKET_STATE),
                |query, _| {
                    Ok(serde_json::to_vec(
                        &query.storage().get_json(container_port::SOCKET_STATE)?,
                    )?)
                },
            )?;
    } else if case12 {
        class = class.durable_callbacks()?;
    }
    Ok(class)
}

/// A probe cell runs the same operations as the stateless handlers.
struct Probe {
    queue_successor: bool,
    callback: Option<Arc<crate::queue_callback::Gate>>,
    target: Target,
    supervised_ports: bool,
    binding_capacity: Option<Arc<binding_capacity::Cut>>,
    case12_peer: Option<Ipv4Addr>,
}

impl Cell for Probe {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let (method, input) = match invocation {
                Invocation::CellQueue(job) if self.target == Target::Events => {
                    let gate = self.callback.as_ref().context("missing queue gate")?;
                    return crate::cell_queue::deliver(&context, job, self.queue_successor, gate)
                        .await
                        .inspect_err(|error| eprintln!("queue delivery failed: {error:#}"));
                }
                Invocation::CellRpc {
                    method,
                    args: RpcData::Json(input),
                } => (method, input),
                event @ (Invocation::WebSocketOpen { .. }
                | Invocation::WebSocketMessage { .. }
                | Invocation::WebSocketClose { .. }) => {
                    return container_port::websocket_event(&context, event);
                }
                _ => anyhow::bail!("probe cells accept JSON cell RPC only"),
            };
            if method == crate::queue_callback::HOLD {
                let gate = self.callback.clone().context("events fixture required")?;
                let value = gate.invoke(&context, &input).await?;
                return Ok(Output::Rpc(RpcData::Json(value.to_string())));
            }
            if let Some(peer) = self
                .case12_peer
                .filter(|_| matches!(method.as_str(), case12::AUXILIARY | case12::CODECS))
            {
                return case12::invoke(&context, &method, &input, peer).await;
            }
            if let Some(cut) = &self.binding_capacity {
                if method == binding_capacity::RELAY
                    || (!cut.forwarded
                        && matches!(
                            method.as_str(),
                            binding_capacity::SEED | binding_capacity::HOLD
                        ))
                {
                    return binding_capacity::invoke(cut, &context, &method, &input).await;
                }
            }
            if method == container_port::OPERATION {
                let result =
                    container_port::execute(&context, &input, self.supervised_ports).await?;
                return Ok(Output::Rpc(RpcData::Json(
                    json!({"ok": result}).to_string(),
                )));
            }
            if self.target == Target::Kv {
                let request: kv::Request = serde_json::from_str(&input)?;
                anyhow::ensure!(
                    method.strip_prefix("kv-") == Some(request.operation())
                        && request.path == "sdk",
                    "probe request names another operation or path"
                );
                let result = trace_binding(&method, &input, kv::execute(&context, request)).await?;
                return Ok(Output::Rpc(RpcData::Json(
                    json!({"ok": result}).to_string(),
                )));
            }
            if self.target == Target::Queue {
                let request: queue::Request = serde_json::from_str(&input)?;
                anyhow::ensure!(
                    method.strip_prefix("queue-") == Some(request.operation.as_str())
                        && request.path == "sdk",
                    "probe request names another Queue operation or path"
                );
                let value = queue::execute(&context, request).await?;
                return Ok(Output::Rpc(RpcData::Json(json!({"ok":value}).to_string())));
            }
            if self.target == Target::Events {
                let value = events::invoke(&context, &method, &input).await?;
                return Ok(Output::Rpc(RpcData::Json(json!({"ok":value}).to_string())));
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
            let result =
                match trace_binding(&method, &input, sql::execute(&context, &request)).await {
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
    axum: Arc<cellule_axum::AxumApplication>,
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

    fn raft_event_definitions(&self) -> &[cellule::sdk::event_stream::Definition] {
        self.native.raft_event_definitions()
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

pub fn application(
    token: Arc<str>,
    target: Target,
    ports: Option<container_port::Fixture>,
    binding_capacity: Option<Arc<binding_capacity::Cut>>,
    case12_peer: Option<Ipv4Addr>,
    effects: Option<Arc<events::Effects>>,
) -> Result<Arc<dyn Application>> {
    let case12 = case12_peer.is_some();
    let bearer = token.clone();
    let handler_effects = effects.clone();
    let adapter = ports.as_ref().map(|ports| ports.adapter.clone());
    let supervision = ports.and_then(|ports| ports.supervision);
    let supervised_ports = supervision.is_some();
    let forwarded = binding_capacity
        .as_ref()
        .filter(|cut| cut.forwarded)
        .cloned();
    let mut native = Registry::new(move |context, invocation| {
        Box::pin(native_request(
            context,
            invocation,
            (bearer.clone(), target, case12, handler_effects.clone()),
        ))
    })
    .raft_primitives()?;
    if let Some(effects) = &effects {
        native = events::declare(native, effects.occupancy())?;
    }
    let queue_successor = effects.as_ref().is_some_and(|e| e.queue_successor);
    let callback = effects.as_ref().map(|effects| effects.callback.clone());
    let native = native.raft_cell(
        probe(
            target,
            adapter,
            binding_capacity.as_deref(),
            case12,
            effects.as_ref(),
        )?,
        move |_, _| {
            Ok(Arc::new(Probe {
                queue_successor,
                callback: callback.clone(),
                target,
                supervised_ports,
                binding_capacity: binding_capacity.clone(),
                case12_peer,
            }))
        },
    )?;
    let native = Arc::new(match forwarded {
        Some(cut) => {
            let class = RaftClass::new(
                FORWARDED_CAPACITY_CLASS,
                1,
                digest("capacity-target-schema"),
            )?
            .initializer(digest("capacity-target-initializer"), |_, _| Ok(()))?;
            native.raft_cell(capacity_target_operations(class)?, move |_, _| {
                Ok(Arc::new(binding_capacity::TargetCell(cut.clone())))
            })?
        }
        None => native,
    });
    if let Some(effects) = &effects {
        effects.observe(native.clone())?;
    }
    let router = axum::Router::new()
        .fallback(axum_request)
        .layer(axum::Extension((token, target, case12, effects)));
    let axum = Arc::new(cellule_axum::AxumApplication::with_application(
        router,
        native.clone(),
    ));
    let application: Arc<dyn Application> = Arc::new(App { native, axum });
    Ok(match supervision {
        Some(supervision) => supervise(application, supervision),
        None => application,
    })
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

/// The stateless handlers' bearer token, target and target fixtures.
type Handler = (Arc<str>, Target, bool, Option<Arc<events::Effects>>);

/// `POST /{native|axum}/{sql|kv|queue|events}/{operation}` exercises the selected binding.
async fn respond(
    context: &Context,
    adapter: &str,
    (_, target, case12, effects): &Handler,
    url: &str,
    body: &[u8],
) -> (u16, Value) {
    let (target, case12) = (*target, *case12);
    let route = path(url);
    let operation = (|| {
        anyhow::ensure!(
            context.identity().is_none(),
            "bindings use the stateless entrypoint"
        );
        anyhow::ensure!(body.len() <= MAX_BODY, "request body too large");
        if case12 && route == format!("/{adapter}/auxiliary") {
            return Ok("auxiliary");
        }
        route
            .strip_prefix(&format!("/{adapter}/{}/", target.namespace().name()))
            .context("unknown route")
    })();
    let operation = match operation {
        Ok(operation) => operation,
        Err(error) => return (400, json!({"error": format!("{error:#}")})),
    };
    if case12 && operation == "auxiliary" {
        return match case12::stateless(context, body).await {
            Ok(value) => (200, value),
            Err(error) => (422, json!({"error": format!("{error:#}")})),
        };
    }
    match (target, effects) {
        (Target::Sql, _) => respond_sql(context, adapter, operation, body).await,
        (Target::Kv, _) => respond_kv(context, adapter, operation, body).await,
        (Target::Queue, _) => respond_queue(context, adapter, operation, body).await,
        (Target::Events, Some(effects)) => {
            events::respond(context, effects, adapter, operation, body).await
        }
        (Target::Events, None) => (500, json!({"error": "events target without its fixture"})),
    }
}

async fn respond_queue(
    context: &Context,
    adapter: &str,
    operation: &str,
    body: &[u8],
) -> (u16, Value) {
    let request = match serde_json::from_slice::<queue::Request>(body) {
        Ok(request) if request.path == adapter && request.operation == operation => request,
        _ => {
            return (
                400,
                json!({"error":"request names another Queue operation or path"}),
            )
        }
    };
    match queue::execute(context, request).await {
        Ok(value) => (200, json!({"ok":value})),
        Err(error) => (503, json!({"unresolved":format!("{error:#}")})),
    }
}

async fn respond_sql(
    context: &Context,
    adapter: &str,
    operation: &str,
    body: &[u8],
) -> (u16, Value) {
    let result = (|| {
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

async fn respond_kv(
    context: &Context,
    adapter: &str,
    operation: &str,
    body: &[u8],
) -> (u16, Value) {
    let request = (|| {
        let request: kv::Request = serde_json::from_slice(body)?;
        anyhow::ensure!(
            request.operation() == operation && request.path == adapter,
            "request names another operation or path"
        );
        Ok::<_, anyhow::Error>(request)
    })();
    match request {
        Err(error) => (400, json!({"error": format!("{error:#}")})),
        Ok(request) => match kv::execute(context, request).await {
            Ok(value) => (200, json!({"ok": value})),
            Err(error) => match kv::refusal(&error) {
                Some(refused) => (422, json!({"refused": refused})),
                None => (503, json!({"unresolved": format!("{error:#}")})),
            },
        },
    }
}

async fn native_request(
    context: Context,
    invocation: Invocation,
    handler: Handler,
) -> Result<Output> {
    let Invocation::Fetch(request) = invocation else {
        anyhow::bail!("HTTP invocation required")
    };
    let (status, body) = if !authorized(&request.headers, &handler.0) {
        (401, json!({"error": "unauthorized"}))
    } else if request.method != "POST" {
        (405, json!({"error": "use POST"}))
    } else {
        let body = context
            .take_body(request.body)?
            .try_concat()
            .await
            .map_err(anyhow::Error::msg)?;
        respond(&context, "native", &handler, &request.url, &body).await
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
    cellule_axum::CellContext(context): cellule_axum::CellContext,
    axum::Extension(handler): axum::Extension<Handler>,
    method: axum::http::Method,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> (axum::http::StatusCode, axum::Json<Value>) {
    let headers: Vec<_> = headers
        .iter()
        .filter_map(|(name, value)| Some((name.to_string(), value.to_str().ok()?.to_owned())))
        .collect();
    let (status, body) = if !authorized(&headers, &handler.0) {
        (401, json!({"error": "unauthorized"}))
    } else if method != axum::http::Method::POST {
        (405, json!({"error": "use POST"}))
    } else {
        respond(&context, "axum", &handler, &uri.to_string(), &body).await
    };
    (
        axum::http::StatusCode::from_u16(status).unwrap_or(axum::http::StatusCode::BAD_GATEWAY),
        axum::Json(body),
    )
}
