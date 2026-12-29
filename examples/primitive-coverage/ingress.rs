// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The application-owned listener for canonical commands and observation.
//!
//! `POST /sdk/{cell}/{operation}` sends one canonical command to a probe cell
//! with the caller's command identity and optional budget: a lost reply is
//! reconciled by sending the same identity again, which replays the original
//! receipt. `POST
//! /enroll/{cell}` creates a probe cell, and `GET /observe` reports this
//! voter's replica of each namespace group. During managed startup,
//! `POST /capacity` returns this voter's capacity attestation for the limits
//! the runner verified. `POST /transfer/{namespace}` requests leadership
//! transfer in the observed term. The caller confirms the election separately.
use crate::binding_capacity;
use crate::configuration::{
    Config, Mode, Namespace, FORWARDED_CAPACITY_CLASS, INITIAL_VOTERS, PROBE, TIMEOUT,
};
use anyhow::Context as _;
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cellule::raft::hosting::{FleetCatalog, LeadershipTransfer, RaftCellsOperator, RuntimeError};
use cellule::raft::verification::cell_groups::{
    dispatch_fault, CellImageCommitment, DispatchFault,
};
use cellule::sdk::consensus::*;
use cellule::sdk::ExecutionDomain;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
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
    standby: bool,
    config: Config,
    domain: Arc<ExecutionDomain>,
    namespaces: &'static [Namespace],
    deployment: Value,
    started_at: Instant,
    queue: Option<Arc<crate::queue::Observations>>,
    binding_capacity: Option<Arc<binding_capacity::Cut>>,
    effects: Option<Arc<crate::events::Effects>>,
    #[cfg(feature = "qualification-sql-reply-loss")]
    event_fault: Option<cellule_primitive_coverage::event_append_reply_loss::Fault>,
    pub movement: tokio::sync::Mutex<crate::queue_movement::Controller>,
    standby_origin: Option<(NodeId, FleetCatalog)>,
}

type Reply = (StatusCode, Json<Value>);

pub(crate) fn bearer_matches(headers: &HeaderMap, token: &str) -> bool {
    let mut values = headers.get_all("authorization").iter();
    match (values.next(), values.next()) {
        (Some(value), None) => {
            bool::from(value.as_bytes().ct_eq(format!("Bearer {token}").as_bytes()))
        }
        _ => false,
    }
}

impl Ingress {
    pub fn new(
        config: &Config,
        domain: &Arc<ExecutionDomain>,
        token: Arc<str>,
        queue: Option<Arc<crate::queue::Observations>>,
        binding_capacity: Option<Arc<binding_capacity::Cut>>,
        effects: Option<Arc<crate::events::Effects>>,
    ) -> anyhow::Result<Arc<Self>> {
        let standby_origin = if config.mode == Mode::Managed
            && !config.is_standby()
            && config.voters.len() > INITIAL_VOTERS
        {
            Some((config.node(INITIAL_VOTERS)?, config.fleet(domain)?))
        } else {
            None
        };
        let mut deployment = json!({
            "mode": match config.mode {
                crate::configuration::Mode::Managed => "managed",
                crate::configuration::Mode::Unmanaged => "unmanaged",
            },
            "image": config.image,
            "minimum": config.minimum,
            "target": config.target.namespace().name(),
        });
        if config.container_port_supervision {
            deployment["container_port_supervision"] = json!(true);
            deployment["container_port_maintenance_held"] = json!(config.holds_port_maintenance());
        }
        Ok(Arc::new(Self {
            cells: Mutex::new(None),
            startup: Mutex::new(None),
            node: config.node(config.slot)?,
            token,
            durability: config.durability()?,
            slot: config.slot,
            standby: config.is_standby(),
            config: config.clone(),
            domain: domain.clone(),
            namespaces: config.target.namespaces(),
            started_at: Instant::now(),
            queue,
            binding_capacity,
            #[cfg(feature = "qualification-sql-reply-loss")]
            event_fault: effects
                .is_some()
                .then(|| cellule_primitive_coverage::event_append_reply_loss::Fault::new(config)),
            effects,
            movement: Default::default(),
            standby_origin,
            deployment,
        }))
    }

    fn probe(&self, name: &str) -> anyhow::Result<CellHistory> {
        // Stateless handlers reach the events probes by name, so commands
        // and enrollment address the same named cells.
        if self.effects.is_some() {
            return crate::events::probe_for(&self.config, name);
        }
        match self.binding_capacity.as_deref().map(|cut| cut.forwarded) {
            Some(false) if name == "p1" => binding_capacity::target(false),
            Some(true) if name == "t0" => binding_capacity::target(true),
            Some(true) if name == "t1" => {
                fixture_cell(Namespace::Sql, FORWARDED_CAPACITY_CLASS, name)
            }
            _ => probe(name),
        }
    }

    fn authorized(&self, headers: &HeaderMap) -> Result<(), Reply> {
        bearer_matches(headers, &self.token)
            .then_some(())
            .ok_or_else(|| failure(StatusCode::UNAUTHORIZED, "unauthorized", false))
    }

    fn service(&self, headers: &HeaderMap) -> Result<RaftCells, Reply> {
        self.authorized(headers)?;
        match self.cells.lock().ok().and_then(|cells| cells.clone()) {
            Some(service) if !RaftCellsOperator::new(&service).is_closed() => Ok(service),
            Some(_) => Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Raft service is closed",
                false,
            )),
            None => Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Raft groups are starting",
                false,
            )),
        }
    }
}

/// Names a dispatch failure by its public condition, or `Closed` for a runtime
/// closed during dispatch. Replies and their checks compare these names; the
/// error's Debug text stays diagnostic. A replica that is not ready reports the
/// `Unavailable` refusal.
fn dispatch_failure(error: &CellDispatchError) -> String {
    if let Some(refusal) = error.refusal() {
        return format!("Refused({refusal:?})");
    }
    let condition = if error.is_uncertain() {
        "Uncertain"
    } else if error.is_deadline_exceeded() {
        "DeadlineExceeded"
    } else if error.is_not_leader() {
        "NotLeader"
    } else if error.is_overloaded() {
        "Overloaded"
    } else if matches!(
        dispatch_fault(error),
        Some(DispatchFault::Runtime(RuntimeError::Closed))
    ) {
        // The lease-expiry probe tells fencing's closed dispatcher from internal
        // faults. No application needs that, so only this driver names it.
        "Closed"
    } else {
        match error {
            CellDispatchError::Invalid(_) => "Invalid",
            CellDispatchError::Registration(_) => "Registration",
            CellDispatchError::Version(_) => "Version",
            _ => "Failed",
        }
    };
    condition.into()
}

pub(crate) fn failure(status: StatusCode, message: &str, ambiguous: bool) -> Reply {
    (
        status,
        Json(json!({"failure": message, "ambiguous": ambiguous})),
    )
}

async fn membership(
    State(ingress): State<Arc<Ingress>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let Some(namespace) = ingress
        .namespaces
        .iter()
        .copied()
        .find(|selected| selected.name() == namespace)
    else {
        return failure(
            StatusCode::BAD_REQUEST,
            "unknown deployment namespace",
            false,
        );
    };
    let observed = async {
        let history = ingress.config.history(namespace)?;
        let proof = RaftCellsOperator::new(&service)
            .group(history)?
            .quorum_membership(TIMEOUT)
            .await?;
        let configuration = proof.configuration();
        Ok::<_, anyhow::Error>(json!({
            "namespace": namespace.name(),
            "group": hex::encode(history.group.bytes()),
            "incarnation": hex::encode(history.incarnation.bytes()),
            "node": hex::encode(proof.replica().node.bytes()),
            "member": proof.replica().member.get(),
            "term": proof.barrier().term.get(),
            "index": proof.barrier().index.get(),
            "revision": proof.membership().revision().get(),
            "voters": configuration.voters,
            "outgoing": configuration.voters_outgoing,
            "learners": configuration.learners,
            "learners_next": configuration.learners_next,
        }))
    }
    .await;
    match observed {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => failure(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("{error:#}"),
            false,
        ),
    }
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok();
    values.next().is_none().then_some(value).flatten()
}

/// The probe cell's logical history. Names are restricted to `p0` and `p1`.
pub fn probe(name: &str) -> anyhow::Result<CellHistory> {
    anyhow::ensure!(matches!(name, "p0" | "p1"), "unknown probe cell");
    fixture_cell(Namespace::Probe, PROBE, name)
}

fn fixture_cell(namespace: Namespace, class: &str, name: &str) -> anyhow::Result<CellHistory> {
    Ok(CellHistory {
        cluster: crate::configuration::cluster()?,
        namespace: namespace.id()?,
        cell: CellId::new(format!("{class}:{name}"))?,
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
        let cell = service.cell(ingress.probe(&name)?)?;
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
    let trace = crate::application::binding_fingerprint(&operation, &body).map(|body_sha256| {
        let command = format!(
            "{}:{}",
            hex::encode(options.id.client.bytes()),
            options.id.sequence()
        );
        tracing::debug!(target: "cellule::primitive::sdk_binding",
            phase = "dispatch", slot = ingress.slot, %operation, %command, %body_sha256,
            timeout_ms = options.timeout.as_millis() as u64);
        (command, body_sha256, Instant::now())
    });
    let result = cell.command(&contract, body.to_vec(), options).await;
    if let Some((command, body_sha256, started)) = trace {
        let failure = result.as_ref().err();
        tracing::debug!(target: "cellule::primitive::sdk_binding",
            phase = "dispatch_finished", slot = ingress.slot, %operation, %command, %body_sha256,
            success = result.is_ok(), cause = ?failure.map(|error| &error.cause),
            ambiguous = failure.is_some_and(|error| error.ambiguous),
            elapsed_ms = started.elapsed().as_millis() as u64);
    }
    match result {
        Ok(receipt) => match serde_json::from_slice::<Value>(&receipt.result) {
            Ok(result) => {
                // The probe records a typed refusal so the same command can
                // replay it. A receipt for the refusal is not a successful
                // business operation and must pass through the reply-loss relay.
                let status = if result.get("refused").is_some() {
                    StatusCode::UNPROCESSABLE_ENTITY
                } else {
                    StatusCode::OK
                };
                (
                    status,
                    Json(json!({
                        "result": result,
                        "durability": durability(receipt.durability),
                        "sequence": receipt.version.sequence.get(),
                    })),
                )
            }
            Err(error) => failure(StatusCode::BAD_GATEWAY, &error.to_string(), false),
        },
        Err(error) => match error.cause.refusal() {
            Some(CommandFailure::Overloaded) if !error.ambiguous => {
                failure(StatusCode::SERVICE_UNAVAILABLE, "Overloaded", false)
            }
            Some(CommandFailure::Interrupted {
                command,
                checkpoints,
            }) if !error.ambiguous => (
                StatusCode::CONFLICT,
                Json(json!({
                    "failure": "Interrupted",
                    "ambiguous": false,
                    "command": format!("{}:{}", hex::encode(command.client.bytes()), command.sequence()),
                    "checkpoints": checkpoints,
                })),
            ),
            _ => failure(
                if error.ambiguous {
                    StatusCode::GATEWAY_TIMEOUT
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                },
                &dispatch_failure(&error.cause),
                error.ambiguous,
            ),
        },
    }
}

async fn container_socket_state(
    State(ingress): State<Arc<Ingress>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply {
    probe_query(ingress, name, headers, crate::container_port::SOCKET_STATE).await
}

async fn effects_state(
    State(ingress): State<Arc<Ingress>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply {
    probe_query(ingress, name, headers, crate::events::STATE).await
}

/// `POST /event-append-fault`: arm this owner's half of one cut of the
/// probe's append to `E0`. The driver arms the source and stream leaders.
#[cfg(feature = "qualification-sql-reply-loss")]
async fn arm_event_append_fault(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Json(selection): Json<cellule_primitive_coverage::event_append_reply_loss::Selection>,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let Some(fault) = &ingress.event_fault else {
        return failure(StatusCode::NOT_FOUND, "events target required", false);
    };
    let armed = async {
        let source = crate::events::probe("p0")?;
        let armed = fault
            .arm(&service, &source, crate::events::stream_cell()?, selection)
            .await?;
        Ok::<_, anyhow::Error>(serde_json::to_value(armed)?)
    };
    match armed.await {
        Ok(armed) => (StatusCode::OK, Json(armed)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), false),
    }
}

/// `GET /event-append-fault`: this voter's witness of the armed cut.
#[cfg(feature = "qualification-sql-reply-loss")]
async fn event_append_fault(State(ingress): State<Arc<Ingress>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    let Some(fault) = &ingress.event_fault else {
        return failure(StatusCode::NOT_FOUND, "events target required", false);
    };
    match fault
        .evidence()
        .and_then(|evidence| Ok(serde_json::to_value(evidence)?))
    {
        Ok(evidence) => (StatusCode::OK, Json(evidence)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), false),
    }
}

async fn static_repair(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Path((name, action)): Path<(String, String)>,
    Json(request): Json<crate::static_repair::Request>,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let config = &ingress.config;
    let Some(namespace) = ingress.namespaces.iter().find(|n| n.name() == name) else {
        return failure(StatusCode::NOT_FOUND, "unknown namespace", false);
    };
    match crate::static_repair::run(config, &service, *namespace, &action, request).await {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), true),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ParkRequest {
    operation: String,
    term: u64,
    applied: u64,
    membership_revision: u64,
}

async fn queue_stable(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Path(action): Path<String>,
    Json(body): Json<Value>,
) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    let Some(service) = ingress.startup.lock().ok().and_then(|cells| cells.clone()) else {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "not started", false);
    };
    let controller = ingress.movement.lock().await;
    let result = Box::pin(cellule_primitive_coverage::managed_disaster::execute(
        &ingress.config,
        &ingress.domain,
        &service,
        &controller.declarations,
        &action,
        body,
    ))
    .await;
    match result {
        Ok(reply) => (StatusCode::OK, Json(reply)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), true),
    }
}

async fn queue_disaster(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Json(value): Json<Value>,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let config = &ingress.config;
    let domain = &ingress.domain;
    let result = async {
        anyhow::ensure!(config.queue_disaster.is_some());
        let fresh = ingress.probe("p0")?;
        let cell = service.cell(fresh.clone())?;
        let contract = cell.contract(crate::cell_queue::STATE)?;
        let observation = cell
            .query(
                ProposalId::new([201; 16])?,
                &contract,
                vec![],
                QueryOptions {
                    consistency: QueryConsistency::Linearizable,
                    ..Default::default()
                },
            )
            .await?;
        let history = config.history(Namespace::Probe)?;
        anyhow::ensure!(
            observation.witness.group == history && observation.version.history == fresh
        );
        let sequence = observation.version.sequence.get();
        if !config.restored() {
            if config.mode == Mode::Unmanaged {
                let plans = Box::pin(cellule_primitive_coverage::queue_disaster::plan(
                    config, domain, &service,
                ))
                .await?;
                let path = config
                    .token
                    .parent()
                    .context("missing private path")?
                    .join("loss.json");
                let bytes = serde_json::to_vec(&plans)?;
                domain
                    .blocking(move || std::fs::write(path, bytes))?
                    .await??;
            }
            return Ok::<_, anyhow::Error>(
                json!({"token": observation.version_token.as_str(), "sequence": sequence}),
            );
        }
        let proof = RaftCellsOperator::new(&service)
            .group(history)?
            .quorum_membership(TIMEOUT)
            .await?;
        let schema = proof.root().route().schema_digest;
        let token =
            CellVersionToken::from_encoded(value["token"].as_str().context("no old token")?)?;
        let old = crate::events::probe("p0")?;
        let now = domain
            .run(async { cellule::asyncrt::wall_ms().max(0) as u64 })
            .await?;
        let keys = config.versions()?;
        anyhow::ensure!(
            keys.verify_cell(&token, &old, schema, now)?.witness.group
                == Namespace::Probe.group()?
        );
        anyhow::ensure!(
            keys.verify_cell(&token, &fresh, schema, now) == Err(VersionError::WrongHistory)
        );
        anyhow::ensure!(cell
            .query(
                ProposalId::new([202; 16])?,
                &contract,
                vec![],
                QueryOptions {
                    consistency: QueryConsistency::AtLeast(token),
                    ..Default::default()
                }
            )
            .await
            .is_err());
        Ok(
            json!({"rejected": true, "incarnation": hex::encode(fresh.incarnation.bytes()),
                  "node": hex::encode(proof.replica().node.bytes()), "sequence": sequence}),
        )
    }
    .await;
    match result {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), false),
    }
}

async fn queue_transition(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Path(action): Path<String>,
    Json(body): Json<Value>,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let mut controller = ingress.movement.lock().await;
    match Box::pin(controller.execute(&ingress.config, &ingress.domain, &service, &action, body))
        .await
    {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), true),
    }
}

async fn queue_park(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Json(request): Json<ParkRequest>,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let result = async {
        anyhow::ensure!(ingress.config.mode == Mode::Unmanaged);
        let group = RaftCellsOperator::new(&service).group(Namespace::Probe.group()?)?;
        let position = group
            .park_unmanaged(
                ProposalId::new(crate::configuration::id(&request.operation)?)?,
                LogPosition {
                    term: Term::new(request.term),
                    index: LogIndex::new(request.applied),
                },
                LogIndex::new(request.membership_revision),
                TIMEOUT,
            )
            .await?;
        Ok::<_, anyhow::Error>(
            json!({"generation":position.index.get(), "term":position.term.get()}),
        )
    }
    .await;
    match result {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), true),
    }
}

async fn queue_archive(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Path(action): Path<String>,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let config = &ingress.config;
    let result = async {
        anyhow::ensure!(config.queue_archive);
        if action == "restore" {
            return cellule_primitive_coverage::restore_queue(
                &ingress.domain,
                config,
                &service,
                &ingress.probe("p0")?.cell,
            )
            .await;
        }
        anyhow::ensure!(action == "status");
        let group = RaftCellsOperator::new(&service).group(Namespace::Probe.group()?)?;
        let applied = group.observe(TIMEOUT).await?.status.applied.index.get();
        let published = group
            .archive_status()?
            .and_then(|s| s.published)
            .map(|m| m.position().index.get());
        let usage = RaftCellsOperator::new(&service)
            .resource_usage()
            .host
            .controller
            .archive_settlement;
        anyhow::ensure!(usage.bytes <= usage.max_bytes && usage.items <= usage.max_items);
        let directory = config
            .token
            .parent()
            .context("voter directory")?
            .join("node/raft/log");
        let files = ingress
            .domain
            .blocking(move || -> anyhow::Result<Vec<String>> {
                let mut files = Vec::new();
                for entry in std::fs::read_dir(directory)? {
                    let item = entry?;
                    let name = item.file_name().to_string_lossy().into_owned();
                    if name.ends_with(".raftlog") || name.ends_with(".rewrite") {
                        files.push(name);
                    }
                }
                anyhow::ensure!(!files.is_empty());
                Ok(files)
            })?
            .await??;
        Ok(
            json!({"files":files,"applied":applied,"published":published,"settlement":{
                "max_bytes":usage.max_bytes,"max_items":usage.max_items,
                "bytes":usage.bytes,"items":usage.items
            }}),
        )
    }
    .await;
    match result {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), false),
    }
}

async fn queue_deployment(State(ingress): State<Arc<Ingress>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    let Some(effects) = &ingress.effects else {
        return failure(StatusCode::NOT_FOUND, "events target required", false);
    };
    match crate::cell_queue::deployment(&ingress.config, &ingress.domain, effects).await {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(error) => failure(StatusCode::CONFLICT, &format!("{error:#}"), false),
    }
}

async fn queue_callback(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Path(action): Path<String>,
) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    let Some(effects) = &ingress.effects else {
        return failure(StatusCode::NOT_FOUND, "events target required", false);
    };
    match effects.callback.control(&action) {
        Ok(stage) => (StatusCode::OK, Json(stage)),
        Err(error) => failure(StatusCode::CONFLICT, &error.to_string(), false),
    }
}

async fn observe_effects(State(ingress): State<Arc<Ingress>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    match ingress
        .effects
        .as_ref()
        .map(|effects| effects.observation())
    {
        Some(Ok(observed)) => (StatusCode::OK, Json(observed)),
        Some(Err(error)) => failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string(), false),
        None => failure(StatusCode::NOT_FOUND, "events target required", false),
    }
}

async fn cell_queue_state(
    State(ingress): State<Arc<Ingress>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply {
    probe_query(ingress, name, headers, crate::cell_queue::STATE).await
}

async fn log_state(
    State(ingress): State<Arc<Ingress>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply {
    probe_query(ingress, name, headers, crate::event_log::STATE).await
}

async fn facet_state(
    State(ingress): State<Arc<Ingress>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply {
    probe_query(ingress, name, headers, crate::case12::FACET_STATE).await
}

async fn probe_query(
    ingress: Arc<Ingress>,
    name: String,
    headers: HeaderMap,
    operation: &str,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let prepared = (|| -> anyhow::Result<_> {
        let cell = service.cell(ingress.probe(&name)?)?;
        let contract = cell.contract(operation)?;
        let id = header(&headers, "x-query-id").context("x-query-id")?;
        let invocation = ProposalId::new(crate::configuration::id(id)?)?;
        Ok((cell, contract, invocation))
    })();
    let (cell, contract, invocation) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => return failure(StatusCode::BAD_REQUEST, &format!("{error:#}"), false),
    };
    // A queue settlement read can overlap durable delivery on the new
    // voters. Keep it inside the driver's 45s HTTP deadline, including
    // when a single query spans a leadership change.
    let timeout = if operation == crate::cell_queue::STATE {
        Duration::from_secs(20)
    } else {
        TIMEOUT
    };
    match cell
        .query(
            invocation,
            &contract,
            Vec::new(),
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                timeout,
                ..Default::default()
            },
        )
        .await
    {
        Ok(response) => match serde_json::from_slice(&response.result) {
            Ok(value) => (StatusCode::OK, Json(value)),
            Err(error) => failure(StatusCode::BAD_GATEWAY, &error.to_string(), false),
        },
        Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string(), false),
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
            service.cell(ingress.probe(&name)?)?,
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
            &dispatch_failure(&error.cause),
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
    for &namespace in ingress.namespaces {
        match observe_group(&ingress, &service, namespace).await {
            Ok(group) => groups.push(group),
            Err(error)
                if ingress.standby
                    && matches!(
                        error.downcast_ref::<RuntimeError>(),
                        Some(RuntimeError::NotFound)
                    ) => {}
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
            "standby": ingress.standby,
            "deployment": ingress.deployment,
            "node": hex::encode(RaftCellsOperator::new(&service).identity().node.bytes()),
            "process": hex::encode(RaftCellsOperator::new(&service).identity().process.bytes()),
            "groups": groups,
        })),
    )
}

async fn observe_group(
    ingress: &Ingress,
    service: &RaftCells,
    namespace: Namespace,
) -> anyhow::Result<Value> {
    let history = ingress.config.history(namespace)?;
    let observed = RaftCellsOperator::new(service)
        .group(history)?
        .observe(TIMEOUT)
        .await?;
    Ok(json!({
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

async fn observe_namespace(
    State(ingress): State<Arc<Ingress>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let Some(namespace) = ingress
        .namespaces
        .iter()
        .copied()
        .find(|selected| selected.name() == namespace)
    else {
        return failure(
            StatusCode::BAD_REQUEST,
            "unknown deployment namespace",
            false,
        );
    };
    match observe_group(&ingress, &service, namespace).await {
        Ok(group) => (StatusCode::OK, Json(group)),
        Err(error) => failure(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("{error:#}"),
            false,
        ),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer {
    member: u64,
    term: u64,
    revision: Option<u64>,
}

async fn transfer(
    State(ingress): State<Arc<Ingress>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
    Json(request): Json<Transfer>,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let prepared = (|| -> anyhow::Result<_> {
        let selected = ingress
            .namespaces
            .iter()
            .copied()
            .find(|selected| selected.name() == namespace)
            .ok_or_else(|| anyhow::anyhow!("unknown deployment namespace"))?;
        anyhow::ensure!(request.term != 0, "term must be nonzero");
        Ok((
            RaftCellsOperator::new(&service).group(selected.group()?)?,
            MemberId::new(request.member)?,
        ))
    })();
    let (group, target) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => return failure(StatusCode::BAD_REQUEST, &format!("{error:#}"), false),
    };
    let deadline = cellule::asyncrt::instant() + TIMEOUT;
    let progress = match group.replication_status(TIMEOUT).await {
        Ok(progress) => progress,
        Err(error) => {
            return failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string(), false);
        }
    };
    if progress.term.get() != request.term
        || request
            .revision
            .is_some_and(|revision| revision != progress.membership_revision.get())
    {
        return failure(StatusCode::CONFLICT, "leadership term changed", false);
    }
    match group
        .transfer_leadership(
            LeadershipTransfer {
                target,
                expected_term: progress.term,
                expected_revision: progress.membership_revision,
            },
            deadline.saturating_duration_since(cellule::asyncrt::instant()),
        )
        .await
    {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(json!({"term": request.term, "member": request.member})),
        ),
        Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string(), true),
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

async fn observe_clock(State(ingress): State<Arc<Ingress>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    let Ok(wall) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "invalid realtime clock",
            false,
        );
    };
    (
        StatusCode::OK,
        Json(json!({
            "slot": ingress.slot,
            "node": hex::encode(ingress.node.bytes()),
            "wall_ms": wall.as_millis(),
            "monotonic_ms": ingress.started_at.elapsed().as_millis(),
        })),
    )
}

async fn observe_kv_expiry(State(ingress): State<Arc<Ingress>>, headers: HeaderMap) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let observed = async {
        let scope = cellule::engine_api::kv_cell_scope("primitive/k0", 0);
        let keys = [
            "case30/clock/sdk",
            "case30/clock/native",
            "case30/clock/axum",
        ];
        let witness = cellule::raft::verification::cell_groups::kv_expiry_witness(
            &service,
            Namespace::Kv.group()?,
            &scope,
            keys.map(str::to_owned),
            TIMEOUT,
        )
        .await?;
        anyhow::Ok(serde_json::to_value(witness)?)
    }
    .await;
    match observed {
        Ok(witness) => (StatusCode::OK, Json(witness)),
        Err(error) => failure(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("{error:#}"),
            false,
        ),
    }
}

async fn observe_queue(State(ingress): State<Arc<Ingress>>, headers: HeaderMap) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    let Some(observed) = &ingress.queue else {
        return failure(StatusCode::NOT_FOUND, "Queue target required", false);
    };
    match observed.snapshot() {
        Ok(batches) => (StatusCode::OK, Json(batches)),
        Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string(), false),
    }
}

async fn queue_observation_action(
    State(ingress): State<Arc<Ingress>>,
    headers: HeaderMap,
    Path(action): Path<String>,
) -> Reply {
    if let Err(reply) = ingress.authorized(&headers) {
        return reply;
    }
    let Some(observed) = &ingress.queue else {
        return failure(StatusCode::NOT_FOUND, "Queue target required", false);
    };
    match observed.action(&action) {
        Ok(result) => (StatusCode::OK, Json(result)),
        Err(error) => failure(StatusCode::BAD_REQUEST, &error.to_string(), false),
    }
}

async fn grant_standby_origin(State(ingress): State<Arc<Ingress>>, headers: HeaderMap) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let Some((standby, catalog)) = &ingress.standby_origin else {
        return failure(
            StatusCode::NOT_FOUND,
            "No configured managed standby",
            false,
        );
    };
    let result = async {
        let revision = catalog.read(TIMEOUT).await?.revision();
        crate::managed::grant_origins(&service, *standby, revision, ingress.namespaces).await
    }
    .await;
    match result {
        Ok(()) => (StatusCode::OK, Json(json!({"granted": true}))),
        Err(error) => failure(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("{error:#}"),
            false,
        ),
    }
}

#[derive(serde::Deserialize)]
struct CapacityObservation {
    challenge: Option<String>,
}

async fn capacity_observation(
    State(ingress): State<Arc<Ingress>>,
    Path(operation): Path<String>,
    Query(observation): Query<CapacityObservation>,
    headers: HeaderMap,
) -> Reply {
    let service = match ingress.service(&headers) {
        Ok(service) => service,
        Err(reply) => return reply,
    };
    let Some(cut) = &ingress.binding_capacity else {
        return failure(StatusCode::NOT_FOUND, "capacity fixture disabled", false);
    };
    let observed = async {
        if matches!(operation.as_str(), "cut" | "source-cut") {
            let mut sample = json!({
                "checkpoint": cut.observation()?,
                "node": hex::encode(RaftCellsOperator::new(&service).identity().node.bytes()),
                "process": hex::encode(RaftCellsOperator::new(&service).identity().process.bytes()),
            });
            if operation == "source-cut" {
                let performance = RaftCellsOperator::new(&service).performance();
                anyhow::ensure!(
                    performance.available && !performance.saturated,
                    "capacity fixture performance sample unavailable"
                );
                let binding_history_hints = performance
                    .counters
                    .iter()
                    .find(|counter| counter.name == "cell_binding_applied_history_hints")
                    .context("capacity fixture binding history hints")?
                    .value;
                sample["performance_source"] = json!(performance.source);
                sample["binding_history_hints"] = json!(binding_history_hints);
            }
            return Ok(sample);
        }
        let target = service.cell(binding_capacity::target(cut.forwarded)?)?;
        match operation.as_str() {
            "local-state" | "state" => {
                let mut options = QueryOptions::default();
                if operation == "local-state" {
                    // The requested follower independently exposes its applied
                    // image. Cut authority comes from the owner's synced latch.
                    options.routing = QueryRouting::Local;
                    options.consistency = QueryConsistency::Stale;
                }
                let read = target
                    .query(
                        ProposalId::new([136; 16])?,
                        &target.contract(binding_capacity::STATE)?,
                        vec![],
                        options,
                    )
                    .await?;
                Ok(json!({
                    "state": serde_json::from_slice::<Value>(&read.result)?,
                    "sequence": read.version.sequence.get(),
                    "materialized": matches!(read.version.image.commitment, CellImageCommitment::Materialized(_)),
                    "term": read.witness.position.term.get(),
                    "node": hex::encode(read.served_by_node.node.bytes()),
                    "process": hex::encode(read.served_by_node.process.bytes()),
                }))
            }
            "receipt" => {
                let challenge = observation.challenge.as_deref().context("original parent challenge")?;
                let request = binding_capacity::receipt(&target, ingress.durability, challenge)?;
                let expected = request.id;
                let error = target
                    .receipt(request, TIMEOUT)
                    .await
                    .err()
                    .context("original child returned a successful receipt")?;
                match error.refusal() {
                    Some(CommandFailure::Interrupted { command, checkpoints }) if *command == expected => {
                        Ok(json!({
                            "command": format!("{}:{}", hex::encode(command.client.bytes()), command.sequence()),
                            "checkpoints": checkpoints,
                        }))
                    }
                    _ => Err(anyhow::Error::from(error)),
                }
            }
            _ => anyhow::bail!("unknown capacity observation"),
        }
    }
    .await;
    match observed {
        Ok(body) => (StatusCode::OK, Json(body)),
        Err(error) => failure(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("{error:#}"),
            false,
        ),
    }
}

pub fn router(ingress: Arc<Ingress>) -> Router {
    let mut router = Router::new();
    if ingress.namespaces.contains(&Namespace::Kv) {
        router = router.route("/observe-kv-expiry", get(observe_kv_expiry));
    }
    if ingress.binding_capacity.is_some() {
        router = router.route(
            "/fixture/binding-capacity/{operation}",
            get(capacity_observation),
        );
    }
    if ingress.effects.is_some() {
        router = router
            .route("/sdk/{cell}/effects-state", get(effects_state))
            .route("/sdk/{cell}/log-state", get(log_state))
            .route("/sdk/{cell}/cell-queue-state", get(cell_queue_state))
            .route(
                "/fixture/static-repair/{namespace}/{action}",
                post(static_repair),
            )
            .route("/queue-stable/{action}", post(queue_stable))
            .route("/queue-disaster", post(queue_disaster))
            .route("/queue-park", post(queue_park))
            .route("/queue-transition/{action}", post(queue_transition))
            .route("/queue-archive/{action}", post(queue_archive))
            .route("/queue-deployment", get(queue_deployment))
            .route("/queue-callback/{action}", post(queue_callback))
            .route("/observe-effects", get(observe_effects));
    }
    #[cfg(feature = "qualification-sql-reply-loss")]
    if ingress.event_fault.is_some() {
        router = router.route(
            "/event-append-fault",
            get(event_append_fault).post(arm_event_append_fault),
        );
    }
    router
        .route("/sdk/{cell}/{operation}", post(command))
        .route("/sdk/{cell}/case12-facet-state", get(facet_state))
        .route(
            "/sdk/{cell}/container-port-socket-state",
            get(container_socket_state),
        )
        .route("/enroll/{cell}", post(enroll))
        .route("/observe", get(observe))
        .route("/observe-clock", get(observe_clock))
        .route("/observe-queue", get(observe_queue))
        .route("/observe-queue/{action}", post(queue_observation_action))
        .route("/observe/{namespace}", get(observe_namespace))
        .route("/membership/{namespace}", get(membership))
        .route("/transfer/{namespace}", post(transfer))
        .route("/fixture/standby-origin", post(grant_standby_origin))
        .route("/capacity", post(capacity))
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024))
        .with_state(ingress)
}
