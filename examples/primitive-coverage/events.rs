// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! EventStream sources and signed Raft effects on the named probe cells.
//!
//! Every probe is a source for the declared stream resources. One resource
//! per probe cell lives in its own tenant application, so startup activation
//! creates exactly one stream and one catalog cell per resource. Probe `p0`
//! also owns a Raft effect lane whose receiver inbox is its own: the effect
//! payload, its business marker and the outbox row commit in one command.
//! The `sdk` path sends canonical commands; the native and Axum handlers reach
//! the same named probes through the exported class, and send the effect
//! command through this voter's `RaftCells` handle with the caller's identity.
use crate::application::digest;
use crate::configuration::{Config, Namespace, PROBE, SCRIPT};
use anyhow::{ensure, Context as _, Result};
use cellar::engine_api::RpcData;
use cellar::sdk::{consensus::*, event_stream as events, Context, OutboxOptions, OutboxRevision};
use cellar_native::cell_id::Namespace as CellNamespace;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

/// The probe's storage operations, each a JSON cell RPC.
pub const OPERATIONS: &[&str] = &[
    "events-emit",
    "events-outbox",
    "events-retry",
    "events-retry-lane",
    "events-accept",
    "events-prune",
    "events-seal",
];
pub const EMIT: &str = "effects-emit";
pub const RECEIVE: &str = "effects-receive";
pub const STATE: &str = "effects-state";
const LANE: &str = "effects";
const STREAM: &str = "E0";
const SENT: &str = "effects/sent";
const RECEIVED: &str = "effects/received";
/// Development-only deployment keys shared by every voter of the fixture.
pub const SENDER_SEED: [u8; 32] = [61; 32];
pub const RECEIVER_SEED: [u8; 32] = [62; 32];

#[derive(Serialize, Deserialize)]
struct Note {
    key: String,
}

impl events::Event for Note {
    const FAMILY: &'static str = "primitive-notes";
    const VERSION: u32 = 1;

    fn key(&self) -> &str {
        &self.key
    }
}

fn binding(index: usize) -> events::Binding {
    events::Binding {
        environment: format!("E{index}"),
        resource: events::Resource {
            tenant: "primitive".into(),
            application: format!("notes-{index}"),
            id: format!("{:032x}", index + 1),
            name: "notes".into(),
            family: <Note as events::Event>::FAMILY.into(),
        },
        principal: SCRIPT.into(),
        grant: "owner".into(),
        publish: true,
        read: true,
        subscriptions: vec!["consumer".into()],
        administer: true,
    }
}

/// One initial definition per probe cell, in the registry's sorted order.
pub fn definitions(occupancy: usize) -> Vec<events::Definition> {
    (0..occupancy)
        .map(|index| events::Definition {
            resource: binding(index).resource,
            revision: 1,
            retention: events::Retention::Bounded,
            max_bytes: 64 << 10,
            max_records: 100,
            max_age_ms: 3_600_000,
            grants: vec![events::Grant::from_binding(&binding(index))],
            subscriptions: vec![events::SubscriptionDefinition {
                name: "consumer".into(),
                start: events::Start::Earliest,
                required: false,
            }],
        })
        .collect()
}

/// Name-resolved bindings, as an application declares them.
pub fn stream_bindings(occupancy: usize) -> Vec<events::BindingConfig> {
    (0..occupancy)
        .map(|index| {
            let mut named: events::BindingConfig = binding(index).into();
            named.resource.id = None;
            named
        })
        .collect()
}

/// The named probe that stateless handlers and command ingress both address.
pub fn probe(name: &str) -> Result<CellHistory> {
    ensure!(matches!(name, "p0" | "p1"), "unknown probe cell");
    let scope = CellNamespace::new(PROBE, format!("cells:v1:{}:{SCRIPT}:{PROBE}", SCRIPT.len()));
    Ok(CellHistory {
        cluster: crate::configuration::cluster()?,
        namespace: Namespace::Probe.id()?,
        cell: CellId::new(scope.id_from_name(name).scope())?,
        incarnation: IncarnationId::new([9; 16])?,
    })
}

fn durability_name(durability: Durability) -> &'static str {
    match durability {
        Durability::Quorum => "quorum",
        Durability::S3 => "s3",
    }
}

fn command_text(id: CommandId) -> String {
    format!("{}:{}", hex::encode(id.client.bytes()), id.sequence())
}

fn label(bytes: &[u8]) -> Result<&str> {
    let text = std::str::from_utf8(bytes)?;
    ensure!(
        (1..=64).contains(&text.len())
            && text.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "invalid fixture label"
    );
    Ok(text)
}

/// The effect lane's routing and each delivery this voter attempted. Endpoints
/// install at bind; until then a delivery is refused as unavailable and the
/// outbox retries the same signed request.
pub struct Effects {
    durability: Durability,
    occupancy: usize,
    cells: RwLock<Option<RaftCells>>,
    sink: RwLock<Option<Arc<RaftNativeEffectSink>>>,
    configured: Mutex<Option<Value>>,
    deliveries: Arc<Mutex<Vec<Value>>>,
}

impl Effects {
    pub fn new(config: &Config) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            durability: config.durability()?,
            occupancy: config.occupancy.context("events occupancy")?,
            cells: RwLock::new(None),
            sink: RwLock::new(None),
            configured: Mutex::new(None),
            deliveries: Arc::default(),
        }))
    }

    pub fn occupancy(&self) -> usize {
        self.occupancy
    }

    /// Route the lane to this voter's handle for the receiving probe.
    pub fn install(&self, cells: &RaftCells) -> Result<()> {
        let sink = RaftNativeEffectSink::new(
            vec![cells.cell(probe("p0")?)?],
            Duration::from_secs(5),
            60_000,
        )?;
        *self
            .sink
            .write()
            .map_err(|_| anyhow::anyhow!("effect sink poisoned"))? = Some(sink);
        *self
            .cells
            .write()
            .map_err(|_| anyhow::anyhow!("effect cells poisoned"))? = Some(cells.clone());
        Ok(())
    }

    /// The configured target and keys, and every delivery attempt, in order.
    pub fn observation(&self) -> Result<Value> {
        let configured = self
            .configured
            .lock()
            .map_err(|_| anyhow::anyhow!("effect configuration poisoned"))?
            .clone();
        let deliveries = self
            .deliveries
            .lock()
            .map_err(|_| anyhow::anyhow!("effect deliveries poisoned"))?
            .clone();
        Ok(json!({"configured": configured, "deliveries": deliveries}))
    }

    /// Send the effect command with the caller's identity. A replay of the same
    /// identity returns the original receipt; it never emits a second row.
    async fn command(&self, request: &Request) -> Result<Value> {
        let key = request.key.as_deref().context("effect payload")?;
        let (client, sequence) = request
            .command
            .as_deref()
            .and_then(|id| id.split_once(':'))
            .context("command ID is CLIENT_HEX:SEQUENCE")?;
        let mut bytes = [0; 16];
        hex::decode_to_slice(client, &mut bytes)?;
        let mut options = CommandOptions::new(
            CommandId::new(ClientId::new(bytes)?, sequence.parse()?)?,
            request.retry_until_ms.context("retry deadline")?,
        );
        options.durability = self.durability;
        options.timeout = Duration::from_secs(30);
        let cell = self
            .cells
            .read()
            .map_err(|_| anyhow::anyhow!("effect cells poisoned"))?
            .as_ref()
            .context("Raft cells are starting")?
            .cell(probe("p0")?)?;
        let receipt = cell
            .command(&cell.contract(EMIT)?, key.as_bytes().to_vec(), options)
            .await
            .map_err(|error| anyhow::anyhow!("{:?}", error.cause))?;
        Ok(json!({
            "result": serde_json::from_slice::<Value>(&receipt.result)?,
            "durability": durability_name(receipt.durability),
            "sequence": receipt.version.sequence.get(),
        }))
    }
}

impl RaftEffectSink for Effects {
    fn deliver(
        &self,
        request: RaftDeliveryRequest,
    ) -> BoxFuture<'static, Result<Vec<u8>, CommandFailure>> {
        let sink = self.sink.read().ok().and_then(|sink| sink.clone());
        let deliveries = self.deliveries.clone();
        Box::pin(async move {
            let Some(sink) = sink else {
                return Err(CommandFailure::Unavailable);
            };
            let target = request.target();
            let mut observed = json!({
                "command": command_text(request.command_id()),
                "encoded_sha256": hex::encode(Sha256::digest(request.encoded())),
                "scope": target.scope().cell.as_str(),
                "definition": hex::encode(target.definition_digest()),
                "operation": target.contract().operation,
                "durability": durability_name(target.durability()),
            });
            let result = sink.deliver(request.clone()).await;
            observed["outcome"] = match &result {
                Ok(receipt) => json!({"verified": request.verify_receipt(receipt).is_ok()}),
                Err(failure) => json!({"failure": format!("{failure:?}")}),
            };
            if let Ok(mut deliveries) = deliveries.lock() {
                if deliveries.len() < 256 {
                    deliveries.push(observed);
                }
            }
            result
        })
    }
}

/// Add the storage operations and the self-addressed effect lane to the probe.
pub fn register(mut class: RaftClass, effects: &Arc<Effects>) -> Result<RaftClass> {
    for &operation in OPERATIONS {
        class = class.json_cell_rpc(operation, digest(operation))?;
    }
    let sender = Arc::new(RaftEffectSigningKey::new(SENDER_SEED)?);
    let receiver = Arc::new(RaftEffectSigningKey::new(RECEIVER_SEED)?);
    // A source grant names its sender by public key bytes alone.
    let source = RaftEffectVerificationKey::new(sender.verification_key().public_bytes())?;
    let origin = probe("p0")?;
    let grant = RaftEffectSourceGrant::new(
        origin.cluster,
        origin.namespace,
        PROBE,
        LANE,
        digest(LANE),
        source,
    )?;
    let inbox = RaftInbox::new(vec![grant], receiver.clone(), effects.durability, 4)?;
    let class = class.inbox(RECEIVE, digest(RECEIVE), inbox, receive)?;
    let target = RaftEffectTarget::new(
        origin,
        class.definition_digest(),
        class.contract(RECEIVE).context("inbox contract")?,
        receiver.verification_key(),
        effects.durability,
    )?;
    *effects
        .configured
        .lock()
        .map_err(|_| anyhow::anyhow!("effect configuration poisoned"))? = Some(json!({
        "scope": target.scope().cell.as_str(),
        "definition": hex::encode(target.definition_digest()),
        "operation": target.contract().operation,
        "durability": durability_name(target.durability()),
        "receipt_key": hex::encode(receiver.verification_key().public_bytes()),
        "sender_key": hex::encode(source.public_bytes()),
        // The source grant names the same cluster and namespace.
        "source": {
            "cluster": hex::encode(target.scope().cluster.bytes()),
            "namespace": hex::encode(target.scope().namespace.bytes()),
        },
    }));
    let outbox = RaftOutbox::new(sender, RaftOutboxLimits::default())?.binding(
        LANE,
        digest(LANE),
        target,
        effects.clone(),
    )?;
    Ok(class
        .outbox(outbox)?
        .command(EMIT, digest(EMIT), emit)?
        .query(STATE, digest(STATE), state)?)
}

/// The business marker and the outbox row commit together, so a payload is
/// emitted once whatever identity carries it.
fn emit(context: &CommandContext<'_>, input: &[u8]) -> Result<Vec<u8>> {
    let payload = label(input)?;
    let storage = context.storage()?;
    let mut sent = storage.get_json(SENT)?.unwrap_or_else(|| json!({}));
    ensure!(
        sent.get(payload).is_none(),
        "payload {payload} was already emitted"
    );
    let sequence = context.emit(LANE, input)?;
    sent[payload] = json!(sequence);
    storage.put_json(SENT, &sent)?;
    Ok(serde_json::to_vec(
        &json!({"payload": payload, "sequence": sequence}),
    )?)
}

/// The inbox commits the receipt with this business change. The count proves
/// a delivery replay never applied twice; the first order proves lane order.
fn receive(context: &CommandContext<'_>, input: &[u8]) -> Result<Vec<u8>> {
    let payload = label(input)?;
    let storage = context.storage()?;
    let mut received = storage.get_json(RECEIVED)?.unwrap_or_else(|| json!({}));
    let next = received.as_object().map_or(0, |payloads| payloads.len()) as u64 + 1;
    let applied = received[payload]["applied"].as_u64().unwrap_or(0) + 1;
    let order = received[payload]["order"].as_u64().unwrap_or(next);
    received[payload] = json!({
        "command": command_text(context.command()),
        "applied": applied,
        "order": order,
    });
    storage.put_json(RECEIVED, &received)?;
    Ok(input.to_vec())
}

fn state(context: &QueryContext<'_>, _: &[u8]) -> Result<Vec<u8>> {
    let storage = context.storage();
    let progress = context.outbox_progress(LANE)?;
    Ok(serde_json::to_vec(&json!({
        "sent": storage.get_json(SENT)?.unwrap_or_else(|| json!({})),
        "received": storage.get_json(RECEIVED)?.unwrap_or_else(|| json!({})),
        "emitted": progress.emitted,
        "settled": progress.settled,
        "requires_reconciliation": progress.requires_reconciliation,
    }))?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub path: String,
    pub operation: String,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    revision: Option<OutboxRevision>,
    #[serde(default)]
    seal: Option<String>,
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    retry_until_ms: Option<u64>,
}

/// Run one storage operation inside the probe cell's command.
pub async fn execute(context: &Context, request: Request) -> Result<Value> {
    let storage = context.storage()?;
    let stream = context.stream::<Note>(STREAM)?;
    let key = || -> Result<String> {
        Ok(label(request.key.as_deref().context("event key")?.as_bytes())?.to_owned())
    };
    let inbox = format!("inbox-{}", label(request.path.as_bytes())?);
    Ok(match request.operation.as_str() {
        "emit" => {
            let key = key()?;
            // The business marker and the outbox row commit together, so a
            // replay under a new identity does not emit a second event.
            storage.tx(|tx| {
                let marker = format!("note/{key}");
                if tx.get_json(&marker)?.is_none() {
                    tx.put_json(&marker, &json!(true))?;
                    tx.emit(&stream, Note { key: key.clone() })?;
                }
                Ok(())
            })?;
            json!({"key": key})
        }
        "outbox" => serde_json::to_value(storage.outbox(&OutboxOptions {
            limit: 10,
            cursor: None,
        })?)?,
        "retry" => {
            storage.retry_outbox()?;
            json!({"retried": true})
        }
        "retry-lane" => {
            let revision = request.revision.as_ref().context("outbox revision")?;
            json!({"retried": storage.retry_outbox_lane(revision)?})
        }
        "accept" => {
            let key = key()?;
            let page = stream
                .read(
                    context,
                    None,
                    events::ReadOptions {
                        max_records: 100,
                        max_bytes: 1 << 20,
                    },
                )
                .await?;
            let record = page
                .records
                .iter()
                .find(|record| record.event.key == key)
                .context("the stream has not delivered the event")?;
            let (first, repeat) = storage.tx(|tx| {
                let inbox = tx.inbox(&inbox)?;
                Ok((inbox.accept(record)?, inbox.accept(record)?))
            })?;
            json!({"key": key, "id": record.event.id, "first": first, "repeat": repeat})
        }
        "prune" => json!({
            "pruned": storage.tx(|tx| tx.inbox(&inbox)?.prune_before(i64::MAX, 16))?
        }),
        "seal" => {
            let operation = request.seal.as_deref().context("seal operation")?;
            let status = storage.tx(|tx| tx.seal(&stream, operation))?;
            // The state advances asynchronously once the stream accepts the seal.
            json!({"lane": status.lane, "operation": status.operation, "terminal": status.terminal})
        }
        _ => anyhow::bail!("unknown events operation"),
    })
}

/// `POST /{native|axum}/events/{operation}`: the effect command goes through
/// this voter's Raft handle; every other operation runs in the named probe.
pub async fn respond(
    context: &Context,
    effects: &Effects,
    adapter: &str,
    operation: &str,
    body: &[u8],
) -> (u16, Value) {
    let request = match serde_json::from_slice::<Request>(body) {
        Ok(request) if request.path == adapter && request.operation == operation => request,
        _ => {
            return (
                400,
                json!({"error": "request names another events operation or path"}),
            )
        }
    };
    let result = if operation == EMIT {
        effects.command(&request).await
    } else {
        async {
            let reply = context
                .exported_namespace(PROBE)?
                .get_by_name("p0")
                .rpc(
                    context,
                    format!("events-{operation}"),
                    RpcData::Json(std::str::from_utf8(body)?.into()),
                )
                .await?;
            let mut reply = cellar::sdk::decode_rpc_result(&reply)?.to_json()?;
            reply.get_mut("ok").map(Value::take).context("probe result")
        }
        .await
    };
    match result {
        Ok(value) => (200, json!({"ok": value})),
        Err(error) => (503, json!({"unresolved": format!("{error:#}")})),
    }
}

/// The probe's JSON operations: the method names the request's operation.
pub async fn invoke(context: &Context, method: &str, input: &str) -> Result<Value> {
    let request: Request = serde_json::from_str(input)?;
    ensure!(
        method.strip_prefix("events-") == Some(request.operation.as_str()),
        "probe request names another events operation"
    );
    execute(context, request).await
}
