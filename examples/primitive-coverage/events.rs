// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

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
use crate::configuration::{Config, Namespace, Selection, PROBE, SCRIPT};
use anyhow::{ensure, Context as _, Result};
use cellule::engine_api::RpcData;
use cellule::sdk::{
    consensus::*, event_stream as events, Application, Context, OutboxOptions, OutboxRevision,
    Registry,
};
use cellule_native::cell_id::Namespace as CellNamespace;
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
/// A stateless route that answers from the serving voter's own binding.
pub const VOTER: &str = "stream-voter";
const LANE: &str = "effects";
/// The binding of the first resource, the one every stream operation uses.
pub(crate) const STREAM: &str = "E0";
/// The first resource's successor identity, beyond every initial identity.
const SUCCESSOR_ID: usize = 0x11;
/// Each public path consumes its own subscription, so one path's progress
/// never changes another's expected acknowledgment.
const READERS: [&str; 3] = ["sdk", "native", "axum"];
const SENT: &str = "effects/sent";
const RECEIVED: &str = "effects/received";
/// Development-only deployment keys shared by every voter of the fixture.
pub const SENDER_SEED: [u8; 32] = [61; 32];
pub const RECEIVER_SEED: [u8; 32] = [62; 32];

#[derive(Serialize, Deserialize)]
pub(crate) struct Note {
    pub(crate) key: String,
}

impl events::Event for Note {
    const FAMILY: &'static str = "primitive-notes";
    const VERSION: u32 = 1;

    fn key(&self) -> &str {
        &self.key
    }
}

pub(crate) fn binding(index: usize) -> events::Binding {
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
        subscriptions: READERS.iter().map(|&name| name.into()).collect(),
        administer: true,
    }
}

/// Revision 1 of a resource's definition under the given identity.
pub(crate) fn definition(index: usize, id: String) -> events::Definition {
    let mut resource = binding(index).resource;
    resource.id = id;
    events::Definition {
        resource,
        revision: 1,
        retention: events::Retention::Bounded,
        max_bytes: 64 << 10,
        max_records: 100,
        max_age_ms: 3_600_000,
        grants: vec![events::Grant::from_binding(&binding(index))],
        subscriptions: READERS
            .iter()
            .map(|&name| events::SubscriptionDefinition {
                name: name.into(),
                start: events::Start::Earliest,
                required: false,
            })
            .collect(),
    }
}

/// One initial definition per probe cell, in the registry's sorted order.
pub fn definitions(occupancy: usize) -> Vec<events::Definition> {
    (0..occupancy)
        .map(|index| definition(index, binding(index).resource.id))
        .collect()
}

/// The first resource's declared successor: the same name in the same catalog
/// under a new identity. Only a redeploy after retiring the first resource
/// selects it.
pub(crate) fn successor() -> events::Definition {
    definition(0, format!("{SUCCESSOR_ID:032x}"))
}

/// The definitions a deployment activates for the runner's selection. The
/// other resources keep their initial definitions across a redeploy.
pub fn deployed(occupancy: usize, selection: Selection) -> Vec<events::Definition> {
    let mut definitions = definitions(occupancy);
    if selection == Selection::Successor {
        definitions[0] = successor();
    }
    definitions
}

/// Declare every resource and the first one's successor before any
/// deployment is admitted, so a redeploy changes the selection but not the
/// class schema.
pub fn declare(mut registry: Registry, occupancy: usize) -> Result<Registry> {
    for initial in definitions(occupancy) {
        registry = registry.raft_event_stream(initial)?;
    }
    registry.raft_event_stream_successor(&binding(0).resource, successor())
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

/// The EventStream cell that holds `E0`'s partition, as the stream group names it.
#[cfg(feature = "qualification-sql-reply-loss")]
pub fn stream_cell() -> Result<CellId> {
    let resource = binding(0).resource;
    let name =
        serde_json::to_string(&(&resource.tenant, &resource.application, &resource.id, 0u32))?;
    let id = cellule_native::cell_id::for_name("cells:v1:event-stream:__EventStream", &name);
    Ok(CellId::new(format!(
        "{}:{}",
        cellule::deploy::EVENT_STREAM_CLASS,
        cellule_native::cell_id::encode_hex(&id)
    ))?)
}

/// The named probe that stateless handlers and command ingress both address.
pub fn probe_for(config: &Config, name: &str) -> Result<CellHistory> {
    let mut origin = probe(name)?;
    if config.restored() {
        origin.incarnation = config.history(Namespace::Probe)?.incarnation;
    }
    Ok(origin)
}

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

pub(crate) fn command_text(id: CommandId) -> String {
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
    primary: CellHistory,
    pub callback: Arc<crate::queue_callback::Gate>,
    pub queue_successor: bool,
    durability: Durability,
    occupancy: usize,
    selection: Selection,
    /// The admitted registry, whose stream class schema a redeploy keeps.
    registry: Mutex<Option<Arc<Registry>>>,
    cells: RwLock<Option<RaftCells>>,
    sink: RwLock<Option<Arc<RaftNativeEffectSink>>>,
    configured: Mutex<Option<Value>>,
    deliveries: Arc<Mutex<Vec<Value>>>,
}

impl Effects {
    pub fn new(config: &Config) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            primary: probe_for(config, "p0")?,
            callback: Arc::default(),
            queue_successor: config.queue_successor,
            durability: config.durability()?,
            occupancy: config.occupancy.context("events occupancy")?,
            selection: config.selection,
            registry: Mutex::new(None),
            cells: RwLock::new(None),
            sink: RwLock::new(None),
            configured: Mutex::new(None),
            deliveries: Arc::default(),
        }))
    }

    pub fn queue_class(&self) -> Result<Arc<RaftClass>> {
        let registry = self
            .registry
            .lock()
            .map_err(|_| anyhow::anyhow!("registry poisoned"))?
            .clone()
            .context("unadmitted registry")?;
        Ok(registry.resolve_raft_class(Namespace::Probe.class())?)
    }

    pub fn occupancy(&self) -> usize {
        self.occupancy
    }

    /// Route the lane to this voter's handle for the receiving probe.
    pub fn install(&self, cells: &RaftCells) -> Result<()> {
        let sink = RaftNativeEffectSink::new(
            vec![cells.cell(self.primary.clone())?],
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

    pub fn observe(&self, registry: Arc<Registry>) -> Result<()> {
        *self
            .registry
            .lock()
            .map_err(|_| anyhow::anyhow!("effect registry poisoned"))? = Some(registry);
        Ok(())
    }

    /// The compiled initial resources, the deployed ones and the class
    /// schemas the host admitted. A redeploy changes only the deployed ones.
    fn deployment(&self) -> Result<Value> {
        let registry = self
            .registry
            .lock()
            .map_err(|_| anyhow::anyhow!("effect registry poisoned"))?
            .clone()
            .context("unadmitted registry")?;
        let mut schemas = serde_json::Map::new();
        for namespace in [Namespace::Probe, Namespace::Events, Namespace::EventCatalog] {
            let class = registry.resolve_raft_class(namespace.class())?;
            schemas.insert(
                namespace.name().into(),
                json!(hex::encode(class.schema_digest())),
            );
        }
        let ids = |definitions: &[events::Definition]| -> Vec<String> {
            definitions
                .iter()
                .map(|definition| definition.resource.id.clone())
                .collect()
        };
        Ok(json!({
            "definitions": ids(registry.raft_event_definitions()),
            "resources": ids(&deployed(self.occupancy, self.selection)),
            "schemas": schemas,
        }))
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
        Ok(json!({
            "configured": configured,
            "deliveries": deliveries,
            "deployment": self.deployment()?,
        }))
    }

    /// Preserve the caller's identity for the two direct commands. Retrying
    /// a lost reply reads the original receipt even after log trimming.
    async fn command(&self, request: &Request) -> Result<Value> {
        let key = request.key.as_deref().context("command payload")?;
        let operation = match request.operation.as_str() {
            EMIT => EMIT,
            crate::event_log::APPEND => crate::event_log::APPEND,
            crate::cell_queue::SUBMIT => crate::cell_queue::SUBMIT,
            _ => anyhow::bail!("unknown direct command"),
        };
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
            .cell(self.primary.clone())?;
        let receipt = cell
            .command(&cell.contract(operation)?, key.as_bytes().to_vec(), options)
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
    class = crate::cell_queue::register(class)?;
    class = crate::event_log::register(class)?;
    for &operation in OPERATIONS.iter().chain(crate::streams::OPERATIONS) {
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
            let mut records = page.records.iter().filter(|record| record.event.key == key);
            let record = records
                .next()
                .context("the stream has not delivered the event")?;
            // A lost append reply must not leave a second record of the note.
            let copies = 1 + records.count();
            let (first, repeat) = storage.tx(|tx| {
                let inbox = tx.inbox(&inbox)?;
                Ok((inbox.accept(record)?, inbox.accept(record)?))
            })?;
            json!({"key": key, "id": record.event.id, "copies": copies, "first": first, "repeat": repeat})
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

/// Effect and log commands go through this voter's Raft handle.
/// Source operations run in the named probe.
pub async fn respond(
    context: &Context,
    effects: &Effects,
    adapter: &str,
    operation: &str,
    body: &[u8],
) -> (u16, Value) {
    let routed = serde_json::from_slice::<Value>(body)
        .is_ok_and(|request| request["path"] == adapter && request["operation"] == operation);
    if !routed {
        return (
            400,
            json!({"error": "request names another events operation or path"}),
        );
    }
    let result = match operation {
        EMIT | crate::event_log::APPEND | crate::cell_queue::SUBMIT => {
            match serde_json::from_slice::<Request>(body) {
                Ok(request) => effects.command(&request).await,
                Err(error) => Err(error.into()),
            }
        }
        // Redeploy evidence comes from this voter's own binding, not the probe's.
        VOTER => crate::streams::voter(context).await,
        _ => {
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
                let mut reply = cellule::sdk::decode_rpc_result(&reply)?.to_json()?;
                reply.get_mut("ok").map(Value::take).context("probe result")
            }
            .await
        }
    };
    match result {
        Ok(value) => (200, json!({"ok": value})),
        Err(error) => (503, json!({"unresolved": format!("{error:#}")})),
    }
}

/// The probe's JSON operations: the method names the request's operation.
pub async fn invoke(context: &Context, method: &str, input: &str) -> Result<Value> {
    if method.starts_with("events-stream-") {
        return crate::streams::invoke(context, method, input).await;
    }
    let request: Request = serde_json::from_str(input)?;
    ensure!(
        method.strip_prefix("events-") == Some(request.operation.as_str()),
        "probe request names another events operation"
    );
    if method == crate::event_log::SEED {
        if request.key.as_deref() == Some("storage") {
            crate::storage_retry::checkpoint(context, &request.path).await?;
        }
        return crate::event_log::seed(context, &request.path);
    }
    execute(context, request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule::protocol::validate_event_resources;

    #[test]
    fn stream_fixture_admits_only_declared_reader_grants() -> Result<()> {
        for occupancy in [1, 2] {
            let bindings = stream_bindings(occupancy);
            for selection in [Selection::Initial, Selection::Successor] {
                validate_event_resources(
                    SCRIPT,
                    &deployed(occupancy, selection),
                    &bindings,
                    &Default::default(),
                    &Default::default(),
                )?;
            }
        }
        let binding = binding(0);
        assert!(!binding
            .subscriptions
            .iter()
            .any(|name| name == crate::streams::PINNED));
        let revised = crate::streams::revised(&binding.resource);
        assert!(revised
            .subscriptions
            .iter()
            .any(|reader| reader.name == crate::streams::PINNED && reader.required));
        assert_eq!(revised.grants.len(), 1);
        assert!(revised.grants[0]
            .subscriptions
            .iter()
            .any(|name| name == crate::streams::PINNED));
        Ok(())
    }
}
