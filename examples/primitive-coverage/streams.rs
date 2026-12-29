// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! EventStream reads, subscription consumption and administration through
//! probe `p0`'s binding of the first resource. Each operation is one
//! `events-stream-*` JSON cell RPC, so the `sdk` path reaches it as a
//! canonical command and the native and Axum handlers through the exported
//! class. A typed stream refusal is the operation's result, so a replayed
//! command returns the same refusal and the driver can expect it.
use crate::events::{self, Note, STREAM};
use anyhow::{Context as _, Result};
use cellule::sdk::{event_stream as stream, Context, EventLimits};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub const OPERATIONS: &[&str] = &[
    "events-stream-read",
    "events-stream-fetch",
    "events-stream-batch",
    "events-stream-ack",
    "events-stream-retry",
    "events-stream-extend",
    "events-stream-status",
    "events-stream-change",
    "events-stream-audit",
    "events-stream-admin",
    "events-stream-configure",
    "events-stream-retire",
    "events-stream-retirement",
    "events-stream-contract",
];
/// One page or batch holds every record the driver emits to a resource.
const MAX_RECORDS: usize = 16;
const MAX_BYTES: usize = 1 << 20;
/// The required subscription that revision 2 adds to hold retention. Every
/// other operation consumes the subscription named after the request's path.
pub const PINNED: &str = "pinned";
/// Revision 2 lets records age out quickly once the pinned reader passes them.
const REVISED_AGE_MS: i64 = 2_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub path: String,
    pub operation: String,
    #[serde(default)]
    subscription: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    fetch: Option<String>,
    #[serde(default)]
    receipt: Option<String>,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    delay_ms: Option<i64>,
    #[serde(default)]
    expires_ms: Option<i64>,
    #[serde(default)]
    change: Option<stream::Change>,
    #[serde(default)]
    after: Option<i64>,
    /// The caller's operation identity for configure and retire.
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    revision: Option<i64>,
}

/// Revision 2 of a resource: required retention behind the pinned reader,
/// with a short age limit so acknowledged history is reclaimed.
pub fn revised(resource: &stream::Resource) -> stream::Definition {
    let mut definition = events::definition(0, resource.id.clone());
    definition.revision = 2;
    definition.retention = stream::Retention::Required;
    definition.max_age_ms = REVISED_AGE_MS;
    // The initial binding administers the resource. Its broker grant can
    // consume the new reader once this revision declares it.
    definition.grants[0].subscriptions.push(PINNED.into());
    definition
        .subscriptions
        .push(stream::SubscriptionDefinition {
            name: PINNED.into(),
            start: stream::Start::Earliest,
            required: true,
        });
    definition
}

/// The encoded bytes' digest lets a caller compare deliveries of one offset.
fn record(record: &stream::Record) -> Result<Value> {
    let event = &record.event;
    Ok(json!({
        "offset": record.offset,
        "sequence": event.sequence,
        "family": event.family,
        "version": event.version,
        "key": event.key,
        "decoded": event.decode::<Note>()?.key,
        "encoded": hex::encode(Sha256::digest(record.encoded())),
    }))
}

fn records(records: &[stream::Record]) -> Result<Vec<Value>> {
    records.iter().map(record).collect()
}

fn batch(batch: &stream::Batch<Note>) -> Result<Value> {
    Ok(json!({
        "receipt": batch.receipt().encode()?,
        "records": records(&batch.records)?,
        "issued_ms": batch.issued_at_ms,
        "expires_ms": batch.expires_at_ms,
    }))
}

fn options() -> stream::BatchOptions {
    stream::BatchOptions {
        max_records: MAX_RECORDS,
        max_bytes: MAX_BYTES,
        wait_ms: 1_000,
    }
}

fn acknowledgment(acknowledgment: stream::Acknowledgment) -> Value {
    json!(format!("{acknowledgment:?}"))
}

/// The binding, grant and limit contract this probe compiled, as checks a
/// caller can predict from the same SDK.
fn contract() -> Result<Value> {
    let binding = events::binding(0);
    let initial = events::definition(0, binding.resource.id.clone());
    let config = stream::BindingConfig::from(binding.clone());
    let limits = EventLimits::default();
    Ok(json!({
        "family": <Note as stream::Event>::FAMILY,
        "version": <Note as stream::Event>::VERSION,
        "key": stream::Event::key(&Note { key: "contract".into() }),
        "max_definition_bytes": stream::MAX_DEFINITION_BYTES,
        "binding": binding.validate().is_ok() && config.validate().is_ok()
            && config.resource.validate().is_ok() && binding.resource.validate().is_ok(),
        "grant": initial.grants == [stream::Grant::from_binding(&binding)],
        "definitions": initial.validate().is_ok() && events::successor().validate().is_ok()
            && revised(&binding.resource).validate().is_ok(),
        "limits": {
            "event_bytes": limits.event_bytes(),
            "batch_bytes": limits.batch_bytes(),
            "batch_records": limits.batch_records(),
            "valid": limits.validate().is_ok() && EventLimits::unrestricted().validate().is_ok(),
        },
    }))
}

async fn run(context: &Context, request: Request) -> Result<Value> {
    let resource = context.stream::<Note>(STREAM)?;
    let name = request.subscription.as_deref().unwrap_or(&request.path);
    let subscription = resource.subscription(name)?;
    let receipt = || stream::Receipt::decode(request.receipt.as_deref().context("receipt")?);
    let id = || request.id.as_deref().context("operation identity");
    Ok(match request.operation.as_str() {
        "stream-read" => {
            let cursor = request
                .cursor
                .as_deref()
                .map(stream::Cursor::decode)
                .transpose()?;
            let budget = stream::ReadOptions {
                max_records: MAX_RECORDS,
                max_bytes: MAX_BYTES,
            };
            let page = resource.read(context, cursor.as_ref(), budget).await?;
            let next = page.next.encode()?;
            json!({
                "records": records(&page.records)?,
                "next": next,
                "next_offset": page.next.next,
                "round_trip": stream::Cursor::decode(&next)? == page.next,
                "earliest": page.earliest,
                "end": page.end,
            })
        }
        "stream-fetch" => {
            let fetched = match request.fetch.as_deref() {
                Some(fetch) => subscription.next_with_id(context, fetch, options()).await?,
                None => subscription.next(context, options()).await?,
            };
            fetched
                .as_ref()
                .map(batch)
                .transpose()?
                .unwrap_or(Value::Null)
        }
        // Replaying the held fetch identity returns the same batch to settle.
        "stream-batch" => {
            let fetch = request.fetch.as_deref().context("fetch identity")?;
            let held = subscription
                .next_with_id(context, fetch, options())
                .await?
                .context("no batch to settle")?;
            let summary = batch(&held)?;
            let result = match request.action.as_deref() {
                Some("ack") => acknowledgment(held.ack(context).await?),
                Some("retry") => {
                    let delay = request.delay_ms.context("retry delay")?;
                    held.retry(context, delay).await?;
                    json!(delay)
                }
                Some("extend") => {
                    json!(
                        held.extend_until(context, request.expires_ms.context("expiry")?)
                            .await?
                    )
                }
                _ => anyhow::bail!("unknown batch action"),
            };
            json!({"batch": summary, "result": result})
        }
        "stream-ack" => acknowledgment(subscription.ack(context, &receipt()?).await?),
        "stream-retry" => {
            let delay = request.delay_ms.context("retry delay")?;
            subscription.retry(context, &receipt()?, delay).await?;
            json!(delay)
        }
        "stream-extend" => {
            let expires = request.expires_ms.context("lease expiry")?;
            json!(
                subscription
                    .extend_until(context, &receipt()?, expires)
                    .await?
            )
        }
        "stream-status" => json!({
            "name": subscription.name(),
            "status": subscription.status(context).await?,
        }),
        "stream-change" => {
            let change = request.change.as_ref().context("subscription change")?;
            serde_json::to_value(subscription.change(context, change).await?)?
        }
        "stream-audit" => {
            let after = request.after.context("audit position")?;
            serde_json::to_value(resource.audit(context, after, MAX_RECORDS).await?)?
        }
        "stream-admin" => {
            let sources = stream::SourceListOptions {
                cursor: None,
                max_records: MAX_RECORDS,
            };
            let subscriptions = stream::SubscriptionListOptions {
                cursor: None,
                max_records: MAX_RECORDS,
            };
            let bound = resource.resource();
            json!({
                "stats": resource.stats(context).await?,
                "sources": resource.sources(context, sources).await?,
                "subscriptions": resource.subscriptions(context, subscriptions).await?,
                "resource": bound,
                "valid": bound.validate().is_ok(),
                "initial": bound.same_identity(&events::binding(0).resource),
                "successor": bound.same_identity(&events::successor().resource),
                "configuration": resource.configuration_status(context).await?,
            })
        }
        "stream-configure" => {
            let definition = revised(resource.resource());
            serde_json::to_value(resource.configure(context, &definition, id()?).await?)?
        }
        "stream-retire" => {
            let retirement = stream::Retirement {
                operation: id()?.into(),
                revision: request.revision.context("retired revision")?,
                reason: "primitive coverage selects the declared successor".into(),
                mode: stream::RetirementMode::Coordinated {
                    procedure: "the driver sealed the only source lane and drained every reader"
                        .into(),
                },
            };
            serde_json::to_value(resource.retire(context, &retirement).await?)?
        }
        "stream-retirement" => {
            serde_json::to_value(resource.retirement_status(context, id()?).await?)?
        }
        "stream-contract" => contract()?,
        _ => anyhow::bail!("unknown stream operation"),
    })
}

/// Run one stream operation inside the probe cell's request.
pub async fn execute(context: &Context, request: Request) -> Result<Value> {
    match run(context, request).await {
        Ok(value) => Ok(value),
        Err(error) => match error.downcast_ref::<stream::DeliveryError>() {
            Some(refusal) => Ok(json!({"refused": {
                "code": refusal.code.as_str(),
                "permanent": refusal.is_permanent(),
                "data": refusal.data,
            }})),
            None => Err(error),
        },
    }
}

/// This voter's own view of its deployed stream, for redeploy evidence: the
/// resource its activated binding resolved and that resource's catalog state.
pub async fn voter(context: &Context) -> Result<Value> {
    let resource = context.stream::<Note>(STREAM)?;
    Ok(json!({
        "resource": resource.resource().id,
        "configuration": resource.configuration_status(context).await?,
    }))
}

/// The probe's stream operations: the method names the request's operation.
pub async fn invoke(context: &Context, method: &str, input: &str) -> Result<Value> {
    let request: Request = serde_json::from_str(input)?;
    anyhow::ensure!(
        method.strip_prefix("events-") == Some(request.operation.as_str()),
        "probe request names another stream operation"
    );
    execute(context, request).await
}
