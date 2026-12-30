// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Case 5's EventStream cells on all three public paths.
//!
//! Probe `p0` emits notes into its first resource and each path consumes the
//! subscription named after it, so one path's progress never changes another
//! path's expected acknowledgment. Each path pages the stream, then fetches,
//! extends, delays and redelivers one batch before it acknowledges it, and
//! resets its subscription past a leased record so the old generation's
//! receipt is refused. The retry scenario loses one committed acknowledgment
//! reply per path and replays it through another voter. Recovery holds and
//! releases retention behind a required reader, expires the slow readers,
//! seals the source, retires the resource and redeploys every voter onto its
//! declared successor (`cell_group_primitive_stream_gc.rs`).
#![allow(clippy::disallowed_methods)] // Outer fixture deadlines run outside all voters.

#[path = "cell_group_primitive_stream_gc.rs"]
mod gc;

use super::{
    evidence::{self, OutcomeKind},
    primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record},
    primitive_events::{identity, send, Call, Records},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{event_stream as stream, EventLimits};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const DEPLOY: &[&str] = &[
    "cellule::sdk::Registry::raft_event_stream",
    "cellule::sdk::Application::raft_event_definitions",
    // The deployment resolves the binding's Raft class by its reserved name.
    "cellule::sdk::EVENT_STREAM_CLASS",
];
const CONTRACT: &[&str] = &[
    "cellule::sdk::event_stream",
    "cellule::sdk::EventLimits",
    "cellule::sdk::EventLimits::batch_bytes",
    "cellule::sdk::EventLimits::batch_records",
    "cellule::sdk::EventLimits::event_bytes",
    "cellule::sdk::EventLimits::unrestricted",
    "cellule::sdk::EventLimits::validate",
    // `EventLimits::validate` refuses an invalid limit with it.
    "cellule::sdk::EventFailure",
    "cellule::sdk::event_stream::Event",
    "cellule::sdk::event_stream::Event::FAMILY",
    "cellule::sdk::event_stream::Event::VERSION",
    "cellule::sdk::event_stream::Event::key",
    "cellule::sdk::event_stream::Binding",
    "cellule::sdk::event_stream::Binding::validate",
    "cellule::sdk::event_stream::BindingConfig",
    "cellule::sdk::event_stream::BindingConfig::validate",
    "cellule::sdk::event_stream::ResourceConfig",
    "cellule::sdk::event_stream::ResourceConfig::validate",
    "cellule::sdk::event_stream::Grant",
    "cellule::sdk::event_stream::Grant::from_binding",
    "cellule::sdk::event_stream::Definition",
    "cellule::sdk::event_stream::Definition::validate",
    "cellule::sdk::event_stream::MAX_DEFINITION_BYTES",
];
const READ: &str = "cellule::sdk::event_stream::Stream::read";
const PAGE: &[&str] = &[
    "cellule::sdk::Context::stream",
    "cellule::sdk::event_stream::Stream",
    READ,
    "cellule::sdk::event_stream::ReadOptions",
    "cellule::sdk::event_stream::Page",
    "cellule::sdk::event_stream::Record",
    "cellule::sdk::event_stream::Record::encoded",
    "cellule::sdk::event_stream::Envelope",
    "cellule::sdk::event_stream::Envelope::decode",
    "cellule::sdk::event_stream::Cursor",
    "cellule::sdk::event_stream::Cursor::encode",
    "cellule::sdk::event_stream::Cursor::decode",
];
const FETCH: &str = "cellule::sdk::event_stream::Subscription::next_with_id";
const LEASE: &[&str] = &[
    "cellule::sdk::event_stream::Stream::subscription",
    "cellule::sdk::event_stream::Subscription",
    FETCH,
    "cellule::sdk::event_stream::BatchOptions",
    "cellule::sdk::event_stream::Batch",
    "cellule::sdk::event_stream::Batch::receipt",
    "cellule::sdk::event_stream::Receipt",
    "cellule::sdk::event_stream::Receipt::encode",
];
const BATCH_EXTEND: &[&str] = &["cellule::sdk::event_stream::Batch::extend_until"];
const STATUS: &str = "cellule::sdk::event_stream::Subscription::status";
const STATUS_TYPES: &[&str] = &[
    STATUS,
    "cellule::sdk::event_stream::Subscription::name",
    "cellule::sdk::event_stream::SubscriptionStatus",
    "cellule::sdk::event_stream::SubscriptionIdentity",
    "cellule::sdk::event_stream::LeaseSummary",
    "cellule::sdk::event_stream::SubscriptionObservation",
];
const BATCH_RETRY: &[&str] = &["cellule::sdk::event_stream::Batch::retry"];
const NEXT: &[&str] = &["cellule::sdk::event_stream::Subscription::next"];
const EXTEND: &[&str] = &[
    "cellule::sdk::event_stream::Subscription::extend_until",
    "cellule::sdk::event_stream::Receipt::decode",
];
const RETRY: &[&str] = &["cellule::sdk::event_stream::Subscription::retry"];
const BATCH_ACK: &[&str] = &[
    "cellule::sdk::event_stream::Batch::ack",
    "cellule::sdk::event_stream::Acknowledgment",
];
const ACK: &[&str] = &["cellule::sdk::event_stream::Subscription::ack"];
const CHANGE: &str = "cellule::sdk::event_stream::Subscription::change";
const CHANGE_TYPES: &[&str] = &[
    CHANGE,
    "cellule::sdk::event_stream::Change",
    "cellule::sdk::event_stream::ChangeAction",
    "cellule::sdk::event_stream::LifecycleReceipt",
    "cellule::sdk::event_stream::OffsetRange",
];
const REFUSAL: &[&str] = &[
    "cellule::sdk::event_stream::DeliveryError",
    "cellule::sdk::event_stream::DeliveryError::is_permanent",
    "cellule::sdk::event_stream::ErrorCode",
    "cellule::sdk::event_stream::ErrorCode::as_str",
];
const AUDIT: &[&str] = &[
    "cellule::sdk::event_stream::Stream::audit",
    "cellule::sdk::event_stream::AuditPage",
    "cellule::sdk::event_stream::AuditRecord",
    // Each audit record names the host-minted principal and grant.
    "cellule::sdk::event_stream::Authority",
];
const STATS: &str = "cellule::sdk::event_stream::Stream::stats";
const ADMIN: &[&str] = &[
    STATS,
    "cellule::sdk::event_stream::StreamStats",
    "cellule::sdk::event_stream::StreamObservation",
    "cellule::sdk::event_stream::Stream::sources",
    "cellule::sdk::event_stream::SourceListOptions",
    "cellule::sdk::event_stream::SourcePage",
    "cellule::sdk::event_stream::SourceStatus",
    "cellule::sdk::event_stream::Stream::subscriptions",
    "cellule::sdk::event_stream::SubscriptionListOptions",
    "cellule::sdk::event_stream::SubscriptionPage",
    "cellule::sdk::event_stream::Stream::resource",
    "cellule::sdk::event_stream::Resource",
    "cellule::sdk::event_stream::Resource::validate",
    "cellule::sdk::event_stream::Resource::same_identity",
    "cellule::sdk::event_stream::Stream::configuration_status",
    "cellule::sdk::event_stream::Configuration",
];

/// The probe's principal and grant, as examples/primitive-coverage binds them.
const PRINCIPAL: &str = "primitive-coverage";
const GRANT: &str = "owner";
const FAMILY: &str = "primitive-notes";
/// Every operation reads the first resource, bound as `E0`.
const INITIAL: &str = "00000000000000000000000000000001";
/// Each path's subscription and the required reader revision 2 adds.
const PINNED: &str = "pinned";
const SETTLE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(500);
/// The stream's default lease, which every fetch receives.
const LEASE_MS: i64 = 30_000;
/// A delayed batch stays hidden this long, beyond a fetch's one-second wait.
const DELAY_MS: i64 = 8_000;

/// Protocol integers are decimal strings.
fn dec(value: i64) -> Value {
    json!(value.to_string())
}

fn text(value: &Value) -> Result<String> {
    Ok(value
        .as_str()
        .context("expected a protocol string")?
        .to_owned())
}

/// The records of a batch and the length of its lease.
fn leased(batch: &Value) -> Value {
    let lease = batch["expires_ms"]
        .as_i64()
        .zip(batch["issued_ms"].as_i64());
    json!({
        "records": batch["records"],
        "lease_ms": lease.map(|(expires, issued)| expires - issued),
    })
}

/// The deterministic part of a subscription's status.
fn status(value: &Value) -> Value {
    let status = &value["status"];
    let lease = &status["lease"];
    json!({
        "name": value["name"],
        "state": status["state"],
        "required": status["required"],
        "checkpoint": status["checkpoint"],
        "earliest": status["earliest"],
        "end": status["end"],
        "lease": if lease.is_null() { Value::Null } else { json!([lease["first"], lease["last"], lease["expires_ms"]]) },
        "lag": status["observation"]["lag_records"],
        "history_expired": status["observation"]["history_expired"],
        "lease_active": status["observation"]["lease_active"],
    })
}

/// A voter's deployment observation: its compiled and deployed resources
/// and the class schemas it admitted.
async fn observe(deployment: &Deployment, slot: usize) -> Result<Value> {
    let (status, observed) = deployment
        .get(&format!(
            "{}/observe-effects",
            deployment.slots[slot].command
        ))
        .await?;
    ensure!(
        status == 200,
        "voter {slot} observation: {status} {observed}"
    );
    Ok(observed["deployment"].clone())
}

fn refused(code: &str, data: Value) -> Value {
    json!({"refused": {"code": code, "permanent": false, "data": data}})
}

#[derive(Default)]
pub struct Stream {
    records: Records,
    /// Every note emitted to the deployed resource, in offset order.
    notes: Vec<String>,
    /// The encoded record digest first observed at each offset.
    digests: BTreeMap<i64, Value>,
    /// Each path's subscription checkpoint.
    checkpoints: BTreeMap<&'static str, i64>,
    /// Per path: its first page's tail cursor and the receipt its reset
    /// invalidated. Recovery replays both against later resources.
    held: BTreeMap<Path, (String, String)>,
    /// Per path: the acknowledgment whose reply was lost.
    pending: BTreeMap<Path, Call>,
    /// Audit records written so far.
    audit: i64,
}

impl Stream {
    fn end(&self) -> i64 {
        self.notes.len() as i64 + 1
    }

    fn minimum(deployment: &Deployment) -> &str {
        &deployment.configuration.minimum
    }

    /// Emit `key` through the probe's outbox; return the page once the
    /// stream holds it.
    async fn emit(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        key: String,
    ) -> Result<Value> {
        send(deployment, slot, path, "emit", json!({"key": key})).await?;
        self.notes.push(key);
        let end = self.end();
        let deadline = Instant::now() + SETTLE;
        loop {
            let page = send(deployment, slot, path, "stream-read", json!({})).await?;
            if page["end"] == end {
                return Ok(page);
            }
            ensure!(
                Instant::now() < deadline,
                "{} stream did not accept note {}: {page}",
                path.name(),
                end - 1
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// The notes from offset `first` to the end, as the probe reports them.
    /// An offset's encoded bytes must never change.
    fn notes(&mut self, first: i64, observed: &Value) -> Result<Value> {
        let seen = observed.as_array().context("stream records")?;
        let (notes, digests) = (&self.notes, &mut self.digests);
        (first..=notes.len() as i64)
            .map(|offset| {
                let key = &notes[usize::try_from(offset - 1)?];
                let digest = seen
                    .iter()
                    .find(|record| record["offset"] == offset)
                    .map(|record| record["encoded"].clone())
                    .unwrap_or_default();
                let digest = digests.entry(offset).or_insert(digest);
                Ok(json!({
                    "offset": offset, "sequence": offset, "family": FAMILY, "version": 1,
                    "key": key, "decoded": key, "encoded": digest,
                }))
            })
            .collect::<Result<Vec<_>>>()
            .map(Value::from)
    }

    /// A page from `first`, its tail cursor at the end.
    fn page(&mut self, first: i64, earliest: i64, page: &Value) -> Result<Value> {
        Ok(json!({
            "records": self.notes(first, &page["records"])?,
            "next_offset": self.end(),
            "round_trip": true,
            "earliest": earliest,
            "end": self.end(),
        }))
    }

    fn read(page: &Value) -> Value {
        json!({
            "records": page["records"],
            "next_offset": page["next_offset"],
            "round_trip": page["round_trip"],
            "earliest": page["earliest"],
            "end": page["end"],
        })
    }

    /// The subscription status of `name` at `checkpoint` with no lease.
    fn idle(&self, name: &str, checkpoint: i64, earliest: i64, required: bool) -> Value {
        let end = self.end();
        let expired = checkpoint + 1 < earliest;
        json!({
            "name": name,
            "state": if expired { "expired" } else { "active" },
            "required": required,
            "checkpoint": dec(checkpoint),
            "earliest": dec(earliest),
            "end": dec(end),
            "lease": null,
            "lag": dec(end - 1 - checkpoint),
            "history_expired": expired,
            "lease_active": false,
        })
    }

    /// Reset `path`'s subscription to the end of the stream. Records it has
    /// not acknowledged are skipped, and its generation is renewed.
    async fn reset(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        symbols: &[&'static str],
        step: &str,
        subscription: &Value,
    ) -> Result<Value> {
        let (name, next) = (path.name(), self.end());
        let first = self.checkpoints[name] + 1;
        let change = json!({
            "operation": identity()?,
            "expected": subscription,
            "action": {"kind": "reset", "cursor": {
                "resource": subscription["resource"], "partition": 0, "next": next.to_string(),
            }},
            "reason": format!("{step} skips to offset {next}"),
        });
        let receipt = send(
            deployment,
            slot,
            path,
            "stream-change",
            json!({"change": change}),
        )
        .await?;
        let skipped = (next > first).then(|| json!({"first": dec(first), "last": dec(next - 1)}));
        let expected = json!({
            "operation": change["operation"], "previous": subscription, "action": change["action"],
            "state": "active", "checkpoint": dec(next - 1), "skipped": skipped,
            "reason": change["reason"], "renewed": true,
        });
        let actual = json!({
            "operation": receipt["operation"], "previous": receipt["previous"], "action": receipt["action"],
            "state": receipt["state"], "checkpoint": receipt["checkpoint"], "skipped": receipt["skipped"],
            "reason": receipt["reason"],
            "renewed": receipt["current"]["id"] == subscription["id"]
                && receipt["current"]["generation"] != subscription["generation"],
        });
        self.records.push(
            path,
            symbols,
            step,
            OutcomeKind::Committed,
            (&expected, &actual),
            Self::minimum(deployment),
        )?;
        self.checkpoints.insert(name, next - 1);
        Ok(receipt)
    }

    /// The voter's compiled and deployed resources and admitted schemas.
    async fn deployment(&mut self, deployment: &Deployment, slot: usize, path: Path) -> Result<()> {
        let deployed = observe(deployment, slot).await?;
        let resources: Vec<_> = (0..deployment.configuration.occupancy)
            .map(|index| format!("{:032x}", index + 1))
            .collect();
        let expected = json!({"definitions": resources, "resources": resources, "schemas": true});
        let schemas = deployed["schemas"]
            .as_object()
            .is_some_and(|schemas| schemas.len() == 3 && schemas.values().all(Value::is_string));
        let actual = json!({
            "definitions": deployed["definitions"],
            "resources": deployed["resources"],
            "schemas": schemas,
        });
        self.records.push(
            path,
            DEPLOY,
            "deployment",
            OutcomeKind::Observed,
            (&expected, &actual),
            "none",
        )
    }

    async fn baseline(&mut self, deployment: &Deployment, slot: usize, path: Path) -> Result<()> {
        use OutcomeKind::{Committed, Observed, Refused};
        let minimum = Self::minimum(deployment).to_owned();
        let name = path.name();
        self.deployment(deployment, slot, path).await?;
        self.emit(deployment, slot, path, format!("{name}-a"))
            .await?;
        let page = self
            .emit(deployment, slot, path, format!("{name}-b"))
            .await?;
        let expected = self.page(1, 1, &page)?;
        self.records.push(
            path,
            PAGE,
            "read",
            Observed,
            (&expected, &Self::read(&page)),
            "none",
        )?;
        let cursor = text(&page["next"])?;
        let tail = send(
            deployment,
            slot,
            path,
            "stream-read",
            json!({"cursor": cursor}),
        )
        .await?;
        let expected = self.page(self.end(), 1, &tail)?;
        self.records.push(
            path,
            &[READ],
            "read-tail",
            Observed,
            (&expected, &Self::read(&tail)),
            "none",
        )?;

        // One batch holds every record this path's subscription has not seen.
        let fetch = identity()?;
        let batch = send(
            deployment,
            slot,
            path,
            "stream-fetch",
            json!({"fetch": fetch}),
        )
        .await?;
        let expected = json!({"records": self.notes(1, &batch["records"])?, "lease_ms": LEASE_MS});
        self.records.push(
            path,
            LEASE,
            "fetch",
            Committed,
            (&expected, &leased(&batch)),
            &minimum,
        )?;
        let first = batch["receipt"].clone();
        let target = batch["issued_ms"].as_i64().context("lease issue time")? + 120_000;
        let fields = json!({"fetch": fetch, "action": "extend", "expires_ms": target});
        let extended = send(deployment, slot, path, "stream-batch", fields).await?;
        self.records.push(
            path,
            BATCH_EXTEND,
            "batch-extend",
            Committed,
            (
                &json!({"receipt": first, "result": target}),
                &json!({"receipt": extended["batch"]["receipt"], "result": extended["result"]}),
            ),
            &minimum,
        )?;
        let observed = send(deployment, slot, path, "stream-status", json!({})).await?;
        let mut expected = self.idle(name, 0, 1, false);
        let end = self.end();
        expected["lease"] = json!([dec(1), dec(end - 1), dec(target)]);
        expected["lease_active"] = json!(true);
        self.records.push(
            path,
            STATUS_TYPES,
            "status-leased",
            Observed,
            (&expected, &status(&observed)),
            "none",
        )?;
        let subscription = observed["status"]["identity"].clone();

        // A delayed batch is hidden from a new fetch until its delay passes,
        // then returns under a new receipt.
        let fields = json!({"fetch": fetch, "action": "retry", "delay_ms": DELAY_MS});
        let retried = send(deployment, slot, path, "stream-batch", fields).await?;
        let delayed = Instant::now();
        self.records.push(
            path,
            BATCH_RETRY,
            "batch-retry",
            Committed,
            (
                &json!({"receipt": first, "result": DELAY_MS}),
                &json!({"receipt": retried["batch"]["receipt"], "result": retried["result"]}),
            ),
            &minimum,
        )?;
        let hidden = send(
            deployment,
            slot,
            path,
            "stream-fetch",
            json!({"fetch": identity()?}),
        )
        .await?;
        self.records.push(
            path,
            &[FETCH],
            "fetch-delayed",
            Observed,
            (&Value::Null, &hidden),
            "none",
        )?;
        tokio::time::sleep_until((delayed + Duration::from_millis(DELAY_MS as u64 + 1_000)).into())
            .await;
        let next = send(deployment, slot, path, "stream-fetch", json!({})).await?;
        let expected = json!({
            "records": self.notes(1, &next["records"])?, "lease_ms": LEASE_MS, "fresh": true,
        });
        let mut actual = leased(&next);
        actual["fresh"] = json!(next["receipt"] != first);
        self.records.push(
            path,
            NEXT,
            "next",
            Committed,
            (&expected, &actual),
            &minimum,
        )?;
        let second = text(&next["receipt"])?;
        let target = next["issued_ms"].as_i64().context("lease issue time")? + 60_000;
        let fields = json!({"receipt": second, "expires_ms": target});
        let extended = send(deployment, slot, path, "stream-extend", fields).await?;
        self.records.push(
            path,
            EXTEND,
            "extend",
            Committed,
            (&json!(target), &extended),
            &minimum,
        )?;
        let fields = json!({"receipt": second, "delay_ms": 0});
        let retried = send(deployment, slot, path, "stream-retry", fields).await?;
        self.records.push(
            path,
            RETRY,
            "retry",
            Committed,
            (&json!(0), &retried),
            &minimum,
        )?;

        let fields = json!({"fetch": identity()?, "action": "ack"});
        let acked = send(deployment, slot, path, "stream-batch", fields).await?;
        let expected = json!({
            "records": self.notes(1, &acked["batch"]["records"])?,
            "lease_ms": LEASE_MS,
            "result": "Acknowledged",
        });
        let mut actual = leased(&acked["batch"]);
        actual["result"] = acked["result"].clone();
        self.records.push(
            path,
            BATCH_ACK,
            "batch-ack",
            Committed,
            (&expected, &actual),
            &minimum,
        )?;
        self.checkpoints.insert(name, end - 1);
        // The repeated receipt is already acknowledged; an older receipt of
        // the same generation is obsolete.
        for (step, receipt, result) in [
            (
                "ack-repeat",
                &acked["batch"]["receipt"],
                "AlreadyAcknowledged",
            ),
            ("ack-obsolete", &first, "Obsolete"),
        ] {
            let actual = send(
                deployment,
                slot,
                path,
                "stream-ack",
                json!({"receipt": receipt}),
            )
            .await?;
            self.records.push(
                path,
                ACK,
                step,
                Committed,
                (&json!(result), &actual),
                &minimum,
            )?;
        }

        // Reset past one leased record. Its receipt names the old generation.
        let page = self
            .emit(deployment, slot, path, format!("{name}-c"))
            .await?;
        let held = send(
            deployment,
            slot,
            path,
            "stream-fetch",
            json!({"fetch": identity()?}),
        )
        .await?;
        let expected = json!({"records": self.notes(end, &page["records"])?, "lease_ms": LEASE_MS});
        self.records.push(
            path,
            &[FETCH],
            "fetch-held",
            Committed,
            (&expected, &leased(&held)),
            &minimum,
        )?;
        let receipt = self
            .reset(deployment, slot, path, CHANGE_TYPES, "reset", &subscription)
            .await?;
        let invalid = text(&held["receipt"])?;
        let actual = send(
            deployment,
            slot,
            path,
            "stream-ack",
            json!({"receipt": invalid}),
        )
        .await?;
        let expected = refused("SubscriptionReset", Value::Null);
        self.records.push(
            path,
            REFUSAL,
            "ack-reset",
            Refused,
            (&expected, &actual),
            "none",
        )?;
        self.held.insert(path, (cursor, invalid));

        let after = self.audit;
        let audit = send(
            deployment,
            slot,
            path,
            "stream-audit",
            json!({"after": after}),
        )
        .await?;
        self.audit += 1;
        let expected = json!({
            "records": [{"sequence": dec(self.audit), "principal": PRINCIPAL, "grant": GRANT, "receipt": receipt}],
            "next": dec(self.audit),
            "has_more": false,
        });
        self.records
            .push(path, AUDIT, "audit", Observed, (&expected, &audit), "none")?;
        self.admin(deployment, slot, path, ADMIN, "admin", INITIAL)
            .await?;
        self.contract(deployment, slot, path).await
    }

    /// Inspect the bound resource: stream statistics, its single source
    /// lane, every subscription and the resource's catalog configuration.
    async fn admin(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        symbols: &[&'static str],
        step: &str,
        resource: &str,
    ) -> Result<()> {
        let admin = send(deployment, slot, path, "stream-admin", json!({})).await?;
        let end = self.end();
        let mut readers: Vec<_> = self
            .checkpoints
            .iter()
            .map(|(name, checkpoint)| json!([name, "active", dec(*checkpoint)]))
            .collect();
        readers.sort_by_key(Value::to_string);
        let expected = json!({
            "resource": resource, "revision": "1", "earliest": "1", "end": dec(end), "rows": dec(end - 1),
            "frontier": dec(end - 1), "leases": "0", "expired": "0",
            "sources": [[PRINCIPAL, GRANT, dec(end - 1), false]],
            "readers": readers,
            "bound": {"valid": true, "initial": resource == INITIAL, "successor": resource != INITIAL},
            "configuration": ["active", resource, null],
        });
        let actual = Self::inspect(&admin)?;
        self.records.push(
            path,
            symbols,
            step,
            OutcomeKind::Observed,
            (&expected, &actual),
            "none",
        )
    }

    fn inspect(admin: &Value) -> Result<Value> {
        let stats = &admin["stats"];
        let observation = &stats["observation"];
        let sources: Vec<_> = admin["sources"]["records"]
            .as_array()
            .context("stream sources")?
            .iter()
            .map(|source| {
                json!([
                    source["principal"],
                    source["grant"],
                    source["accepted_through"],
                    source["sealed"]
                ])
            })
            .collect();
        let mut readers: Vec<_> = admin["subscriptions"]["records"]
            .as_array()
            .context("stream subscriptions")?
            .iter()
            .map(|reader| {
                json!([
                    reader["identity"]["name"],
                    reader["state"],
                    reader["checkpoint"]
                ])
            })
            .collect();
        readers.sort_by_key(Value::to_string);
        let configuration = &admin["configuration"];
        Ok(json!({
            "resource": stats["resource"]["id"], "revision": stats["revision"], "earliest": stats["earliest"],
            "end": stats["end"], "rows": stats["rows"], "frontier": observation["retention_frontier"],
            "leases": observation["active_leases"], "expired": observation["expired_subscriptions"],
            "sources": sources,
            "readers": readers,
            "bound": {"valid": admin["valid"], "initial": admin["initial"], "successor": admin["successor"]},
            "configuration": [configuration["state"], configuration["resource"], configuration["last_error"]],
        }))
    }

    /// The probe's compiled binding, grant, definition and limit contract.
    async fn contract(&mut self, deployment: &Deployment, slot: usize, path: Path) -> Result<()> {
        let actual = send(deployment, slot, path, "stream-contract", json!({})).await?;
        let limits = EventLimits::default();
        let expected = json!({
            "family": FAMILY,
            "version": 1,
            "key": "contract",
            "max_definition_bytes": stream::MAX_DEFINITION_BYTES,
            "binding": true,
            "grant": true,
            "definitions": true,
            "limits": {
                "event_bytes": limits.event_bytes(),
                "batch_bytes": limits.batch_bytes(),
                "batch_records": limits.batch_records(),
                "valid": true,
            },
        });
        self.records.push(
            path,
            CONTRACT,
            "contract",
            OutcomeKind::Observed,
            (&expected, &actual),
            "none",
        )
    }

    /// Lose the reply of one committed acknowledgment. Another voter's
    /// status proves the checkpoint advanced.
    async fn lose(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
    ) -> Result<()> {
        let name = path.name();
        self.emit(deployment, slot, path, format!("{name}-d"))
            .await?;
        let checkpoint = self.end() - 1;
        let batch = send(
            deployment,
            slot,
            path,
            "stream-fetch",
            json!({"fetch": identity()?}),
        )
        .await?;
        let call = Call::new(path, "stream-ack", json!({"receipt": batch["receipt"]}))?;
        let upstream = call
            .base(deployment, slot)
            .strip_prefix("http://")
            .context("acknowledgment relay upstream")?;
        let relay = Relay::start(upstream.parse()?).await?;
        relay.arm();
        let lost = call
            .send(deployment, &format!("http://{}", relay.address()))
            .await;
        ensure!(lost.is_err(), "the relay returned the acknowledgment reply");
        relay.settled(1)?;
        let observed = send(deployment, (slot + 1) % 3, path, "stream-status", json!({})).await?;
        ensure!(
            observed["status"]["checkpoint"] == dec(checkpoint),
            "the lost acknowledgment did not commit: {observed}"
        );
        faults.push(path, "commit-reply-lost", &call.identity);
        self.checkpoints.insert(name, checkpoint);
        self.pending.insert(path, call);
        Ok(())
    }

    /// Replay the lost acknowledgment through another voter. The command
    /// ledger returns the sdk path's original result; the stream answers the
    /// handlers' repeated receipt as already acknowledged.
    async fn reconcile(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
    ) -> Result<()> {
        let call = self
            .pending
            .remove(&path)
            .context("missing lost acknowledgment")?;
        let result = call
            .send(deployment, call.base(deployment, (slot + 1) % 3))
            .await?;
        let observed = send(deployment, (slot + 2) % 3, path, "stream-status", json!({})).await?;
        faults.push(path, "same-id-reconciled", &call.identity);
        let replayed = if path == Path::Sdk {
            "Acknowledged"
        } else {
            "AlreadyAcknowledged"
        };
        let checkpoint = self.checkpoints[path.name()];
        let expected =
            json!({"result": replayed, "status": self.idle(path.name(), checkpoint, 1, false)});
        let actual = json!({"result": result, "status": status(&observed)});
        self.records.push(
            path,
            ACK,
            &call.identity,
            OutcomeKind::Committed,
            (&expected, &actual),
            Self::minimum(deployment),
        )
    }
}

impl FamilyDriver for Stream {
    fn entries(&self) -> &'static [&'static str] {
        &["event-stream"]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        [
            DEPLOY,
            CONTRACT,
            PAGE,
            LEASE,
            BATCH_EXTEND,
            STATUS_TYPES,
            BATCH_RETRY,
            NEXT,
            EXTEND,
            RETRY,
            BATCH_ACK,
            ACK,
            CHANGE_TYPES,
            REFUSAL,
            AUDIT,
            ADMIN,
            gc::CONFIGURE,
            gc::SEAL,
            gc::RETIRE,
            gc::SUCCESSOR,
        ]
        .into_iter()
        .flatten()
        .map(|&symbol| (symbol, Path::APPLICATION.to_vec()))
        .collect()
    }

    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.checkpoints = Path::APPLICATION
                .into_iter()
                .map(|path| (path.name(), 0))
                .collect();
            deployment.enroll_probes(Duration::from_secs(30)).await
        })
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
                match phase {
                    Phase::Baseline => self.baseline(deployment, slot, path).await?,
                    Phase::LoseReplies { leader: None } => {
                        self.lose(deployment, slot, path, faults).await?
                    }
                    Phase::Reconcile { joined: None } => {
                        self.reconcile(deployment, slot, path, faults).await?
                    }
                    // The runner schedules this entry's retry cells only.
                    phase => anyhow::bail!("the stream driver has no {phase:?} step"),
                }
            }
            Ok(())
        })
    }

    fn verify_retry_recovery<'a>(
        &'a mut self,
        plan: &'a evidence::Plan,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.recover(plan, deployment, faults))
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        self.records.take(path)
    }
}
