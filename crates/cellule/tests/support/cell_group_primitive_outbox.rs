// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Case 5's outbox and inbox cells on all three public paths.
//!
//! Each path emits one note through `Storage::emit`, waits until the stream
//! accepts it, inspects and re-arms the settled source lane, accepts the
//! delivered record twice in one inbox transaction and prunes that receipt.
//! It then sends one effect command: the payload marker and the lane row
//! commit together, and the lane delivers the payload to the probe's own
//! inbox, which commits its receipt with the business change. The retry
//! scenario loses one committed effect reply per path and replays its original
//! command identity through another voter.
//!
//! The sdk cell also loses the reply to one stream append. The stream leader
//! commits a fourth note's append and drops its reply once, and the source
//! leader, on another voter, must reconcile through the retained receipt: the
//! stream then holds that note once, under its original identity. The append
//! runs between the source and stream cells whichever path emitted the note,
//! and each voter arms it once, so one cut per execution proves it; the native
//! and Axum cells record none. Each path then seals the source lane with one
//! seal operation.
#![allow(clippy::disallowed_methods)] // Outer fixture deadlines run outside all voters.

use super::{
    evidence::OutcomeKind,
    primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record},
    primitive_events::{self as events, identity, send, Call, Records},
    primitive_relay::Relay,
    primitive_stream_cut::Cut,
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::consensus::{ClusterId, NamespaceId, RaftEffectSigningKey};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const EMIT: &[&str] = &["cellule::sdk::Storage::emit"];
const OUTBOX: &[&str] = &[
    "cellule::sdk::Storage::outbox",
    "cellule::sdk::OutboxBlocked",
    "cellule::sdk::OutboxLane",
    "cellule::sdk::OutboxObservation",
    "cellule::sdk::OutboxOptions",
    "cellule::sdk::OutboxPage",
    "cellule::sdk::OutboxRevision",
    "cellule::sdk::storage::OutboxBlocked",
    "cellule::sdk::storage::OutboxLane",
    "cellule::sdk::storage::OutboxObservation",
    "cellule::sdk::storage::OutboxOptions",
    "cellule::sdk::storage::OutboxPage",
    "cellule::sdk::storage::OutboxRevision",
];
const RETRY: &[&str] = &["cellule::sdk::Storage::retry_outbox"];
const RETRY_LANE: &[&str] = &["cellule::sdk::Storage::retry_outbox_lane"];
const ACCEPT: &[&str] = &[
    "cellule::sdk::Storage::inbox",
    "cellule::sdk::storage::Inbox",
    "cellule::sdk::storage::Inbox::accept",
];
const PRUNE: &[&str] = &["cellule::sdk::storage::Inbox::prune_before"];
const SEAL: &[&str] = &["cellule::sdk::Storage::seal"];
const EFFECT_EMIT: &str = "cellule::sdk::CommandContext::emit";
const EFFECT: &[&str] = &[
    EFFECT_EMIT,
    "cellule::sdk::RaftClass::inbox",
    "cellule::sdk::RaftClass::outbox",
    "cellule::sdk::consensus::RaftDeliveryRequest",
    "cellule::sdk::consensus::RaftDeliveryRequest::command_id",
    "cellule::sdk::consensus::RaftDeliveryRequest::encoded",
    "cellule::sdk::consensus::RaftDeliveryRequest::target",
    "cellule::sdk::consensus::RaftDeliveryRequest::verify_receipt",
    "cellule::sdk::consensus::RaftEffectSink",
    "cellule::sdk::consensus::RaftEffectSink::deliver",
    "cellule::sdk::consensus::RaftInbox",
    "cellule::sdk::consensus::RaftInbox::new",
    "cellule::sdk::consensus::RaftNativeEffectSink",
    "cellule::sdk::consensus::RaftNativeEffectSink::new",
    "cellule::sdk::consensus::RaftOutbox",
    "cellule::sdk::consensus::RaftOutbox::binding",
    "cellule::sdk::consensus::RaftOutbox::new",
    "cellule::sdk::consensus::RaftOutboxLimits",
    "cellule::sdk::consensus::RaftOutboxProgress",
];
const TARGET: &[&str] = &[
    "cellule::sdk::consensus::RaftEffectSigningKey",
    "cellule::sdk::consensus::RaftEffectSigningKey::new",
    "cellule::sdk::consensus::RaftEffectSigningKey::verification_key",
    "cellule::sdk::consensus::RaftEffectSourceGrant",
    "cellule::sdk::consensus::RaftEffectSourceGrant::new",
    "cellule::sdk::consensus::RaftEffectTarget",
    "cellule::sdk::consensus::RaftEffectTarget::contract",
    "cellule::sdk::consensus::RaftEffectTarget::definition_digest",
    "cellule::sdk::consensus::RaftEffectTarget::durability",
    "cellule::sdk::consensus::RaftEffectTarget::new",
    "cellule::sdk::consensus::RaftEffectTarget::scope",
    "cellule::sdk::consensus::RaftEffectVerificationKey",
    "cellule::sdk::consensus::RaftEffectVerificationKey::new",
    "cellule::sdk::consensus::RaftEffectVerificationKey::public_bytes",
    // The source grant names the probe's cluster and namespace.
    "cellule::sdk::consensus::ClusterId",
    "cellule::sdk::consensus::ClusterId::bytes",
    "cellule::sdk::consensus::ClusterId::new",
    "cellule::sdk::consensus::NamespaceId",
    "cellule::sdk::consensus::NamespaceId::bytes",
    "cellule::sdk::consensus::NamespaceId::new",
    // Both constructors refuse a malformed id with it.
    "cellule::sdk::consensus::Refusal",
];

/// The fixture's development keys, receiving operation, and the cluster and
/// probe namespace its source grant names, as examples/primitive-coverage
/// declares them.
const SENDER_SEED: [u8; 32] = [61; 32];
const RECEIVER_SEED: [u8; 32] = [62; 32];
const CLUSTER: [u8; 16] = [1; 16];
const PROBE_NAMESPACE: [u8; 16] = [2; 16];
const RECEIVE: &str = "effects-receive";
/// Each path emits one note in the baseline.
const NOTES: i64 = 3;
/// The sdk cell's cut note. Each earlier note settled before the next was
/// emitted, so its append is the source's next binding sequence to the stream
/// cell on lane zero, and the seal's terminal note.
const CUT: i64 = NOTES + 1;
const CUT_KEY: &str = "sdk-lost-append";
const SETTLE: Duration = Duration::from_secs(60);

#[derive(Default)]
pub struct Outbox {
    records: Records,
    pending: BTreeMap<Path, Call>,
    /// The source lane identity every path observed before the seal.
    lane: Option<Value>,
    cut: Option<Cut>,
}

/// The source page once the stream has accepted `settled` notes and none
/// pend. A sealed lane must also report the stream's accepted seal.
async fn settled_page(
    deployment: &Deployment,
    slot: usize,
    path: Path,
    settled: i64,
    sealed: bool,
) -> Result<Value> {
    let deadline = Instant::now() + SETTLE;
    loop {
        let page = send(deployment, slot, path, "outbox", json!({})).await?;
        let lane = &page["lanes"][0];
        let through = lane["revision"]["settled_through"].as_str();
        if page["pending_rows"] == "0"
            && through.and_then(|through| through.parse().ok()) == Some(settled)
            && (!sealed || lane["seal_state"] == "accepted")
        {
            return Ok(page);
        }
        ensure!(
            Instant::now() < deadline,
            "{} source lane did not settle through {settled}: {page}",
            path.name()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The page fields the fixture fixes. Protocol integers are decimal strings.
fn summary(page: &Value) -> Result<Value> {
    let lanes = page["lanes"].as_array().context("outbox lanes")?;
    ensure!(
        lanes.len() == 1,
        "the probe sources one stream lane: {page}"
    );
    let lane = &lanes[0];
    let blocked = page["observation"]["blocked_lanes"]
        .as_array()
        .context("blocked lane counts")?;
    Ok(json!({
        "incarnation": page["incarnation"].is_string(),
        "pending": [page["pending_rows"], page["pending_bytes"], lane["pending_rows"], lane["pending_bytes"]],
        "next": page["next"],
        "oldest": page["observation"]["oldest_pending_age_ms"],
        "reasons": blocked.len(),
        "unblocked": blocked.iter().all(|reason| reason["lanes"] == "0"),
        "status": lane["status"],
        "resource": lane["resource"]["id"],
        "principal": lane["principal"],
        "grant": lane["grant"],
        "settled_through": lane["revision"]["settled_through"],
        "next_sequence": lane["revision"]["next_sequence"],
        "blocked_reason": lane["blocked_reason"],
        "seal_state": lane["seal_state"],
    }))
}

/// One settled lane to E0 under the probe script's owner grant.
fn lane(settled: i64, status: &str, seal_state: Value) -> Value {
    json!({
        "incarnation": true,
        "pending": ["0", "0", "0", "0"],
        "next": null,
        "oldest": null,
        "reasons": 7,
        "unblocked": true,
        "status": status,
        "resource": "00000000000000000000000000000001",
        "principal": "primitive-coverage",
        "grant": "owner",
        "settled_through": settled.to_string(),
        "next_sequence": (settled + 1).to_string(),
        "blocked_reason": null,
        "seal_state": seal_state,
    })
}

/// The receiver applied `payload` once, in lane order, and the lane settled
/// every emitted payload.
fn delivered(payload: &str, sequence: u64, emitted: u64) -> Value {
    json!({
        "result": {"payload": payload, "sequence": sequence},
        "sent": sequence,
        "applied": 1,
        "order": sequence,
        "emitted": emitted,
        "settled": emitted,
        "requires_reconciliation": false,
    })
}

fn target(minimum: &str) -> Result<Value> {
    let key = |seed| -> Result<String> {
        Ok(hex::encode(
            RaftEffectSigningKey::new(seed)?
                .verification_key()
                .public_bytes(),
        ))
    };
    Ok(json!({
        "operation": RECEIVE,
        "durability": minimum,
        "receipt_key": key(RECEIVER_SEED)?,
        "sender_key": key(SENDER_SEED)?,
        "source": {
            "cluster": hex::encode(ClusterId::new(CLUSTER)?.bytes()),
            "namespace": hex::encode(NamespaceId::new(PROBE_NAMESPACE)?.bytes()),
        },
    }))
}

/// Wait through `slot` until the lane settled everything emitted and the
/// receiver applied `payload`. Every delivery attempt of the receiver's
/// command must carry the same signed bytes to the configured target, and
/// one must return a verified receipt.
async fn settle(
    deployment: &Deployment,
    slot: usize,
    payload: &str,
    result: &Value,
) -> Result<(Value, Value)> {
    let deadline = Instant::now() + SETTLE;
    let state = loop {
        let state = events::state(deployment, slot).await?;
        if state["received"][payload]["applied"].is_u64() && state["settled"] == state["emitted"] {
            break state;
        }
        ensure!(
            Instant::now() < deadline,
            "effect {payload} did not settle: {state}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let receiver = &state["received"][payload];
    let (configured, deliveries) = events::effects(deployment).await?;
    let attempts: Vec<_> = deliveries
        .iter()
        .filter(|attempt| attempt["command"] == receiver["command"])
        .collect();
    ensure!(
        attempts
            .iter()
            .any(|attempt| attempt["outcome"]["verified"] == true)
            && attempts.iter().all(|attempt| {
                attempt["encoded_sha256"] == attempts[0]["encoded_sha256"]
                    && ["scope", "definition", "operation", "durability"]
                        .iter()
                        .all(|field| attempt[*field] == configured[*field])
                    && attempt["outcome"]["verified"] != false
            }),
        "effect {payload} for {receiver} lacks one verified delivery identity: {attempts:?}"
    );
    let observed = json!({
        "result": result,
        "sent": state["sent"][payload],
        "applied": receiver["applied"],
        "order": receiver["order"],
        "emitted": state["emitted"],
        "settled": state["settled"],
        "requires_reconciliation": state["requires_reconciliation"],
    });
    let target = json!({
        "operation": configured["operation"],
        "durability": configured["durability"],
        "receipt_key": configured["receipt_key"],
        "sender_key": configured["sender_key"],
        "source": configured["source"],
    });
    Ok((observed, target))
}

impl Outbox {
    async fn baseline(&mut self, deployment: &Deployment, slot: usize, path: Path) -> Result<()> {
        use OutcomeKind::{Committed, Observed};
        let minimum = deployment.configuration.minimum.as_str();
        let note = format!("{}-note", path.name());
        let emitted = send(deployment, slot, path, "emit", json!({"key": note})).await?;
        let records = &mut self.records;
        records.push(
            path,
            EMIT,
            "emit",
            Committed,
            (&json!({"key": note}), &emitted),
            minimum,
        )?;

        let settled = i64::try_from(slot)? + 1;
        let page = settled_page(deployment, slot, path, settled, false).await?;
        let identity = &page["lanes"][0]["revision"]["lane"];
        ensure!(
            identity.is_string() && self.lane.get_or_insert_with(|| identity.clone()) == identity,
            "paths observe different source lanes: {page}"
        );
        let expected = lane(settled, "pending", Value::Null);
        records.push(
            path,
            OUTBOX,
            "outbox",
            Observed,
            (&expected, &summary(&page)?),
            "none",
        )?;

        let retried = send(deployment, slot, path, "retry", json!({})).await?;
        let expected = json!({"retried": true});
        records.push(
            path,
            RETRY,
            "retry",
            Committed,
            (&expected, &retried),
            minimum,
        )?;
        // Nothing pends, so the current revision re-arms nothing.
        let revision = json!({"revision": page["lanes"][0]["revision"]});
        let rearmed = send(deployment, slot, path, "retry-lane", revision).await?;
        let expected = json!({"retried": false});
        records.push(
            path,
            RETRY_LANE,
            "retry-lane",
            Committed,
            (&expected, &rearmed),
            minimum,
        )?;

        let accepted = send(deployment, slot, path, "accept", json!({"key": note})).await?;
        ensure!(
            accepted["id"].as_str().is_some_and(|id| !id.is_empty()),
            "accepted record lacks its event identity: {accepted}"
        );
        let receipt = json!({"key": accepted["key"], "first": accepted["first"], "repeat": accepted["repeat"]});
        let expected = json!({"key": note, "first": true, "repeat": false});
        records.push(
            path,
            ACCEPT,
            "accept",
            Committed,
            (&expected, &receipt),
            minimum,
        )?;
        let pruned = send(deployment, slot, path, "prune", json!({})).await?;
        let expected = json!({"pruned": 1});
        records.push(
            path,
            PRUNE,
            "prune",
            Committed,
            (&expected, &pruned),
            minimum,
        )?;

        let call = Call::effect(path, &format!("{}-effect", path.name()))?;
        let result = call.send(deployment, call.base(deployment, slot)).await?;
        let (observed, configured) =
            settle(deployment, (slot + 1) % 3, call.payload()?, &result).await?;
        let sequence = u64::try_from(slot)? + 1;
        let expected = delivered(call.payload()?, sequence, sequence);
        records.push(
            path,
            EFFECT,
            "effect",
            Committed,
            (&expected, &observed),
            minimum,
        )?;
        records.push(
            path,
            TARGET,
            "target",
            Observed,
            (&target(minimum)?, &configured),
            "none",
        )
    }

    /// Every path seals the source lane with one operation, so the later
    /// paths replay the first seal. The stream must accept the terminal note.
    async fn seal(&mut self, deployment: &Deployment) -> Result<()> {
        let operation = identity()?;
        let expected = json!({
            "seal": {"lane": self.lane.clone().context("unobserved source lane")?, "operation": operation, "terminal": CUT},
            "page": lane(CUT, "sealed", json!("accepted")),
        });
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let status = send(deployment, slot, path, "seal", json!({"seal": operation})).await?;
            let page = settled_page(deployment, slot, path, CUT, true).await?;
            let observed = json!({"seal": status, "page": summary(&page)?});
            self.records.push(
                path,
                SEAL,
                "seal",
                OutcomeKind::Committed,
                (&expected, &observed),
                &deployment.configuration.minimum,
            )?;
        }
        Ok(())
    }

    /// Arm the probe and stream leaders for the cut note's append, emit it
    /// through the sdk path and wait until the stream leader committed the
    /// append and dropped its reply.
    async fn lose_append(&mut self, deployment: &Deployment, faults: &mut Faults) -> Result<()> {
        let page = settled_page(deployment, 0, Path::Sdk, NOTES, false).await?;
        ensure!(
            page["lanes"][0]["revision"]["dispatch_generation"]
                .as_str()
                .and_then(|generation| generation.parse().ok())
                == Some(NOTES),
            "a baseline note was dispatched more than once, so the cut append's binding sequence is unknown: {page}"
        );
        let cut = Cut::arm(deployment, CUT).await?;
        let note = json!({"key": CUT_KEY});
        let emitted = send(deployment, 0, Path::Sdk, "emit", note.clone()).await?;
        ensure!(emitted == note, "the cut note was not emitted: {emitted}");
        cut.dropped(deployment).await?;
        faults.push(Path::Sdk, "stream-append-reply-lost", &cut.subject);
        self.cut = Some(cut);
        Ok(())
    }

    async fn lose(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
    ) -> Result<()> {
        let call = Call::effect(path, &format!("lost-{}", path.name()))?;
        let upstream = call
            .base(deployment, slot)
            .strip_prefix("http://")
            .context("effect relay upstream")?;
        let relay = Relay::start(upstream.parse()?).await?;
        relay.arm();
        let lost = call
            .send(deployment, &format!("http://{}", relay.address()))
            .await;
        ensure!(lost.is_err(), "the relay returned the effect reply");
        relay.settled(1)?;
        // The committed payload marker independently proves the commit.
        let state = events::state(deployment, (slot + 1) % 3).await?;
        ensure!(
            state["sent"][call.payload()?].is_u64(),
            "the lost effect command did not commit: {state}"
        );
        faults.push(path, "commit-reply-lost", &call.identity);
        self.pending.insert(path, call);
        Ok(())
    }

    /// Replay the lost command through another voter. The original receipt
    /// returns, the lane holds no second row and the receiver applied once.
    async fn recover(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
    ) -> Result<()> {
        let call = self
            .pending
            .remove(&path)
            .context("missing lost effect command")?;
        let replay = (slot + 1) % 3;
        let result = call.send(deployment, call.base(deployment, replay)).await?;
        let (observed, _) = settle(deployment, (slot + 2) % 3, call.payload()?, &result).await?;
        faults.push(path, "same-id-reconciled", &call.identity);
        let emitted = 2 * Path::APPLICATION.len() as u64;
        let sequence = Path::APPLICATION.len() as u64 + 1 + u64::try_from(slot)?;
        self.records.push(
            path,
            &[EFFECT_EMIT],
            &call.identity,
            OutcomeKind::Committed,
            (&delivered(call.payload()?, sequence, emitted), &observed),
            &deployment.configuration.minimum,
        )
    }

    /// The source settles the cut note without a second append, and the
    /// stream holds the note once under its original identity.
    async fn reconcile_append(
        &mut self,
        deployment: &Deployment,
        faults: &mut Faults,
    ) -> Result<()> {
        let cut = self.cut.take().context("missing lost stream append")?;
        settled_page(deployment, 0, Path::Sdk, CUT, false).await?;
        cut.reconciled(deployment).await?;
        let lane = self
            .lane
            .as_ref()
            .and_then(Value::as_str)
            .context("unobserved source lane")?;
        let accepted = send(deployment, 0, Path::Sdk, "accept", json!({"key": CUT_KEY})).await?;
        // A stream record's identity names its source lane and sequence.
        let expected = json!({
            "key": CUT_KEY,
            "id": format!("v1:{lane}:{CUT}"),
            "copies": 1,
            "first": true,
            "repeat": false,
        });
        self.records.push(
            Path::Sdk,
            EMIT,
            &cut.subject,
            OutcomeKind::Committed,
            (&expected, &accepted),
            &deployment.configuration.minimum,
        )?;
        faults.push(Path::Sdk, "stream-append-receipt-replayed", &cut.subject);
        Ok(())
    }
}

impl FamilyDriver for Outbox {
    fn entries(&self) -> &'static [&'static str] {
        &["outbox-inbox"]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        [
            EMIT, OUTBOX, RETRY, RETRY_LANE, ACCEPT, PRUNE, SEAL, EFFECT, TARGET,
        ]
        .into_iter()
        .flatten()
        .map(|&symbol| (symbol, Path::APPLICATION.to_vec()))
        .collect()
    }

    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { deployment.enroll_probes(Duration::from_secs(30)).await })
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let paths = Path::APPLICATION.into_iter().enumerate();
            match phase {
                Phase::Baseline => {
                    for (slot, path) in paths {
                        self.baseline(deployment, slot, path).await?;
                    }
                }
                Phase::LoseReplies { leader: None } => {
                    self.lose_append(deployment, faults).await?;
                    for (slot, path) in paths {
                        self.lose(deployment, slot, path, faults).await?;
                    }
                }
                // The seal closes the lane, so it follows the cut note.
                Phase::Reconcile { joined: None } => {
                    for (slot, path) in paths {
                        self.recover(deployment, slot, path, faults).await?;
                    }
                    self.reconcile_append(deployment, faults).await?;
                    self.seal(deployment).await?;
                }
                // The runner schedules this entry's retry cells only.
                phase => anyhow::bail!("the outbox driver has no {phase:?} step"),
            }
            Ok(())
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        self.records.take(path)
    }
}
