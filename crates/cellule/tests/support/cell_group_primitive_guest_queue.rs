// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Packaged guest Queue retry: a lost publish reply, application-key replay,
//! the exact `__queueSend` receipt, and both brokers' pinned settlement of
//! every delivery the guest recorded.
#![allow(clippy::disallowed_methods)] // The runner owns these settlement deadlines.

use super::{
    evidence,
    primitive_guest_sql::hex_bytes,
    primitive_guest_storage::{observe_rf3, read_reply},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::{application::encode_rpc, engine_api::RpcData, native::clone::StructuredValue};
use evidence::{EventEvidence, GuestQueueEvidence, Outcome, OutcomeKind};
use reqwest::{Client, RequestBuilder, StatusCode};
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const JAVASCRIPT: &str = "javascript-queue";
const PYTHON: &str = "python-queue";
const QUEUE: &str = "primitive-guest-q0";
const NEIGHBOR_QUEUE: &str = "primitive-guest-q1";
const DEAD_LETTERS: &str = "primitive-dlq0";
const NEIGHBOR_DEAD_LETTERS: &str = "primitive-dlq1";
const PATH: &str = "/queue-retry/";
const NEIGHBOR_PATH: &str = "/queue-retry/neighbor/";
const ALL: [&str; 4] = ["ack", "retry", "retry-all", "ack-all"];
/// Each public symbol with the recorded delivery decisions it settled. The
/// send settles none; its record is the original publish's exact receipt.
const JAVASCRIPT_SYMBOLS: [(&str, &[&str]); 3] = [
    ("@cellule/sdk::Context.queue().send", &[]),
    ("@cellule/sdk::Application.queue", &ALL),
    ("@cellule/sdk::Context.settle", &ALL),
];
const PYTHON_SYMBOLS: [(&str, &[&str]); 5] = [
    ("cellule.Context.queue().send", &[]),
    ("cellule.Message.ack", &["ack"]),
    ("cellule.Message.retry", &["retry"]),
    ("cellule.Batch.retry_all", &["retry-all"]),
    ("cellule.Batch.ack_all", &["ack-all"]),
];
/// The source queue's batches in delivery order: the original is acknowledged
/// beside a message retried to exhaustion, whose second delivery shares its
/// batch with an acknowledged filler. A pair is then retried and acknowledged
/// as whole batches.
const DELIVERIES: [&[(&str, u64, &str)]; 4] = [
    &[("original", 1, "ack"), ("dead", 1, "retry")],
    &[("dead", 2, "retry"), ("filler", 1, "ack")],
    &[
        ("pair-first", 1, "retry-all"),
        ("pair-second", 1, "retry-all"),
    ],
    &[("pair-first", 2, "ack-all"), ("pair-second", 2, "ack-all")],
];
const NEIGHBOR_DELIVERIES: [&[(&str, u64, &str)]; 2] = [
    &[("neighbor-a", 1, "retry"), ("neighbor-b", 1, "retry")],
    &[("neighbor-a", 2, "retry"), ("neighbor-b", 2, "retry")],
];
/// Each batch fills when its second member becomes ready, so no delivery
/// waits for the batch timeout; a dead letter then moves between brokers.
/// The deadline bounds each settlement wait.
const SETTLE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);

pub(super) fn targets(execution: &evidence::Execution) -> bool {
    execution
        .cells()
        .iter()
        .any(|cell| matches!(cell.context().entry.as_str(), JAVASCRIPT | PYTHON))
}

/// Without a plan, refuse records that differ from an entry's inventory
/// symbols or a settlement symbol that no planned delivery exercises.
pub fn check() -> Result<()> {
    for (entry, symbols) in [
        (JAVASCRIPT, &JAVASCRIPT_SYMBOLS[..]),
        (PYTHON, &PYTHON_SYMBOLS[..]),
    ] {
        let recorded: BTreeSet<_> = symbols
            .iter()
            .map(|(symbol, _)| (*symbol).to_owned())
            .collect();
        ensure!(
            recorded == evidence::inventory_symbols(entry)?,
            "the guest Queue driver records other symbols than {entry}"
        );
        ensure!(
            symbols.iter().all(|(_, decisions)| decisions.is_empty()
                || DELIVERIES
                    .iter()
                    .flat_map(|batch| batch.iter())
                    .any(|(_, _, decision)| decisions.contains(decision))),
            "a {entry} settlement symbol has no planned delivery"
        );
    }
    Ok(())
}

pub(super) async fn run(mut execution: evidence::Execution) -> Result<()> {
    let [cell] = execution.cells() else {
        anyhow::bail!("guest Queue retry requires one exact cell");
    };
    let context = cell.context();
    let config = cell.configuration();
    let symbols: &[(&str, &[&str])] = match (context.entry.as_str(), config.feature.as_str()) {
        (JAVASCRIPT, "javascript") => &JAVASCRIPT_SYMBOLS,
        (PYTHON, "python") => &PYTHON_SYMBOLS,
        _ => anyhow::bail!("unsupported guest Queue runtime"),
    };
    ensure!(
        context.scenario == "retry"
            && config.backend == "cell-group-raft"
            && config.path == "sdk"
            && config.provider == "none"
            && matches!(config.namespace.as_str(), "managed" | "unmanaged")
            && matches!(config.image.as_str(), "materialized" | "extents")
            && matches!(config.minimum.as_str(), "quorum" | "s3")
            && matches!(config.occupancy, 1 | 2),
        "unsupported guest Queue retry profile"
    );
    let neighbor = config.occupancy == 2;
    let mut slots = execution.plan().slots.clone();
    slots.sort_by_key(|slot| slot.slot);
    ensure!(
        slots.len() == 3
            && slots
                .iter()
                .enumerate()
                .all(|(index, slot)| slot.slot == index as u64 && slot.role == "voter"),
        "guest Queue retry needs three independent voters"
    );
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()?;
    let token = evidence::read_runner_token()?;
    let token = token.trim();
    let endpoint = |slot: usize| slots[slot].endpoints.public.as_str();
    let publish = |base: &str, path: &str, id: &str, settle: &str| {
        client
            .post(format!("{base}{path}publish"))
            .json(&json!({"id": id, "settle": settle}))
    };
    let observe = |slot: usize, stage: &str| {
        client
            .get(format!(
                "{}/queue-retry/{stage}",
                slots[slot].endpoints.observation
            ))
            .bearer_auth(token)
    };
    let record = |id: &str, settle: &str| json!({"id": id, "settle": settle});
    let mut progress = Progress {
        client: &client,
        guest: endpoint(0),
        observation: &slots[1].endpoints.observation,
        token,
        neighbor,
        recorded: BTreeMap::new(),
    };

    // The neighbor's pair exhausts into the second dead-letter queue while the
    // original runs, so every group holds the configured occupancy.
    if neighbor {
        for id in ["neighbor-a", "neighbor-b"] {
            read_reply(
                publish(endpoint(2), NEIGHBOR_PATH, id, "retry")
                    .send()
                    .await?,
                StatusCode::OK,
                &record(id, "retry"),
            )
            .await?;
        }
    }
    // The original's exact child is the fresh source's first send.
    read_reply(
        observe(1, "before-write").send().await?,
        StatusCode::OK,
        &json!({"source_absent": true, "target_absent": true}),
    )
    .await?;
    let upstream = endpoint(0)
        .strip_prefix("http://")
        .context("expected a numeric HTTP endpoint")?
        .parse()?;
    let relay = Relay::start(upstream).await?;
    relay.arm();
    let lost = publish(
        &format!("http://{}", relay.address()),
        PATH,
        "original",
        "ack",
    )
    .send()
    .await
    .err()
    .context("the original Queue publish reply reached the caller")?;
    ensure!(
        !lost.is_timeout(),
        "the caller timed out instead of observing the dropped reply"
    );
    relay.settled(1)?;
    // Each batch fills when its second member becomes ready, so none waits for
    // the batch timeout. The retried message completes the original's batch.
    read_reply(
        publish(endpoint(1), PATH, "dead", "retry").send().await?,
        StatusCode::OK,
        &record("dead", "retry"),
    )
    .await?;
    // The filler completes the retried message's second batch. Sending it
    // only after the broker commits that retry fixes the batch order: the
    // broker leases by visibility time, then sequence, and its clock never
    // rewinds.
    progress
        .until("the broker did not commit the first retry", |sample| {
            matches!(
                sample.queues[QUEUE].as_array().map(Vec::as_slice),
                Some([message]) if message["attempts"] == 1 && message["state"] == "visible"
            )
        })
        .await?;
    read_reply(
        publish(endpoint(1), PATH, "filler", "ack").send().await?,
        StatusCode::OK,
        &record("filler", "ack"),
    )
    .await?;
    let original = get(observe(1, "original")).await?;
    let reply = &original["reply"];
    ensure!(
        hex_bytes(&original["client"], 16)
            && original["client"]
                .as_str()
                .is_some_and(|client| client.starts_with("52434231"))
            && original["sequence"] == 1
            && original["minimum"] == config.minimum.as_str()
            && hex_bytes(&original["source_incarnation"], 16)
            && hex_bytes(&original["target_incarnation"], 16)
            && hex_bytes(&original["result_sha256"], 32)
            && reply.as_object().is_some_and(|reply| reply.len() == 3)
            && reply["backlogCount"] == 1
            && reply["backlogBytes"] == 32
            && reply["oldestMessageTimestamp"]
                .as_u64()
                .is_some_and(|at| at > 0),
        "the original guest publish lacks its exact Queue receipt: {original}"
    );
    let expected_result = send_result_sha256(reply)?;
    ensure!(
        original["result_sha256"] == expected_result.as_str(),
        "the stored Queue send result is not the broker's reply"
    );
    // Another voter replays the original by its application key without a second send.
    read_reply(
        publish(endpoint(2), PATH, "original", "ack").send().await?,
        StatusCode::OK,
        &record("original", "ack"),
    )
    .await?;
    read_reply(
        publish(endpoint(1), PATH, "original", "retry")
            .send()
            .await?,
        StatusCode::CONFLICT,
        &json!({"error": "operation identity conflict"}),
    )
    .await?;
    read_reply(
        observe(1, "changed-input").send().await?,
        StatusCode::OK,
        &json!({"code": "CommandConflict"}),
    )
    .await?;
    // The pair forms its own batch only after the retried message is gone.
    progress
        .until("the retried message was not dead-lettered", |sample| {
            sample.queues[DEAD_LETTERS]
                .as_array()
                .is_some_and(|messages| !messages.is_empty())
        })
        .await?;
    for id in ["pair-first", "pair-second"] {
        read_reply(
            publish(endpoint(1), PATH, id, "batch").send().await?,
            StatusCode::OK,
            &record(id, "batch"),
        )
        .await?;
    }
    let Sample {
        source,
        sibling,
        queues,
    } = progress
        .until("guest Queue settlement did not complete", |sample| {
            let delivered = |state: &Value, plan: &[&[(&str, u64, &str)]]| {
                state["deliveries"]
                    .as_array()
                    .is_some_and(|batches| batches.len() >= plan.len())
            };
            let drained = |queue: &str, dead: &str| {
                sample.queues[queue].as_array().is_some_and(Vec::is_empty)
                    && sample.queues[dead]
                        .as_array()
                        .is_some_and(|messages| !messages.is_empty())
            };
            delivered(&sample.source, &DELIVERIES)
                && drained(QUEUE, DEAD_LETTERS)
                && sample.sibling.as_ref().is_none_or(|sibling| {
                    delivered(sibling, &NEIGHBOR_DELIVERIES)
                        && drained(NEIGHBOR_QUEUE, NEIGHBOR_DEAD_LETTERS)
                })
        })
        .await?;
    progress.report(QUEUE, &source["deliveries"]);
    if let Some(sibling) = &sibling {
        progress.report(NEIGHBOR_QUEUE, &sibling["deliveries"]);
    }
    let published = json!([
        record("original", "ack"),
        record("dead", "retry"),
        record("filler", "ack"),
        record("pair-first", "batch"),
        record("pair-second", "batch"),
    ]);
    ensure!(
        source["published"] == published,
        "the guest published other messages: {source}"
    );
    let deliveries = &source["deliveries"];
    ensure!(
        *deliveries == planned(&DELIVERIES, deliveries)?,
        "the guest deliveries differ from their settlement plan: {deliveries}"
    );
    dead_letters(&queues[DEAD_LETTERS], QUEUE, deliveries, &["dead"])?;
    ensure!(
        queues[QUEUE] == json!([]),
        "the source queue kept a settled message"
    );
    let mut recorded = Map::from_iter([(QUEUE.to_owned(), deliveries.clone())]);
    match &sibling {
        Some(sibling) => {
            let deliveries = &sibling["deliveries"];
            ensure!(
                sibling["published"]
                    == json!([record("neighbor-a", "retry"), record("neighbor-b", "retry")])
                    && *deliveries == planned(&NEIGHBOR_DELIVERIES, deliveries)?
                    && queues[NEIGHBOR_QUEUE] == json!([]),
                "the neighbor queue differs from its settlement plan: {sibling} {queues}"
            );
            dead_letters(
                &queues[NEIGHBOR_DEAD_LETTERS],
                NEIGHBOR_QUEUE,
                deliveries,
                &["neighbor-a", "neighbor-b"],
            )?;
            recorded.insert(NEIGHBOR_QUEUE.to_owned(), deliveries.clone());
        }
        None => ensure!(
            queues[NEIGHBOR_QUEUE].is_null() && queues[NEIGHBOR_DEAD_LETTERS].is_null(),
            "a single-cell run created the neighbor queues: {queues}"
        ),
    }
    let verified = get(observe(2, "original")).await?;
    ensure!(
        verified == original,
        "another voter read a different original Queue receipt: {verified}"
    );
    let groups = observe_rf3(&client, &slots, token, config, &["queue", "dlq"]).await?;
    eprintln!(
        "guest Queue checked keyed replay, the exact send receipt and settlement in {}, {} and {}",
        groups[0].history, groups[1].history, groups[2].history
    );

    let identity = format!(
        "queue-send/{}/1",
        original["client"].as_str().context("receipt client")?
    );
    let minimum = config.minimum.clone();
    let published_sha256 = evidence::sha256(&serde_json::to_vec(&published)?);
    let queues_sha256 = evidence::sha256(&serde_json::to_vec(&queues)?);
    let settled = deliveries
        .as_array()
        .context("guest deliveries")?
        .iter()
        .flat_map(|batch| batch.as_array().into_iter().flatten())
        .collect::<Vec<_>>();
    let ledger = &mut execution.cells_mut()[0];
    let voters: Vec<_> = slots.iter().map(|slot| slot.process.as_str()).collect();
    for group in groups {
        ledger.group(&group.history, &voters, u64::from(group.cells))?;
    }
    // The first observer read the receipt right after the loss; the second
    // reads it again beside the settled brokers.
    let witness =
        |slot: usize, receipt: &Value, settlement: Option<Value>| EventEvidence::GuestQueue {
            guest_queue: GuestQueueEvidence {
                observer: slots[slot].process.clone(),
                receipt: receipt.clone(),
                settlement,
            },
        };
    ledger.event_with_evidence(
        "commit-reply-lost",
        &[&identity],
        Some(witness(1, &original, None)),
    )?;
    let settlement = json!({"deliveries": recorded, "queues": queues});
    ledger.event_with_evidence(
        "same-id-reconciled",
        &[&identity],
        Some(witness(2, &verified, Some(settlement))),
    )?;
    let outcome = |kind, result_sha256: &str, state_sha256: &str| Outcome {
        outcome: kind,
        result_sha256: result_sha256.to_owned(),
        state_sha256: state_sha256.to_owned(),
        error_code: None,
        checkpoints: None,
    };
    for &(symbol, decisions) in symbols {
        if decisions.is_empty() {
            let observed = original["result_sha256"]
                .as_str()
                .context("receipt result digest")?;
            ledger.record(
                symbol,
                &format!("{identity}/{symbol}"),
                outcome(OutcomeKind::Committed, &expected_result, &published_sha256),
                outcome(OutcomeKind::Committed, observed, &published_sha256),
                &minimum,
                0,
            )?;
            continue;
        }
        let selected: Vec<_> = settled
            .iter()
            .filter(|delivery| {
                delivery["decision"]
                    .as_str()
                    .is_some_and(|decision| decisions.contains(&decision))
            })
            .collect();
        let result = evidence::sha256(&serde_json::to_vec(&selected)?);
        let settlement = outcome(OutcomeKind::Observed, &result, &queues_sha256);
        ledger.record(
            symbol,
            &format!("queue-settlement/{QUEUE}/{symbol}"),
            settlement.clone(),
            settlement,
            "none",
            0,
        )?;
    }
    execution.finish()?;
    Ok(())
}

async fn get(request: RequestBuilder) -> Result<Value> {
    Ok(request.send().await?.error_for_status()?.json().await?)
}

/// One poll of the guest states and every broker's pinned peek.
struct Sample {
    source: Value,
    sibling: Option<Value>,
    queues: Value,
}

/// Polls the guest Queue settlement. The first poll that shows a recorded
/// batch bounds that batch's dispatch from above.
struct Progress<'a> {
    client: &'a Client,
    guest: &'a str,
    observation: &'a str,
    token: &'a str,
    neighbor: bool,
    recorded: BTreeMap<(&'static str, usize), u64>,
}

impl Progress<'_> {
    /// Poll until `done` accepts a sample, within the settlement deadline.
    async fn until(&mut self, failure: &str, done: impl Fn(&Sample) -> bool) -> Result<Sample> {
        let started = Instant::now();
        loop {
            let state = |path: &str| self.client.get(format!("{}{path}state", self.guest));
            let source = get(state(PATH)).await?;
            let sibling = if self.neighbor {
                Some(get(state(NEIGHBOR_PATH)).await?)
            } else {
                None
            };
            let peeks = self
                .client
                .get(format!("{}/queue-retry/settlement", self.observation))
                .bearer_auth(self.token);
            let queues = get(peeks).await?;
            let at = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
            for (queue, state) in [(QUEUE, Some(&source)), (NEIGHBOR_QUEUE, sibling.as_ref())] {
                let batches = state
                    .and_then(|state| state["deliveries"].as_array())
                    .map_or(0, Vec::len);
                for batch in 0..batches {
                    self.recorded.entry((queue, batch)).or_insert(at);
                }
            }
            let sample = Sample {
                source,
                sibling,
                queues,
            };
            if done(&sample) {
                return Ok(sample);
            }
            ensure!(
                started.elapsed() < SETTLE,
                "{failure}: {} {}",
                sample.source,
                sample.queues
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// Print, beside the evidence, how long each batch waited at most after
    /// its later first delivery became ready. Members that one settlement
    /// retried become ready together.
    fn report(&self, queue: &'static str, deliveries: &Value) {
        for (index, batch) in deliveries.as_array().into_iter().flatten().enumerate() {
            let Some(recorded) = self.recorded.get(&(queue, index)) else {
                continue;
            };
            let ready = batch
                .as_array()
                .into_iter()
                .flatten()
                .filter(|delivery| delivery["attempts"] == 1)
                .filter_map(|delivery| delivery["timestamp_ms"].as_u64())
                .max();
            match ready {
                Some(ready) => eprintln!(
                    "guest Queue {queue} batch {index}: ready {ready} ms, recorded by {recorded} ms, \
                     dispatched within {} ms",
                    recorded.saturating_sub(ready)
                ),
                None => eprintln!(
                    "guest Queue {queue} batch {index}: retried together, recorded by {recorded} ms"
                ),
            }
        }
    }
}

/// The stored `__queueSend` result for `reply`: the broker's structured reply
/// in the named-binding reply frame.
fn send_result_sha256(reply: &Value) -> Result<String> {
    let RpcData::Structured(bytes) = encode_rpc(&StructuredValue::from_json(reply.clone())?)?
    else {
        anyhow::bail!("expected a structured Queue send reply");
    };
    let mut framed = b"CRPC\x01\x02\x02".to_vec();
    framed.extend_from_slice(&u32::try_from(bytes.len())?.to_le_bytes());
    framed.extend_from_slice(&bytes);
    Ok(evidence::sha256(&framed))
}

/// `plan` with each publish's message ID and timestamp from its first
/// delivery. A message keeps both across attempts.
fn planned(plan: &[&[(&str, u64, &str)]], observed: &Value) -> Result<Value> {
    let mut messages = BTreeMap::new();
    for delivery in observed
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|batch| batch.as_array().into_iter().flatten())
    {
        let id = delivery["id"].as_str().context("delivered publish ID")?;
        messages.entry(id).or_insert_with(|| {
            (
                delivery["message"].clone(),
                delivery["timestamp_ms"].clone(),
            )
        });
    }
    let distinct: BTreeSet<_> = messages
        .values()
        .filter_map(|(message, _)| message.as_str())
        .collect();
    ensure!(
        distinct.len() == messages.len(),
        "guest deliveries reuse or omit a message ID: {observed}"
    );
    let batches = plan
        .iter()
        .map(|batch| {
            batch
                .iter()
                .map(|&(id, attempts, decision)| {
                    let (message, timestamp) = messages
                        .get(id)
                        .with_context(|| format!("no delivery of {id}: {observed}"))?;
                    Ok(json!({
                        "message": message, "id": id, "attempts": attempts,
                        "timestamp_ms": timestamp, "decision": decision,
                    }))
                })
                .collect::<Result<Vec<_>>>()
                .map(Value::from)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Value::from(batches))
}

/// Each exhausted publish arrives once in the dead-letter broker under its
/// original message ID, payload and content type, with its source as provenance.
fn dead_letters(observed: &Value, source: &str, deliveries: &Value, ids: &[&str]) -> Result<()> {
    let messages = observed.as_array().context("dead-letter peek")?;
    ensure!(
        messages.len() == ids.len(),
        "{source} dead-lettered other messages: {observed}"
    );
    for &id in ids {
        let message = deliveries
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|batch| batch.as_array().into_iter().flatten())
            .find(|delivery| delivery["id"] == id)
            .map(|delivery| &delivery["message"])
            .context("dead-lettered publish was never delivered")?;
        let copy = messages
            .iter()
            .find(|copy| copy["id"] == *message)
            .with_context(|| format!("{id} is missing from the dead letters of {source}"))?;
        let transfer = &copy["provenance"]["transferId"];
        ensure!(
            transfer
                .as_str()
                .is_some_and(|transfer| !transfer.is_empty()),
            "dead letter {id} lacks its transfer identity"
        );
        let payload = serde_json::to_vec(&json!({"id": id, "settle": "retry"}))?;
        let expected = json!({
            "id": message, "bodyBase64": STANDARD.encode(&payload), "contentType": "json",
            "size": payload.len(), "attempts": 0, "state": "visible", "transferTarget": null,
            "deadLetterSource": source,
            "provenance": {"sourceQueue": source, "transferId": transfer, "kind": null, "targetQueue": null},
        });
        let projection: Map<_, _> = expected
            .as_object()
            .into_iter()
            .flatten()
            .map(|(key, _)| (key.clone(), copy[key].clone()))
            .collect();
        ensure!(
            Value::Object(projection) == expected,
            "dead letter {id} lost its original identity, payload or provenance: {copy}"
        );
    }
    Ok(())
}
