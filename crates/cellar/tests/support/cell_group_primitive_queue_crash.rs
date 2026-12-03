// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The whole broker lease survives when its owner dies with partial callback decisions.
use super::{deliveries_on, drain, message_row, peek, DeliveredBatch, Operation, Queue};
use crate::{
    evidence::{OutcomeKind, Plan, Platform},
    primitive_driver::{Deployment, Faults, Path},
    primitive_lab::{Action, Lab},
    primitive_leader::{select_leader, settled},
};
use anyhow::{ensure, Context as _, Result};
use base64::Engine as _;
use serde_json::{json, Value};
use std::time::Duration;

const GROUP: &str = "queue";
const QUEUE: &str = "primitive-q0";
const DLQ: &str = "primitive-dlq0";
const ACK: &str = "crash-batch/ack";
const RETRY: &str = "crash-batch/retry";
const ACK_SYMBOL: &str = "cellar::sdk::queue::Message::ack";
const RETRY_SYMBOL: &str = "cellar::sdk::queue::Message::retry";

fn batch<'a>(
    batches: &'a [DeliveredBatch],
    settlement: &str,
    attempt: u16,
) -> Result<Option<&'a DeliveredBatch>> {
    let mut matches = batches.iter().filter(|batch| {
        batch.settlement == settlement && batch.messages.iter().any(|message| message.body == ACK)
    });
    let Some(found) = matches.next() else {
        return Ok(None);
    };
    ensure!(
        matches.next().is_none()
            && found.queue == QUEUE
            && found.messages.len() == 2
            && found.messages[0].body == ACK
            && found.messages[1].body == RETRY
            && found
                .messages
                .iter()
                .all(|message| message.attempts == attempt),
        "the two original Queue members did not share one {settlement} lease at attempt {attempt}"
    );
    Ok(Some(found))
}

fn lease(rows: &[Value], batch: &DeliveredBatch, generation: u16) -> Result<i64> {
    let mut expiry = None;
    for (record, body) in batch.messages.iter().zip([ACK, RETRY]) {
        let row = message_row(rows, body)?;
        let expires = row["lease"]["expiresAt"].as_i64().context("lease expiry")?;
        ensure!(
            row["id"] == record.identity
                && record.content_type == "text"
                && row["deliveryAttempts"] == generation
                && row["lease"]["generation"] == generation
                && row["lease"]["active"] == true
                && expires > batch.wall_ms
                && expiry.is_none_or(|prior| prior == expires),
            "wrong Queue lease for {body}: {row}"
        );
        expiry = Some(expires);
    }
    expiry.context("both crash batch leases were observed")
}

async fn wait_delivery(
    deployment: &Deployment,
    owner: usize,
    attempt: u16,
    budget: Duration,
) -> Result<Vec<DeliveredBatch>> {
    tokio::time::timeout(budget, async {
        loop {
            let observed = deliveries_on(deployment, owner).await?;
            if batch(&observed, "crash-held", attempt)?.is_some() {
                return Ok(observed);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .with_context(|| format!("Queue owner {owner} never entered held attempt {attempt}"))?
}

pub(super) async fn exercise(
    driver: &mut Queue,
    plan: &Plan,
    deployment: &Deployment,
    faults: &mut Faults,
) -> Result<()> {
    let mut lab = Lab::open(plan)?;
    let owner = 2;
    let initial = select_leader(deployment, &[0, 1, 2], GROUP, owner).await?;
    let request = Operation::new(Path::Sdk, "send-batch", "Q0", json!([ACK, RETRY]), None)?;
    let accepted = request
        .send(deployment, request.base(deployment, owner))
        .await?;
    ensure!(accepted["queue"] == QUEUE && accepted["limits_validated"] == true);
    let observed = wait_delivery(deployment, owner, 1, Duration::from_secs(30)).await?;
    let original = batch(&observed, "crash-held", 1)?.context("original batch")?;
    let expires = lease(&peek(deployment, 0, QUEUE, 8).await?, original, 1)?;
    ensure!(original.messages[0].identity != original.messages[1].identity);
    for message in &original.messages {
        faults.push(Path::Sdk, "queue-crash-lease", &message.identity);
    }
    settled(deployment, &[0, 1, 2], GROUP, |_, current| {
        current.member == owner + 1
            && current.term == initial.term
            && current.history() == initial.history()
    })
    .await?;

    ensure!(
        expires > cellar::asyncrt::wall_ms(),
        "the original Queue lease expired before the owner kill"
    );
    let killed = match plan.platform {
        Platform::Docker => 137,
        Platform::Development => -9,
    };
    ensure!(lab.action(Action::Kill, owner as u64).await?.exit_code == Some(killed));
    faults.physical("leader-killed", &[&deployment.slots[owner]]);
    let next = settled(deployment, &[0, 1], GROUP, |_, leader| {
        leader.term > initial.term && leader.history() == initial.history()
    })
    .await?;
    let successor = next.member - 1;
    let observer = 1 - successor;
    let observed = wait_delivery(deployment, successor, 2, Duration::from_secs(375)).await?;
    let recovered = batch(&observed, "crash-held", 2)?.context("recovered batch")?;
    ensure!(
        recovered.wall_ms >= expires
            && recovered
                .messages
                .iter()
                .zip(&original.messages)
                .all(|(new, old)| {
                    new.identity == old.identity && new.timestamp_ms == old.timestamp_ms
                }),
        "a successor redelivered early or changed an original Queue member"
    );
    let next_expiry = lease(&peek(deployment, observer, QUEUE, 8).await?, recovered, 2)?;
    ensure!(next_expiry > expires);
    let finish = deployment
        .post(
            &format!(
                "{}/observe-queue/finish-crash-batch",
                deployment.slots[successor].command
            ),
            &Value::Null,
        )
        .await?;
    ensure!(finish == (200, json!({"released":true})));
    drain(deployment, observer, 7.0).await?;

    let observed = deliveries_on(deployment, successor).await?;
    let finished = batch(&observed, "per-message", 2)?.context("successor settlement")?;
    ensure!(
        finished.stale_refused
            && finished
                .messages
                .iter()
                .zip(&original.messages)
                .all(|(settled, old)| settled.identity == old.identity),
        "successor did not settle the same two messages or allowed a retired SDK event"
    );
    let dead = peek(deployment, observer, DLQ, 20).await?;
    let retry = message_row(&dead, RETRY)?;
    let discarded = base64::engine::general_purpose::STANDARD.encode(ACK);
    ensure!(
        dead.len() == 7
            && dead.iter().all(|row| row["bodyBase64"] != discarded)
            && retry["id"] == original.messages[1].identity
            && retry["deadLetterSource"] == QUEUE
            && retry["provenance"]["transferId"]
                .as_str()
                .is_some_and(|id| !id.is_empty()),
        "the broker did not dead-letter exactly the retried member under its original ID"
    );

    for ((message, symbol), result) in finished
        .messages
        .iter()
        .zip([ACK_SYMBOL, RETRY_SYMBOL])
        .zip(["acknowledged", "dead-lettered"])
    {
        let expected =
            json!({"attempts":2,"generation":2,"settlement":result,"stale_refused":true});
        let outcome = json!({
            "attempts":message.attempts, "generation":2, "settlement":result,
            "stale_refused":finished.stale_refused,
        });
        driver.record(
            Path::Sdk,
            &[symbol],
            &format!("crash-batch/{}", message.identity),
            OutcomeKind::Observed,
            &expected,
            &outcome,
            "none",
        )?;
        faults.push(Path::Sdk, "queue-crash-recovered", &message.identity);
    }
    let source_cut = settled(deployment, &[0, 1], GROUP, |_, leader| {
        leader.member == next.member && leader.term == next.term && leader.applied > next.applied
    })
    .await?;
    let dead_cut = settled(deployment, &[0, 1], "dlq", |_, _| true).await?;
    faults.physical("queue-crash-successor", &[&deployment.slots[successor]]);
    let restored = lab.action(Action::Start, owner as u64).await?;
    ensure!(restored.process == deployment.slots[owner].process && restored.exit_code.is_none());
    for (namespace, cut) in [(GROUP, source_cut), ("dlq", dead_cut)] {
        settled(deployment, &[0, 1, 2], namespace, |replicas, leader| {
            leader.history() == cut.history()
                && replicas
                    .iter()
                    .all(|replica| replica.applied >= cut.applied)
        })
        .await?;
    }
    let retained = peek(deployment, owner, DLQ, 20).await?;
    ensure!(
        message_row(&retained, RETRY)? == retry
            && peek(deployment, owner, QUEUE, 8).await?.is_empty(),
        "retained voter lost the settlement or reopened the original source batch"
    );
    faults.physical("retained-restart", &[&deployment.slots[owner]]);
    Ok(())
}
