// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Follow persisted Queue due times and lease generations across voter clocks.

use super::{backlog, count, deliveries_on, DeliveredBatch, Operation, Queue};
use crate::{
    evidence::{OutcomeKind, Plan, Platform, SECRETS_ENV},
    primitive_driver::{Deployment, Faults, Path, Slot},
    primitive_lab::{observe_clock, shift_clock, Action, Lab},
    primitive_leader::{select_leader, view},
};
use anyhow::{ensure, Context as _, Result};
use base64::Engine as _;
use cellar::{
    bucket::{Bucket, StaticCredentials},
    peer_auth::{self, PeerAuth},
};
use serde_json::{json, Value};
use std::time::Duration;

const GROUP: &str = "queue";
const QUEUE: &str = "primitive-q0";
const LEASE_BODY: &str = "clock-lease";
const DELAY_SECONDS: u32 = 45;

struct Inspector {
    auth: PeerAuth,
}

impl Inspector {
    #[allow(clippy::disallowed_methods)] // Only the runner can open its private credential files.
    async fn open(plan: &Plan) -> Result<Self> {
        let secrets = std::env::var_os(SECRETS_ENV).context("primitive secrets directory")?;
        let secret = |name| -> Result<String> {
            let path = std::path::Path::new(&secrets).join(name);
            Ok(std::fs::read_to_string(path)?.trim().into())
        };
        let bucket = Bucket::open(
            &format!("s3://{}/{}/node", plan.rustfs.bucket, plan.rustfs.prefix),
            Some(&plan.rustfs.endpoint),
            "us-east-1",
            Some(StaticCredentials {
                access_key_id: secret("rustfs-access")?,
                secret_access_key: secret("rustfs-secret")?,
                session_token: None,
            }),
            None,
        )?;
        Ok(Self {
            auth: PeerAuth::new(
                peer_auth::load_existing(&bucket).await?,
                "primitive-queue-clock",
            )?,
        })
    }

    async fn peek(&self, deployment: &Deployment, plan: &Plan, slot: &Slot) -> Result<Vec<Value>> {
        let target = plan
            .slots
            .iter()
            .find(|voter| voter.slot as usize == slot.index)
            .context("missing Queue operator voter")?;
        let path = format!(
            "/runtime/{}?name={QUEUE}",
            cellar::engine_api::queue_cell_scope(QUEUE)
        );
        let payload = br#"{"op":"peek","limit":8}"#;
        let request = deployment
            .client
            .post(format!("http://{}{path}", target.endpoints.peer))
            .body(payload.to_vec());
        let node = format!("primitive-{}", slot.index);
        let reply = self
            .auth
            .sign(request, "POST", &path, payload, &node)?
            .send()
            .await?;
        let status = reply.status();
        ensure!(
            status == 200,
            "Queue peek through slot {}: {status}",
            slot.index
        );
        peer_auth::validate_response(reply.headers())?;
        let body: Value = reply.json().await?;
        Ok(body["result"]["messages"]
            .as_array()
            .context("Queue peek result")?
            .clone())
    }
}

fn row<'a>(rows: &'a [Value], body: &str) -> Result<&'a Value> {
    let encoded = base64::engine::general_purpose::STANDARD.encode(body);
    let mut matches = rows.iter().filter(|row| row["bodyBase64"] == encoded);
    let row = matches
        .next()
        .with_context(|| format!("missing Queue body {body}"))?;
    ensure!(matches.next().is_none(), "duplicate Queue body {body}");
    Ok(row)
}

struct Delayed {
    path: Path,
    body: String,
    id: String,
    enqueued: i64,
    due: i64,
}

fn epoch(value: &Value, name: &str) -> Result<i64> {
    value
        .as_i64()
        .filter(|&time| time > 0)
        .with_context(|| format!("invalid {name}"))
}

impl Delayed {
    fn from_row(path: Path, rows: &[Value]) -> Result<Self> {
        let body = format!("clock-delay/{}", path.name());
        let row = row(rows, &body)?;
        let enqueued = epoch(&row["enqueuedAt"], "enqueue time")?;
        let due = epoch(&row["visibleAt"], "Queue due time")?;
        ensure!(
            row["state"] == "delayed"
                && row["lease"]["generation"] == 0
                && due == enqueued + i64::from(DELAY_SECONDS) * 1000,
            "Queue changed the delayed message before it was due: {row}"
        );
        Ok(Self {
            path,
            body,
            id: row["id"].as_str().context("Queue ID")?.to_owned(),
            enqueued,
            due,
        })
    }

    fn observed(&self, batches: &[DeliveredBatch]) -> Result<bool> {
        let mut seen = false;
        for batch in batches
            .iter()
            .filter(|batch| batch.settlement != "clock-held")
        {
            for message in batch
                .messages
                .iter()
                .filter(|message| message.body == self.body)
            {
                ensure!(
                    !seen
                        && batch.queue == QUEUE
                        && batch.stale_refused
                        && batch.wall_ms >= self.due
                        && message.identity == self.id
                        && message.timestamp_ms == self.enqueued
                        && message.content_type == "text"
                        && message.attempts == 1,
                    "premature, duplicate or changed delivery of {}",
                    self.body
                );
                seen = true;
            }
        }
        Ok(seen)
    }
}

async fn send(
    deployment: &Deployment,
    sender: usize,
    path: Path,
    body: &str,
    delay: Option<u32>,
) -> Result<()> {
    let op = Operation::new(path, "send", "Q0", json!(body), delay)?;
    let result = op.send(deployment, op.base(deployment, sender)).await?;
    ensure!(result["queue"] == QUEUE && result["limits_validated"] == true);
    Ok(())
}

fn held(batches: &[DeliveredBatch], identity: &str, attempt: u16) -> Result<Option<i64>> {
    let mut candidates = batches.iter().filter(|batch| {
        batch.settlement == "clock-held"
            && batch
                .messages
                .iter()
                .any(|message| message.body == LEASE_BODY && message.attempts == attempt)
    });
    let Some(batch) = candidates.next() else {
        return Ok(None);
    };
    ensure!(
        candidates.next().is_none() && batch.queue == QUEUE,
        "duplicate Queue lease attempt {attempt}"
    );
    ensure!(
        batch.messages.iter().any(|message| {
            message.body == LEASE_BODY
                && message.identity == identity
                && message.attempts == attempt
        }),
        "Queue lease replaced the original message identity"
    );
    Ok(Some(batch.wall_ms))
}

async fn clock_action(
    deployment: &Deployment,
    slot: &Slot,
    operation: &str,
    expected: Value,
) -> Result<()> {
    let result = deployment
        .post(
            &format!("{}/observe-queue/{operation}", slot.command),
            &Value::Null,
        )
        .await?;
    ensure!(
        result == (200, expected),
        "Queue clock action {operation}: {result:?}"
    );
    Ok(())
}

pub(super) async fn exercise(
    driver: &mut Queue,
    plan: &Plan,
    deployment: &Deployment,
    faults: &mut Faults,
) -> Result<()> {
    ensure!(
        plan.platform == Platform::Docker,
        "Queue clocks require Docker voter controls"
    );
    let [old, successor, follower] = deployment.slots.as_slice() else {
        anyhow::bail!("Queue clocks need exactly three voters");
    };
    let mut lab = Lab::open(plan)?;
    let inspector = Inspector::open(plan).await?;
    let initial = select_leader(deployment, &[0, 1, 2], GROUP, old.index).await?;
    shift_clock(deployment, &mut lab, faults, old, 0, 120).await?;
    shift_clock(deployment, &mut lab, faults, successor, 0, -120).await?;
    for path in Path::ALL {
        send(
            deployment,
            old.index,
            path,
            &format!("clock-delay/{}", path.name()),
            Some(DELAY_SECONDS),
        )
        .await?;
    }
    send(deployment, old.index, Path::Sdk, LEASE_BODY, None).await?;
    let original = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = inspector.peek(deployment, plan, follower).await?;
            let lease = row(&rows, LEASE_BODY)?;
            if lease["lease"]["active"] == true {
                let identity = lease["id"].as_str().context("original message ID")?;
                if held(&deliveries_on(deployment, old.index).await?, identity, 1)?.is_some() {
                    break Ok::<_, anyhow::Error>(rows);
                }
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .context("original Queue callback never held a committed lease")??;
    let lease = row(&original, LEASE_BODY)?;
    let identity = lease["id"].as_str().context("original lease identity")?;
    let expires = epoch(&lease["lease"]["expiresAt"], "absolute lease expiry")?;
    ensure!(lease["lease"]["generation"] == 1 && lease["deliveryAttempts"] == 1);
    let delayed = Path::ALL
        .map(|path| Delayed::from_row(path, &original))
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    faults.push(Path::Sdk, "queue-lease-observed", identity);
    eprintln!("Queue clock original lease {identity} expires at {expires}");

    lab.action(Action::Pause, follower.index as u64).await?;
    faults.physical("process-suspended", &[follower]);
    let moved = select_leader(
        deployment,
        &[old.index, successor.index],
        GROUP,
        successor.index,
    )
    .await?;
    ensure!(moved.term > initial.term && moved.history() == initial.history());
    faults.physical("clock-leader-changed", &[old, successor]);
    lab.action(Action::Resume, follower.index as u64).await?;
    faults.physical("process-resumed", &[follower]);
    let retained = inspector.peek(deployment, plan, old).await?;
    let current = row(&retained, LEASE_BODY)?;
    ensure!(
        current["id"] == identity && current["lease"] == lease["lease"],
        "earlier successor clock changed the outstanding lease: {current}"
    );
    for expected in &delayed {
        let current = row(&retained, &expected.body)?;
        ensure!(
            current["id"] == expected.id
                && current["visibleAt"] == expected.due
                && current["state"] == "delayed",
            "successor changed a delayed message: {current}"
        );
    }
    shift_clock(deployment, &mut lab, faults, successor, -120, 200).await?;
    let now = observe_clock(deployment, successor).await?.wall_ms;
    ensure!(
        now < expires && delayed.iter().all(|message| now < message.due),
        "Queue timers elapsed before the idle observation"
    );

    // Observe the existing consumer and Raft only. The test neither polls a
    // Queue API nor advances a work reason while the timers become due.
    tokio::time::timeout(Duration::from_secs(375), async {
        loop {
            let leader = view(deployment, successor.index, GROUP).await?;
            ensure!(
                leader.term == moved.term && leader.history() == moved.history(),
                "Queue leader changed during idle timer recovery"
            );
            let batches = deliveries_on(deployment, successor.index).await?;
            if let Some(at) = held(&batches, identity, 2)? {
                ensure!(
                    at >= expires && leader.applied > moved.applied,
                    "Queue reclaimed an active lease or skipped application"
                );
                for expected in &delayed {
                    ensure!(
                        expected.observed(&batches)?,
                        "delayed message {} never recovered",
                        expected.body
                    );
                }
                break Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
    })
    .await
    .context("Queue lease and delayed work did not recover without traffic")??;

    let active = inspector.peek(deployment, plan, follower).await?;
    let renewed = row(&active, LEASE_BODY)?;
    ensure!(
        renewed["id"] == identity
            && renewed["deliveryAttempts"] == 2
            && renewed["lease"]["generation"] == 2
            && renewed["lease"]["active"] == true
            && epoch(&renewed["lease"]["expiresAt"], "successor lease expiry")? > expires,
        "new callback does not own the next persisted lease generation: {renewed}"
    );
    clock_action(
        deployment,
        old,
        "check-retired",
        json!({"stale_refused":true}),
    )
    .await?;
    clock_action(deployment, successor, "finish", json!({"released":true})).await?;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if count(&backlog(deployment, follower.index, "Q0").await?)? == 0.0 {
                break Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("Queue did not settle the recovered lease")??;
    ensure!(
        count(&backlog(deployment, follower.index, "D0").await?)? == 3.0,
        "clock recovery dead-lettered a valid message"
    );
    let batches = super::deliveries(deployment).await?;
    let mut settled_leases = batches
        .iter()
        .filter(|batch| batch.settlement != "clock-held")
        .flat_map(|batch| batch.messages.iter().map(move |message| (batch, message)))
        .filter(|(_, message)| message.body == LEASE_BODY);
    let (settled, message) = settled_leases
        .next()
        .context("missing recovered Queue settlement")?;
    ensure!(
        settled_leases.next().is_none()
            && settled.stale_refused
            && message.identity == identity
            && message.attempts == 2,
        "original Queue message did not settle exactly once on the successor"
    );
    for expected in delayed {
        ensure!(expected.observed(&batches)?);
        faults.push(expected.path, "queue-delayed-delivered", &expected.id);
        driver.record(
            expected.path,
            &["cellar::sdk::queue::Producer::send"],
            &format!("clock-delay/{}", expected.id),
            OutcomeKind::Observed,
            &json!(1),
            &json!(1),
            "none",
        )?;
    }
    faults.push(Path::Sdk, "queue-lease-recovered", identity);
    let expected = json!({"attempts":2,"generation":2,"stale_refused":true});
    driver.record(Path::Sdk, &["cellar::sdk::queue::Event::ack_all"],
        &format!("clock-lease/{identity}"), OutcomeKind::Observed, &expected,
        &json!({"attempts":renewed["deliveryAttempts"],"generation":renewed["lease"]["generation"],"stale_refused":true}),
        "none")?;
    faults.physical("timer-recovered", &[successor]);
    Ok(())
}
