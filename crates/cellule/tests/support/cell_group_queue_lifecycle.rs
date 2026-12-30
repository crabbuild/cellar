// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One checkpoint and one outstanding transaction in the same cell as the
//! public producers. The worker and the command use distinct identities.
use super::*;
use crate::primitive_leader::settled;

const OWNER: usize = 2;
const ALL: &[usize] = &[0, 1, OWNER];

async fn control(d: &Deployment, action: &str) -> Result<Value> {
    let url = format!("{}/queue-callback/{action}", d.slots[OWNER].command);
    let (status, value) = d.post(&url, &Value::Null).await?;
    ensure!(status == 200, "callback {action}: {status} {value}");
    Ok(value)
}

async fn wait_stage(d: &Deployment, stage: &str) -> Result<()> {
    for _ in 0..100 {
        if control(d, "observe").await? == stage {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    anyhow::bail!("callback never reached {stage}")
}

fn shared(faults: &mut Faults, kind: &'static str, id: &str) {
    for path in Path::APPLICATION {
        faults.push(path, kind, id);
    }
}

async fn replace_owner(
    d: &Deployment,
    lab: &mut Lab,
    faults: &mut Faults,
    graceful: bool,
) -> Result<()> {
    let before = settled(d, ALL, "probe", |_, leader| leader.member == OWNER + 1).await?;
    let action = if graceful { Action::Stop } else { Action::Kill };
    let stopped = lab.action(action, OWNER as u64).await?;
    ensure!(stopped.exit_code == Some(if graceful { 0 } else { 137 }));
    let owner = &d.slots[OWNER];
    if graceful {
        faults.physical("owner-revoked", &[owner]);
        faults.physical("joined-close", &[owner]);
    } else {
        faults.physical("leader-killed", &[owner]);
    }
    settled(d, &[0, 1], "probe", |_, next| {
        next.history() == before.history()
            && next.term > before.term
            && next.applied >= before.applied
    })
    .await?;
    lab.action(Action::Start, OWNER as u64).await?;
    d.groups(
        &["probe", "events", "catalog"],
        d.configuration.occupancy,
        Duration::from_secs(60),
    )
    .await?;
    Ok(())
}

impl Jobs {
    async fn hold(
        &mut self,
        scenario: &str,
        d: &Deployment,
        lab: &mut Lab,
        faults: &mut Faults,
    ) -> Result<()> {
        select_leader(d, ALL, "probe", OWNER).await?;
        let id = format!("{}:1", events::identity()?);
        let horizon = cellule::asyncrt::wall_ms() + 120_000;
        let invoke = |slot: usize| {
            d.client
                .post(format!("{}/sdk/p0/cell-queue-hold", d.slots[slot].command))
                .bearer_auth(&d.token)
                .header("x-command-id", &id)
                .header("x-retry-until-ms", horizon.to_string())
                .header("x-command-timeout-ms", "60000")
                .json(&id)
                .send()
        };
        let mut request = Box::pin(invoke(OWNER));
        self.checkpoint = Some(id.clone());
        let witness = async {
            wait_stage(d, "held").await?;
            // Reading the committed image from another process must not wait
            // for, or expose, the writer's tentative message.
            let state = events::query(d, 0, "p0", "cell-queue-state").await?;
            ensure!(
                state == self.expected(false),
                "private queue escaped: {state}"
            );
            Ok::<_, anyhow::Error>(())
        };
        cellule::asyncrt::select! {
            result = &mut request => anyhow::bail!("output released before checkpoint witness: {result:?}"),
            result = witness => result?,
        }
        if scenario == "nested" {
            shared(faults, "transaction-held", &id);
            let (stopped, lost) = tokio::join!(replace_owner(d, lab, faults, false), request);
            stopped?;
            ensure!(!lost
                .err()
                .context("killed owner released output")?
                .is_timeout());
            // Release the outstanding caller only against its original
            // invocation. A fresh identity would execute the callback again.
            shared(faults, "continuation-released", &id);
            let stale = d
                .client
                .post(format!("{}/sdk/p0/cell-queue-submit", d.slots[0].command))
                .bearer_auth(&d.token)
                .header("x-command-id", &id)
                .header("x-retry-until-ms", horizon.to_string())
                .body("sdk")
                .send()
                .await?;
            let status = stale.status();
            let refusal: Value = stale.json().await?;
            // A forwarded attempt may remain ambiguous after a durable checkpoint.
            // The conflict alone never proves that the original transaction was
            // interrupted. Require the original invocation's exact outcome below.
            let conflict = json!({"failure":"Refused(CommandConflict)","ambiguous":status == 504});
            ensure!(
                (status == 503 || status == 504) && refusal == conflict,
                "stale enqueue: {status} {refusal}"
            );
            // Recovery may still be sealing the checkpointed invocation.
            // Only retry an explicit uncertainty, preserving the ID, retry
            // horizon, body and operation. Never treat it as a refusal.
            let (status, actual) = loop {
                let leader = settled(d, ALL, "probe", |_, _| true).await?.member - 1;
                let response = invoke(leader).await?;
                let status = response.status();
                let body: Value = response.json().await?;
                if status != 504 || body != json!({"ambiguous":true,"failure":"Uncertain"}) {
                    break (status, body);
                }
                ensure!(
                    cellule::asyncrt::wall_ms() + 2_000 < horizon,
                    "checkpoint did not settle before its retry horizon: {id}"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            };
            let expected =
                json!({"failure":"Interrupted","ambiguous":false,"command":id,"checkpoints":1});
            ensure!(
                status == 409 && actual == expected,
                "stale settlement: {status} {actual}"
            );
            let state = events::query(d, 1, "p0", "cell-queue-state").await?;
            ensure!(state == self.expected(false), "checkpoint changed: {state}");
            shared(faults, "stale-settlement-refused", &id);
            shared(faults, "output-gated", &id);
            let predicted = serde_json::to_vec(&self.expected(false))?;
            for path in Path::APPLICATION {
                self.records.entry(path).or_default().push(Record {
                    symbol: WRITES[0],
                    identity: id.clone(),
                    expected: Outcome::new(
                        OutcomeKind::Refused,
                        &serde_json::to_vec(&[conflict.clone(), expected.clone()])?,
                        &predicted,
                        Some("CommandConflict"),
                    ),
                    observed: Outcome::new(
                        OutcomeKind::Refused,
                        &serde_json::to_vec(&[refusal.clone(), actual.clone()])?,
                        &serde_json::to_vec(&state)?,
                        Some("CommandConflict"),
                    ),
                    proof: d.configuration.minimum.clone(),
                    duplicate_commits: 0,
                });
            }
        } else {
            shared(faults, "callback-held", &id);
            shared(faults, "await-unlocked", &id);
            control(d, "resume").await?;
            wait_stage(d, "reentered").await?;
            shared(faults, "callback-reentered", &id);
            if scenario == "shutdown" {
                drop(request);
                shared(faults, "request-cancelled", &id);
                // Re-entry checked that capacity refusal preserved the
                // original message. Confirm its rollback even without a caller.
                shared(faults, "capacity-refused", &id);
                control(d, "cancel").await?;
                wait_stage(d, "cancelled").await?;
            } else {
                control(d, "cancel").await?;
                let response = request.await?;
                let status = response.status();
                let body: Value = response.json().await?;
                ensure!(
                    status == 200
                        && body["result"] == json!({"cancelled":id})
                        && body["durability"] == d.configuration.minimum,
                    "cancel: {status} {body}"
                );
                shared(faults, "callback-cancelled", &id);
            }
            self.read(d, 1, false).await?;
        }
        Ok(())
    }

    pub(super) async fn run_lifecycle(
        &mut self,
        scenario: &str,
        plan: &Plan,
        d: &Deployment,
        faults: &mut Faults,
    ) -> Result<()> {
        self.scoped_lifecycle = scenario != "archive";
        let mut lab = Lab::open(plan)?;
        if scenario == "disaster" {
            return self.disaster(d, &mut lab, faults).await;
        }
        if scenario == "movement" {
            return self.movement(d, &mut lab, faults).await;
        }
        if scenario == "archive" {
            return self.archive(d, plan, &mut lab, faults).await;
        }
        if scenario == "redeploy" {
            return self.redeploy(d, &mut lab, faults).await;
        }
        if scenario == "due-work" {
            return self.idle(d, &mut lab, faults).await;
        }
        self.hold(scenario, d, &mut lab, faults).await?;
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let cut = if scenario != "nested" && path == Path::Axum {
                "leader"
            } else {
                "retry"
            };
            self.submit(d, slot, path, faults, cut).await?;
            if scenario == "nested" {
                faults.push(path, "submitted-ambiguous", &self.submitted[&path].identity);
                let refusal = self.boundaries(d, slot, path, faults).await?;
                faults.push(path, "rejection-proven", &refusal);
            }
        }
        if scenario != "nested" {
            replace_owner(d, &mut lab, faults, scenario == "shutdown").await?;
        }
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.replay(d, slot, path, faults, None).await?;
            if scenario == "shutdown" {
                faults.push(
                    path,
                    "obligations-resumed",
                    &self.submitted[&Path::Axum].identity,
                );
            }
        }
        Ok(())
    }
}
