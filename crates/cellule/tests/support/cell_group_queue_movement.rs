// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Move the queue with a split and merge. A controller opened after each
//! admission must authorize the exact operation selected by the first one.
use super::*;

const VOTERS: [usize; 3] = [0, 1, 3];

async fn control(d: &Deployment, slot: usize, step: &str, value: &Value) -> Result<Value> {
    let url = format!("{}/queue-transition/{step}", d.slots[slot].command);
    let (code, reply) = d.post(&url, value).await?;
    ensure!(code == 200, "transition {step} on {slot}: {code} {reply}");
    Ok(reply)
}

async fn transition(d: &Deployment, step: &'static str, faults: &mut Faults) -> Result<()> {
    let plan = control(d, 0, step, &Value::Null).await?;
    if d.configuration.namespace == "unmanaged" {
        let resumed = control(d, 0, "resume", &plan).await?;
        ensure!(plan["operation_id"].is_string() && resumed["resumed"] == plan["operation_id"]);
        faults.physical("controller-restarted", &[&d.slots[0]]);
        static_transition(d, step, &plan).await?;
        // Static deployments have no managed router worker to replace a
        // cached parent. Refresh every ingress, including the removed voter.
        for slot in 0..4 {
            ensure!(control(d, slot, "refresh", &Value::Null).await?["refreshed"] == true);
        }
        faults.physical(step, &[&d.slots[0], &d.slots[1], &d.slots[3]]);
        return Ok(());
    }
    for slot in (0..4).rev() {
        ensure!(control(d, slot, "start", &Value::Null).await?["started"] == true);
    }
    let resumed = control(d, 0, "resume", &plan).await?;
    ensure!(plan["operation_id"].is_string() && resumed["resumed"] == plan["operation_id"]);
    faults.physical("controller-restarted", &[&d.slots[0]]);
    let started = tokio::time::Instant::now();
    loop {
        let state = control(d, 0, "status", &plan).await?;
        if state["settled"] == true {
            break;
        }
        ensure!(
            started.elapsed() < Duration::from_secs(90),
            "{step} did not settle: {state}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    faults.physical(step, &[&d.slots[0], &d.slots[1], &d.slots[3]]);
    Ok(())
}

async fn static_transition(d: &Deployment, step: &str, plan: &Value) -> Result<()> {
    let split = step == "split";
    let (parents, children) = if split { (1, 2) } else { (2, 1) };
    let mut request = plan.clone();
    for action in [
        "seal",
        "install",
        "attach",
        "quorum",
        "publish",
        "activate",
        "activated",
        "retire",
        "settle",
    ] {
        let parent = matches!(action, "seal" | "retire");
        let collective = matches!(action, "publish" | "activated" | "settle");
        let count = if collective {
            1
        } else if parent {
            parents
        } else {
            children
        };
        for index in 0..count {
            request["parent"] = json!(parent);
            request["child"] = json!(index);
            let started = tokio::time::Instant::now();
            loop {
                ensure!(
                    started.elapsed() < Duration::from_secs(15),
                    "static {step} {action} did not converge"
                );
                if matches!(action, "install" | "attach") {
                    for slot in VOTERS {
                        ensure!(control(d, slot, action, &request).await?["ok"] == true);
                    }
                    break;
                }
                let slot = if collective {
                    0
                } else {
                    let status = control(d, 0, "leader", &request).await?;
                    let Some(member) = status["leader"].as_u64() else {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    };
                    ensure!((1..=3).contains(&member));
                    if split && parent {
                        member as usize - 1
                    } else {
                        VOTERS[member as usize - 1]
                    }
                };
                if control(d, slot, action, &request).await?["ok"] == true {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    Ok(())
}

async fn placement(d: &Deployment, step: &str) -> Result<(usize, u64)> {
    let mut leader = None;
    for (i, slot) in VOTERS.into_iter().enumerate() {
        let view = control(d, slot, step, &Value::Null).await?;
        // Membership proofs are available on all voters. Write readiness
        // belongs exclusively to the selected leader for this term.
        ensure!(
            view["member"] == i + 1 && view["ready"] == (view["leader"] == i + 1),
            "unexpected placement: {view}"
        );
        let current = (
            view["leader"].as_u64().context("leader")?,
            view["term"].as_u64().context("term")?,
        );
        ensure!(leader.replace(current).is_none_or(|first| first == current));
    }
    let (member, term) = leader.context("missing voters")?;
    ensure!((1..=3).contains(&member));
    Ok((VOTERS[member as usize - 1], term))
}

async fn stop(d: &Deployment) -> Result<()> {
    if d.configuration.namespace == "unmanaged" {
        return Ok(());
    }
    for slot in 0..4 {
        ensure!(control(d, slot, "stop", &Value::Null).await?["stopped"] == true);
    }
    Ok(())
}

impl Jobs {
    pub(super) async fn movement(
        &mut self,
        d: &Deployment,
        lab: &mut Lab,
        faults: &mut Faults,
    ) -> Result<()> {
        ensure!(matches!(
            d.configuration.namespace.as_str(),
            "managed" | "unmanaged"
        ));
        let boot = lab.action(Action::Start, 3).await?;
        if d.configuration.namespace == "managed" {
            ensure!(boot.capacity.is_some() && boot.admin.is_some());
        }
        let pending = self.pending(d, faults, "movement").await?;
        transition(d, "split", faults).await?;
        placement(d, "right").await?;
        let moved = events::query(d, 3, "p0", "cell-queue-state")
            .await
            .context("read after split")?;
        ensure!(pending == moved, "split changed pending jobs: {moved}");
        let voters = VOTERS.map(|i| &d.slots[i]);
        faults.physical("placed", &voters);
        for (path, call) in &self.submitted {
            faults.push(*path, "cell-moved", &call.identity);
        }
        stop(d).await?;
        transition(d, "merge", faults).await?;
        let (leader, term) = placement(d, "merged").await?;
        let merged = events::query(d, 0, "p0", "cell-queue-state")
            .await
            .context("read after merge")?;
        ensure!(pending == merged, "merge changed pending jobs: {merged}");
        let parked = control(d, leader, "park", &Value::Null).await?;
        ensure!(parked["parked"].as_u64().is_some_and(|n| n > 0));
        faults.physical("parked", &voters);
        let wake = events::query(d, 1, "p0", "cell-queue-state").await?;
        ensure!(pending == wake && placement(d, "merged").await?.1 > term);
        faults.physical("woken", &voters);
        stop(d).await?;
        let expected = self.expected(false);
        wait_for_settlement("p0", &expected, Duration::from_secs(240), || {
            events::query(d, 3, "p0", "cell-queue-state")
        })
        .await?;
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.replay(d, slot, path, faults, Some(3)).await?;
        }
        Ok(())
    }
}
