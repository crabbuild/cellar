// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Simultaneous obligations survive a worker change or a group park.
//! Only runner-side observations are permitted between park and redelivery.
use super::*;
use crate::primitive_leader::settled;

async fn definition(d: &Deployment, slot: usize, successor: bool) -> Result<Value> {
    let (code, mut record) = d
        .get(&format!("{}/queue-deployment", d.slots[slot].command))
        .await?;
    ensure!(
        code == 200
            && record["successor"] == successor
            && record["candidate"] == "Conflict"
            && record["executor"] == "ContractMismatch"
            && record["active"] != record["changed"]
            && ["active", "changed"]
                .iter()
                .all(|key| record[key].as_str().is_some_and(|s| s.len() == 64)),
        "slot {slot} queue admission: {code} {record}"
    );
    record["successor"] = Value::Null;
    Ok(record)
}

async fn park(d: &Deployment, faults: &mut Faults) -> Result<()> {
    if d.configuration.namespace == "unmanaged" {
        // A forced transfer immediately after restart can leave a leader
        // visible before its term's commit is applied. Use the elected
        // leader and require all replicas to agree on the committed cut.
        let group = settled(d, &[0, 1, 2], "probe", |groups, leader| {
            groups.iter().all(|g| {
                g.applied == leader.applied
                    && g.committed == leader.applied
                    && g.membership_revision == leader.membership_revision
            })
        })
        .await?;
        let request = json!({"operation":events::identity()?, "term":group.term,
            "applied":group.applied, "membership_revision":group.membership_revision});
        let (code, parked) = d
            .post(
                &format!("{}/queue-park", d.slots[group.member - 1].command),
                &request,
            )
            .await?;
        ensure!(
            code == 200
                && parked["term"] == group.term
                && parked["generation"]
                    == group.applied.checked_add(1).context("park generation")?,
            "unmanaged park delivery: {code} {parked}"
        );
    } else {
        let group = select_leader(d, &[0, 1, 2], "probe", 0).await?;
        managed_park(d, &group).await?;
    }
    let slots: Vec<_> = d.slots.iter().collect();
    faults.physical("parked", &slots);
    Ok(())
}

async fn managed_park(d: &Deployment, group: &crate::primitive_leader::Group) -> Result<()> {
    let admin = d.admin.as_ref().context("managed park requires operator")?;
    let url = format!("{admin}/api/v1/fleets/primitive/raft");
    let (code, status) = d.get(&format!("{url}/status")).await?;
    ensure!(code == 200, "fleet status: {code} {status}");
    let (_, id, incarnation) = group.history();
    let namespace = hex::encode([2u8; 16]);
    let operation = events::identity()?;
    let request = json!({"catalog_id":status["catalog_id"], "namespace_id":namespace,
        "group":{"group_id":id,"incarnation_id":incarnation},
        "operation_id":operation,"request_id":events::identity()?,
        "settlement_request_id":events::identity()?,"expected_revision":status["observed_revision"]});
    let endpoint = format!("{url}/namespaces/{namespace}/parks/{operation}/park");
    // A wait timeout can follow a durable reservation. Retry only that
    // operation, including its original settlement and request identities.
    let mut result = d.post(&endpoint, &request).await?;
    if result.0 == 408
        && result.1["error"]["code"] == "wait_timeout"
        && result.1["error"]["outcome"] == "unknown"
    {
        result = d.post(&endpoint, &request).await?;
    }
    let (code, parked) = result;
    ensure!(
        code == 202
            && parked["catalog_id"] == request["catalog_id"]
            && parked["namespace_id"] == namespace
            && parked["phase"] == "delivered"
            && parked["operation_id"] == operation
            && parked["group"] == request["group"]
            && parked["generation"].as_u64().is_some_and(|v| v > 0),
        "park delivery: {code} {parked}"
    );
    Ok(())
}

impl Jobs {
    pub(super) async fn pending(
        &mut self,
        d: &Deployment,
        faults: &mut Faults,
        cut: &str,
    ) -> Result<Value> {
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.submit(d, slot, path, faults, cut).await?;
        }
        let mut expected = json!({"jobs":[3,0,0]});
        for (path, call) in &self.submitted {
            expected[path.name()] = json!([call.identity, null, null]);
        }
        let observed = events::query(d, 0, "p0", "cell-queue-state").await?;
        ensure!(
            observed == expected,
            "expected pending queue obligations, observed {observed}"
        );
        Ok(expected)
    }

    pub(super) async fn redeploy(
        &mut self,
        d: &Deployment,
        lab: &mut Lab,
        faults: &mut Faults,
    ) -> Result<()> {
        let pending = self.pending(d, faults, "redeploy").await?;
        let first = definition(d, 0, false).await?;
        let second = definition(d, 1, false).await?;
        ensure!(first == second);
        let predicted_state = serde_json::to_vec(&pending)?;
        let actual_state =
            serde_json::to_vec(&events::query(d, 2, "p0", "cell-queue-state").await?)?;
        for (path, call) in &self.submitted {
            faults.push(*path, "obligations-pending", &call.identity);
            faults.push(
                *path,
                "schema-changed",
                first["changed"].as_str().context("schema")?,
            );
            for (kind, code, value) in [
                ("change-refused", "Conflict", &first["candidate"]),
                ("mixed-refused", "Conflict", &second["candidate"]),
                (
                    "stale-executor-refused",
                    "ContractMismatch",
                    &second["executor"],
                ),
            ] {
                let identity = format!("{}/{kind}", call.identity);
                faults.push(*path, kind, &identity);
                self.records.entry(*path).or_default().push(Record {
                    symbol: "cellule::sdk::RaftClass::cell_queue",
                    identity,
                    expected: Outcome::new(
                        OutcomeKind::Refused,
                        &serde_json::to_vec(code)?,
                        &predicted_state,
                        Some(code),
                    ),
                    observed: Outcome::new(
                        OutcomeKind::Refused,
                        &serde_json::to_vec(value)?,
                        &actual_state,
                        Some(code),
                    ),
                    proof: "none".into(),
                    duplicate_commits: 0,
                });
            }
        }
        let timing = lab
            .action(Action::RedeployQueue, 0)
            .await?
            .redeploy
            .context("redeploy timing")?;
        ensure!(
            timing.selection == "queue-successor"
                && timing.stopped_ns < timing.started_ns
                && timing.started_ns < timing.ready_ns
        );
        let slots: Vec<_> = d.slots.iter().collect();
        faults.physical("undeployed", &slots);
        for slot in 0..3 {
            ensure!(definition(d, slot, true).await? == first);
        }
        faults.physical("redeployed", &slots);
        let expected = self.expected(false);
        wait_for_settlement("redeployed", &expected, Duration::from_secs(45), || {
            events::query(d, 0, "p0", "cell-queue-state")
        })
        .await?;
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.replay(d, slot, path, faults, None).await?;
            faults.push(path, "obligations-resumed", &self.submitted[&path].identity);
        }
        Ok(())
    }

    pub(super) async fn idle(
        &mut self,
        d: &Deployment,
        lab: &mut Lab,
        faults: &mut Faults,
    ) -> Result<()> {
        let owner = select_leader(d, &[0, 1, 2], "probe", 2).await?;
        self.pending(d, faults, "idle").await?;
        for (path, call) in &self.submitted {
            faults.push(*path, "work-due", &call.identity);
        }
        ensure!(lab.action(Action::Kill, 2).await?.exit_code == Some(137));
        faults.physical("leader-killed", &[&d.slots[2]]);
        settled(d, &[0, 1], "probe", |_, leader| {
            leader.history() == owner.history() && leader.term > owner.term
        })
        .await?;
        lab.action(Action::Start, 2).await?;
        d.groups(
            &["probe", "events", "catalog"],
            d.configuration.occupancy,
            Duration::from_secs(60),
        )
        .await?;
        park(d, faults).await?;
        let mut seen = std::collections::BTreeSet::new();
        let expected: std::collections::BTreeSet<_> = self
            .submitted
            .values()
            .map(|c| c.identity.clone())
            .collect();
        // This reads process-local notifications only. A cell query, even
        // a read, could wake the group and invalidate the observation.
        tokio::time::timeout(Duration::from_secs(120), async {
            while seen != expected {
                for slot in &d.slots {
                    let (status, value) = d
                        .post(
                            &format!("{}/queue-callback/completions", slot.command),
                            &Value::Null,
                        )
                        .await?;
                    ensure!(status == 200);
                    for id in serde_json::from_value::<Vec<String>>(value)? {
                        ensure!(expected.contains(&id));
                        seen.insert(id);
                    }
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("no autonomous wake for all three installations")??;
        let slots: Vec<_> = d.slots.iter().collect();
        faults.physical("woken", &slots);
        for (path, call) in &self.submitted {
            faults.push(*path, "work-resumed", &call.identity);
        }
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.replay(d, slot, path, faults, None).await?;
            faults.push(path, "generation-isolated", &self.submitted[&path].identity);
        }
        for slot in (0..3).rev() {
            ensure!(lab.action(Action::Stop, slot).await?.exit_code == Some(0));
        }
        faults.physical("undeployed", &slots);
        Ok(())
    }
}
