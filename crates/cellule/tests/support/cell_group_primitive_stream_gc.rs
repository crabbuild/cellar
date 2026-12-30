// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Case 5's EventStream recovery after the lost acknowledgments.
//!
//! Revision 2 adds a required reader and a two-second age limit. While that
//! reader lags, an append prunes nothing; once it drains, its acknowledgment
//! prunes every aged record and expires the slower path subscriptions, which
//! each path resets to the new end. Every path then seals the source lane
//! with one seal and retires revision 2 with one coordinated retirement. The
//! runner restarts all three voters with the first resource's successor
//! selected. Every voter must bind the active successor under unchanged class
//! schemas before any path uses it, and the retired resource's cursor and
//! receipt must not apply to the successor.

use super::{
    dec, leased, observe, refused, status, text, Stream, ACK, ADMIN, BATCH_ACK, CHANGE, INITIAL,
    LEASE_MS, NEXT, PINNED, POLL, READ, SETTLE, STATS, STATUS,
};
use crate::{
    evidence::{self, OutcomeKind, RedeployCut, RedeployedVoter},
    primitive_driver::{Deployment, Faults, Path},
    primitive_events::{identity, send},
    primitive_lab::{Action, Lab},
};
use anyhow::{ensure, Context as _, Result};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

pub(super) const CONFIGURE: &[&str] = &[
    "cellule::sdk::event_stream::Stream::configure",
    "cellule::sdk::event_stream::Retention",
    "cellule::sdk::event_stream::Start",
    "cellule::sdk::event_stream::SubscriptionDefinition",
];
pub(super) const SEAL: &[&str] = &["cellule::sdk::event_stream::SealStatus"];
pub(super) const RETIRE: &[&str] = &[
    "cellule::sdk::event_stream::Stream::retire",
    "cellule::sdk::event_stream::Retirement",
    "cellule::sdk::event_stream::RetirementMode",
    "cellule::sdk::event_stream::RetirementStatus",
    "cellule::sdk::event_stream::Stream::retirement_status",
];
pub(super) const SUCCESSOR: &[&str] = &["cellule::sdk::Registry::raft_event_stream_successor"];
/// The first resource's declared successor, as examples/primitive-coverage
/// declares it.
const SELECTED: &str = "00000000000000000000000000000011";
/// Revision 2's age limit, and the margin past it before the drain.
const AGE: Duration = Duration::from_millis(2_000 + 1_000);

/// The retention part of a resource's statistics.
fn retention(stats: &Value) -> Value {
    let observation = &stats["observation"];
    json!({
        "revision": stats["revision"],
        "earliest": stats["earliest"],
        "end": stats["end"],
        "rows": stats["rows"],
        "frontier": observation["retention_frontier"],
        "protected": observation["protected_records"],
        "blocked": observation["retention_blocked_bytes"] != "0",
        "expired": observation["expired_subscriptions"],
    })
}

/// Poll `operation` through the native path of slot 1 until `done`.
async fn until(
    deployment: &Deployment,
    operation: &'static str,
    fields: Value,
    done: impl Fn(&Value) -> bool,
) -> Result<Value> {
    let deadline = Instant::now() + SETTLE;
    loop {
        let value = send(deployment, 1, Path::Native, operation, fields.clone()).await?;
        if done(&value) {
            return Ok(value);
        }
        ensure!(
            Instant::now() < deadline,
            "{operation} did not settle: {value}"
        );
        tokio::time::sleep(POLL).await;
    }
}

impl Stream {
    pub(super) async fn recover(
        &mut self,
        plan: &evidence::Plan,
        deployment: &Deployment,
        faults: &mut Faults,
    ) -> Result<()> {
        self.retain(deployment).await?;
        self.retire(deployment).await?;
        self.redeploy(plan, deployment, faults).await?;
        self.successor(deployment).await
    }

    /// Configure revision 2, hold retention behind its required reader,
    /// then drain that reader and recover every expired path subscription.
    async fn retain(&mut self, deployment: &Deployment) -> Result<()> {
        use OutcomeKind::{Committed, Observed, Refused};
        let minimum = Self::minimum(deployment).to_owned();
        let operation = identity()?;
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let fields = json!({"id": operation});
            let configured = send(deployment, slot, path, "stream-configure", fields).await?;
            let expected = json!({"operation": operation, "resource": INITIAL, "accepted": true, "last_error": null});
            let actual = json!({
                "operation": configured["operation"], "resource": configured["resource"],
                "accepted": matches!(configured["state"].as_str(), Some("updating" | "active")),
                "last_error": configured["last_error"],
            });
            self.records.push(
                path,
                CONFIGURE,
                "configure",
                Committed,
                (&expected, &actual),
                &minimum,
            )?;
        }
        until(deployment, "stream-admin", json!({}), |admin| {
            admin["configuration"]["state"] == "active"
                && admin["configuration"]["operation"] == operation
                && admin["stats"]["revision"] == "2"
        })
        .await?;

        self.emit(deployment, 0, Path::Sdk, "hold".into()).await?;
        let appended = Instant::now();
        let end = self.end();
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let admin = send(deployment, slot, path, "stream-admin", json!({})).await?;
            let fields = json!({"subscription": PINNED});
            let pinned = send(deployment, slot, path, "stream-status", fields).await?;
            let expected = json!({
                "stats": {"revision": "2", "earliest": "1", "end": dec(end), "rows": dec(end - 1),
                          "frontier": "0", "protected": dec(end - 1), "blocked": true, "expired": "0"},
                "pinned": self.idle(PINNED, 0, 1, true),
            });
            let actual = json!({"stats": retention(&admin["stats"]), "pinned": status(&pinned)});
            self.records.push(
                path,
                &[STATS, STATUS],
                "retained",
                Observed,
                (&expected, &actual),
                "none",
            )?;
        }

        // The drain's sweep prunes every record once the newest has aged.
        tokio::time::sleep_until((appended + AGE).into()).await;
        let fields = json!({"subscription": PINNED, "fetch": identity()?, "action": "ack"});
        let drained = send(deployment, 0, Path::Sdk, "stream-batch", fields).await?;
        let expected = json!({
            "records": self.notes(1, &drained["batch"]["records"])?,
            "lease_ms": LEASE_MS,
            "result": "Acknowledged",
        });
        let mut actual = leased(&drained["batch"]);
        actual["result"] = drained["result"].clone();
        self.records.push(
            Path::Sdk,
            BATCH_ACK,
            "drain",
            Committed,
            (&expected, &actual),
            &minimum,
        )?;

        // Each path resets its own subscription, so later paths see fewer
        // expired subscriptions.
        let expired = refused("CursorExpired", json!({"earliest": end.to_string()}));
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let (cursor, _) = self.held[&path].clone();
            let read = send(
                deployment,
                slot,
                path,
                "stream-read",
                json!({"cursor": cursor}),
            )
            .await?;
            self.records.push(
                path,
                &[READ],
                "expired-read",
                Refused,
                (&expired, &read),
                "none",
            )?;
            let fetched = send(deployment, slot, path, "stream-fetch", json!({})).await?;
            self.records.push(
                path,
                NEXT,
                "expired-fetch",
                Refused,
                (&expired, &fetched),
                "none",
            )?;
            let admin = send(deployment, slot, path, "stream-admin", json!({})).await?;
            let observed = send(deployment, slot, path, "stream-status", json!({})).await?;
            let checkpoint = self.checkpoints[path.name()];
            let remaining = Path::APPLICATION.len() - slot;
            let expected = json!({
                "stats": {"revision": "2", "earliest": dec(end), "end": dec(end), "rows": "0",
                          "frontier": dec(end - 1), "protected": "0", "blocked": false,
                          "expired": remaining.to_string()},
                "status": self.idle(path.name(), checkpoint, end, false),
            });
            let actual = json!({"stats": retention(&admin["stats"]), "status": status(&observed)});
            self.records.push(
                path,
                &[STATS, STATUS],
                "expired",
                Observed,
                (&expected, &actual),
                "none",
            )?;
            let subscription = observed["status"]["identity"].clone();
            self.reset(
                deployment,
                slot,
                path,
                &[CHANGE],
                "reset-expired",
                &subscription,
            )
            .await?;
        }
        Ok(())
    }

    /// Seal the only source lane, then retire revision 2. Each later path
    /// replays the first path's operation identity.
    async fn retire(&mut self, deployment: &Deployment) -> Result<()> {
        let minimum = Self::minimum(deployment).to_owned();
        let operation = identity()?;
        let mut lane = None;
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let sealed = send(deployment, slot, path, "seal", json!({"seal": operation})).await?;
            let first = lane.get_or_insert_with(|| sealed["lane"].clone());
            let expected =
                json!({"lane": first, "operation": operation, "terminal": self.notes.len()});
            self.records.push(
                path,
                SEAL,
                "seal",
                OutcomeKind::Committed,
                (&expected, &sealed),
                &minimum,
            )?;
        }
        let terminal = dec(self.notes.len() as i64);
        until(deployment, "stream-admin", json!({}), |admin| {
            admin["sources"]["records"][0]["sealed"] == true
                && admin["sources"]["records"][0]["accepted_through"] == terminal
        })
        .await?;

        let operation = identity()?;
        let fields = json!({"id": operation, "revision": 2});
        let mut accepted = Vec::new();
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let reply = send(deployment, slot, path, "stream-retire", fields.clone()).await?;
            accepted.push(json!({
                "resource": reply["resource"], "operation": reply["operation"],
                "accepted": matches!(reply["state"].as_str(), Some("retiring" | "deleted")),
                "last_error": reply["last_error"],
            }));
        }
        let fields = json!({"id": operation});
        until(deployment, "stream-retirement", fields.clone(), |status| {
            status["state"] == "deleted"
        })
        .await?;
        let expected = json!({
            "retire": {"resource": INITIAL, "operation": operation, "accepted": true, "last_error": null},
            "status": {"resource": INITIAL, "operation": operation, "state": "deleted", "last_error": null},
        });
        for ((slot, path), reply) in Path::APPLICATION.into_iter().enumerate().zip(accepted) {
            let status = send(deployment, slot, path, "stream-retirement", fields.clone()).await?;
            let actual = json!({"retire": reply, "status": {
                "resource": status["resource"], "operation": status["operation"],
                "last_error": status["last_error"], "state": status["state"],
            }});
            self.records.push(
                path,
                RETIRE,
                "retire",
                OutcomeKind::Committed,
                (&expected, &actual),
                &minimum,
            )?;
        }
        Ok(())
    }

    /// Restart all three voters with the successor selected. Before any path
    /// continues, each voter must bind the active successor and keep the
    /// class schemas it admitted before the restart.
    async fn redeploy(
        &mut self,
        plan: &evidence::Plan,
        deployment: &Deployment,
        faults: &mut Faults,
    ) -> Result<()> {
        let voters = &deployment.slots[..3];
        let mut before = None;
        for slot in voters {
            let schemas = observe(deployment, slot.index).await?["schemas"].clone();
            ensure!(
                before.get_or_insert_with(|| schemas.clone()) == &schemas,
                "voters admitted different class schemas: {schemas}"
            );
        }
        let before = before.context("no voter")?;
        let reply = Lab::open(plan)?
            .action(Action::RedeploySuccessor, 0)
            .await?;
        let timing = reply.redeploy.context("the runner reported no redeploy")?;
        let mut resources: Vec<_> = (0..deployment.configuration.occupancy)
            .map(|index| format!("{:032x}", index + 1))
            .collect();
        let definitions = resources.clone();
        resources[0] = SELECTED.into();
        let mut cut = Vec::new();
        for slot in voters {
            let deadline = Instant::now() + SETTLE;
            let voter = loop {
                let voter = send(
                    deployment,
                    slot.index,
                    Path::Native,
                    "stream-voter",
                    json!({}),
                )
                .await;
                if voter
                    .as_ref()
                    .is_ok_and(|voter| voter["configuration"]["state"] == "active")
                {
                    break voter?;
                }
                ensure!(
                    Instant::now() < deadline,
                    "voter {} did not activate the successor: {voter:?}",
                    slot.index
                );
                tokio::time::sleep(POLL).await;
            };
            let deployed = observe(deployment, slot.index).await?;
            ensure!(
                voter["resource"] == SELECTED
                    && voter["configuration"]["resource"] == SELECTED
                    && deployed["resources"] == json!(resources)
                    && deployed["definitions"] == json!(definitions)
                    && deployed["schemas"] == before,
                "voter {} did not activate the successor under its admitted schemas: {voter} {deployed}",
                slot.index
            );
            cut.push(RedeployedVoter {
                process: slot.process.clone(),
                resource: text(&voter["resource"])?,
                state: text(&voter["configuration"]["state"])?,
                schemas: deployed["schemas"].clone(),
            });
        }
        faults.redeploy(RedeployCut {
            timing,
            retired: INITIAL.into(),
            selected: SELECTED.into(),
            admitted: before,
            voters: cut,
        });
        Ok(())
    }

    /// Every path emits to the successor and reads it from the start. The
    /// retired resource's cursor and receipt name another resource.
    async fn successor(&mut self, deployment: &Deployment) -> Result<()> {
        use OutcomeKind::{Observed, Refused};
        self.notes.clear();
        self.digests.clear();
        self.checkpoints
            .values_mut()
            .for_each(|checkpoint| *checkpoint = 0);
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let note = format!("{}-successor", path.name());
            let page = self.emit(deployment, slot, path, note).await?;
            let expected = self.page(1, 1, &page)?;
            self.records.push(
                path,
                &[READ],
                "successor-read",
                Observed,
                (&expected, &Self::read(&page)),
                "none",
            )?;
            let (cursor, receipt) = self.held[&path].clone();
            let read = send(
                deployment,
                slot,
                path,
                "stream-read",
                json!({"cursor": cursor}),
            )
            .await?;
            let expected = refused("InvalidCursor", Value::Null);
            self.records.push(
                path,
                &[READ],
                "successor-cursor",
                Refused,
                (&expected, &read),
                "none",
            )?;
            let acked = send(
                deployment,
                slot,
                path,
                "stream-ack",
                json!({"receipt": receipt}),
            )
            .await?;
            let expected = refused("StaleReceipt", Value::Null);
            self.records.push(
                path,
                ACK,
                "successor-receipt",
                Refused,
                (&expected, &acked),
                "none",
            )?;
            let symbols: Vec<_> = ADMIN.iter().chain(SUCCESSOR).copied().collect();
            self.admin(
                deployment,
                slot,
                path,
                &symbols,
                "successor-admin",
                SELECTED,
            )
            .await?;
        }
        Ok(())
    }
}
