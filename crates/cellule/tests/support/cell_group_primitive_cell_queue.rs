// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Reconcile a lost enqueue receipt with the owning cell's independently
//! queried delivery sequence. Each public path submits one distinct job.
#![allow(clippy::disallowed_methods)] // The outer driver owns its polling clock.

use super::{
    evidence::{Outcome, OutcomeKind, Plan},
    primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record},
    primitive_events::{self as events, Call},
    primitive_lab::{shift_clock, Action, Lab},
    primitive_leader::select_leader,
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{cell_queue::Policy, Application, Registry};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

const WRITES: &[&str] = &[
    "cellule::sdk::cell_queue::CellQueue::enqueue",
    "cellule::sdk::cell_queue::CellQueue::enqueue_at",
    "cellule::sdk::cell_queue::CellQueue::enqueue_json",
    "cellule::sdk::cell_queue::CellQueue::pop",
    "cellule::sdk::cell_queue::CellQueue::ack",
    "cellule::sdk::cell_queue::CellQueue::retry",
    "cellule::sdk::cell_queue::CellQueue::redrive",
    "cellule::sdk::cell_queue::CellQueue::dead_letter",
    "cellule::sdk::cell_queue::CellQueue::discard_dead_letter",
];

const READS: &[&str] = &[
    "cellule::sdk::Application::cell_queue_policy",
    "cellule::sdk::Context::cell_queue",
    "cellule::sdk::Invocation::CellQueue",
    "cellule::sdk::RaftClass::cell_queue",
    "cellule::sdk::Registry::cell_queue",
    "cellule::sdk::Storage::cell_queue",
    "cellule::sdk::TransactionStorage::queue",
    "cellule::sdk::cell_queue",
    "cellule::sdk::cell_queue::CellQueue",
    "cellule::sdk::cell_queue::CellQueue::oldest_dead_letter",
    "cellule::sdk::cell_queue::CellQueue::stats",
    "cellule::sdk::cell_queue::Delivery",
    "cellule::sdk::cell_queue::Error",
    "cellule::sdk::cell_queue::Message",
    "cellule::sdk::cell_queue::MessageId",
    "cellule::sdk::cell_queue::Policy",
    "cellule::sdk::cell_queue::Receipt",
    "cellule::sdk::cell_queue::Result",
    "cellule::sdk::cell_queue::Stats",
];

#[derive(Default)]
pub struct Jobs {
    check_bounds: bool,
    scoped_lifecycle: bool,
    checkpoint: Option<String>,
    submitted: BTreeMap<Path, Call>,
    records: BTreeMap<Path, Vec<Record>>,
}

impl Jobs {
    pub fn bounds() -> Self {
        Self {
            check_bounds: true,
            ..Default::default()
        }
    }

    async fn boundaries(
        &mut self,
        d: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
    ) -> Result<String> {
        let call = Call::new(
            path,
            events::SUBMIT,
            json!({"key": format!("bounds/{}",path.name())}),
        )?;
        let result = call.send(d, call.base(d, slot)).await?;
        let expected = json!([
            call.identity,
            path.name(),
            "PayloadTooLarge",
            0,
            16,
            "CapabilityMissing"
        ]);
        ensure!(result == expected, "wrong bounds result {result}");
        let actual = self.read(d, (slot + 1) % 3, false).await?;
        let expected_state = serde_json::to_vec(&self.expected(false))?;
        let actual_state = serde_json::to_vec(&actual)?;
        for (kind, symbol, field, code) in [
            (
                "bounds-refused",
                "cellule::sdk::cell_queue::CellQueue::enqueue",
                2,
                Some("PayloadTooLarge"),
            ),
            (
                "bounds-admitted",
                "cellule::sdk::cell_queue::CellQueue::pop",
                4,
                None,
            ),
            (
                "provenance-refused",
                "cellule::sdk::TransactionStorage::queue",
                5,
                Some("CapabilityMissing"),
            ),
        ] {
            let identity = format!("{}/{kind}", call.identity);
            faults.push(path, kind, &identity);
            if kind == "bounds-refused" {
                faults.push(path, "fallback-absent", &identity);
            }
            let outcome = if code.is_some() {
                OutcomeKind::Refused
            } else {
                OutcomeKind::Committed
            };
            self.records.entry(path).or_default().push(Record {
                symbol,
                identity,
                expected: Outcome::new(
                    outcome,
                    &serde_json::to_vec(&expected[field])?,
                    &expected_state,
                    code,
                ),
                observed: Outcome::new(
                    outcome,
                    &serde_json::to_vec(&result[field])?,
                    &actual_state,
                    code,
                ),
                proof: d.configuration.minimum.clone(),
                duplicate_commits: 0,
            });
        }
        Ok(format!("{}/bounds-refused", call.identity))
    }

    fn expected(&self, sibling: bool) -> Value {
        let mut expected = json!({"jobs": [0, 0, 0]});
        if !sibling {
            if let Some(id) = &self.checkpoint {
                expected["checkpoint"] = json!(id);
            }
        }
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            if let Some(call) = self.submitted.get(&path) {
                let owner = if sibling {
                    Path::APPLICATION[(slot + 1) % 3]
                } else {
                    path
                };
                expected[owner.name()] = json!([call.identity, [1, 2, 1, 1], call.identity]);
            }
        }
        expected
    }

    async fn read(&self, d: &Deployment, slot: usize, sibling: bool) -> Result<Value> {
        let name = if sibling { "p1" } else { "p0" };
        let expected = self.expected(sibling);
        wait_for_settlement(name, &expected, Duration::from_secs(45), || {
            events::query(d, slot, name, "cell-queue-state")
        })
        .await
    }

    async fn submit(
        &mut self,
        d: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
        cut: &str,
    ) -> Result<()> {
        let key = if cut == "retry" {
            path.name().to_string()
        } else {
            format!("{cut}/{}", path.name())
        };
        let call = Call::new(path, events::SUBMIT, json!({"key": key}))?;
        let upstream = call
            .base(d, slot)
            .strip_prefix("http://")
            .context("relay upstream")?;
        let relay = Relay::start(upstream.parse()?).await?;
        relay.arm();
        let result = call.send(d, &format!("http://{}", relay.address())).await;
        ensure!(result.is_err(), "relay returned the enqueue receipt");
        relay.settled(1)?;
        faults.push(path, "commit-reply-lost", &call.identity);
        if d.configuration.occupancy == 2 {
            // The same ID on another cell denotes a different command.
            let index = Path::APPLICATION
                .iter()
                .position(|p| *p == path)
                .context("application path")?;
            let other = Path::APPLICATION[(index + 1) % 3].name();
            let reply = call.sibling(d, slot, other).await?;
            ensure!(reply == json!([call.identity, other]));
        }
        ensure!(self.submitted.insert(path, call).is_none());
        if d.configuration.occupancy == 2 {
            self.read(d, (slot + 2) % 3, true).await?;
        }
        if matches!(cut, "redeploy" | "idle" | "movement" | "disaster") {
            return Ok(());
        }
        if matches!(cut, "retry" | "archive") {
            self.read(d, (slot + 1) % 3, false).await?;
            return Ok(());
        }
        let mut expected = self.expected(false);
        let command = &self.submitted[&path].identity;
        if cut == "clock" {
            expected["jobs"] = json!([1, 0, 0]);
            expected[path.name()] = json!([command, null, null]);
        } else {
            expected["jobs"] = json!([0, 1, 0]);
            expected[path.name()] = json!([command, [1], null]);
        }
        for _ in 0..50 {
            if events::query(d, slot, "p0", "cell-queue-state").await? == expected {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        anyhow::bail!("queue never reached the {cut} cut")
    }

    async fn replay(
        &mut self,
        d: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
        joined: Option<usize>,
    ) -> Result<()> {
        let call = &self.submitted[&path];
        let through = joined.unwrap_or((slot + 1) % 3);
        let reply = call.send(d, call.base(d, through)).await?;
        let expected = json!([call.identity, path.name()]);
        ensure!(reply == expected, "replayed enqueue receipt changed");
        let state = self
            .read(d, joined.map_or((slot + 2) % 3, |_| slot % 2), false)
            .await?;
        let other = Path::APPLICATION[(slot + 1) % 3].name();
        let peer = if d.configuration.occupancy == 2 {
            self.read(d, through, true).await?[other].clone()
        } else {
            Value::Null
        };
        let predicted = self.expected(false);
        let sibling = if d.configuration.occupancy == 2 {
            self.expected(true)[other].clone()
        } else {
            Value::Null
        };
        let predicted_state =
            serde_json::to_vec(&json!([predicted[path.name()], predicted["jobs"], sibling]))?;
        let observed_state = serde_json::to_vec(&json!([state[path.name()], state["jobs"], peer]))?;
        let receipt = serde_json::to_vec(&expected)?;
        let actual = serde_json::to_vec(&reply)?;
        let scoped_lifecycle = self.scoped_lifecycle;
        let records = self.records.entry(path).or_default();
        for &symbol in WRITES.iter().chain(READS) {
            let kind = if WRITES.contains(&symbol) {
                OutcomeKind::Committed
            } else {
                OutcomeKind::Observed
            };
            records.push(Record {
                symbol,
                identity: operation_identity(&call.identity, symbol, scoped_lifecycle),
                expected: Outcome::new(kind, &receipt, &predicted_state, None),
                observed: Outcome::new(kind, &actual, &observed_state, None),
                proof: d.configuration.minimum.clone(),
                duplicate_commits: 0,
            });
        }
        faults.push(path, "same-id-reconciled", &call.identity);
        Ok(())
    }
}

// Retry evidence binds each operation to command/symbol. Scoped lifecycle
// cuts also require a committed ledger row keyed by the original command.
fn operation_identity(command: &str, symbol: &str, scoped: bool) -> String {
    if scoped && symbol == WRITES[0] {
        command.to_owned()
    } else {
        format!("{command}/{symbol}")
    }
}

#[test]
fn retry_ledger_names_every_operation_and_lifecycle_keeps_the_command() {
    let command = "1234567890abcdef1234567890abcdef:1";
    let mut original = 0;
    for &symbol in WRITES.iter().chain(READS) {
        let qualified = format!("{command}/{symbol}");
        assert_eq!(operation_identity(command, symbol, false), qualified);
        let lifecycle = operation_identity(command, symbol, true);
        if lifecycle == command {
            assert!(WRITES.contains(&symbol));
            original += 1;
        } else {
            assert_eq!(lifecycle, qualified);
        }
    }
    assert_eq!(original, 1);
}

#[path = "cell_group_queue_archive.rs"]
mod archive;
#[path = "cell_group_queue_disaster.rs"]
mod disaster;
#[path = "cell_group_queue_lifecycle.rs"]
mod lifecycle;
#[path = "cell_group_queue_movement.rs"]
mod movement;
#[path = "cell_group_queue_recovery.rs"]
mod recovery;

impl FamilyDriver for Jobs {
    fn entries(&self) -> &'static [&'static str] {
        &["cell-queue"]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        WRITES
            .iter()
            .chain(READS)
            .map(|&symbol| (symbol, Path::APPLICATION.to_vec()))
            .collect()
    }

    fn prepare<'a>(&'a mut self, d: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let policy = Policy::default();
            let registry =
                Registry::new(|_, _| Box::pin(async { anyhow::bail!("unexpected request") }))
                    .cell("Probe", |_, _| anyhow::bail!("unexpected activation"))?
                    .cell_queue("Probe", "jobs", policy)?;
            ensure!(registry.cell_queue_policy("Probe", "jobs") == Some(policy));
            ensure!(registry.cell_queue("Probe", "jobs", policy).is_err());
            d.enroll_probes(Duration::from_secs(30)).await
        })
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        d: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
                match phase {
                    Phase::Baseline if self.check_bounds => {
                        self.boundaries(d, slot, path, faults).await?;
                    }
                    Phase::Baseline => {
                        self.read(d, slot, false).await?;
                    }
                    Phase::LoseReplies { leader } => {
                        let cut = if leader.is_some() && path == Path::Axum {
                            "leader"
                        } else {
                            "retry"
                        };
                        self.submit(d, leader.unwrap_or(slot), path, faults, cut)
                            .await?
                    }
                    Phase::Reconcile { joined } => {
                        self.replay(d, slot, path, faults, joined).await?
                    }
                    Phase::Minority { survivor } => {
                        let reply = d
                            .client
                            .get(format!(
                                "{}/sdk/p0/cell-queue-state",
                                d.slots[survivor].command
                            ))
                            .bearer_auth(&d.token)
                            .header("x-query-id", events::identity()?)
                            .send()
                            .await?;
                        ensure!(
                            reply.status() == 503,
                            "minority served a linearizable queue read"
                        );
                        break;
                    }
                }
            }
            Ok(())
        })
    }

    fn recover_child<'a>(
        &'a mut self,
        d: &'a Deployment,
        leader: usize,
        _: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.read(d, leader, false).await?;
            Ok(())
        })
    }

    fn lifecycle<'a>(
        &'a mut self,
        scenario: &'a str,
        plan: &'a Plan,
        d: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.run_lifecycle(scenario, plan, d, faults))
    }

    fn clock<'a>(
        &'a mut self,
        plan: &'a Plan,
        d: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let [old, next, follower] = d.slots.as_slice() else {
                anyhow::bail!("three voters required")
            };
            let mut lab = Lab::open(plan)?;
            let initial = select_leader(d, &[0, 1, 2], "probe", old.index).await?;
            shift_clock(d, &mut lab, faults, old, 0, 120).await?;
            shift_clock(d, &mut lab, faults, next, 0, -120).await?;
            self.submit(d, old.index, Path::Sdk, faults, "clock")
                .await?;
            lab.action(Action::Pause, follower.index as u64).await?;
            faults.physical("process-suspended", &[follower]);
            let moved = select_leader(d, &[old.index, next.index], "probe", next.index).await?;
            ensure!(moved.history() == initial.history() && moved.term > initial.term);
            faults.physical("clock-leader-changed", &[old, next]);
            lab.action(Action::Resume, follower.index as u64).await?;
            faults.physical("process-resumed", &[follower]);
            let pending = events::query(d, next.index, "p0", "cell-queue-state").await?;
            ensure!(pending["jobs"] == json!([1, 0, 0]) && pending["sdk"][1].is_null());
            shift_clock(d, &mut lab, faults, next, -120, 200).await?;
            self.read(d, next.index, false).await?;
            for (slot, path) in Path::APPLICATION.into_iter().enumerate().skip(1) {
                self.submit(d, slot, path, faults, "retry").await?;
            }
            for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
                self.replay(d, slot, path, faults, None).await?;
            }
            faults.physical("timer-recovered", &[next]);
            Ok(())
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        self.records
            .remove(&path)
            .context("missing cell queue receipts")
    }
}

async fn wait_for_settlement<F: std::future::Future<Output = Result<Value>>>(
    name: &str,
    expected: &Value,
    mut remaining: Duration,
    mut read: impl FnMut() -> F,
) -> Result<Value> {
    // Every observation is a linearizable read on the group doing the work.
    // Back off while it settles, preserving the original total sleep budget.
    // Always observe the final interval before reporting a timeout.
    let mut interval = Duration::from_millis(100);
    loop {
        let state = read().await?;
        if state["jobs"] == json!([0, 0, 0]) {
            ensure!(
                &state == expected,
                "wrong delivery state on {name}: {state}, expected {expected}"
            );
            return Ok(state);
        }
        ensure!(
            !remaining.is_zero(),
            "jobs failed to settle on {name}: {state}, expected {expected}"
        );
        let delay = remaining.min(interval);
        tokio::time::sleep(delay).await;
        remaining -= delay;
        interval = (interval * 2).min(Duration::from_millis(400));
    }
}

#[tokio::test]
async fn settlement_checks_the_last_interval_and_requires_the_exact_receipt() -> Result<()> {
    let pending = json!({"jobs": [0, 1, 0]});
    let expected = json!({"jobs": [0, 0, 0], "sdk": ["id", [1, 2, 1, 1], "id"]});
    let mut observations = [pending.clone(), expected.clone()].into_iter();
    let value = wait_for_settlement("p0", &expected, Duration::from_millis(1), || {
        std::future::ready(observations.next().context("unexpected extra read"))
    })
    .await?;
    ensure!(value == expected);
    for invalid in [pending, json!({"jobs": [0, 0, 0]})] {
        let error = wait_for_settlement("p0", &expected, Duration::ZERO, || {
            std::future::ready(Ok(invalid.clone()))
        })
        .await
        .unwrap_err();
        ensure!(error.to_string().contains(&invalid.to_string()));
    }
    Ok(())
}

/// The ordinary node fixture and the test driver are separate processes.
/// Only the measurement-bound slot can answer in its private disk directory.
pub(super) async fn ordinary(case: &str) -> Result<()> {
    use crate::evidence::{Execution, Platform, SECRETS_ENV};
    let Some(mut execution) = Execution::from_env(case)? else {
        return crate::primitive_driver::check_coverage(&Jobs::default());
    };
    let plan = execution.plan();
    if execution.cells()[0].configuration().backend == "cell-group-raft" {
        let config = execution.cells()[0].configuration();
        ensure!(
            execution.cells().len() == 1
                && config.path == "sdk"
                && matches!(config.feature.as_str(), "native-no-default" | "mixed")
        );
        return crate::primitive_driver::run_execution(
            case,
            vec![Box::new(Jobs::default())],
            Some(execution),
        )
        .await;
    }
    let [slot] = plan.slots.as_slice() else {
        anyhow::bail!("one ordinary node fixture required")
    };
    ensure!(plan.platform == Platform::Docker && slot.role == "ordinary" && slot.slot == 0);
    let [cell] = execution.cells() else {
        anyhow::bail!("one ordinary SDK path required")
    };
    let cfg = cell.configuration();
    ensure!(
        cell.context().entry == "cell-queue"
            && cell.context().scenario == "compatibility"
            && cfg.path == "sdk"
            && cfg.namespace == "ordinary"
            && cfg.image == "ordinary"
            && cfg.occupancy == 1
            && matches!(cfg.backend.as_str(), "fleet" | "bucket")
            && cfg.backend == cfg.minimum
            && matches!(
                cfg.feature.as_str(),
                "native" | "native-no-default" | "mixed" | "javascript" | "python"
            )
    );
    let dir = std::path::PathBuf::from(
        std::env::var_os(SECRETS_ENV).context("missing execution directory")?,
    )
    .join("ordinary");
    let request = events::identity()?;
    let adapter = match cfg.feature.as_str() {
        "javascript" | "python" => Some(cfg.feature.as_str()),
        _ => None,
    };
    let expected = json!({"request":request, "bucket":plan.rustfs.bucket,"backend":cfg.backend,
        "attempts":[1,2,3,1],"adapter":adapter});
    tokio::fs::write(dir.join("sending"), &request).await?;
    tokio::fs::rename(dir.join("sending"), dir.join("request")).await?;
    let actual: Value = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            match tokio::fs::read(dir.join("response")).await {
                Ok(bytes) => return Ok::<_, anyhow::Error>(serde_json::from_slice(&bytes)?),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
                Err(err) => return Err(err.into()),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("ordinary node did not finish recovery")??;
    ensure!(
        actual == expected,
        "unexpected ordinary node result {actual}"
    );
    let proof = cfg.backend.clone();
    let cell = &mut execution.cells_mut()[0];
    for &symbol in WRITES.iter().chain(READS) {
        let kind = if WRITES.contains(&symbol) {
            OutcomeKind::Committed
        } else {
            OutcomeKind::Observed
        };
        let outcome = |result: &Value| -> Result<Outcome> {
            Ok(Outcome::new(
                kind,
                &serde_json::to_vec(result)?,
                &serde_json::to_vec(&result["attempts"])?,
                None,
            ))
        };
        cell.record(
            symbol,
            &format!("{request}/{symbol}"),
            outcome(&expected)?,
            outcome(&actual)?,
            &proof,
            0,
        )?;
    }
    execution.finish()?;
    Ok(())
}
