// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Guest cell storage under case 14's managed leader schedule.
//!
//! The packaged guest voters serve the same group controls as native voters,
//! so the shared schedule in `primitive_leader` places, kills, replaces and
//! restarts them. This driver loses the original write's reply at the
//! scheduled leader, observes the minority's typed refusal, and reconciles the
//! original identity through the joined standby after its retained restart.
#![allow(clippy::disallowed_methods)] // Runner requests are outside the voters' execution domains.

use super::{
    evidence, observe_rf3, read_reply, readback, Relay, BATCH, DELETE, GET, IDENTITY, INITIAL,
    JAVASCRIPT, NEXT, PEER, PEER_STORAGE, PRIMARY, PRIMARY_STORAGE, PUT, PYTHON, PYTHON_SYMBOLS,
    V8_SYMBOLS,
};
use crate::{
    primitive_driver::{
        check_coverage, phase, Deployment, FamilyDriver, Faults, Path, Phase, Record,
    },
    primitive_leader,
};
use anyhow::{ensure, Context as _, Result};
use evidence::{Outcome, OutcomeKind, OutcomeKind::*};
use futures_util::future::BoxFuture;
use reqwest::StatusCode;
use serde_json::{json, Value};

const SURVIVOR: usize = 0;
const FOLLOWER: usize = 1;
const MINORITY: &str = "/lifecycle/minority";
const ADMISSION_READY: &str = "/lifecycle/admission-ready";

/// Every leader execution of a guest storage entry is this driver's.
pub fn targets(execution: &evidence::Execution) -> bool {
    execution
        .cells()
        .iter()
        .any(|cell| matches!(cell.context().entry.as_str(), JAVASCRIPT | PYTHON))
}

/// Without a plan, check that both languages' drivers cover their entries.
pub fn check() -> Result<()> {
    for python in [false, true] {
        check_coverage(&GuestStorageLeader::new(python, "quorum".into(), 1))?;
    }
    Ok(())
}

struct Results {
    committed: Value,
    put: Option<Value>,
    next: Value,
    deleted: Option<Value>,
    replay: Value,
    current: Value,
}

struct GuestStorageLeader {
    python: bool,
    durability: String,
    occupancy: u64,
    committed: Option<(Value, Option<Value>)>,
    observed: Option<Results>,
}

impl GuestStorageLeader {
    fn new(python: bool, durability: String, occupancy: u64) -> Self {
        Self {
            python,
            durability,
            occupancy,
            committed: None,
            observed: None,
        }
    }

    fn symbols(&self) -> Vec<&'static str> {
        if self.python {
            PYTHON_SYMBOLS
                .into_iter()
                .chain([INITIAL, BATCH, GET, PUT, DELETE])
                .collect()
        } else {
            V8_SYMBOLS.to_vec()
        }
    }

    fn additional(&self) -> impl Iterator<Item = (&'static str, u64, usize, Value)> {
        let cells = (self.occupancy == 2).then_some([
            ("/cells/two", 7, 1, json!({"count": 7, "writes": 1})),
            ("/peer-cells/two", 9, 2, json!({"count": 9, "writes": 1})),
        ]);
        cells.into_iter().flatten()
    }

    async fn baseline(&mut self, deployment: &Deployment) -> Result<()> {
        let url = |slot: usize, path: &str| format!("{}{path}", deployment.slots[slot].public);
        let client = &deployment.client;
        read_reply(
            client.get(url(SURVIVOR, PRIMARY)).send().await?,
            StatusCode::OK,
            &json!({"count": 0, "writes": 0}),
        )
        .await?;
        if self.python {
            read_reply(
                client.get(url(FOLLOWER, PRIMARY_STORAGE)).send().await?,
                StatusCode::OK,
                &readback::expected(None, None),
            )
            .await?;
        }
        read_reply(
            client
                .post(url(FOLLOWER, PEER))
                .json(&json!({"id": "original", "delta": 5}))
                .send()
                .await?,
            StatusCode::OK,
            &json!({"count": 5, "writes": 1}),
        )
        .await?;
        for (path, delta, slot, expected) in self.additional() {
            read_reply(
                client
                    .post(url(slot, path))
                    .json(&json!({"id": "original", "delta": delta}))
                    .send()
                    .await?,
                StatusCode::OK,
                &expected,
            )
            .await?;
            read_reply(
                client.get(url((slot + 1) % 3, path)).send().await?,
                StatusCode::OK,
                &expected,
            )
            .await?;
        }
        Ok(())
    }

    /// Lose the original write's reply at the scheduled leader, then prove
    /// the commit through another voter before the leader is killed.
    async fn lose_reply(
        &mut self,
        deployment: &Deployment,
        leader: usize,
        faults: &mut Faults,
    ) -> Result<()> {
        ensure!(
            leader != SURVIVOR,
            "the reply loss must precede the leader kill"
        );
        let upstream = deployment.slots[leader]
            .public
            .strip_prefix("http://")
            .context("guest voter public endpoint requires a numeric HTTP socket")?
            .parse()?;
        let relay = Relay::start(upstream).await?;
        relay.arm();
        let lost = deployment
            .client
            .post(format!("http://{}{PRIMARY}", relay.address()))
            .json(&json!({"id": "original", "delta": 2}))
            .send()
            .await;
        ensure!(lost.is_err(), "the original response reached the caller");
        relay.settled(1)?;
        faults.push(Path::Sdk, "commit-reply-lost", IDENTITY);
        let url = |path: &str| format!("{}{path}", deployment.slots[SURVIVOR].public);
        let committed = read_reply(
            deployment.client.get(url(PRIMARY)).send().await?,
            StatusCode::OK,
            &json!({"count": 2, "writes": 1}),
        )
        .await?;
        let put = if self.python {
            Some(
                read_reply(
                    deployment.client.get(url(PRIMARY_STORAGE)).send().await?,
                    StatusCode::OK,
                    &readback::expected(Some(2), Some(2)),
                )
                .await?,
            )
        } else {
            None
        };
        self.committed = Some((committed, put));
        Ok(())
    }

    /// With two voters stopped, the remaining voter reports the public
    /// mutation and read as unknown rather than success or absence.
    async fn minority(&mut self, deployment: &Deployment, survivor: usize) -> Result<()> {
        let url = |path: &str| format!("{}{path}", deployment.slots[survivor].public);
        let client = &deployment.client;
        let unknown = json!({"code": "Ambiguous", "outcome": "unknown"});
        for mutation in [false, true] {
            read_reply(
                client.get(url(ADMISSION_READY)).send().await?,
                StatusCode::OK,
                &json!(true),
            )
            .await?;
            let request = if mutation {
                client.post(url(MINORITY))
            } else {
                client.get(url(MINORITY))
            };
            read_reply(
                request.send().await?,
                StatusCode::SERVICE_UNAVAILABLE,
                &unknown,
            )
            .await?;
        }
        Ok(())
    }

    /// Replay the original identity through the joined standby after its
    /// retained restart. The minority's mutation must not have applied.
    async fn reconcile(
        &mut self,
        deployment: &Deployment,
        joined: usize,
        faults: &mut Faults,
    ) -> Result<()> {
        let (committed, put) = self
            .committed
            .take()
            .context("reconcile before reply loss")?;
        let url = |slot: usize, path: &str| format!("{}{path}", deployment.slots[slot].public);
        let client = &deployment.client;
        let write = |slot, id, delta| {
            client
                .post(url(slot, PRIMARY))
                .json(&json!({"id": id, "delta": delta}))
        };
        let first = json!({"count": 2, "writes": 1});
        let later = json!({"count": 6, "writes": 2});
        let next = read_reply(
            write(joined, "next", 4).send().await?,
            StatusCode::OK,
            &later,
        )
        .await?;
        let deleted = if self.python {
            Some(
                read_reply(
                    client.get(url(joined, PRIMARY_STORAGE)).send().await?,
                    StatusCode::OK,
                    &readback::expected(Some(6), None),
                )
                .await?,
            )
        } else {
            None
        };
        let replay = read_reply(
            write(joined, "original", 2).send().await?,
            StatusCode::OK,
            &first,
        )
        .await?;
        read_reply(
            write(FOLLOWER, "original", 3).send().await?,
            StatusCode::CONFLICT,
            &json!({"error": "operation identity conflict"}),
        )
        .await?;
        let current = read_reply(
            client.get(url(FOLLOWER, PRIMARY)).send().await?,
            StatusCode::OK,
            &later,
        )
        .await?;
        read_reply(
            client.get(url(joined, PEER)).send().await?,
            StatusCode::OK,
            &json!({"count": 5, "writes": 1}),
        )
        .await?;
        if self.python {
            read_reply(
                client.get(url(SURVIVOR, PRIMARY_STORAGE)).send().await?,
                StatusCode::OK,
                &readback::expected(Some(6), None),
            )
            .await?;
            read_reply(
                client.get(url(SURVIVOR, PEER_STORAGE)).send().await?,
                StatusCode::OK,
                &readback::expected(Some(5), Some(5)),
            )
            .await?;
        }
        for (path, _, _, expected) in self.additional() {
            read_reply(
                client.get(url(joined, path)).send().await?,
                StatusCode::OK,
                &expected,
            )
            .await?;
        }
        faults.push(Path::Sdk, "same-id-reconciled", IDENTITY);
        self.observed = Some(Results {
            committed,
            put,
            next,
            deleted,
            replay,
            current,
        });
        Ok(())
    }
}

impl FamilyDriver for GuestStorageLeader {
    fn entries(&self) -> &'static [&'static str] {
        if self.python {
            &[PYTHON]
        } else {
            &[JAVASCRIPT]
        }
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        self.symbols()
            .into_iter()
            .map(|symbol| (symbol, vec![Path::Sdk]))
            .collect()
    }

    fn prepare<'a>(&'a mut self, _deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match phase {
                Phase::Baseline => self.baseline(deployment).await,
                Phase::LoseReplies {
                    leader: Some(leader),
                } => self.lose_reply(deployment, leader, faults).await,
                Phase::Minority { survivor } => self.minority(deployment, survivor).await,
                Phase::Reconcile {
                    joined: Some(joined),
                } => self.reconcile(deployment, joined, faults).await,
                phase => anyhow::bail!("guest storage leader driver has no {phase:?} step"),
            }
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        ensure!(path == Path::Sdk, "guest storage serves only the SDK path");
        let observed = self.observed.take().context("records before reconcile")?;
        let first = json!({"count": 2, "writes": 1});
        let later = json!({"count": 6, "writes": 2});
        let ([read, apply, sql, sync], python) = if self.python {
            (PYTHON_SYMBOLS, true)
        } else {
            (V8_SYMBOLS, false)
        };
        let committed = &observed.committed;
        let (replay, current) = (&observed.replay, &observed.current);
        let mut rows = vec![
            (
                IDENTITY,
                read,
                Observed,
                (&first["count"], &later),
                (&committed["count"], current),
            ),
            (
                IDENTITY,
                apply,
                Committed,
                (&first, &later),
                (replay, current),
            ),
            (
                IDENTITY,
                sql,
                Observed,
                (&first["writes"], &later),
                (&committed["writes"], current),
            ),
            (
                IDENTITY,
                sync,
                Committed,
                (&first, &first),
                (replay, committed),
            ),
        ];
        let expected_put = readback::expected(Some(2), Some(2));
        let expected_delete = readback::expected(Some(6), None);
        if python {
            let put = observed
                .put
                .as_ref()
                .context("missing Python put readback")?;
            let deleted = observed
                .deleted
                .as_ref()
                .context("missing Python delete readback")?;
            for (symbol, field) in [(INITIAL, "initial"), (BATCH, "batch"), (GET, "marker")] {
                rows.push((
                    IDENTITY,
                    symbol,
                    Observed,
                    (&expected_put[field], &expected_delete[field]),
                    (&put[field], &deleted[field]),
                ));
            }
            rows.push((
                IDENTITY,
                PUT,
                Committed,
                (&first, &expected_put),
                (replay, put),
            ));
            rows.push((
                NEXT,
                DELETE,
                Committed,
                (&later, &expected_delete),
                (&observed.next, deleted),
            ));
        }
        rows.into_iter()
            .map(|(operation, symbol, kind, expected, observed)| {
                Ok(Record {
                    symbol,
                    identity: format!("{operation}/{symbol}"),
                    expected: outcome(kind, expected)?,
                    observed: outcome(kind, observed)?,
                    proof: if kind == Committed {
                        self.durability.clone()
                    } else {
                        "none".into()
                    },
                    duplicate_commits: 0,
                })
            })
            .collect()
    }
}

fn outcome(kind: OutcomeKind, (result, state): (&Value, &Value)) -> Result<Outcome> {
    Ok(Outcome::new(
        kind,
        &serde_json::to_vec(result)?,
        &serde_json::to_vec(state)?,
        None,
    ))
}

/// Run one guest storage cell through the managed leader schedule.
pub async fn run(mut execution: evidence::Execution) -> Result<()> {
    let [cell] = execution.cells() else {
        anyhow::bail!("guest storage leader needs one exact cell");
    };
    let context = cell.context();
    let config = cell.configuration().clone();
    let python = match (context.entry.as_str(), config.feature.as_str()) {
        (JAVASCRIPT, "javascript") => false,
        (PYTHON, "python") => true,
        _ => anyhow::bail!("unsupported guest storage feature"),
    };
    ensure!(
        context.scenario == "leader"
            && config.backend == "cell-group-raft"
            && config.namespace == "managed"
            && matches!(config.image.as_str(), "materialized" | "extents")
            && matches!(config.minimum.as_str(), "quorum" | "s3")
            && matches!(config.occupancy, 1 | 2)
            && config.path == "sdk"
            && config.provider == "none",
        "unsupported guest storage leader cell"
    );
    let deployment = Deployment::open(&execution, true, false).await?;
    let mut initial = execution.plan().slots.clone();
    initial.sort_by_key(|slot| slot.slot);
    initial.truncate(3);
    let groups = observe_rf3(
        &deployment.client,
        &initial,
        &deployment.token,
        &config,
        &["sql"],
    )
    .await?;
    let mut drivers: Vec<Box<dyn FamilyDriver>> = vec![Box::new(GuestStorageLeader::new(
        python,
        config.minimum.clone(),
        config.occupancy,
    ))];
    check_coverage(drivers[0].as_ref())?;
    let mut faults = Faults::default();
    phase(&mut drivers, Phase::Baseline, &deployment, &mut faults).await?;
    let replacements = primitive_leader::run(
        execution.plan(),
        &deployment,
        &["probe", "sql"],
        &mut drivers,
        &mut faults,
    )
    .await?;
    let records = drivers[0].records(Path::Sdk)?;
    let voters: Vec<_> = initial.iter().map(|slot| slot.process.as_str()).collect();
    let ledger = &mut execution.cells_mut()[0];
    for group in &groups {
        ledger.group(&group.history, &voters, u64::from(group.cells))?;
    }
    for replacement in &replacements {
        ledger.replacement(replacement)?;
    }
    faults.write(ledger, Path::Sdk)?;
    for row in records {
        ledger.record(
            row.symbol,
            &row.identity,
            row.expected,
            row.observed,
            &row.proof,
            row.duplicate_commits,
        )?;
    }
    execution.finish()?;
    Ok(())
}
