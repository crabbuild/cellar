// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Three public callers share a two-record log. The first lost append is
//! trimmed before replay, so returning the original result requires a receipt.
use super::{
    evidence::{Outcome, OutcomeKind},
    primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record},
    primitive_events::{self as events, Call},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{
    cell_storage::Capabilities, event_log::Policy, Application, RaftClass, Registry,
};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

const APPEND: &str = "cellar::sdk::event_log::EventLog::append";
const EXPIRED: &str = "cellar::sdk::event_log::Error";
const EVENT_LOG: &[&str] = &[
    "cellar::sdk::Application::event_log_policy",
    "cellar::sdk::Context::event_log",
    "cellar::sdk::RaftClass::event_log",
    "cellar::sdk::Registry::event_log",
    "cellar::sdk::Storage::event_log",
    "cellar::sdk::event_log",
    "cellar::sdk::event_log::Cursor",
    "cellar::sdk::event_log::Cursor::decode",
    "cellar::sdk::event_log::Cursor::encode",
    EXPIRED,
    "cellar::sdk::event_log::EventLog",
    APPEND,
    "cellar::sdk::event_log::EventLog::read",
    "cellar::sdk::event_log::MAX_PAGE_RECORDS",
    "cellar::sdk::event_log::MAX_RECORD_BYTES",
    "cellar::sdk::event_log::MAX_RETAINED_RECORDS",
    "cellar::sdk::event_log::Page",
    "cellar::sdk::event_log::Policy",
    "cellar::sdk::event_log::Record",
    "cellar::sdk::event_log::Result",
];

const KV_WRITE: &str = "cellar::sdk::cell_storage::Kv::put_json";
const SQL_WRITE: &str = "cellar::sdk::cell_storage::Sql::execute";
const KV_SQL: &[&str] = &[
    "cellar::sdk::Application::cell_storage_capabilities",
    "cellar::sdk::Context::cell_kv",
    "cellar::sdk::Context::cell_sql",
    "cellar::sdk::RaftClass::cell_storage",
    "cellar::sdk::Registry::cell_storage",
    "cellar::sdk::Storage::cell_kv",
    "cellar::sdk::Storage::cell_sql",
    "cellar::sdk::TransactionStorage",
    "cellar::sdk::TransactionStorage::fs",
    "cellar::sdk::TransactionStorage::kv",
    "cellar::sdk::TransactionStorage::sql",
    "cellar::sdk::TransactionStorage::storage",
    "cellar::sdk::cell_storage",
    "cellar::sdk::cell_storage::Capabilities",
    "cellar::sdk::cell_storage::Error",
    "cellar::sdk::cell_storage::Kv",
    "cellar::sdk::cell_storage::Kv::delete",
    "cellar::sdk::cell_storage::Kv::get_clone",
    "cellar::sdk::cell_storage::Kv::get_json",
    "cellar::sdk::cell_storage::Kv::list",
    "cellar::sdk::cell_storage::Kv::put_clone",
    KV_WRITE,
    "cellar::sdk::cell_storage::MAX_PAGE_ROWS",
    "cellar::sdk::cell_storage::Result",
    "cellar::sdk::cell_storage::Sql",
    SQL_WRITE,
    "cellar::sdk::cell_storage::Sql::query",
    "cellar::sdk::cell_storage::SqlPreparedResult",
    "cellar::sdk::cell_storage::SqlReadResult",
    "cellar::sdk::storage::TransactionStorage",
];

const STORAGE: &[&str] = &[
    "cellar::sdk::Context::storage",
    "cellar::sdk::Storage",
    "cellar::sdk::Storage::get",
    "cellar::sdk::Storage::get_many",
    "cellar::sdk::Storage::list",
    "cellar::sdk::Storage::list_cursor",
    "cellar::sdk::Storage::get_json",
    "cellar::sdk::Storage::get_clone",
    "cellar::sdk::Storage::put_json",
    "cellar::sdk::Storage::put_many_json",
    "cellar::sdk::Storage::put_clone",
    "cellar::sdk::Storage::put_stored_clone",
    "cellar::sdk::Storage::delete",
    "cellar::sdk::Storage::delete_many",
    "cellar::sdk::Storage::delete_all",
    "cellar::sdk::Storage::sync",
    "cellar::sdk::Storage::sql",
    "cellar::sdk::Storage::sql_cursor",
    "cellar::sdk::Storage::sql_ingest",
    "cellar::sdk::Storage::transaction",
    "cellar::sdk::Storage::transaction_sync",
    "cellar::sdk::Storage::tx",
    "cellar::sdk::Storage::rollback",
    "cellar::sdk::ListOptions",
    "cellar::sdk::Storage::get_many_clone",
    "cellar::sdk::Storage::list_clone",
    "cellar::sdk::Storage::put_many_clone",
    "cellar::sdk::Storage::put_many_stored_clone",
    "cellar::sdk::Storage::sql_database_size",
    "cellar::sdk::StoredClone",
    "cellar::sdk::storage",
    "cellar::sdk::storage::KvCursor",
    "cellar::sdk::storage::ListOptions",
    "cellar::sdk::storage::SqlCursor",
    "cellar::sdk::storage::SqlCursor::buffered_bytes",
    "cellar::sdk::storage::SqlCursor::close",
    "cellar::sdk::storage::SqlCursor::column_names",
    "cellar::sdk::storage::SqlCursor::next_raw",
    "cellar::sdk::storage::SqlCursor::one",
    "cellar::sdk::storage::SqlCursor::rows_read",
    "cellar::sdk::storage::SqlCursor::rows_written",
    "cellar::sdk::storage::SqlCursor::to_array",
    "cellar::sdk::storage::SqlCursor::to_raw_array",
    "cellar::sdk::storage::SqlCursorRefusal",
    "cellar::sdk::storage::SqlRow",
    "cellar::sdk::storage::SqlValue",
    "cellar::sdk::storage::Storage",
    "cellar::sdk::storage::StoredValue",
];

#[derive(Default)]
enum Contract {
    #[default]
    EventLog,
    KvSql,
    Storage,
}

#[derive(Default)]
pub struct Activity {
    contract: Contract,
    pending: BTreeMap<Path, Call>,
    records: BTreeMap<Path, Vec<Record>>,
}

/// A Raft class cannot inherit an ordinary Fleet factory's policy.
fn check_registration() -> Result<()> {
    let policy = Policy {
        retained_records: 2,
        max_record_bytes: 64,
    };
    let capabilities = Capabilities {
        kv: true,
        sql: true,
        workflow: None,
    };
    let registry = || -> Result<Registry> {
        let class = RaftClass::new("Activity", 1, [1; 32])?
            .event_log(policy)?
            .cell_storage(capabilities)?;
        Registry::new(|_, _| Box::pin(async { anyhow::bail!("unexpected fetch") }))
            .raft_class(class)
    };
    let raft = registry()?;
    ensure!(raft.event_log_policy("Activity").is_none());
    ensure!(raft.cell_storage_capabilities("Activity").is_none());
    ensure!(raft.cell_storage("Activity", capabilities).is_err());
    ensure!(registry()?.event_log("Activity", policy).is_err());
    Ok(())
}

impl Activity {
    pub fn kv_sql() -> Self {
        Self {
            contract: Contract::KvSql,
            ..Default::default()
        }
    }

    pub fn storage() -> Self {
        Self {
            contract: Contract::Storage,
            ..Default::default()
        }
    }

    fn symbols(&self) -> &'static [&'static str] {
        match self.contract {
            Contract::EventLog => EVENT_LOG,
            Contract::KvSql => KV_SQL,
            Contract::Storage => STORAGE,
        }
    }

    // Predict from the original requests alone. A failed savepoint must not
    // consume a sequence, evict an extra record or leak the discarded marker.
    fn expected(&self) -> Value {
        let mut records = Vec::new();
        let mut business = json!({});
        let mut rows = Vec::new();
        let mut expired = json!({});
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            records.push(json!([slot + 1, format!("seed-{}", path.name())]));
        }
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            if let Some(call) = self.pending.get(&path) {
                let key = format!("lost-{}", path.name());
                business[path.name()] = json!([call.identity, slot + 4, key]);
                rows.push(business[path.name()].clone());
                records.push(json!([slot + 4, key]));
            }
        }
        let first = records.len() - 1;
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            if slot + 2 < first {
                expired[path.name()] = json!(first);
            }
        }
        let mut state = json!({"records": &records[first - 1..], "business": business, "rows": rows, "expired": expired, "discarded": null});
        if matches!(self.contract, Contract::Storage) {
            state["copies"] = business;
        }
        state
    }

    // Rotate the payloads across callers on p1. Every ID now denotes two
    // different writes, with different sequence numbers and independent SQL.
    async fn sibling(&self, deployment: &Deployment, write: bool) -> Result<Value> {
        if deployment.configuration.occupancy == 1 {
            return Ok(Value::Null);
        }
        let mut rows = Vec::new();
        let mut business = json!({});
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            let call = self.pending.get(&path).context("missing original append")?;
            let name = Path::APPLICATION[(slot + 1) % 3].name();
            let payload = format!("lost-{name}");
            let row = json!([call.identity, slot + 1, payload]);
            if write {
                let reply = call.sibling(deployment, slot, &payload).await?;
                ensure!(
                    reply == row,
                    "sibling received another cell's receipt: {reply}"
                );
            }
            business[name] = row.clone();
            rows.push(row);
        }
        let observed = events::query(deployment, 2, "p1", "log-state").await?;
        let expected = json!({"rows": rows, "business": business, "discarded": null, "expired": {},
            "records": [[2, "lost-axum"], [3, "lost-sdk"]]});
        ensure!(observed == expected, "sibling state: {observed}");
        Ok(observed)
    }

    async fn read(&self, deployment: &Deployment, slot: usize) -> Result<Value> {
        let observed = events::query(deployment, slot, "p0", "log-state").await?;
        ensure!(
            observed == self.expected(),
            "voter {slot} activity window: {observed}"
        );
        Ok(observed)
    }

    async fn lose(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
    ) -> Result<()> {
        let call = Call::new(
            path,
            events::APPEND,
            json!({"key":format!("lost-{}", path.name())}),
        )?;
        let upstream = call
            .base(deployment, slot)
            .strip_prefix("http://")
            .context("log relay upstream")?;
        let relay = Relay::start(upstream.parse()?).await?;
        relay.arm();
        let lost = call
            .send(deployment, &format!("http://{}", relay.address()))
            .await;
        ensure!(lost.is_err(), "the relay returned the append reply");
        relay.settled(1)?;
        faults.push(path, "commit-reply-lost", &call.identity);
        ensure!(self.pending.insert(path, call).is_none());
        self.read(deployment, (slot + 1) % 3).await?;
        Ok(())
    }

    async fn recover(
        &mut self,
        deployment: &Deployment,
        slot: usize,
        path: Path,
        faults: &mut Faults,
    ) -> Result<()> {
        let call = self.pending.get(&path).context("missing lost append")?;
        let result = call
            .send(deployment, call.base(deployment, (slot + 1) % 3))
            .await?;
        let observed = self.read(deployment, (slot + 2) % 3).await?;
        let expected = self.expected();
        let name = path.name();
        ensure!(
            result == expected["business"][name],
            "wrong receipt after trim: {result}"
        );
        let sibling = self.sibling(deployment, false).await?;
        let (peer, expected_peer) = if deployment.configuration.occupancy == 2 {
            let other = Path::APPLICATION[(slot + 1) % 3].name();
            (
                sibling["rows"][slot].clone(),
                json!([call.identity, slot + 1, format!("lost-{other}")]),
            )
        } else {
            (Value::Null, Value::Null)
        };
        let projection = |state: &Value, sibling: &Value| {
            let mut values = vec![
                &state["business"][name],
                &state["rows"][slot],
                sibling,
                &state["records"],
                &state["expired"][name],
                &state["discarded"],
            ];
            if matches!(self.contract, Contract::Storage) {
                values.push(&state["copies"][name]);
            }
            serde_json::to_vec(&values)
        };
        let model = projection(&expected, &expected_peer)?;
        let actual = projection(&observed, &peer)?;
        let predicted = serde_json::to_vec(&expected["business"][name])?;
        let returned = serde_json::to_vec(&result)?;
        let mut rows = Vec::new();
        for &symbol in self.symbols() {
            let (kind, code) = match symbol {
                "cellar::sdk::storage::SqlCursorRefusal" => {
                    (OutcomeKind::Refused, Some("CountLimit"))
                }
                APPEND
                | KV_WRITE
                | SQL_WRITE
                | "cellar::sdk::Storage::put_many_json"
                | "cellar::sdk::Storage::sql"
                | "cellar::sdk::Storage::put_clone"
                | "cellar::sdk::Storage::put_stored_clone"
                | "cellar::sdk::Storage::put_many_clone"
                | "cellar::sdk::Storage::put_many_stored_clone" => (OutcomeKind::Committed, None),
                "cellar::sdk::cell_storage::Error" => (OutcomeKind::Refused, Some("ReadOnly")),
                "cellar::sdk::TransactionStorage::fs" => {
                    (OutcomeKind::Refused, Some("CapabilityMissing"))
                }
                EXPIRED => (OutcomeKind::Refused, Some("CursorExpired")),
                _ => (OutcomeKind::Observed, None),
            };
            let (expected_result, observed_result) = if symbol == EXPIRED {
                (
                    serde_json::to_vec(&expected["expired"][name])?,
                    serde_json::to_vec(&observed["expired"][name])?,
                )
            } else {
                (predicted.clone(), returned.clone())
            };
            rows.push(Record {
                symbol,
                identity: format!("{}/{symbol}", call.identity),
                expected: Outcome::new(kind, &expected_result, &model, code),
                observed: Outcome::new(kind, &observed_result, &actual, code),
                proof: deployment.configuration.minimum.clone(),
                duplicate_commits: 0,
            });
        }
        self.records.insert(path, rows);
        faults.push(path, "same-id-reconciled", &call.identity);
        Ok(())
    }
}

impl FamilyDriver for Activity {
    fn entries(&self) -> &'static [&'static str] {
        match self.contract {
            Contract::EventLog => &["cell-event-log"],
            Contract::KvSql => &["cell-kv-sql"],
            Contract::Storage => &["cell-storage"],
        }
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        self.symbols()
            .iter()
            .map(|&symbol| (symbol, Path::APPLICATION.to_vec()))
            .collect()
    }

    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            check_registration()?;
            deployment.enroll_probes(Duration::from_secs(30)).await
        })
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
                match phase {
                    Phase::Baseline => {
                        let fields = if matches!(self.contract, Contract::Storage) {
                            json!({"key": "storage"})
                        } else {
                            json!({})
                        };
                        let seed = events::send(deployment, slot, path, "log-seed", fields).await?;
                        ensure!(
                            seed == json!([path.name(), slot + 1, 4096, 4096, 256]),
                            "activity baseline: {seed}"
                        );
                    }
                    Phase::LoseReplies { leader: None } => {
                        self.lose(deployment, slot, path, faults).await?
                    }
                    Phase::Reconcile { joined: None } => {
                        self.recover(deployment, slot, path, faults).await?
                    }
                    _ => anyhow::bail!("unsupported activity phase {phase:?}"),
                }
            }
            if matches!(phase, Phase::LoseReplies { .. }) {
                self.sibling(deployment, true).await?;
            }
            if matches!(phase, Phase::Baseline) {
                self.read(deployment, 0).await?;
            }
            Ok(())
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        self.records
            .remove(&path)
            .context("missing event log reconciliation")
    }
}
