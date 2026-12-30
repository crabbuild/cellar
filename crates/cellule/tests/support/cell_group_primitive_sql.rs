// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The `sql-binding` family driver for the retry scenario.
//!
//! Every public path runs the same scripted workload against the
//! representative application, in its own tables of one shared database.
//! Expected results and states come from the driver's model, computed before
//! each call. Observed results come from the response; observed states come
//! from an independent read through another voter. In the retry phase a relay
//! loses one committed write's reply per path, and a retry with the original
//! identity must return the original result with a single effect.
// The driver runs in the test process, outside every node's execution domain.
#![allow(clippy::disallowed_methods)]
use super::evidence::{Outcome, OutcomeKind};
use super::primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record};
use super::primitive_leader::{check_forwarded_bookmark_target, place_forwarded_bookmark_target};
use super::primitive_relay::Relay;
use anyhow::{bail, ensure, Context as _, Result};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

#[path = "cell_group_primitive_sql_child.rs"]
mod child;

const ENTRY: &str = "sql-binding";
const PROBE: &str = "p0";
const DATABASE: &str = "d0";

/// Each scripted operation and the public symbols it exercises.
pub const OPERATIONS: [(&str, &[&str]); 17] = [
    (
        "migrate",
        &[
            "cellule::sdk::Context::sql",
            // The deployment resolves the binding's Raft class by its reserved name.
            "cellule::sdk::SQL_CLASS",
            "cellule::sdk::sql",
            "cellule::sdk::sql::Database",
            "cellule::sdk::sql::Database::migrate",
            "cellule::sdk::sql::ExecResult",
        ],
    ),
    ("migrations", &["cellule::sdk::sql::Database::migrations"]),
    (
        "write",
        &[
            "cellule::sdk::sql::Database::prepare",
            "cellule::sdk::sql::PreparedStatement",
            "cellule::sdk::sql::PreparedStatement::bind",
            "cellule::sdk::sql::PreparedStatement::bind_json",
            "cellule::sdk::sql::Database::batch",
        ],
    ),
    (
        "run",
        &[
            "cellule::sdk::sql::PreparedStatement::run",
            "cellule::sdk::sql::ResultSet",
        ],
    ),
    ("exec", &["cellule::sdk::sql::Database::exec"]),
    ("batch_refused", &["cellule::sdk::sql::Database::batch"]),
    (
        "session",
        &[
            "cellule::sdk::sql::Database::with_session",
            "cellule::sdk::sql::Session",
            "cellule::sdk::sql::Session::prepare",
            "cellule::sdk::sql::Session::batch",
            "cellule::sdk::sql::Session::get_bookmark",
        ],
    ),
    (
        "session_resume",
        &[
            "cellule::sdk::sql::Database::with_session",
            "cellule::sdk::sql::Session::get_bookmark",
        ],
    ),
    ("session_rollback", &["cellule::sdk::sql::Session::batch"]),
    (
        "foreign_batch",
        &[
            "cellule::sdk::sql::Database::batch",
            "cellule::sdk::sql::Session::batch",
        ],
    ),
    (
        "database_isolation",
        &["cellule::sdk::sql::ReadOnlyStatement::first"],
    ),
    (
        "reads",
        &[
            "cellule::sdk::sql::PreparedStatement::all",
            "cellule::sdk::sql::PreparedStatement::first",
            "cellule::sdk::sql::PreparedStatement::raw",
        ],
    ),
    (
        "read_only",
        &[
            "cellule::sdk::sql::Database::prepare_read_only",
            "cellule::sdk::sql::ReadOnlyStatement",
            "cellule::sdk::sql::ReadOnlyStatement::all",
            "cellule::sdk::sql::ReadOnlyStatement::bind",
            "cellule::sdk::sql::ReadOnlyStatement::bind_json",
            "cellule::sdk::sql::ReadOnlyStatement::first",
            "cellule::sdk::sql::ReadOnlyStatement::raw",
            "cellule::sdk::sql::ReadResultSet",
            "cellule::sdk::sql::ReadMeta",
        ],
    ),
    ("dump", &["cellule::sdk::sql::Database::dump"]),
    (
        "errors",
        &[
            "cellule::sdk::sql::Error",
            "cellule::sdk::sql::Error::new",
            "cellule::sdk::sql::Error::from_message",
            "cellule::sdk::sql::Error::from_error",
            "cellule::sdk::sql::Error::cause",
        ],
    ),
    (
        "bind_values",
        &[
            "cellule::sdk::sql::BindValue",
            "cellule::sdk::sql::BindValue::from_json",
            "cellule::sdk::sql::BindValue::into_json",
            "cellule::sdk::sql::BindValue::null",
            "cellule::sdk::sql::BindValue::typed_elements",
        ],
    ),
    (
        "limits",
        &[
            "cellule::sdk::SqlLimits",
            "cellule::sdk::SqliteLimits",
            "cellule::sdk::limits::SqlLimits",
            "cellule::sdk::limits::SqliteLimits",
            "cellule::sdk::sql::SQL_MAX_ROWS",
            "cellule::sdk::sql::SQL_MAX_RESULT_BYTES",
            "cellule::sdk::SqlResult",
        ],
    ),
];

/// One path's SQL state: its rows, recorded operation keys and migrations.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Model {
    /// id -> (v, n, hex(b)); SQLite renders `hex(NULL)` as an empty string.
    items: BTreeMap<i64, (String, i64, String)>,
    ops: BTreeMap<String, String>,
    migrations: Vec<String>,
}

/// What the driver predicts for one operation before calling it.
#[derive(Debug, PartialEq)]
pub struct Expected {
    pub kind: OutcomeKind,
    pub result: Value,
    pub error: Option<&'static str>,
}

impl Model {
    /// The state exactly as the application's `state` operation reports it.
    pub fn state(&self) -> Value {
        json!({
            "items": self.items.iter().map(|(id, (v, n, b))| json!([id, v, n, b])).collect::<Vec<_>>(),
            "ops": self.ops.iter().map(|(key, result)| json!([key, result])).collect::<Vec<_>>(),
            "migrations": self.migrations,
        })
    }

    fn rows(&self, minimum: i64) -> Vec<Value> {
        self.items
            .range(minimum..)
            .map(|(id, (v, n, _))| json!({"id": id, "v": v, "n": n}))
            .collect()
    }

    fn insert(&mut self, id: i64, v: &str) {
        self.items.insert(id, (v.into(), 0, String::new()));
    }

    fn increment(&mut self, id: i64) -> u64 {
        self.items.get_mut(&id).map_or(0, |item| {
            item.1 += 1;
            1
        })
    }

    /// Apply one operation to the model and return its predicted outcome.
    pub fn expect(&mut self, operation: &str, input: &Value, key: &str) -> Result<Expected> {
        let committed = |result| Expected {
            kind: OutcomeKind::Committed,
            result,
            error: None,
        };
        let observed = |result| Expected {
            kind: OutcomeKind::Observed,
            result,
            error: None,
        };
        let refused = |code| Expected {
            kind: OutcomeKind::Refused,
            result: json!({"refused": code}),
            error: Some(code),
        };
        Ok(match operation {
            "migrate" => {
                self.migrations.push("init".into());
                committed(json!({"count": 2}))
            }
            "migrations" => observed(json!(self.migrations)),
            "write" => {
                let id = input["id"].as_i64().context("write id")?;
                let v = input["v"].as_str().context("write value")?;
                let result = json!({"id": id, "v": v});
                self.insert(id, v);
                self.ops.insert(key.into(), result.to_string());
                committed(result)
            }
            "run" => {
                let changes = self.increment(input["id"].as_i64().context("run id")?);
                committed(json!({"success": true, "changes": changes, "results": []}))
            }
            "exec" => {
                self.insert(10, "ten");
                self.insert(11, "eleven");
                committed(json!({"count": 2}))
            }
            // The duplicate key refuses the whole batch; nothing changes.
            "batch_refused" => refused("SQL_ERROR"),
            "session" => {
                self.increment(10);
                committed(
                    json!({"before": null, "rows": self.rows(i64::MIN), "bookmark": "cellule:primary"}),
                )
            }
            "database_isolation" => observed(json!({"matching_tables": 0})),
            "session_resume" => {
                ensure!(
                    input["bookmark"] == "cellule:primary",
                    "unexpected source bookmark"
                );
                observed(json!({
                    "before": "cellule:primary",
                    "rows": self.rows(i64::MIN),
                    "bookmark": "cellule:primary",
                }))
            }
            "session_rollback" => observed(json!({
                "family": "SQL_ERROR", "duplicate": true, "bookmark": null,
            })),
            "foreign_batch" => observed(json!({
                "database": "SQL_TYPE_ERROR", "session": "SQL_TYPE_ERROR", "bookmark": null,
            })),
            "reads" => {
                let rows = self.rows(i64::MIN);
                let mut raw = vec![json!(["id", "v", "n"])];
                raw.extend(
                    rows.iter()
                        .map(|row| json!([row["id"], row["v"], row["n"]])),
                );
                observed(json!({
                    "all": {"success": true, "results": rows},
                    "first": rows.first().map(|row| row["v"].clone()),
                    "raw": raw,
                }))
            }
            "read_only" => {
                let tail = |minimum| {
                    self.items
                        .range(minimum..)
                        .map(|(id, (v, _, _))| (*id, v.clone()))
                        .collect::<Vec<_>>()
                };
                observed(json!({
                    "all": {
                        "success": true,
                        "results": tail(10).iter().map(|(id, v)| json!({"id": id, "v": v})).collect::<Vec<_>>(),
                    },
                    "meta_fields": ["duration", "rows_read", "size_after"],
                    "first": tail(11).first().map(|(_, v)| v.clone()),
                    "raw": tail(10).iter().map(|(id, v)| json!([id, v])).collect::<Vec<_>>(),
                }))
            }
            "dump" => refused("SQL_ERROR"),
            "errors" => observed(json!({
                "failure": ["SQL_ERROR", true],
                "new": ["SQL_TYPE_ERROR", "constructed"],
                "from_message": ["SQL_EXEC_ERROR", "parsed"],
                "from_error": ["SQL_ERROR", "wrapped"],
            })),
            "bind_values" => {
                self.items.insert(30, ("bound".into(), 42, "0100FF".into()));
                committed(json!({
                    "changes": 1,
                    "null_bound": 1,
                    "into_json": 7,
                    "row": [[30, "bound", 42, "0100FF"]],
                }))
            }
            "limits" => observed(json!({
                "sql_max_rows": 100_000,
                "sql_max_result_bytes": 32 * 1024 * 1024,
                "configured": {
                    "max_rows": 100_000,
                    "max_result_bytes": 32 * 1024 * 1024,
                    "max_compound_selects": 5,
                    "max_bind_parameters": 100,
                },
                "sql_result": [["one"], [[1]], 1],
            })),
            _ => bail!("unknown SQL operation {operation}"),
        })
    }

    /// Effects observed more than once, counted from independent state.
    pub fn duplicates(&self, operation: &str, input: &Value, key: &str, state: &Value) -> u64 {
        let items = state["items"].as_array().cloned().unwrap_or_default();
        let count = |id: i64| items.iter().filter(|row| row[0] == id).count() as u64;
        let n = |id: i64| {
            items
                .iter()
                .find(|row| row[0] == id)
                .and_then(|row| row[2].as_i64())
                .unwrap_or_default()
        };
        let expected_n = |id: i64| self.items.get(&id).map_or(0, |item| item.1);
        match operation {
            "migrate" => (state["migrations"].as_array().map_or(0, |names| {
                names.iter().filter(|name| *name == "init").count()
            }) as u64)
                .saturating_sub(1),
            "write" => (state["ops"]
                .as_array()
                .map_or(0, |ops| ops.iter().filter(|op| op[0] == key).count())
                as u64)
                .saturating_sub(1),
            "run" => input["id"]
                .as_i64()
                .map_or(0, |id| n(id).saturating_sub(expected_n(id)) as u64),
            "session" => n(10).saturating_sub(expected_n(10)) as u64,
            "exec" => (count(10) + count(11)).saturating_sub(2),
            "bind_values" => count(30).saturating_sub(1),
            _ => 0,
        }
    }
}

/// Hash input with object keys sorted, so results compare by value.
pub fn canonical(value: &Value) -> Vec<u8> {
    fn sort(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let sorted: BTreeMap<_, _> = map
                    .iter()
                    .map(|(key, value)| (key.clone(), sort(value)))
                    .collect();
                Value::Object(sorted.into_iter().collect())
            }
            Value::Array(values) => Value::Array(values.iter().map(sort).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_vec(&sort(value)).unwrap_or_default()
}

/// One operation's response, normalized across paths.
#[derive(Debug)]
struct Response {
    result: Value,
    kind: OutcomeKind,
    error: Option<String>,
    proof: String,
}

#[derive(Debug)]
struct Interrupted {
    command: String,
    checkpoints: std::num::NonZeroU64,
}

impl std::fmt::Display for Interrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "command {} ended after {} committed checkpoints",
            self.command, self.checkpoints
        )
    }
}

impl std::error::Error for Interrupted {}

struct PathState {
    path: Path,
    model: Model,
    records: Vec<Record>,
    sequence: u64,
    bookmark: Option<String>,
}

#[derive(Default)]
pub struct SqlBinding {
    paths: Vec<PathState>,
    minimum: String,
    pending: BTreeMap<usize, LostWrite>,
    child: Option<child::HeldChild>,
}

struct LostWrite {
    identity: String,
    input: Value,
    expected: Expected,
    state: Value,
    retry_until: u64,
}

/// One request, resent unchanged by a same-identity retry.
#[derive(Clone, Copy)]
struct Call<'a> {
    path: Path,
    operation: &'a str,
    identity: &'a str,
    body: &'a Value,
    retry_until: u64,
}

/// One operation's prediction and observation, before it becomes records.
struct Exchange<'a> {
    operation: &'a str,
    identity: &'a str,
    expected: &'a Expected,
    expected_state: &'a Value,
    observed: &'a Response,
    observed_state: &'a Value,
    duplicates: u64,
}

fn mutates(operation: &str) -> bool {
    matches!(
        operation,
        "migrate" | "write" | "run" | "exec" | "batch_refused" | "session" | "bind_values"
    )
}

/// How long an unresolved request is resent with its original identity. It
/// stays well inside the command's two-minute retry horizon.
const RECONCILE: Duration = Duration::from_secs(60);
/// One probe command's total budget. In an S3-minimum namespace it waits for
/// archive coverage of the probe's checkpoint, of each dependent binding call
/// and of its own receipt, each about two seconds on a loaded development host.
const COMMAND_BUDGET: Duration = Duration::from_secs(30);

/// Whether an unresolved request may be sent again with the same identity.
/// A command ID replays its receipt, and a keyed write returns its recorded
/// result. A stateless mutation without a key may already have committed, so
/// it is never resent: its execution fails instead.
fn resendable(path: Path, operation: &str) -> bool {
    path == Path::Sdk
        || matches!(operation, "write" | "batch_refused")
        || (!mutates(operation) && !matches!(operation, "session_rollback" | "foreign_batch"))
}

fn address(url: &str) -> Result<std::net::SocketAddr> {
    let rest = url.strip_prefix("http://").context("plain HTTP endpoint")?;
    Ok(rest.split('/').next().unwrap_or(rest).parse()?)
}

/// A command's retry horizon, within the receipt retention window.
fn retry_until() -> Result<u64> {
    Ok(u64::try_from(cellule::asyncrt::wall_ms())? + 120_000)
}

/// A fresh command identity: one client per operation, sequence 1.
fn command_id() -> Result<String> {
    let mut client = [0; 16];
    getrandom::fill(&mut client).map_err(|error| anyhow::anyhow!("command identity: {error}"))?;
    Ok(format!("{}:1", hex::encode(client)))
}

impl SqlBinding {
    async fn send_wire(
        deployment: &Deployment,
        base: &str,
        call: &Call<'_>,
    ) -> Result<(u16, Value)> {
        let response = Self::wire_request(deployment, base, call)?.send().await?;
        Ok((response.status().as_u16(), response.json().await?))
    }

    fn wire_request(
        deployment: &Deployment,
        base: &str,
        call: &Call<'_>,
    ) -> Result<reqwest::RequestBuilder> {
        let Call {
            path,
            operation,
            identity,
            body,
            retry_until,
        } = *call;
        let request = match path {
            Path::Sdk => deployment
                .client
                .post(format!("{base}/sdk/{PROBE}/{operation}"))
                .header("x-command-id", identity)
                .header("x-retry-until-ms", retry_until.to_string())
                .header(
                    "x-command-timeout-ms",
                    COMMAND_BUDGET.as_millis().to_string(),
                ),
            Path::Native | Path::Axum => deployment
                .client
                .post(format!("{base}/{}/sql/{operation}", path.name())),
            Path::Admin => anyhow::bail!("operator path cannot send a SQL binding request"),
        };
        Ok(request
            .bearer_auth(&deployment.token)
            .header("content-type", "application/json")
            .body(serde_json::to_vec(body)?))
    }

    /// Send one request through its path to `base`, a slot's endpoint or a relay.
    async fn send(&self, deployment: &Deployment, base: &str, call: &Call<'_>) -> Result<Response> {
        let Call {
            path,
            operation,
            identity,
            ..
        } = *call;
        let (status, reply) = Self::send_wire(deployment, base, call).await?;
        if path == Path::Sdk && status == 409 && reply["failure"] == "Interrupted" {
            ensure!(
                reply["command"] == identity && reply["ambiguous"] == false,
                "interruption response changed the original identity or outcome"
            );
            let checkpoints = reply["checkpoints"]
                .as_u64()
                .and_then(std::num::NonZeroU64::new)
                .context("interruption checkpoint count")?;
            return Err(Interrupted {
                command: identity.to_owned(),
                checkpoints,
            }
            .into());
        }
        let (outcome, proof) = match (path, status) {
            (Path::Sdk, 200 | 422) => {
                ensure!(reply["sequence"]
                    .as_u64()
                    .is_some_and(|sequence| sequence > 0));
                (
                    reply["result"].clone(),
                    reply["durability"]
                        .as_str()
                        .context("receipt durability")?
                        .to_owned(),
                )
            }
            (Path::Native | Path::Axum, 200 | 422) => (reply, self.minimum.clone()),
            _ => bail!("{} {operation}: {status} {reply}", path.name()),
        };
        ensure!(
            (status == 422) == outcome.get("refused").is_some(),
            "{} {operation}: response status {status} disagrees with {outcome}",
            path.name()
        );
        Ok(if let Some(refused) = outcome.get("refused") {
            let code = refused["family"]
                .as_str()
                .context("refusal family")?
                .to_owned();
            Response {
                result: json!({"refused": code}),
                kind: OutcomeKind::Refused,
                error: Some(code),
                proof: "none".into(),
            }
        } else {
            Response {
                result: outcome.get("ok").cloned().context("operation result")?,
                kind: if mutates(operation) {
                    OutcomeKind::Committed
                } else {
                    OutcomeKind::Observed
                },
                error: None,
                proof,
            }
        })
    }

    /// Send a call and, while its outcome is unresolved and it may be resent,
    /// resend it unchanged. Every resend is reported in the test's output.
    async fn reconcile(
        &self,
        deployment: &Deployment,
        base: &str,
        call: &Call<'_>,
    ) -> Result<Response> {
        let deadline = Instant::now() + RECONCILE;
        let mut attempt = 1;
        loop {
            match self.send(deployment, base, call).await {
                Ok(response) => return Ok(response),
                Err(error) if error.is::<Interrupted>() => return Err(error),
                Err(error)
                    if Instant::now() < deadline && resendable(call.path, call.operation) =>
                {
                    eprintln!(
                        "primitive driver: {} {} unresolved on attempt {attempt}; resending {}: {error:#}",
                        call.path.name(),
                        call.operation,
                        call.identity
                    );
                    attempt += 1;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// The path's state, read through the native handler on another voter.
    /// The read changes nothing, so a refusal or a lost connection is read
    /// again until the reconcile window closes.
    async fn state(&self, deployment: &Deployment, path: Path, slot: usize) -> Result<Value> {
        let body = serde_json::to_vec(
            &json!({"path": path.name(), "database": DATABASE, "operation": "state"}),
        )?;
        let deadline = Instant::now() + RECONCILE;
        loop {
            let read = async {
                let response = deployment
                    .client
                    .post(format!(
                        "{}/native/sql/state",
                        deployment.slots[slot].public
                    ))
                    .bearer_auth(&deployment.token)
                    .header("content-type", "application/json")
                    .body(body.clone())
                    .send()
                    .await?;
                let status = response.status().as_u16();
                let reply: Value = response.json().await?;
                ensure!(status == 200, "{status} {reply}");
                reply.get("ok").cloned().context("state result")
            };
            let error = match read.await {
                Ok(state) => return Ok(state),
                Err(error) => error,
            };
            ensure!(
                Instant::now() < deadline,
                "state read through slot {slot}: {error:#}"
            );
            eprintln!("primitive driver: state read through slot {slot} unresolved: {error:#}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn identity(
        &mut self,
        index: usize,
        deployment: &Deployment,
        operation: &str,
    ) -> Result<String> {
        let state = &mut self.paths[index];
        state.sequence += 1;
        Ok(match state.path {
            Path::Sdk => command_id()?,
            Path::Native | Path::Axum => format!(
                "{}/{}/{}-{operation}",
                deployment.execution,
                state.path.name(),
                state.sequence
            ),
            Path::Admin => anyhow::bail!("operator path cannot allocate a SQL binding identity"),
        })
    }

    /// Every path records its operation identity with its effect: the
    /// command ID on `sdk`, the application operation key elsewhere.
    fn body(path: Path, operation: &str, identity: &str, input: &Value) -> Value {
        let database = if operation == "database_isolation" {
            "d1"
        } else {
            DATABASE
        };
        json!({"path": path.name(), "database": database, "operation": operation,
               "key": identity, "input": input})
    }

    /// Record every symbol of one operation with its expected and observed outcome.
    fn record(&mut self, index: usize, exchange: Exchange<'_>) -> Result<()> {
        let symbols = OPERATIONS
            .iter()
            .find(|(name, _)| *name == exchange.operation)
            .map(|(_, symbols)| *symbols)
            .context("unlisted operation")?;
        let proof = if exchange.expected.kind == OutcomeKind::Committed {
            exchange.observed.proof.clone()
        } else {
            "none".into()
        };
        for symbol in symbols {
            self.paths[index].records.push(Record {
                symbol,
                identity: format!("{}/{symbol}", exchange.identity),
                expected: Outcome::new(
                    exchange.expected.kind,
                    &canonical(&exchange.expected.result),
                    &canonical(exchange.expected_state),
                    exchange.expected.error,
                ),
                observed: Outcome::new(
                    exchange.observed.kind,
                    &canonical(&exchange.observed.result),
                    &canonical(exchange.observed_state),
                    exchange.observed.error.as_deref(),
                ),
                proof: proof.clone(),
                duplicate_commits: exchange.duplicates,
            });
        }
        Ok(())
    }

    async fn operation(
        &mut self,
        deployment: &Deployment,
        index: usize,
        slot: usize,
        operation: &str,
        input: Value,
    ) -> Result<()> {
        let path = self.paths[index].path;
        let identity = self.identity(index, deployment, operation)?;
        let expected = self.paths[index]
            .model
            .expect(operation, &input, &identity)?;
        let expected_state = self.paths[index].model.state();
        let body = Self::body(path, operation, &identity, &input);
        let base = match path {
            Path::Sdk => &deployment.slots[slot].command,
            Path::Native | Path::Axum => &deployment.slots[slot].public,
            Path::Admin => anyhow::bail!("operator path cannot run a SQL binding operation"),
        };
        let call = Call {
            path,
            operation,
            identity: &identity,
            body: &body,
            retry_until: retry_until()?,
        };
        let observed = self
            .reconcile(deployment, base, &call)
            .await
            .with_context(|| format!("{} {operation}", path.name()))?;
        if operation == "session" {
            let bookmark = observed.result["bookmark"]
                .as_str()
                .context("SQL session did not return a bookmark")?;
            self.paths[index].bookmark = Some(bookmark.to_owned());
        }
        let observed_state = self.state(deployment, path, (slot + 1) % 3).await?;
        let duplicates =
            self.paths[index]
                .model
                .duplicates(operation, &input, &identity, &observed_state);
        self.record(
            index,
            Exchange {
                operation,
                identity: &identity,
                expected: &expected,
                expected_state: &expected_state,
                observed: &observed,
                observed_state: &observed_state,
                duplicates,
            },
        )
    }

    /// Lose a successful reply and verify the commit before any retry.
    async fn lose_reply(
        &mut self,
        deployment: &Deployment,
        index: usize,
        leader: Option<usize>,
        faults: &mut Faults,
    ) -> Result<()> {
        let path = self.paths[index].path;
        let slot = leader.unwrap_or(index);
        let upstream = match path {
            Path::Sdk => &deployment.slots[slot].command,
            Path::Native | Path::Axum => &deployment.slots[slot].public,
            Path::Admin => anyhow::bail!("operator path cannot run a SQL binding operation"),
        };
        let relay = Relay::start(address(upstream)?).await?;
        let identity = self.identity(index, deployment, "write")?;
        let input = json!({"id": 2, "v": "two"});
        let expected = self.paths[index].model.expect("write", &input, &identity)?;
        let expected_state = self.paths[index].model.state();
        let body = Self::body(path, "write", &identity, &input);
        // A retry resends the original command ID, input and retry deadline.
        let call = Call {
            path,
            operation: "write",
            identity: &identity,
            body: &body,
            // The identity must remain usable throughout membership recovery.
            // Each individual call still has the regular operation budget.
            retry_until: retry_until()? + if leader.is_some() { 480_000 } else { 0 },
        };
        relay.arm();
        let through = format!("http://{}", relay.address());
        let deadline = Instant::now() + RECONCILE;
        let mut attempt = 1;
        loop {
            let outcome = self.send(deployment, &through, &call).await;
            if relay.dropped() == 1 {
                ensure!(outcome.is_err(), "the relay forwarded a reply it lost");
                break;
            }
            // Only a successful reply is lost. Anything else came back, so the
            // write is resent with its original identity until one commits.
            let error = match outcome {
                Ok(response) => bail!("the faulted write was refused: {response:?}"),
                Err(error) if error.is::<Interrupted>() => return Err(error),
                Err(error) => error,
            };
            ensure!(
                Instant::now() < deadline,
                "the faulted write never committed: {error:#}"
            );
            eprintln!(
                "primitive driver: {} faulted write unresolved on attempt {attempt}; resending {identity}: {error:#}",
                path.name()
            );
            attempt += 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        relay.settled(1)?;
        // The commit is verified independently before any retry.
        let committed = self.state(deployment, path, (slot + 2) % 3).await?;
        ensure!(
            committed == expected_state,
            "state after the lost reply does not match one write: {committed}"
        );
        faults.push(path, "commit-reply-lost", &identity);
        let retry_until = call.retry_until;
        self.pending.insert(
            index,
            LostWrite {
                identity,
                input,
                expected,
                state: expected_state,
                retry_until,
            },
        );
        Ok(())
    }

    async fn recover_reply(
        &mut self,
        deployment: &Deployment,
        index: usize,
        joined: Option<usize>,
        faults: &mut Faults,
    ) -> Result<()> {
        let path = self.paths[index].path;
        let LostWrite {
            identity,
            input,
            expected,
            state: expected_state,
            retry_until,
        } = self
            .pending
            .remove(&index)
            .context("missing SQL lost reply")?;
        let body = Self::body(path, "write", &identity, &input);
        let call = Call {
            path,
            operation: "write",
            identity: &identity,
            body: &body,
            retry_until,
        };
        let slot = joined.unwrap_or((index + 1) % 3);
        let observer = joined.map_or((index + 2) % 3, |_| index % 2);
        let base = match path {
            Path::Sdk => &deployment.slots[slot].command,
            Path::Native | Path::Axum => &deployment.slots[slot].public,
            Path::Admin => anyhow::bail!("operator path cannot run a SQL binding operation"),
        };
        let observed = self
            .reconcile(deployment, base, &call)
            .await
            .with_context(|| format!("{} same-identity retry", path.name()))?;
        let observed_state = self.state(deployment, path, observer).await?;
        ensure!(
            observed.result == expected.result,
            "the retry returned {} instead of the original {}",
            observed.result,
            expected.result
        );
        if path != Path::Sdk {
            let conflicting = Self::body(path, "write", &identity, &json!({"id": 3, "v": "other"}));
            let refused = self
                .send(
                    deployment,
                    base,
                    &Call {
                        body: &conflicting,
                        ..call
                    },
                )
                .await?;
            ensure!(
                refused.kind == OutcomeKind::Refused
                    && refused.error.as_deref() == Some("SQL_TYPE_ERROR"),
                "stateless write accepted different input under the original key: {refused:?}"
            );
            ensure!(
                self.state(deployment, path, observer).await? == expected_state,
                "reusing the stateless key changed the original effect"
            );
        }
        faults.push(path, "same-id-reconciled", &identity);
        let duplicates =
            self.paths[index]
                .model
                .duplicates("write", &input, &identity, &observed_state);
        self.record(
            index,
            Exchange {
                operation: "write",
                identity: &identity,
                expected: &expected,
                expected_state: &expected_state,
                observed: &observed,
                observed_state: &observed_state,
                duplicates,
            },
        )?;
        if joined.is_some() {
            // Send the Axum bookmark to the restarted replacement while a
            // surviving original voter owns the SQL group.
            let target = if path == Path::Axum {
                Some(place_forwarded_bookmark_target(deployment).await?)
            } else {
                None
            };
            let bookmark = self.paths[index]
                .bookmark
                .as_deref()
                .context("prior bookmark")?;
            let input = json!({"bookmark":bookmark});
            self.operation(deployment, index, slot, "session_resume", input)
                .await?;
            if let Some(target) = target {
                check_forwarded_bookmark_target(deployment, &target).await?;
            }
        }
        Ok(())
    }

    async fn minority(deployment: &Deployment, slot: usize) -> Result<()> {
        // The public stateless path independently exercises the kind of read
        // that requires a quorum. An unresolved write is checked against the
        // recovered state by each path's original operation ledger.
        let base = &deployment.slots[slot].public;
        let identity = command_id()?;
        let input = json!({"id":999,"v":"minority must refuse"});
        let read = Self::body(Path::Native, "state", &identity, &Value::Null);
        let write = Self::body(Path::Native, "write", &identity, &input);
        let read_url = format!("{base}/native/sql/state");
        let write_url = format!("{base}/native/sql/write");
        let (read, write) = tokio::try_join!(
            deployment.post(&read_url, &read),
            deployment.post(&write_url, &write),
        )?;
        for (status, reply) in [read, write] {
            ensure!(
                status == 503 && reply["unresolved"].is_string(),
                "minority SQL response: {status} {reply}"
            );
        }
        Ok(())
    }

    async fn baseline(&mut self, deployment: &Deployment, index: usize) -> Result<()> {
        let script = [
            ("migrate", Value::Null),
            ("migrations", Value::Null),
            ("write", json!({"id": 1, "v": "one"})),
            ("run", json!({"id": 1})),
            ("exec", Value::Null),
            ("batch_refused", Value::Null),
            ("session", Value::Null),
            ("session_resume", Value::Null),
            ("session_rollback", Value::Null),
            ("foreign_batch", Value::Null),
            ("reads", Value::Null),
            ("read_only", Value::Null),
            ("dump", Value::Null),
            ("errors", Value::Null),
            ("bind_values", Value::Null),
            ("limits", Value::Null),
        ];
        for (step, (operation, mut input)) in script.into_iter().enumerate() {
            if operation == "session_resume" {
                let bookmark = self.paths[index]
                    .bookmark
                    .as_deref()
                    .context("prior bookmark")?;
                input = json!({"bookmark": bookmark});
            }
            self.operation(deployment, index, (index + step) % 3, operation, input)
                .await?;
        }
        if deployment.configuration.occupancy == 2 {
            self.operation(deployment, index, index, "database_isolation", Value::Null)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn assert_minority_refuses(
        &mut self,
        deployment: &Deployment,
        slot: usize,
    ) -> Result<()> {
        for index in 0..self.paths.len() {
            let path = self.paths[index].path;
            let base = match path {
                Path::Sdk => &deployment.slots[slot].command,
                Path::Native | Path::Axum => &deployment.slots[slot].public,
                Path::Admin => anyhow::bail!("Admin is not an ordinary SQL probe"),
            };
            for (operation, input) in [
                ("state", Value::Null),
                ("write", json!({"id": 97, "v": "minority"})),
            ] {
                let identity = self.identity(index, deployment, operation)?;
                let body = Self::body(path, operation, &identity, &input);
                let call = Call {
                    path,
                    operation,
                    identity: &identity,
                    body: &body,
                    retry_until: retry_until()?,
                };
                let (status, reply) = Self::send_wire(deployment, base, &call)
                    .await
                    .with_context(|| format!("minority {} {operation}", path.name()))?;
                let refused = match path {
                    Path::Sdk => matches!(status, 503 | 504) && reply["failure"].is_string(),
                    Path::Native | Path::Axum => status == 503 && reply["unresolved"].is_string(),
                    Path::Admin => false,
                };
                ensure!(
                    refused,
                    "minority {} {operation} returned {status}: {reply}",
                    path.name()
                );
            }
        }
        Ok(())
    }

    pub(super) async fn assert_recovered_state(
        &mut self,
        deployment: &Deployment,
        slot: usize,
    ) -> Result<()> {
        for index in 0..self.paths.len() {
            let bookmark = self.paths[index]
                .bookmark
                .clone()
                .context("prior bookmark")?;
            self.operation(
                deployment,
                index,
                slot,
                "session_resume",
                json!({"bookmark":bookmark}),
            )
            .await?;
            if deployment.configuration.occupancy == 2 {
                self.operation(deployment, index, slot, "database_isolation", Value::Null)
                    .await?;
            }
        }
        Ok(())
    }

    /// Enroll the probe cells and create the databases the occupancy needs.
    async fn create(&mut self, deployment: &Deployment) -> Result<()> {
        deployment.enroll_probes(COMMAND_BUDGET).await?;
        for cell in 0..deployment.configuration.occupancy {
            // A binding call creates its database cell. Reading the migration
            // ledger is idempotent, so an unresolved attempt is simply resent.
            let body = json!({"path": "native", "database": format!("d{cell}"), "operation": "migrations"});
            let call = Call {
                path: Path::Native,
                operation: "migrations",
                identity: "create",
                body: &body,
                retry_until: retry_until()?,
            };
            self.reconcile(deployment, &deployment.slots[0].public, &call)
                .await
                .with_context(|| format!("create database d{cell}"))?;
        }
        Ok(())
    }
}

impl FamilyDriver for SqlBinding {
    fn entries(&self) -> &'static [&'static str] {
        &[ENTRY]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        OPERATIONS
            .iter()
            .flat_map(|(_, symbols)| {
                symbols
                    .iter()
                    .map(|symbol| (*symbol, Path::APPLICATION.to_vec()))
            })
            .collect()
    }

    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.minimum = deployment.configuration.minimum.clone();
            ensure!(
                matches!(self.minimum.as_str(), "quorum" | "s3"),
                "unknown durability minimum {}",
                self.minimum
            );
            self.paths = Path::APPLICATION
                .into_iter()
                .map(|path| PathState {
                    path,
                    model: Model::default(),
                    records: Vec::new(),
                    sequence: 0,
                    bookmark: None,
                })
                .collect();
            self.create(deployment).await
        })
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            for index in 0..self.paths.len() {
                match phase {
                    Phase::Baseline => self.baseline(deployment, index).await?,
                    Phase::LoseReplies { leader } => {
                        self.lose_reply(deployment, index, leader, faults).await?
                    }
                    Phase::Reconcile { joined } => {
                        self.recover_reply(deployment, index, joined, faults)
                            .await?
                    }
                    Phase::Minority { survivor } => {
                        return Self::minority(deployment, survivor).await
                    }
                }
            }
            Ok(())
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        let state = self
            .paths
            .iter_mut()
            .find(|state| state.path == path)
            .context("no records for this path")?;
        Ok(std::mem::take(&mut state.records))
    }

    fn hold_child<'a>(
        &'a mut self,
        deployment: &'a Deployment,
        leader: usize,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.child = Some(child::HeldChild::start(deployment, leader, faults).await?);
            Ok(())
        })
    }

    fn recover_child<'a>(
        &'a mut self,
        deployment: &'a Deployment,
        leader: usize,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let child = self.child.take().context("missing held SQL child")?;
            let record = child.recover(self, deployment, leader, faults).await?;
            self.paths
                .iter_mut()
                .find(|state| state.path == Path::Sdk)
                .context("missing SDK path")?
                .records
                .push(record);
            Ok(())
        })
    }
}
