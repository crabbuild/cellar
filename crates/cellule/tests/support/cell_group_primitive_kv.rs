// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary KV bindings on the three public paths in case 26.
// The driver loses a response and waits outside the voter runtimes.
#![allow(clippy::disallowed_methods)]
use super::evidence::OutcomeKind;
use super::primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record};
use super::primitive_kv_identity::{
    call, minority, observe, outcome, prepare, record, value, verify_minority_refusal,
    wall_seconds, KvIdentity, LostPut,
};
use super::primitive_relay::Relay;
use anyhow::{ensure, Context, Result};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::time::Duration;

#[path = "cell_group_primitive_kv_clock.rs"]
mod clock;

pub(super) async fn probe_lease_expiry(case: &str) -> Result<()> {
    clock::probe_lease_expiry(case).await
}

const ENTRY: &str = "kv-binding";
const TTL: u64 = 600;
const TEXT: &str = r#"{"title":"durable"}"#;
const BYTES: [u8; 3] = [0, 255, 1];
const STREAM_SIZE: usize = 1024 * 1024 + 37;
const STREAM_FILL: u8 = 165;

const OPERATIONS: &[(&str, &[&str])] = &[
    (
        "put-text",
        &[
            "cellule::sdk::Context::kv",
            // The deployment resolves the binding's Raft class by its reserved name.
            "cellule::sdk::KV_CLASS",
            "cellule::sdk::kv",
            "cellule::sdk::kv::Namespace",
            "cellule::sdk::kv::Namespace::put_text",
            "cellule::sdk::kv::PutOptions",
            "cellule::sdk::KvLimits",
            "cellule::sdk::limits::KvLimits",
        ],
    ),
    ("put-bytes", &["cellule::sdk::kv::Namespace::put_bytes"]),
    (
        "put-stream",
        &[
            "cellule::sdk::kv::Namespace::put_stream",
            // `put_stream` takes the source as an `HttpChunkStream`.
            "cellule::sdk::HttpChunkStream",
        ],
    ),
    (
        "get",
        &[
            "cellule::sdk::kv::Namespace::get",
            "cellule::sdk::kv::ReadType",
            "cellule::sdk::kv::ReadValue",
        ],
    ),
    (
        "get-with-metadata",
        &[
            "cellule::sdk::kv::Namespace::get_with_metadata",
            "cellule::sdk::kv::WithMetadata",
        ],
    ),
    ("get-many", &["cellule::sdk::kv::Namespace::get_many"]),
    (
        "get-many-with-metadata",
        &["cellule::sdk::kv::Namespace::get_many_with_metadata"],
    ),
    (
        "list",
        &[
            "cellule::sdk::kv::Namespace::list",
            "cellule::sdk::kv::ListOptions",
            "cellule::sdk::kv::ListResult",
            "cellule::sdk::kv::ListedKey",
        ],
    ),
    ("delete", &["cellule::sdk::kv::Namespace::delete"]),
    ("delete-many", &["cellule::sdk::kv::Namespace::delete_many"]),
];

#[derive(Default)]
pub struct KvBinding {
    records: BTreeMap<Path, Vec<Record>>,
    pending_sdk: Option<LostSdkPut>,
    pending_http: Vec<LostPut>,
    retained: BTreeMap<Path, RetainedValues>,
}

struct Command {
    id: String,
    horizon: u64,
}

impl Command {
    fn new(client: [u8; 16], sequence: usize) -> Result<Self> {
        Ok(Self {
            id: Self::id(client, sequence),
            horizon: u64::try_from(cellule::asyncrt::wall_ms())? + 120_000,
        })
    }

    fn id(client: [u8; 16], sequence: usize) -> String {
        format!("{}:{sequence}", hex::encode(client))
    }

    async fn send(
        &self,
        deployment: &Deployment,
        base: &str,
        operation: &Value,
    ) -> Result<(u16, Value)> {
        let name = operation["name"].as_str().context("KV SDK operation")?;
        let response = deployment
            .client
            .post(format!("{base}/sdk/p0/kv-{name}"))
            .bearer_auth(&deployment.token)
            .header("x-command-id", &self.id)
            .header("x-retry-until-ms", self.horizon.to_string())
            .header("x-command-timeout-ms", "30000")
            .json(&json!({"path":"sdk","binding":"KV0","operation":operation}))
            .send()
            .await?;
        Ok((response.status().as_u16(), response.json().await?))
    }

    fn receipt(deployment: &Deployment, (status, reply): (u16, Value)) -> Result<Value> {
        ensure!(
            status == 200
                && reply["durability"] == deployment.configuration.minimum
                && reply["sequence"]
                    .as_u64()
                    .is_some_and(|sequence| sequence != 0),
            "KV SDK receipt {status}: {reply}"
        );
        value((status, reply["result"].clone()))
    }
}

fn client_id() -> Result<[u8; 16]> {
    let mut client = [0u8; 16];
    getrandom::fill(&mut client)
        .map_err(|error| anyhow::anyhow!("KV SDK command client: {error}"))?;
    Ok(client)
}

struct BindingRun<'a> {
    deployment: &'a Deployment,
    path: Path,
    slot: usize,
    client: [u8; 16],
    next: usize,
    records: Vec<Record>,
    after_restart: bool,
}

struct RetainedValues {
    prefix: String,
    keys: [Value; 3],
    reads: [(Value, Value); 6],
    cursor: String,
}

impl BindingRun<'_> {
    async fn send(&mut self, operation: Value) -> Result<Value> {
        let slot = &self.deployment.slots[self.slot];
        self.next += 1;
        let reply = match self.path {
            Path::Sdk => Command::new(self.client, self.next)?
                .send(self.deployment, &slot.command, &operation)
                .await
                .and_then(|reply| Command::receipt(self.deployment, reply)),
            Path::Native | Path::Axum => call(
                self.deployment,
                &slot.public,
                self.path,
                "KV0",
                operation.clone(),
            )
            .await
            .and_then(value),
            Path::Admin => anyhow::bail!("operator path cannot run a KV binding request"),
        };
        reply.with_context(|| {
            let command = match self.path {
                Path::Sdk => Command::id(self.client, self.next),
                Path::Native | Path::Axum | Path::Admin => format!("slot {}", slot.index),
            };
            let phase = if self.after_restart {
                "retained"
            } else {
                "baseline"
            };
            format!(
                "{} KV {phase} {} (operation {}, read type {}, {command})",
                self.path.name(),
                operation["name"],
                self.next,
                operation["kind"],
            )
        })
    }

    async fn independent(&self, operation: Value) -> Result<Value> {
        let peer = &self.deployment.slots[(self.slot + 1) % 3];
        let (name, kind) = (
            operation["name"].as_str().unwrap_or_default().to_owned(),
            operation["kind"].as_str().unwrap_or_default().to_owned(),
        );
        let observed = call(
            self.deployment,
            &peer.public,
            Path::Native,
            "KV0",
            operation,
        )
        .await
        .and_then(value);
        observed.with_context(|| {
            format!(
                "{} KV {name} (operation {}, read type {kind}) independent read on slot {}",
                self.path.name(),
                self.next,
                peer.index,
            )
        })
    }

    fn record(
        &mut self,
        name: &str,
        kind: OutcomeKind,
        expected_reply: &Value,
        reply: &Value,
        expected_state: &Value,
        state: &Value,
    ) -> Result<()> {
        ensure!(
            expected_reply == reply && expected_state == state,
            "{} KV {name}: expected {expected_reply} and state {expected_state}, got {reply} and state {state}",
            self.path.name()
        );
        let symbols = OPERATIONS
            .iter()
            .find(|op| op.0 == name)
            .context("unclassified KV operation")?
            .1;
        let proof = if kind == OutcomeKind::Committed {
            &self.deployment.configuration.minimum
        } else {
            "none"
        };
        let identity = match self.path {
            Path::Sdk => Command::id(self.client, self.next),
            Path::Native | Path::Axum => format!("{}/{name}/{}", self.path.name(), self.next),
            Path::Admin => anyhow::bail!("operator path cannot record a KV binding request"),
        };
        let identity = if self.after_restart {
            format!("retained/{identity}")
        } else {
            identity
        };
        let expected = outcome(kind, expected_reply, expected_state)?;
        let observed = outcome(kind, reply, state)?;
        self.records.extend(
            symbols
                .iter()
                .map(|symbol| record(symbol, &identity, expected.clone(), observed.clone(), proof)),
        );
        Ok(())
    }

    async fn write(&mut self, operation: Value, check: Value, expected: Value) -> Result<()> {
        let name = operation["name"]
            .as_str()
            .context("KV write operation")?
            .to_owned();
        let reply = self.send(operation).await?;
        let observed = self.independent(check).await?;
        self.record(
            &name,
            OutcomeKind::Committed,
            &Value::Null,
            &reply,
            &expected,
            &observed,
        )
    }

    async fn read(&mut self, operation: Value, expected: Value) -> Result<()> {
        let name = operation["name"]
            .as_str()
            .context("KV read operation")?
            .to_owned();
        let reply = self.send(operation.clone()).await?;
        let observed = self.independent(operation).await?;
        self.record(
            &name,
            OutcomeKind::Observed,
            &expected,
            &reply,
            &expected,
            &observed,
        )
    }

    async fn pages(&mut self, prefix: &str, expected_keys: &[Value]) -> Result<String> {
        let first = self
            .send(json!({"name":"list","prefix":prefix,"limit":1}))
            .await?;
        let cursor = first["cursor"]
            .as_str()
            .filter(|cursor| !cursor.is_empty())
            .context("first KV list cursor")?;
        let expected_state = listing(expected_keys);
        let state = self
            .independent(json!({"name":"list","prefix":prefix,"limit":3}))
            .await?;
        self.record(
            "list", OutcomeKind::Observed,
            &json!({"keys":[expected_keys[0]],"list_complete":false,"has_cursor":true,"cache_status":null}),
            &page(&first), &expected_state, &state,
        )?;

        // Resume the original opaque cursor through a different voter via
        // the same public binding path.
        self.slot = (self.slot + 1) % 3;
        self.resume_page(prefix, expected_keys, cursor).await?;
        Ok(cursor.to_owned())
    }

    async fn resume_page(
        &mut self,
        prefix: &str,
        expected_keys: &[Value],
        cursor: &str,
    ) -> Result<()> {
        let last = self
            .send(json!({"name":"list","prefix":prefix,"limit":3,"cursor":cursor}))
            .await?;
        let observed = self
            .independent(json!({"name":"list","prefix":prefix,"limit":3}))
            .await?;
        self.record(
            "list", OutcomeKind::Observed,
            &json!({"keys":expected_keys[1..],"list_complete":true,"has_cursor":false,"cache_status":null}),
            &page(&last), &listing(expected_keys), &observed,
        )
    }

    async fn observe_values(&mut self, reads: &[(Value, Value)]) -> Result<()> {
        for (operation, expected) in reads {
            self.read(operation.clone(), expected.clone()).await?;
        }
        Ok(())
    }

    async fn exercise(&mut self) -> Result<Option<RetainedValues>> {
        let prefix = format!("case26/ordinary/{}/", self.path.name());
        let limits: cellule::sdk::limits::KvLimits = cellule::sdk::KvLimits::default();
        let text = format!("{prefix}a");
        let text = format!(
            "{text}{}",
            "x".repeat(
                limits
                    .max_key_bytes
                    .checked_sub(text.len())
                    .context("KV key limit")?
            )
        );
        let bytes = format!("{prefix}b");
        let stream = format!("{prefix}c");
        let missing = format!("{prefix}missing");
        let expiration = wall_seconds()? + TTL;
        let metadata = json!({"title":"metadata","number":7});
        let text_value = json!({"text":TEXT});
        let json_value = json!({"json":{"title":"durable"}});
        let with_metadata = |value: &Value, meta: &Value| json!({"value":value,"metadata":meta,"cache_status":null});
        let digested =
            |data: &[u8]| json!({"bytes":data.len(),"sha256":hex::encode(Sha256::digest(data))});
        let text_key = json!({"name":text,"metadata":metadata,"expiration":expiration});
        let bytes_key = json!({"name":bytes,"metadata":null,"expiration":null});
        let stream_key = json!({"name":stream,"metadata":null,"expiration":null});
        let bytes_value = digested(&BYTES);
        let stream_value = digested(&vec![STREAM_FILL; STREAM_SIZE]);
        self.write(
            json!({"name":"put-text","key":text,"text":TEXT,"options":{"expiration":expiration,"metadata":metadata}}),
            json!({"name":"get","key":text}),
            text_value.clone(),
        ).await?;
        self.write(
            json!({"name":"put-bytes","key":bytes,"bytes":BYTES}),
            json!({"name":"get","key":bytes,"kind":"bytes"}),
            bytes_value.clone(),
        )
        .await?;
        self.write(
            json!({"name":"put-stream","key":stream,"bytes":STREAM_SIZE,"fill":STREAM_FILL}),
            json!({"name":"get","key":stream,"kind":"stream"}),
            stream_value.clone(),
        )
        .await?;
        let reads = [
            (
                json!({"name":"get","key":stream,"kind":"stream"}),
                stream_value,
            ),
            (
                json!({"name":"get","key":bytes,"kind":"bytes"}),
                bytes_value,
            ),
            (
                json!({"name":"get","key":text,"kind":"json"}),
                json_value.clone(),
            ),
            (
                json!({"name":"get-with-metadata","key":text,"kind":"json"}),
                with_metadata(&json_value, &metadata),
            ),
            (
                json!({"name":"get-many","keys":[text,missing,text]}),
                json!([[text, text_value], [missing, null]]),
            ),
            (
                json!({"name":"get-many-with-metadata","keys":[text,missing]}),
                json!([
                    [text, with_metadata(&text_value, &metadata)],
                    [missing, with_metadata(&Value::Null, &Value::Null)]
                ]),
            ),
        ];
        self.observe_values(&reads).await?;
        let keys = [text_key, bytes_key, stream_key];
        let cursor = self.pages(&prefix, &keys).await?;
        let retained = RetainedValues {
            prefix,
            keys,
            reads,
            cursor,
        };
        if self.deployment.standby.is_some() {
            return Ok(Some(retained));
        }
        self.cleanup(&retained).await?;
        Ok(None)
    }

    async fn cleanup(&mut self, values: &RetainedValues) -> Result<()> {
        let [text, bytes, stream] = &values.keys;
        self.write(
            json!({"name":"delete","key":bytes["name"]}),
            json!({"name":"list","prefix":values.prefix}),
            listing(&[text.clone(), stream.clone()]),
        )
        .await?;
        let missing = format!("{}missing", values.prefix);
        self.write(
            json!({"name":"delete-many","keys":[text["name"],stream["name"],missing]}),
            json!({"name":"list","prefix":values.prefix}),
            listing(&[]),
        )
        .await
    }
}

fn listing(keys: &[Value]) -> Value {
    json!({"keys":keys,"list_complete":true,"cursor":null,"cache_status":null})
}

fn page(listed: &Value) -> Value {
    json!({
        "keys": listed["keys"], "list_complete": listed["list_complete"],
        "has_cursor": listed["cursor"].as_str().is_some_and(|cursor| !cursor.is_empty()),
        "cache_status": listed["cache_status"],
    })
}

const SDK_KEY: &str = "case26/ordinary/sdk-retry";

struct LostSdkPut {
    command: Command,
    mutation: Value,
    state: Value,
}

async fn lose_sdk_reply(
    deployment: &Deployment,
    leader: Option<usize>,
    faults: &mut Faults,
) -> Result<LostSdkPut> {
    let slot = leader.unwrap_or(0);
    let source = &deployment.slots[slot].command;
    let observer = &deployment.slots[(slot + 2) % 3].public;
    let key = SDK_KEY;
    let mut command = Command::new(client_id()?, 1)?;
    if leader.is_some() {
        command.horizon += 480_000;
    }
    let mutation = json!({"name":"put-text","key":key,"text":TEXT,
        "options":{"expiration_ttl":TTL,"metadata":{"command":command.id}}});
    ensure!(observe(deployment, observer, key).await?["value"].is_null());
    let relay = Relay::start(
        source
            .strip_prefix("http://")
            .context("KV SDK relay upstream")?
            .parse()?,
    )
    .await?;
    let before = wall_seconds()?;
    relay.arm();
    let response = command
        .send(
            deployment,
            &format!("http://{}", relay.address()),
            &mutation,
        )
        .await;
    if let Ok((status, reply)) = response {
        anyhow::bail!("the KV SDK reply reached the caller: {status} {reply}");
    }
    relay.settled(1)?;
    let state = observe(deployment, observer, key).await?;
    let after = wall_seconds()?;
    let expiration = state["list"]["keys"][0]["expiration"]
        .as_u64()
        .context("committed KV SDK expiry")?;
    ensure!((before + TTL..=after + TTL).contains(&expiration));
    ensure!(
        state
            == json!({"value":{"text":TEXT},"list":listing(&[
                json!({"name":key,"metadata":{"command":command.id},"expiration":expiration})
            ])}),
        "KV SDK write did not commit its exact value and TTL: {state}"
    );
    faults.push(Path::Sdk, "commit-reply-lost", &command.id);
    Ok(LostSdkPut {
        command,
        mutation,
        state,
    })
}

async fn recover_sdk_reply(
    deployment: &Deployment,
    pending: LostSdkPut,
    joined: Option<usize>,
    faults: &mut Faults,
) -> Result<Record> {
    let LostSdkPut {
        command,
        mutation,
        state,
    } = pending;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let observer = &deployment.slots[joined.map_or(2, |_| 0)].public;
    let receipt = command
        .send(
            deployment,
            &deployment.slots[joined.unwrap_or(1)].command,
            &mutation,
        )
        .await?;
    let reply = Command::receipt(deployment, receipt)?;
    ensure!(reply.is_null());
    let replayed = observe(deployment, observer, SDK_KEY).await?;
    ensure!(
        replayed == state,
        "KV SDK retry changed the original value or expiry"
    );
    faults.push(Path::Sdk, "same-id-reconciled", &command.id);
    Ok(record(
        "cellule::sdk::kv::Namespace::put_text",
        &command.id,
        outcome(OutcomeKind::Committed, &Value::Null, &state)?,
        outcome(OutcomeKind::Committed, &reply, &replayed)?,
        &deployment.configuration.minimum,
    ))
}

impl FamilyDriver for KvBinding {
    fn entries(&self) -> &'static [&'static str] {
        &[ENTRY]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        OPERATIONS
            .iter()
            .flat_map(|(_, symbols)| symbols.iter())
            .map(|&symbol| (symbol, Path::APPLICATION.to_vec()))
            .collect()
    }

    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(prepare(deployment))
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match phase {
                Phase::Baseline => {
                    for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
                        let mut baseline = BindingRun {
                            deployment,
                            path,
                            slot,
                            client: client_id()?,
                            next: 0,
                            records: Vec::new(),
                            after_restart: false,
                        };
                        if let Some(values) = baseline.exercise().await? {
                            self.retained.insert(path, values);
                        }
                        self.records.insert(path, baseline.records);
                    }
                }
                Phase::LoseReplies { leader } => {
                    self.pending_sdk = Some(lose_sdk_reply(deployment, leader, faults).await?);
                    for (slot, path) in [Path::Native, Path::Axum].into_iter().enumerate() {
                        let pending = KvIdentity::lose_reply(
                            deployment,
                            path,
                            leader.unwrap_or(slot),
                            leader.is_some(),
                            faults,
                        )
                        .await?;
                        self.pending_http.push(pending);
                    }
                }
                Phase::Minority { survivor } => minority(deployment, survivor).await?,
                Phase::Reconcile { joined } => {
                    if let Some(slot) = joined {
                        verify_minority_refusal(deployment, slot).await?;
                    }
                    let pending = self
                        .pending_sdk
                        .take()
                        .context("missing ordinary KV lost SDK reply")?;
                    self.records
                        .get_mut(&Path::Sdk)
                        .context("missing ordinary KV SDK baseline")?
                        .push(recover_sdk_reply(deployment, pending, joined, faults).await?);
                    for pending in std::mem::take(&mut self.pending_http) {
                        self.records
                            .get_mut(&pending.path)
                            .context("missing ordinary KV HTTP baseline")?
                            .extend(
                                pending
                                    .recover_reply(deployment, joined, faults, true)
                                    .await?,
                            );
                    }
                    if let Some(slot) = joined {
                        ensure!(
                            self.retained.len() == Path::APPLICATION.len(),
                            "missing baseline values for retained KV readback"
                        );
                        for (path, values) in std::mem::take(&mut self.retained) {
                            let mut recovered = BindingRun {
                                deployment,
                                path,
                                slot,
                                client: client_id()?,
                                next: 0,
                                records: Vec::new(),
                                after_restart: true,
                            };
                            recovered.observe_values(&values.reads).await?;
                            recovered
                                .resume_page(&values.prefix, &values.keys, &values.cursor)
                                .await?;
                            recovered.cleanup(&values).await?;
                            self.records
                                .get_mut(&path)
                                .context("missing retained KV baseline")?
                                .extend(recovered.records);
                            faults.push(
                                path,
                                "kv-retained-readback",
                                &deployment.slots[slot].process,
                            );
                        }
                    }
                }
            }
            Ok(())
        })
    }

    fn clock<'a>(
        &'a mut self,
        plan: &'a super::evidence::Plan,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(clock::exercise(plan, deployment, faults, &mut self.records))
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        self.records
            .remove(&path)
            .context("missing ordinary KV records")
    }
}

pub(super) async fn probe(case: &str) -> Result<()> {
    let Some(execution) = super::evidence::Execution::from_env(case)? else {
        return check_public_coverage();
    };
    let deployment = Deployment::open(&execution, false, false).await?;
    let mut driver = KvBinding::default();
    driver.prepare(&deployment).await?;
    deployment
        .groups(
            &["probe", "kv"],
            deployment.configuration.occupancy,
            Duration::from_secs(60),
        )
        .await?;
    driver
        .phase(Phase::Baseline, &deployment, &mut Faults::default())
        .await?;
    eprintln!("KV public binding probe checked SDK, native and Axum");
    Ok(())
}

fn check_public_coverage() -> Result<()> {
    super::primitive_driver::check_coverage(&KvBinding::default())
}
