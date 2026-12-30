// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Case 26's stateless KV receipt replay on both public HTTP adapters.
// The driver waits on the host test runtime outside the voter processes.
#![allow(clippy::disallowed_methods)]
use super::evidence::{Outcome, OutcomeKind};
use super::primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record};
use super::primitive_relay::Relay;
use anyhow::{ensure, Context, Result};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

const ENTRY: &str = "kv-stateless-identity";
const PATHS: [Path; 2] = [Path::Native, Path::Axum];
const HISTORY: &str = "cellule::sdk::kv::Namespace::raft_history";
const PUT: [&str; 4] = [
    "cellule::sdk::kv::Namespace::put_text_with_identity",
    "cellule::sdk::kv::PutIdentity",
    "cellule::sdk::kv::PutIdentity::new",
    "cellule::sdk::kv::PutIdentity::command",
];
const TTL: u64 = 600;
const TEXT: &str = "one original KV write";

#[derive(Default)]
pub struct KvIdentity {
    records: BTreeMap<Path, Vec<Record>>,
    pending: BTreeMap<Path, LostPut>,
}

pub(super) struct LostPut {
    pub(super) path: Path,
    source: usize,
    history: Value,
    independent_history: Value,
    key: String,
    command: String,
    mutation: Value,
    committed: Value,
}

pub(super) async fn call(
    deployment: &Deployment,
    base: &str,
    path: Path,
    binding: &str,
    operation: Value,
) -> Result<(u16, Value)> {
    let method = operation["name"].as_str().context("KV operation")?;
    let response = deployment
        .client
        .post(format!("{base}/{}/kv/{method}", path.name()))
        .bearer_auth(&deployment.token)
        .json(&json!({"path":path.name(),"binding":binding,"operation":operation}))
        .send()
        .await?;
    Ok((response.status().as_u16(), response.json().await?))
}

pub(super) fn value((status, result): (u16, Value)) -> Result<Value> {
    ensure!(
        status == 200 && result.get("ok").is_some(),
        "KV response {status}: {result}"
    );
    Ok(result["ok"].clone())
}

pub(super) async fn observe(deployment: &Deployment, base: &str, key: &str) -> Result<Value> {
    observe_path(deployment, base, Path::Native, key).await
}

async fn observe_path(deployment: &Deployment, base: &str, path: Path, key: &str) -> Result<Value> {
    let read = call(
        deployment,
        base,
        path,
        "KV0",
        json!({"name":"get", "key":key}),
    )
    .await
    .and_then(value)
    .with_context(|| format!("{} KV get readback for {key}", path.name()))?;
    let listed = call(
        deployment,
        base,
        path,
        "KV0",
        json!({"name":"list", "prefix":key}),
    )
    .await
    .and_then(value)
    .with_context(|| format!("{} KV list readback for {key}", path.name()))?;
    Ok(json!({"value": read, "list": listed}))
}

pub(super) fn wall_seconds() -> Result<u64> {
    Ok(u64::try_from(cellule::asyncrt::wall_ms())? / 1000)
}

pub(super) fn record(
    symbol: &'static str,
    identity: &str,
    expected: Outcome,
    observed: Outcome,
    proof: &str,
) -> Record {
    Record {
        symbol,
        identity: format!("{identity}/{symbol}"),
        expected,
        observed,
        proof: proof.into(),
        duplicate_commits: 0,
    }
}

pub(super) fn outcome(kind: OutcomeKind, reply: &Value, state: &Value) -> Result<Outcome> {
    Ok(Outcome::new(
        kind,
        &serde_json::to_vec(reply)?,
        &serde_json::to_vec(state)?,
        None,
    ))
}

impl KvIdentity {
    async fn history(deployment: &Deployment, path: Path, slot: usize) -> Result<Value> {
        value(
            call(
                deployment,
                &deployment.slots[slot].public,
                path,
                "KV0",
                json!({"name":"raft-history"}),
            )
            .await?,
        )
    }

    pub(super) async fn lose_reply(
        deployment: &Deployment,
        path: Path,
        slot: usize,
        leader: bool,
        faults: &mut Faults,
    ) -> Result<LostPut> {
        let observer = (slot + 2) % 3;
        let observed_slot = &deployment.slots[observer].public;
        let history = Self::history(deployment, path, slot).await?;
        let independent_history = Self::history(deployment, Path::Native, observer).await?;
        ensure!(
            history.is_object() && history == independent_history,
            "KV history changed between voters"
        );
        let key = format!("case26/identified/{}", path.name());
        let absent = observe_path(deployment, observed_slot, path, &key).await?;
        ensure!(absent["value"].is_null() && absent["list"]["keys"] == json!([]));

        let mut client = [0u8; 12];
        getrandom::fill(&mut client)
            .map_err(|error| anyhow::anyhow!("KV command client: {error}"))?;
        let command = format!("{}{}:1", hex::encode(b"KVI1"), hex::encode(client));
        let metadata = json!({"identity":command});
        let mutation = json!({
            "name": "put-text", "key": key, "text": TEXT,
            "options": {"expiration_ttl": TTL, "metadata": metadata},
            "identity": {
                "target": history, "client": client, "sequence": 1,
                "retry_until_ms": u64::try_from(cellule::asyncrt::wall_ms())? + if leader { 600_000 } else { 120_000 },
            },
        });
        let upstream = deployment.slots[slot]
            .public
            .strip_prefix("http://")
            .context("KV relay upstream")?
            .parse()?;
        let relay = Relay::start(upstream).await?;
        let before = wall_seconds()?;
        relay.arm();
        let response = call(
            deployment,
            &format!("http://{}", relay.address()),
            path,
            "KV0",
            mutation.clone(),
        )
        .await;
        relay.settled(1)?;
        ensure!(response.is_err(), "the lost KV reply escaped the relay");
        let committed = observe_path(deployment, observed_slot, path, &key).await?;
        let after = wall_seconds()?;
        ensure!(
            committed["value"] == json!({"text":TEXT}),
            "the original KV put did not commit"
        );
        let expiration = committed["list"]["keys"][0]["expiration"]
            .as_u64()
            .context("committed KV expiry")?;
        ensure!(
            (before + TTL..=after + TTL).contains(&expiration),
            "KV expiry lies outside the original commit window"
        );
        let expected_list = json!([{"name":key,"metadata":metadata,"expiration":expiration}]);
        ensure!(
            committed["list"]["keys"] == expected_list
                && committed["list"]["list_complete"] == true
        );
        faults.push(path, "commit-reply-lost", &command);
        Ok(LostPut {
            path,
            source: slot,
            history,
            independent_history,
            key,
            command,
            mutation,
            committed,
        })
    }
}

impl LostPut {
    pub(super) async fn recover_reply(
        self,
        deployment: &Deployment,
        joined: Option<usize>,
        faults: &mut Faults,
        binding_readback: bool,
    ) -> Result<Vec<Record>> {
        let Self {
            path,
            source,
            history,
            independent_history,
            key,
            command,
            mut mutation,
            committed,
        } = self;
        let observer = joined.map_or((source + 2) % 3, |_| 0);
        let observed_slot = &deployment.slots[observer].public;

        // Expiration is exposed in seconds, so move into a later sampled
        // second before proving that replay kept the original expiry.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let destination = &deployment.slots[joined.unwrap_or((source + 1) % 3)].public;
        let predicted_reply = json!({"command":command});
        let reply = value(call(deployment, destination, path, "KV0", mutation.clone()).await?)?;
        ensure!(
            reply == predicted_reply,
            "KV replay changed command identity: {reply}"
        );
        let replayed = observe_path(deployment, observed_slot, path, &key).await?;
        ensure!(replayed == committed, "same identity changed KV state");
        mutation["text"] = json!("different input under the same identity");
        let conflict = call(deployment, destination, path, "KV0", mutation).await?;
        ensure!(
            conflict == (422, json!({"refused":"CommandConflict"})),
            "KV reused a command identity: {conflict:?}"
        );
        ensure!(observe_path(deployment, observed_slot, path, &key).await? == committed);
        faults.push(path, "same-id-reconciled", &command);

        // The ordinary binding entry observes the same recovery through its
        // public read. The stateless identity entry records the write itself.
        if binding_readback {
            return Ok(vec![record(
                "cellule::sdk::kv::Namespace::get",
                &command,
                outcome(OutcomeKind::Observed, &committed["value"], &committed)?,
                outcome(OutcomeKind::Observed, &replayed["value"], &replayed)?,
                "none",
            )]);
        }
        let mut records = vec![record(
            HISTORY,
            &format!("{}-target", path.name()),
            outcome(
                OutcomeKind::Observed,
                &independent_history,
                &independent_history,
            )?,
            outcome(OutcomeKind::Observed, &history, &history)?,
            "none",
        )];
        let expected = outcome(OutcomeKind::Committed, &predicted_reply, &committed)?;
        let observed = outcome(OutcomeKind::Committed, &reply, &replayed)?;
        for symbol in PUT {
            records.push(record(
                symbol,
                &command,
                expected.clone(),
                observed.clone(),
                &deployment.configuration.minimum,
            ));
        }
        Ok(records)
    }
}

pub(super) async fn minority(deployment: &Deployment, survivor: usize) -> Result<()> {
    let base = &deployment.slots[survivor].public;
    let (read, write) = tokio::try_join!(
        call(
            deployment,
            base,
            Path::Native,
            "KV0",
            json!({"name":"get","key":"warm"})
        ),
        call(
            deployment,
            base,
            Path::Native,
            "KV0",
            json!({"name":"put-text","key":"case14/refused","text":"minority"})
        ),
    )?;
    for (status, reply) in [read, write] {
        ensure!(
            status == 503 && reply["unresolved"].is_string(),
            "minority KV response: {status} {reply}"
        );
    }
    Ok(())
}

pub(super) async fn verify_minority_refusal(deployment: &Deployment, joined: usize) -> Result<()> {
    let state = observe(
        deployment,
        &deployment.slots[joined].public,
        "case14/refused",
    )
    .await?;
    ensure!(
        state["value"].is_null() && state["list"]["keys"] == json!([]),
        "minority KV mutation survived recovery: {state}"
    );
    Ok(())
}

pub(super) async fn prepare(deployment: &Deployment) -> Result<()> {
    deployment.enroll_probes(Duration::from_secs(30)).await?;
    for binding in ["KV0", "KV1"]
        .into_iter()
        .take(deployment.configuration.occupancy as usize)
    {
        value(
            call(
                deployment,
                &deployment.slots[0].public,
                Path::Native,
                binding,
                json!({"name":"put-text","key":"warm","text":"enrolled"}),
            )
            .await?,
        )?;
    }
    Ok(())
}

impl FamilyDriver for KvIdentity {
    fn entries(&self) -> &'static [&'static str] {
        &[ENTRY]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        std::iter::once(HISTORY)
            .chain(PUT)
            .map(|symbol| (symbol, PATHS.to_vec()))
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
                Phase::Baseline => (),
                Phase::LoseReplies { leader } => {
                    for (slot, path) in PATHS.into_iter().enumerate() {
                        let pending = Self::lose_reply(
                            deployment,
                            path,
                            leader.unwrap_or(slot),
                            leader.is_some(),
                            faults,
                        )
                        .await?;
                        self.pending.insert(path, pending);
                    }
                }
                Phase::Minority { survivor } => minority(deployment, survivor).await?,
                Phase::Reconcile { joined } => {
                    if let Some(slot) = joined {
                        verify_minority_refusal(deployment, slot).await?;
                    }
                    for (path, pending) in std::mem::take(&mut self.pending) {
                        self.records.insert(
                            path,
                            pending
                                .recover_reply(deployment, joined, faults, false)
                                .await?,
                        );
                    }
                }
            }
            Ok(())
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        self.records
            .remove(&path)
            .context("missing stateless KV records")
    }
}
