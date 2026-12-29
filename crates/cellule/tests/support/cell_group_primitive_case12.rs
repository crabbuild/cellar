// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Deployed native retry coverage for case 12. Until the complete symbol and
//! fault matrix is covered, these observations are diagnostics.
#![allow(clippy::disallowed_methods)]
use super::{
    evidence::Execution,
    primitive_driver::{Deployment, Path},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
};

const CASE: &str = "primitive_case12_retry_probe";
const AUXILIARY: &str = "case12-auxiliary";
const CODECS: &str = "case12-codecs";
const BUDGET: Duration = Duration::from_secs(30);

struct Call {
    operation: &'static str,
    cell: u64,
    input: Value,
    identity: String,
    retry_until: u64,
}

impl Call {
    fn new(operation: &'static str, cell: u64, input: Value) -> Result<Self> {
        let mut client = [0; 16];
        getrandom::fill(&mut client).map_err(|error| anyhow::anyhow!("command ID: {error}"))?;
        Ok(Self {
            operation,
            cell,
            input,
            identity: format!("{}:1", hex::encode(client)),
            retry_until: u64::try_from(cellule::asyncrt::wall_ms())? + 120_000,
        })
    }

    fn request(&self, deployment: &Deployment, base: &str) -> reqwest::RequestBuilder {
        deployment
            .client
            .post(format!("{base}/sdk/p{}/{}", self.cell, self.operation))
            .header("x-command-id", &self.identity)
            .header("x-retry-until-ms", self.retry_until.to_string())
            .header("x-command-timeout-ms", BUDGET.as_millis().to_string())
            .json(&self.input)
    }

    async fn invoke(&self, deployment: &Deployment, slot: usize) -> Result<Value> {
        let response = self
            .request(deployment, &deployment.slots[slot].command)
            .bearer_auth(&deployment.token)
            .send()
            .await?;
        let status = response.status().as_u16();
        let receipt: Value = response.json().await?;
        let durability = receipt["durability"].as_str();
        ensure!(
            status == 200
                && receipt["sequence"].as_u64().is_some_and(|n| n != 0)
                && (durability == Some("s3")
                    || (durability == Some("quorum")
                        && deployment.configuration.minimum == "quorum")),
            "{} on p{} at voter {slot}: {status} {receipt}",
            self.operation,
            self.cell,
        );
        Ok(receipt)
    }

    async fn lose_reply(&self, deployment: &Deployment, slot: usize) -> Result<()> {
        let base = &deployment.slots[slot].command;
        let upstream: SocketAddr = base
            .strip_prefix("http://")
            .context("command endpoint")?
            .parse()?;
        let relay = Relay::start(upstream).await?;
        relay.arm();
        let result = self
            .request(deployment, &format!("http://{}", relay.address()))
            .bearer_auth(&deployment.token)
            .send()
            .await;
        ensure!(result.is_err(), "the client received the reply");
        relay.settled(1)?;
        Ok(())
    }
}

fn public_result() -> Value {
    json!({
        "cache": {"body_used": true, "miss": true, "deleted": false},
        "html": "<a href=\"new\">link</a>",
        "stream": "abcdef",
    })
}

async fn public_auxiliary(deployment: &Deployment, path: Path, key: &str) -> Result<()> {
    let body = json!({"key": key});
    let endpoint = format!("{}/{}/auxiliary", deployment.slots[0].public, path.name());
    let refused = deployment.client.post(&endpoint).json(&body).send().await?;
    ensure!(
        refused.status() == 401,
        "{} admitted an unauthenticated request",
        path.name()
    );
    for slot in [0, 1] {
        let url = format!(
            "{}/{}/auxiliary",
            deployment.slots[slot].public,
            path.name()
        );
        let response = deployment
            .client
            .post(url)
            .bearer_auth(&deployment.token)
            .json(&body)
            .send()
            .await?;
        let status = response.status().as_u16();
        let observed: Value = response.json().await?;
        ensure!(
            status == 200 && observed == public_result(),
            "{} on voter {slot}: {status} {observed}",
            path.name()
        );
    }
    Ok(())
}

async fn auxiliary_sdk(deployment: &Deployment, cell: u64) -> Result<()> {
    for (step, expected) in [
        ("public", public_result()),
        ("assets", json!({"status": 200, "body": "shared fixture"})),
        ("loader", json!({"loaded": true})),
    ] {
        let call = Call::new(
            AUXILIARY,
            cell,
            json!({"step": step, "key": format!("sdk{cell}")}),
        )?;
        let receipt = call.invoke(deployment, 0).await?;
        ensure!(receipt["result"] == expected, "{step}: {receipt}");
    }
    socket(deployment, cell).await?;
    let write = Call::new(AUXILIARY, cell, json!({"step": "facet-write"}))?;
    let refused = write
        .request(deployment, &deployment.slots[0].command)
        .send()
        .await?;
    ensure!(
        refused.status() == 401,
        "facet command admitted without credentials"
    );

    write.lose_reply(deployment, 0).await?;
    let read = Call::new(AUXILIARY, cell, json!({"step": "facet-read"}))?;
    ensure!(
        read.invoke(deployment, 1).await?["result"] == 1,
        "lost write did not leave one durable child update"
    );
    let replay = write.invoke(deployment, 2).await?;
    ensure!(
        replay["result"] == json!({"count": 1, "stale": "AbortError", "reopened": 1}),
        "wrong facet receipt: {replay}"
    );
    let final_read = Call::new(AUXILIARY, cell, json!({"step": "facet-read"}))?;
    ensure!(
        final_read.invoke(deployment, 0).await?["result"] == 1,
        "replay duplicated the child update"
    );
    let sessions = Call::new(AUXILIARY, cell, json!({"step": "facet-session"}))?;
    ensure!(sessions.invoke(deployment, 1).await?["result"] == true);
    facet_lifecycle(deployment, cell).await?;
    Ok(())
}

async fn facet_lifecycle(deployment: &Deployment, cell: u64) -> Result<()> {
    let status = Call::new(AUXILIARY, cell, json!({"step": "checkpoint-status"}))?;
    ensure!(
        status.invoke(deployment, 0).await?["result"] == json!({"child": null, "parent": null})
    );
    for step in ["checkpoint-dirty", "checkpoint-fail"] {
        let call = Call::new(AUXILIARY, cell, json!({"step": step}))?;
        let failed = call
            .request(deployment, &deployment.slots[0].command)
            .bearer_auth(&deployment.token)
            .send()
            .await?;
        ensure!(
            !failed.status().is_success(),
            "{step} unexpectedly succeeded"
        );
        let status = Call::new(AUXILIARY, cell, json!({"step": "checkpoint-status"}))?;
        let child = if step == "checkpoint-dirty" {
            Value::Null
        } else {
            json!("proven")
        };
        ensure!(
            status.invoke(deployment, 1).await?["result"]
                == json!({"child": child, "parent": null})
        );
    }
    let due = cellule::asyncrt::wall_ms() + 1_500;
    let arm = Call::new(AUXILIARY, cell, json!({"step": "alarm-arm", "due": due}))?;
    ensure!(arm.invoke(deployment, 1).await?["result"] == due);
    let deadline = Instant::now() + BUDGET;
    loop {
        let query = Call::new(AUXILIARY, cell, Value::Null)?;
        let id = query.identity.split_once(':').context("query identity")?.0;
        let endpoint = format!(
            "{}/sdk/p{cell}/case12-facet-state",
            deployment.slots[2].command
        );
        let response = deployment
            .client
            .get(endpoint)
            .bearer_auth(&deployment.token)
            .header("x-query-id", id)
            .send()
            .await?;
        ensure!(response.status().is_success());
        let count: u64 = response.json().await?;
        ensure!(count <= 2, "facet alarm replayed after completion");
        if count == 2 {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "scheduled facet did not rearm and complete"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let status = Call::new(AUXILIARY, cell, json!({"step": "alarm-status"}))?;
    ensure!(
        status.invoke(deployment, 1).await?["result"]
            == json!({"count":2,"due":null,"prop":"from-factory"})
    );
    Ok(())
}

async fn socket(deployment: &Deployment, cell: u64) -> Result<()> {
    let endpoint = reqwest::Url::parse(&deployment.slots[0].command)?;
    let host: Ipv4Addr = endpoint.host_str().context("Docker bridge host")?.parse()?;
    let [a, b, subnet, _] = host.octets();
    let listener = TcpListener::bind((Ipv4Addr::new(a, b, subnet, 1), 0)).await?;
    let call = Call::new(
        AUXILIARY,
        cell,
        json!({"step": "socket", "port": listener.local_addr()?.port()}),
    )?;
    let peer = async {
        let (mut stream, _) = listener.accept().await?;
        let mut bytes = [0; 13];
        stream.read_exact(&mut bytes).await?;
        ensure!(&bytes == b"case12 socket");
        stream.write_all(&bytes).await?;
        ensure!(stream.read(&mut bytes).await? == 0, "socket stayed open");
        Ok::<_, anyhow::Error>(())
    };
    let (receipt, ()) = tokio::time::timeout(BUDGET, async {
        tokio::try_join!(call.invoke(deployment, 0), peer)
    })
    .await
    .context("socket peer did not complete within the command budget")??;
    ensure!(
        receipt["result"] == "case12 socket",
        "wrong socket response: {receipt}"
    );
    Ok(())
}

async fn codecs(deployment: &Deployment, cell: u64) -> Result<()> {
    let text = format!("cell {cell}: café 雪 🐟");
    let value = json!({"text": text, "values": [true, null, 42]});
    let expected = json!({
        "encoding": text,
        "gzip": text,
        "json": value,
        "clone": value,
        "sha256": hex::encode(Sha256::digest(text.as_bytes())),
        "hmac": true,
        "url": "https://example.invalid/codec?k=a+b&k=c",
        "url_key": "a b",
        "aborted": true,
    });
    let call = Call::new(CODECS, cell, json!({"text": text}))?;
    let first = call.invoke(deployment, 0).await?;
    ensure!(first["result"] == expected, "codec results: {first}");
    call.lose_reply(deployment, 1).await?;
    ensure!(
        call.invoke(deployment, 2).await? == first,
        "codec replay returned another receipt"
    );
    Ok(())
}

pub async fn run_retry_probe() -> Result<()> {
    let Some(execution) = Execution::from_env(CASE)? else {
        return Ok(());
    };
    let entry = execution.cells()[0].context().entry.as_str();
    ensure!(
        matches!(entry, "auxiliary" | "codecs")
            && execution.cells().iter().all(|cell| {
                cell.context().entry == entry && cell.context().scenario == "retry"
            }),
        "case 12 retry probe requires a single native entry"
    );
    let deployment = Deployment::open(&execution, false, false).await?;
    deployment.enroll_probes(BUDGET).await?;
    for cell in 0..deployment.configuration.occupancy {
        // The runner provisions the SQL namespace before starting the voters.
        // An actual SQL mutation enrolls the database cell. A migration
        // ledger read can succeed against an absent database.
        let before = Instant::now();
        loop {
            let (status, body) = deployment
                .post(
                    &format!("{}/native/sql/migrate", deployment.slots[0].public),
                    &json!({"path":"native", "database":format!("d{cell}"), "operation":"migrate"}),
                )
                .await?;
            if status == 200 && body.get("ok").is_some() {
                break;
            }
            ensure!(
                status == 503 && before.elapsed() < BUDGET,
                "could not enroll SQL d{cell}: {status} {body}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    deployment
        .groups(
            &["probe", "sql"],
            deployment.configuration.occupancy,
            Duration::from_secs(60),
        )
        .await?;
    for cell in 0..deployment.configuration.occupancy {
        for run in execution.cells() {
            match (entry, Path::parse(&run.configuration().path)?) {
                ("auxiliary", Path::Sdk) => auxiliary_sdk(&deployment, cell).await?,
                ("auxiliary", path @ (Path::Native | Path::Axum)) => {
                    public_auxiliary(&deployment, path, &format!("{}p{cell}", path.name())).await?;
                }
                ("codecs", Path::Sdk) => codecs(&deployment, cell).await?,
                (entry, path) => anyhow::bail!("unsupported {entry} path {}", path.name()),
            }
        }
    }
    eprintln!("Case 12 probe checked public results, authorization, and exact SDK receipt replay");
    Ok(())
}
