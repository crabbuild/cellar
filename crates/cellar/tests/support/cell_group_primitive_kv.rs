// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The ordinary KV binding smoke workload on a runner-owned deployment.
//! It carries no formal marker while the same-identity retry and revision
//! oracles remain separate from these public binding checks.
#![allow(clippy::disallowed_methods)]
use super::{
    evidence,
    primitive_driver::{Deployment, Path},
};
use anyhow::{ensure, Context as _, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;

const BUDGET: Duration = Duration::from_secs(60);

async fn enroll(deployment: &Deployment, cell: u64) -> Result<()> {
    let response = deployment
        .client
        .post(format!(
            "{}/enroll/p{cell}",
            deployment.slots[cell as usize].command
        ))
        .bearer_auth(&deployment.token)
        .header("x-creation-id", hex::encode([0x30 + cell as u8; 16]))
        .header("x-command-timeout-ms", BUDGET.as_millis().to_string())
        .send()
        .await?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "enroll KV probe p{cell}: {status} {}",
        response.text().await?
    );
    Ok(())
}

struct Request<'a> {
    path: Path,
    slot: usize,
    namespace: &'a str,
    operation: &'a str,
    cursor: Option<&'a str>,
}

async fn call(deployment: &Deployment, operation: Request<'_>) -> Result<Value> {
    let Request {
        path,
        slot,
        namespace,
        operation,
        cursor,
    } = operation;
    let voter = &deployment.slots[slot % 3];
    let body = json!({"path": path.name(), "namespace": namespace, "operation": operation, "cursor": cursor});
    let request = match path {
        Path::Sdk => {
            let mut client = [0; 16];
            getrandom::fill(&mut client)
                .map_err(|error| anyhow::anyhow!("command identity: {error}"))?;
            let retry_until = u64::try_from(cellar::asyncrt::wall_ms())? + 120_000;
            deployment
                .client
                .post(format!("{}/sdk/p0/{operation}", voter.command))
                .header("x-command-id", format!("{}:1", hex::encode(client)))
                .header("x-retry-until-ms", retry_until.to_string())
                .header("x-command-timeout-ms", BUDGET.as_millis().to_string())
        }
        Path::Native | Path::Axum => {
            deployment
                .client
                .post(format!("{}/{}/kv/{operation}", voter.public, path.name()))
        }
    };
    let response = request
        .bearer_auth(&deployment.token)
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&body)?)
        .send()
        .await?;
    let status = response.status();
    let reply: Value = response.json().await?;
    ensure!(
        status.is_success(),
        "{} KV {operation} on slot {slot}: {status} {reply}",
        path.name()
    );
    let result = match path {
        Path::Sdk => &reply["result"],
        Path::Native | Path::Axum => &reply,
    };
    result.get("ok").cloned().context("KV result")
}

async fn exercise(deployment: &Deployment, path: Path, slot: usize) -> Result<()> {
    let request = |operation, step| Request {
        path,
        slot: slot + step,
        namespace: "k0",
        operation,
        cursor: None,
    };
    let begin = cellar::asyncrt::wall_ms() / 1000;
    ensure!(call(deployment, request("put_text", 0)).await? == json!({"applied": true}));
    let end = cellar::asyncrt::wall_ms() / 1000;
    for operation in ["put_bytes", "put_stream"] {
        ensure!(call(deployment, request(operation, 0)).await? == json!({"applied": true}));
    }

    let key = |label| format!("{}/{label}", path.name());
    let metadata = json!({"value": "metadata"});
    let get = call(deployment, request("get_text", 1)).await?;
    ensure!(
        get == json!({"value": "one", "metadata": metadata, "cache_status": null}),
        "KV text and metadata: {get}"
    );
    let bulk = call(deployment, request("get_bulk", 2)).await?;
    ensure!(
        bulk == json!({"keys": [key("bytes"), key("missing")], "bytes": [0,255,1], "text": "one", "metadata": metadata}),
        "KV bulk result: {bulk}"
    );

    // Compute the digest independently of the application's streaming reader.
    let mut expected = Sha256::new();
    for byte in 0..17 {
        expected.update(vec![byte; 65_536]);
    }
    let stream = call(deployment, request("get_stream", 1)).await?;
    ensure!(
        stream == json!({"length": 17 * 65_536, "sha256": hex::encode(expected.finalize())}),
        "KV stream: {stream}"
    );

    let first = call(deployment, request("list", 1)).await?;
    let cursor = first["cursor"]
        .as_str()
        .filter(|cursor| !cursor.is_empty())
        .context("first KV page cursor")?;
    ensure!(
        first
            == json!({"keys": [
        {"name": key("bytes"), "metadata": null, "expiration": null},
        {"name": key("stream"), "metadata": null, "expiration": null}
    ], "complete": false, "cursor": cursor, "cache_status": null}),
        "first KV page: {first}"
    );
    let next = call(
        deployment,
        Request {
            cursor: Some(cursor),
            ..request("list", 2)
        },
    )
    .await?;
    let expires = next["keys"][0]["expiration"]
        .as_i64()
        .context("listed KV expiration")?;
    ensure!(
        (begin + 600..=end + 601).contains(&expires),
        "KV TTL expiration {expires} escaped the actual write window {begin}..={end}"
    );
    ensure!(
        next == json!({"keys": [
        {"name": key("text"), "metadata": metadata, "expiration": expires},
        {"name": key("warm"), "metadata": null, "expiration": null}
    ], "complete": true, "cursor": null, "cache_status": null}),
        "final KV page: {next}"
    );
    if deployment.configuration.occupancy == 2 {
        let isolated = call(
            deployment,
            Request {
                namespace: "k1",
                ..request("absent", 2)
            },
        )
        .await?;
        ensure!(
            isolated == json!({"absent": [key("bytes"), key("text"), key("stream")]}),
            "the secondary namespace read a primary value"
        );
    }

    for operation in ["delete", "delete_many"] {
        ensure!(call(deployment, request(operation, 0)).await? == json!({"applied": true}));
    }
    let deleted = call(deployment, request("absent", 1)).await?;
    ensure!(deleted == json!({"absent": [key("bytes"), key("text"), key("stream")]}));
    Ok(())
}

pub(super) async fn probe(case: &str) -> Result<()> {
    let Some(execution) = evidence::Execution::from_env(case)? else {
        return Ok(());
    };
    ensure!(
        execution
            .cells()
            .iter()
            .all(|cell| cell.context().entry == "kv-binding" && cell.context().scenario == "retry"),
        "the smoke probe requires planned KV retry cells"
    );
    let deployment = Deployment::open(&execution)?;
    let occupancy = deployment.configuration.occupancy;
    ensure!(
        (1..=2).contains(&occupancy),
        "unsupported KV occupancy {occupancy}"
    );
    for index in 0..occupancy {
        enroll(&deployment, index).await?;
    }
    for (index, path) in Path::ALL.into_iter().enumerate() {
        for namespace in ["k0", "k1"].into_iter().take(occupancy as usize) {
            let warm = call(
                &deployment,
                Request {
                    path,
                    slot: index,
                    namespace,
                    operation: "warm",
                    cursor: None,
                },
            )
            .await?;
            ensure!(warm == json!({"applied": true}));
        }
    }
    deployment.groups(occupancy, BUDGET).await?;
    for (index, path) in Path::ALL.into_iter().enumerate() {
        exercise(&deployment, path, index)
            .await
            .with_context(|| format!("{} KV readiness probe", path.name()))?;
    }
    eprintln!("KV public binding probe checked SDK, native and Axum");
    Ok(())
}
