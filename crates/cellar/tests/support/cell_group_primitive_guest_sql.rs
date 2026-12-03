// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Packaged guest SQL with application-key replay and an exact child receipt read.
use super::{
    evidence, primitive_guest_sql_child as child_reply,
    primitive_guest_storage::{observe_rf3, read_reply},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::time::Duration;

pub const CASE: &str = "primitive_guest_sql_binding_probe";
const CHILD_REPLY_CASE: &str = "primitive_guest_sql_child_reply_probe";

pub async fn run() -> Result<()> {
    exercise(CASE, false).await
}

pub async fn run_child_reply() -> Result<()> {
    exercise(CHILD_REPLY_CASE, true).await
}

async fn exercise(case: &str, lose_child_reply: bool) -> Result<()> {
    let Some(execution) = evidence::Execution::from_env(case)? else {
        return Ok(());
    };
    let [cell] = execution.cells() else {
        anyhow::bail!("guest SQL probe requires one exact cell");
    };
    let context = cell.context();
    let config = cell.configuration();
    ensure!(
        matches!(
            (context.entry.as_str(), config.feature.as_str()),
            ("javascript-sql-binding", "javascript") | ("python-sql-binding", "python")
        ) && context.scenario == "retry"
            && config.backend == "cell-group-raft"
            && config.path == "sdk"
            && config.provider == "none"
            && config.namespace == "unmanaged"
            && config.image == "materialized"
            && config.minimum == "quorum"
            && config.occupancy == 1,
        "unsupported guest SQL probe profile"
    );
    let mut slots = execution.plan().slots.clone();
    slots.sort_by_key(|slot| slot.slot);
    ensure!(
        slots.len() == 3
            && slots
                .iter()
                .enumerate()
                .all(|(index, slot)| { slot.slot == index as u64 && slot.role == "voter" }),
        "guest SQL needs three independent voters"
    );
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()?;
    let secrets =
        std::env::var_os(evidence::SECRETS_ENV).context("missing primitive secrets directory")?;
    let token = std::fs::read_to_string(std::path::Path::new(&secrets).join("token"))?;
    let endpoint = |slot: usize| slots[slot].endpoints.public.as_str();
    let write = |base: &str, id: &str, delta: i32| {
        client
            .post(format!("{base}/sql-retry/write"))
            .json(&json!({"id": id, "delta": delta}))
    };
    let state = |slot| client.get(format!("{}/sql-retry/state", endpoint(slot)));
    let receipt = |slot: usize, stage| {
        client
            .get(format!(
                "{}/sql-retry/{stage}",
                slots[slot].endpoints.observation
            ))
            .bearer_auth(token.trim())
    };
    let first = json!({"id":"original", "delta":2, "result":2});
    let later = json!({"id":"next", "delta":4, "result":6});
    read_reply(
        client
            .post(format!("{}/sql-retry/setup", endpoint(0)))
            .send()
            .await?,
        StatusCode::OK,
        &json!({"ready": true}),
    )
    .await?;
    read_reply(state(2).send().await?, StatusCode::OK, &json!([])).await?;
    let before: Value = receipt(1, "before-write")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        before["source_absent"] == true && hex_bytes(&before["target_incarnation"], 16),
        "the original guest write needs a fresh source and an enrolled SQL target"
    );
    let (observer, verifier, dropped_hash) = if lose_child_reply {
        let cut = child_reply::recover(&client, &slots, token.trim(), &first).await?;
        (cut.observer, cut.observer, Some(cut.result_sha256))
    } else {
        let upstream = endpoint(0)
            .strip_prefix("http://")
            .context("expected a numeric HTTP endpoint")?
            .parse()?;
        let relay = Relay::start(upstream).await?;
        relay.arm();
        let lost = write(&format!("http://{}", relay.address()), "original", 2)
            .send()
            .await
            .err()
            .context("the original SQL response reached the caller")?;
        ensure!(
            !lost.is_timeout(),
            "the caller timed out instead of observing the dropped reply"
        );
        relay.settled(1)?;
        (1, 2, None)
    };
    let original: Value = receipt(observer, "original")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        hex_bytes(&original["client"], 16)
            && original["client"]
                .as_str()
                .is_some_and(|client| client.starts_with("52434231"))
            && original["sequence"] == 1
            && original["minimum"] == "quorum"
            && hex_bytes(&original["source_incarnation"], 16)
            && original["target_incarnation"] == before["target_incarnation"]
            && hex_bytes(&original["result_sha256"], 32)
            && dropped_hash
                .as_deref()
                .is_none_or(|hash| original["result_sha256"].as_str() == Some(hash))
            && original["row"] == first,
        "the original named guest write lacks its exact SQL child result"
    );
    read_reply(
        state(verifier).send().await?,
        StatusCode::OK,
        &json!([first]),
    )
    .await?;
    read_reply(
        write(endpoint(1), "next", 4).send().await?,
        StatusCode::OK,
        &later,
    )
    .await?;
    read_reply(
        receipt(verifier, "original").send().await?,
        StatusCode::OK,
        &original,
    )
    .await?;
    read_reply(
        receipt(observer, "changed-input").send().await?,
        StatusCode::OK,
        &json!({"code":"CommandConflict"}),
    )
    .await?;
    read_reply(
        write(endpoint(2), "original", 2).send().await?,
        StatusCode::OK,
        &first,
    )
    .await?;
    read_reply(
        write(endpoint(1), "original", 3).send().await?,
        StatusCode::CONFLICT,
        &json!({"error":"operation identity conflict"}),
    )
    .await?;
    read_reply(
        state(0).send().await?,
        StatusCode::OK,
        &json!([later, first]),
    )
    .await?;
    let groups = observe_rf3(&client, &slots, token.trim(), config).await?;
    eprintln!(
        "guest SQL checked keyed replay and exact state in {} and {}",
        groups[0].history, groups[1].history
    );
    if lose_child_reply {
        eprintln!("guest SQL child reply probe recovered the exact committed result");
    } else {
        eprintln!("guest SQL binding probe checked lost reply, keyed replay, exact child receipt, and distinct RF3 groups");
    }
    Ok(())
}

fn hex_bytes(value: &Value, bytes: usize) -> bool {
    value.as_str().is_some_and(|encoded| {
        encoded.len() == bytes * 2
            && encoded
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}
