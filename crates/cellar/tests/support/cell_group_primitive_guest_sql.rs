// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Packaged guest SQL using a keyed application retry, distinct from child receipt recovery.
use super::{
    evidence,
    primitive_guest_storage::{observe_rf3, read_reply},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use reqwest::{Client, StatusCode};
use serde_json::json;
use std::time::Duration;

pub const CASE: &str = "primitive_guest_sql_binding_probe";

pub async fn run() -> Result<()> {
    let Some(execution) = evidence::Execution::from_env(CASE)? else {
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
    let upstream = endpoint(0)
        .strip_prefix("http://")
        .context("expected a numeric HTTP endpoint")?
        .parse()?;
    let relay = Relay::start(upstream).await?;
    relay.arm();
    let lost = write(&format!("http://{}", relay.address()), "original", 2)
        .send()
        .await;
    let lost = lost
        .err()
        .context("the original SQL response reached the caller")?;
    ensure!(
        !lost.is_timeout(),
        "the caller timed out instead of observing the dropped reply"
    );
    relay.settled(1)?;
    read_reply(state(2).send().await?, StatusCode::OK, &json!([first])).await?;
    read_reply(
        write(endpoint(1), "next", 4).send().await?,
        StatusCode::OK,
        &later,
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
    eprintln!("guest SQL binding probe checked lost reply, keyed replay, and distinct RF3 groups");
    Ok(())
}
