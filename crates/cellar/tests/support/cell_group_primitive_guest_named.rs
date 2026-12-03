// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Packaged named-cell fetch of buffered and finite streamed results.
use super::{
    evidence,
    primitive_guest_storage::{observe_rf3, read_reply},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};

#[path = "cell_group_primitive_guest_named_acceptance.rs"]
mod acceptance;

pub(super) use acceptance::run as run_acceptance;

const CASE: &str = "primitive_guest_named_retry_probe";

#[derive(Debug, Deserialize, PartialEq)]
struct Receipt {
    client: String,
    sequence: u64,
    source_incarnation: String,
    target_incarnation: String,
    result_sha256: String,
    row: Value,
}

pub async fn run() -> Result<()> {
    let Some(execution) = evidence::Execution::from_env(CASE)? else {
        return Ok(());
    };
    let [cell] = execution.cells() else {
        anyhow::bail!("guest named retry requires one exact cell");
    };
    let context = cell.context();
    let config = cell.configuration();
    ensure!(
        matches!(
            (context.entry.as_str(), config.feature.as_str()),
            ("javascript-named-cell-bindings", "javascript")
                | ("python-named-cell-bindings", "python")
        ) && context.scenario == "retry"
            && config.backend == "cell-group-raft"
            && config.path == "sdk"
            && config.provider == "none"
            && matches!(config.namespace.as_str(), "managed" | "unmanaged")
            && matches!(config.image.as_str(), "materialized" | "extents")
            && matches!(config.minimum.as_str(), "quorum" | "s3")
            && matches!(config.occupancy, 1 | 2),
        "unsupported guest named retry profile"
    );
    let mut slots = execution.plan().slots.clone();
    slots.sort_by_key(|slot| slot.slot);
    ensure!(
        slots.len() == 3
            && slots
                .iter()
                .enumerate()
                .all(|(index, slot)| slot.slot == index as u64 && slot.role == "voter"),
        "guest named retry requires three independent voters"
    );
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()?;
    let secrets =
        std::env::var_os(evidence::SECRETS_ENV).context("missing primitive secrets directory")?;
    let token = std::fs::read_to_string(Path::new(&secrets).join("token"))?;
    let token = token.trim();
    let public = |slot: usize| &slots[slot].endpoints.public;
    let get = |slot, path: &str| client.get(format!("{}{path}", public(slot)));
    let write = |base: &str, path: &str, id: &str, delta: i32| {
        client
            .post(format!("{base}{path}"))
            .json(&json!({"id":id,"delta":delta}))
    };
    let receipt = |slot: usize, stage: &str| {
        client
            .get(format!(
                "{}/named-retry/{stage}",
                slots[slot].endpoints.observation
            ))
            .bearer_auth(token)
    };

    let peer = "/peer-cells/one";
    let extra_cells = ["/cells/two", "/peer-cells/two"];
    let read_zero = json!({"count":0,"writes":0});
    if config.occupancy == 2 {
        for path in extra_cells {
            read_reply(get(0, path).send().await?, StatusCode::OK, &read_zero).await?;
        }
    }
    read_reply(get(2, peer).send().await?, StatusCode::OK, &read_zero).await?;
    let initial: Value = receipt(1, "before-write")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        initial["source_absent"] == true,
        "named source must start fresh"
    );

    let upstream = public(0)
        .strip_prefix("http://")
        .context("expected a numeric public endpoint")?
        .parse()?;
    let relay = Relay::start(upstream).await?;
    let relay_url = format!("http://{}", relay.address());
    let rounds = [
        (
            "buffered",
            "/named-retry/buffered",
            "original",
            2,
            json!({"count":2,"writes":1}),
        ),
        (
            "stream",
            "/named-retry/stream",
            "stream",
            3,
            json!({"count":5,"writes":2}),
        ),
    ];
    let mut receipts = Vec::new();
    for (index, (stage, path, id, delta, expected)) in rounds.iter().enumerate() {
        relay.arm();
        let lost = write(&relay_url, path, id, *delta)
            .send()
            .await
            .err()
            .context("original public reply reached the caller")?;
        ensure!(
            !lost.is_timeout(),
            "the public named call timed out instead of observing a lost reply"
        );
        relay.settled(index + 1)?;
        let observed: Receipt = receipt(1, stage)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            observed.sequence == index as u64 + 1
                && observed.client.starts_with("52434231")
                && hex_identity(&observed.client)
                && hex_identity(&observed.source_incarnation)
                && hex_identity(&observed.target_incarnation)
                && initial["target_incarnation"].as_str()
                    == Some(observed.target_incarnation.as_str())
                && evidence::is_sha256(&observed.result_sha256)
                && &observed.row == expected,
            "unexpected original named child receipt: {observed:?}"
        );
        read_reply(get(2, peer).send().await?, StatusCode::OK, expected).await?;
        receipts.push(observed);
    }
    ensure!(
        receipts[0].client == receipts[1].client
            && receipts[0].source_incarnation == receipts[1].source_incarnation,
        "the second invocation did not reuse the original source lane"
    );

    let later = json!({"count":9,"writes":3});
    read_reply(
        write(public(1), peer, "later", 4).send().await?,
        StatusCode::OK,
        &later,
    )
    .await?;
    for ((stage, path, id, delta, expected), original) in rounds.iter().zip(receipts) {
        read_reply(
            write(public(2), path, id, *delta).send().await?,
            StatusCode::OK,
            expected,
        )
        .await?;
        read_reply(
            write(public(1), path, id, delta + 1).send().await?,
            StatusCode::CONFLICT,
            &json!({"error":"operation identity conflict"}),
        )
        .await?;
        let retained: Receipt = receipt(2, stage)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            retained == original,
            "later writes changed the original {stage} receipt"
        );
        let changed = format!("{stage}-changed-input");
        read_reply(
            receipt(2, changed.as_str()).send().await?,
            StatusCode::OK,
            &json!({"code":"CommandConflict"}),
        )
        .await?;
    }
    read_reply(get(0, peer).send().await?, StatusCode::OK, &later).await?;
    if config.occupancy == 2 {
        for path in extra_cells {
            read_reply(get(2, path).send().await?, StatusCode::OK, &read_zero).await?;
        }
    }
    let groups = observe_rf3(&client, &slots, token, config).await?;
    eprintln!(
        "guest named child groups {} and {}",
        groups[0].history, groups[1].history
    );
    eprintln!("guest named retry probe checked exact buffered and streamed child receipts");
    Ok(())
}

fn hex_identity(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
