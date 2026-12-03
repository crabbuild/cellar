// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The V8 storage retry slice on the runner's independent voters.
use super::{evidence, primitive_relay::Relay};
use anyhow::{ensure, Context as _, Result};
use reqwest::{Client, Response, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

pub const CASE: &str = "primitives_storage_sql_kv_atomicity";
const ENTRY: &str = "javascript-cell-storage";
const PRIMARY: &str = "/cells/one";
const PEER: &str = "/peer-cells/one";
const IDENTITY: &str = "cells/one/original";
const READ: &str = "@cellar/sdk::Context.storage.read";
const APPLY: &str = "@cellar/sdk::Context.storage.apply";
const SQL: &str = "@cellar/sdk::Context.storage.sql";
const SYNC: &str = "@cellar/sdk::Context.storage.sync";

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Group {
    history: String,
    voters: Vec<u64>,
    cells: u32,
}

#[derive(Deserialize)]
struct Observation {
    slot: usize,
    mode: String,
    image: String,
    minimum: String,
    groups: Vec<Group>,
}

async fn read_reply(response: Response, status: StatusCode, expected: &Value) -> Result<Value> {
    let url = response.url().clone();
    let actual_status = response.status();
    let body: Value = response.json().await?;
    ensure!(
        actual_status == status && &body == expected,
        "{url}: {actual_status}: {body}"
    );
    Ok(body)
}

pub async fn run() -> Result<()> {
    let Some(mut execution) = evidence::Execution::from_env(CASE)? else {
        // The ordinary native test suite has no packaged V8 voter deployment.
        ensure!(
            evidence::inventory_symbols(ENTRY)?
                == [READ, APPLY, SQL, SYNC]
                    .map(str::to_owned)
                    .into_iter()
                    .collect(),
            "V8 storage driver does not cover its inventory"
        );
        return Ok(());
    };
    let [cell] = execution.cells() else {
        anyhow::bail!("V8 storage retry needs one exact cell");
    };
    let context = cell.context();
    let config = cell.configuration();
    ensure!(
        context.entry == ENTRY
            && context.scenario == "retry"
            && config.backend == "cell-group-raft"
            && config.feature == "javascript"
            && config.namespace == "unmanaged"
            && config.image == "materialized"
            && config.minimum == "quorum"
            && config.occupancy == 1
            && config.path == "sdk"
            && config.provider == "none",
        "unsupported V8 guest retry cell"
    );
    let mut slots = execution.plan().slots.clone();
    slots.sort_by_key(|slot| slot.slot);
    ensure!(
        slots.len() == 3
            && slots
                .iter()
                .enumerate()
                .all(|(i, slot)| slot.slot == i as u64 && slot.role == "voter"),
        "V8 storage needs three independent voters"
    );
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()?;
    let url = |slot: usize, path: &str| format!("{}{path}", slots[slot].endpoints.public);
    let write = |address, id, delta| {
        client
            .post(address)
            .json(&json!({"id": id, "delta": delta}))
    };
    let read = |slot, path| client.get(url(slot, path));
    let first = json!({"count": 2, "writes": 1});
    let later = json!({"count": 6, "writes": 2});
    let other = json!({"count": 5, "writes": 1});
    read_reply(
        write(url(1, PEER), "original", 5).send().await?,
        StatusCode::OK,
        &other,
    )
    .await?;
    let upstream = slots[0]
        .endpoints
        .public
        .strip_prefix("http://")
        .context("guest voter public endpoint requires a numeric HTTP socket")?
        .parse()?;
    let relay = Relay::start(upstream).await?;
    relay.arm();
    let lost = write(
        format!("http://{}{PRIMARY}", relay.address()),
        "original",
        2,
    )
    .send()
    .await;
    ensure!(lost.is_err(), "the original response reached the caller");
    relay.settled(1)?;
    let committed = read_reply(read(2, PRIMARY).send().await?, StatusCode::OK, &first).await?;
    execution.event("commit-reply-lost", &[IDENTITY])?;

    read_reply(
        write(url(0, PRIMARY), "next", 4).send().await?,
        StatusCode::OK,
        &later,
    )
    .await?;
    let replay = read_reply(
        write(url(1, PRIMARY), "original", 2).send().await?,
        StatusCode::OK,
        &first,
    )
    .await?;
    read_reply(
        write(url(2, PRIMARY), "original", 3).send().await?,
        StatusCode::CONFLICT,
        &json!({"error": "operation identity conflict"}),
    )
    .await?;
    let current = read_reply(read(2, PRIMARY).send().await?, StatusCode::OK, &later).await?;
    read_reply(read(0, PEER).send().await?, StatusCode::OK, &other).await?;
    execution.event("same-id-reconciled", &[IDENTITY])?;

    let secrets =
        std::env::var_os(evidence::SECRETS_ENV).context("missing primitive secrets directory")?;
    let token = std::fs::read_to_string(std::path::Path::new(&secrets).join("token"))?;
    let mut groups = None;
    for (index, slot) in slots.iter().enumerate() {
        let observation: Observation = client
            .get(&slot.endpoints.observation)
            .bearer_auth(token.trim())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            observation.slot == index
                && observation.mode == "unmanaged"
                && observation.image == "materialized"
                && observation.minimum == "quorum"
                && observation.groups.len() == 2
                && observation.groups[0].history.starts_with("probe/")
                && observation.groups[1].history.starts_with("sql/")
                && observation
                    .groups
                    .iter()
                    .all(|group| group.cells == 1 && group.voters == [1, 2, 3]),
            "the guest voter did not prove the two one-cell RF3 histories"
        );
        if let Some(previous) = &groups {
            ensure!(
                previous == &observation.groups,
                "guest voters reported different group histories"
            );
        } else {
            groups = Some(observation.groups);
        }
    }
    let voters: Vec<_> = slots.iter().map(|slot| slot.process.as_str()).collect();
    let ledger = &mut execution.cells_mut()[0];
    for group in groups.context("no guest groups observed")? {
        ledger.group(&group.history, &voters, u64::from(group.cells))?;
    }
    use evidence::{Outcome, OutcomeKind::*};
    for (symbol, kind, proof, expected, observed, expected_state, state) in [
        (
            READ,
            Observed,
            "none",
            &first["count"],
            &committed["count"],
            &later,
            &current,
        ),
        (
            APPLY, Committed, "quorum", &first, &replay, &later, &current,
        ),
        (
            SQL,
            Observed,
            "none",
            &first["writes"],
            &committed["writes"],
            &later,
            &current,
        ),
        (
            SYNC, Committed, "quorum", &first, &replay, &first, &committed,
        ),
    ] {
        let outcome = |result, state| -> Result<Outcome> {
            Ok(Outcome::new(
                kind,
                &serde_json::to_vec(result)?,
                &serde_json::to_vec(state)?,
                None,
            ))
        };
        ledger.record(
            symbol,
            &format!("{IDENTITY}/{symbol}"),
            outcome(expected, expected_state)?,
            outcome(observed, state)?,
            proof,
            0,
        )?;
    }
    execution.finish()?;
    Ok(())
}
