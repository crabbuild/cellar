// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Packaged guest SQL with application-key replay and an exact child receipt read.
use super::{
    evidence, primitive_guest_sql_child as child_reply,
    primitive_guest_storage::{observe_rf3, read_reply},
    primitive_relay::Relay,
};
use anyhow::{ensure, Context as _, Result};
use evidence::{EventEvidence, Outcome, OutcomeKind};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::time::Duration;

pub const CASE: &str = "primitive_guest_sql_binding_probe";
const CHILD_REPLY_CASE: &str = "primitive_guest_sql_child_reply_probe";
const JAVASCRIPT: &str = "javascript-sql-binding";
const PYTHON: &str = "python-sql-binding";
const JAVASCRIPT_QUERY: &str = "@cellar/sdk::Context.sql().query";
const PYTHON_QUERY: &str = "cellar.Context.sql().query";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Run {
    ApplicationReplyProbe,
    ChildReplyProbe,
    Acceptance,
}

pub async fn run() -> Result<()> {
    run_probe(CASE, Run::ApplicationReplyProbe).await
}

pub async fn run_child_reply() -> Result<()> {
    run_probe(CHILD_REPLY_CASE, Run::ChildReplyProbe).await
}

async fn run_probe(case: &str, run: Run) -> Result<()> {
    let Some(execution) = evidence::Execution::from_env(case)? else {
        return Ok(());
    };
    exercise(execution, run).await
}

pub(super) fn targets(execution: &evidence::Execution) -> bool {
    execution
        .cells()
        .iter()
        .any(|cell| matches!(cell.context().entry.as_str(), JAVASCRIPT | PYTHON))
}

pub(super) async fn run_acceptance(execution: evidence::Execution) -> Result<()> {
    exercise(execution, Run::Acceptance).await
}

async fn exercise(mut execution: evidence::Execution, run: Run) -> Result<()> {
    let [cell] = execution.cells() else {
        anyhow::bail!("guest SQL probe requires one exact cell");
    };
    let context = cell.context();
    let config = cell.configuration();
    let symbol = match (context.entry.as_str(), config.feature.as_str()) {
        (JAVASCRIPT, "javascript") => JAVASCRIPT_QUERY,
        (PYTHON, "python") => PYTHON_QUERY,
        _ => anyhow::bail!("unsupported guest SQL runtime"),
    };
    let profile = match run {
        Run::Acceptance => {
            matches!(config.namespace.as_str(), "managed" | "unmanaged")
                && matches!(config.image.as_str(), "materialized" | "extents")
                && matches!(config.minimum.as_str(), "quorum" | "s3")
                && matches!(config.occupancy, 1 | 2)
        }
        _ => {
            config.namespace == "unmanaged"
                && config.image == "materialized"
                && config.minimum == "quorum"
                && config.occupancy == 1
        }
    };
    ensure!(
        context.scenario == "retry"
            && config.backend == "cell-group-raft"
            && config.path == "sdk"
            && config.provider == "none"
            && profile,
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
    let target_incarnation = before["target_incarnation"]
        .as_str()
        .filter(|_| hex_bytes(&before["target_incarnation"], 16))
        .context("the original guest write needs an enrolled SQL target")?;
    ensure!(
        before["source_absent"] == true,
        "the original guest write needs a fresh source"
    );
    let source_neighbor = json!({"count":7,"writes":1});
    let sql_neighbor = json!({"id":"neighbor","delta":9,"result":9});
    if config.occupancy == 2 {
        read_reply(
            client
                .post(format!("{}/cells/two", endpoint(1)))
                .json(&json!({"id":"neighbor","delta":7}))
                .send()
                .await?,
            StatusCode::OK,
            &source_neighbor,
        )
        .await?;
        read_reply(
            client
                .post(format!("{}/sql-retry/neighbor/setup", endpoint(2)))
                .send()
                .await?,
            StatusCode::OK,
            &json!({"ready":true}),
        )
        .await?;
        read_reply(
            client
                .post(format!("{}/sql-retry/neighbor/write", endpoint(2)))
                .json(&json!({"id":"neighbor","delta":9}))
                .send()
                .await?,
            StatusCode::OK,
            &sql_neighbor,
        )
        .await?;
    }
    let (cut, original_groups) = if run != Run::ApplicationReplyProbe {
        let (cut, groups) = child_reply::recover(
            &client,
            &slots,
            token.trim(),
            &first,
            config,
            target_incarnation,
        )
        .await?;
        (Some(cut), Some(groups))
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
        (None, None)
    };
    let observer = cut.as_ref().map_or(1, |cut| cut.observer);
    let verifier = cut.as_ref().map_or(2, |cut| cut.observer);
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
            && original["minimum"] == config.minimum.as_str()
            && hex_bytes(&original["source_incarnation"], 16)
            && original["target_incarnation"] == before["target_incarnation"]
            && hex_bytes(&original["result_sha256"], 32)
            && cut.as_ref().is_none_or(|cut| {
                original["client"].as_str() == Some(cut.proof.client.as_str())
                    && original["sequence"].as_u64() == Some(cut.proof.sequence)
                    && original["result_sha256"].as_str() == Some(cut.proof.result_sha256.as_str())
            })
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
    let expected_state = json!([later, first]);
    let observed_state = read_reply(
        state(cut.as_ref().map_or(0, |cut| cut.observer))
            .send()
            .await?,
        StatusCode::OK,
        &expected_state,
    )
    .await?;
    if config.occupancy == 2 {
        read_reply(
            client
                .get(format!("{}/cells/two", endpoint(verifier)))
                .send()
                .await?,
            StatusCode::OK,
            &source_neighbor,
        )
        .await?;
        read_reply(
            client
                .get(format!("{}/sql-retry/neighbor/state", endpoint(verifier)))
                .send()
                .await?,
            StatusCode::OK,
            &json!([sql_neighbor]),
        )
        .await?;
    }
    let groups = observe_rf3(&client, &slots, token.trim(), config).await?;
    ensure!(
        original_groups
            .as_ref()
            .is_none_or(|original| original == &groups),
        "the RF3 group histories or occupancy changed during guest SQL retry"
    );
    eprintln!(
        "guest SQL checked keyed replay and exact state in {} and {}",
        groups[0].history, groups[1].history
    );
    match run {
        Run::ApplicationReplyProbe => {
            eprintln!("guest SQL binding probe checked lost reply, keyed replay, exact child receipt, and distinct RF3 groups");
        }
        Run::ChildReplyProbe => {
            eprintln!("guest SQL child reply probe recovered the exact committed result");
        }
        Run::Acceptance => {
            let proof = cut.context("missing exact SQL child reply evidence")?.proof;
            let identity = format!("named-child/{}/{}", proof.client, proof.sequence);
            let outcome = |result_sha256, state: &Value| -> Result<Outcome> {
                Ok(Outcome {
                    outcome: OutcomeKind::Committed,
                    result_sha256,
                    state_sha256: evidence::sha256(&serde_json::to_vec(state)?),
                    error_code: None,
                    checkpoints: None,
                })
            };
            let expected = outcome(proof.result_sha256.clone(), &expected_state)?;
            let observed = outcome(
                original["result_sha256"]
                    .as_str()
                    .context("missing SQL receipt result digest")?
                    .to_owned(),
                &observed_state,
            )?;
            let minimum = config.minimum.clone();
            let ledger = &mut execution.cells_mut()[0];
            let voters: Vec<_> = slots.iter().map(|slot| slot.process.as_str()).collect();
            for group in groups {
                ledger.group(&group.history, &voters, u64::from(group.cells))?;
            }
            let child = EventEvidence::GuestSqlChild {
                guest_sql_child: proof,
            };
            ledger.event_with_evidence("commit-reply-lost", &[&identity], Some(child.clone()))?;
            ledger.event_with_evidence("same-id-reconciled", &[&identity], Some(child))?;
            ledger.record(
                symbol,
                &format!("{identity}/{symbol}"),
                expected,
                observed,
                &minimum,
                0,
            )?;
            execution.finish()?;
        }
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
