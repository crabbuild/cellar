// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Recover both guest fetch shapes after the target drops a committed reply.
use super::{
    super::{
        evidence,
        primitive_guest_sql_child::{Probe, RecoveryTarget, ReplyCut},
        primitive_guest_storage::{observe_rf3, read_reply},
    },
    hex_identity, Receipt,
};
use anyhow::{ensure, Context as _, Result};
use evidence::{EventEvidence, GuestNamedChildEvidence, Outcome, OutcomeKind};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::time::Duration;

const JAVASCRIPT: &str = "javascript-named-cell-bindings";
const PYTHON: &str = "python-named-cell-bindings";
const JS_SYMBOLS: [&str; 2] = [
    "@cellar/sdk::Context.cell().fetch",
    "@cellar/sdk::Context.cell().fetchStream",
];
const PY_SYMBOLS: [&str; 2] = [
    "cellar.Context.namespace().get_by_name().fetch",
    "cellar.Context.namespace().get_by_name().fetch_stream",
];
const SOURCE: &str = "/cells/one";
const TARGET: &str = "/peer-cells/one";

struct Round {
    probe: &'static str,
    stage: &'static str,
    path: &'static str,
    id: &'static str,
    delta: i64,
    count: i64,
}

const ROUNDS: [Round; 2] = [
    Round {
        probe: "named-buffered",
        stage: "buffered",
        path: "/named-retry/buffered",
        id: "original",
        delta: 2,
        count: 2,
    },
    Round {
        probe: "named-stream",
        stage: "stream",
        path: "/named-retry/stream",
        id: "stream",
        delta: 3,
        count: 5,
    },
];

struct Recovered {
    round: Round,
    symbol: &'static str,
    cut: ReplyCut,
    receipt: Receipt,
}

pub(crate) async fn run(mut execution: evidence::Execution) -> Result<()> {
    let [cell] = execution.cells() else {
        anyhow::bail!("guest named acceptance requires one exact cell");
    };
    let context = cell.context();
    let config = cell.configuration();
    let symbols = match (context.entry.as_str(), config.feature.as_str()) {
        (JAVASCRIPT, "javascript") => JS_SYMBOLS,
        (PYTHON, "python") => PY_SYMBOLS,
        _ => anyhow::bail!("unsupported guest named runtime"),
    };
    ensure!(
        execution.plan().platform == evidence::Platform::Docker
            && context.scenario == "retry"
            && config.backend == "cell-group-raft"
            && config.path == "sdk"
            && config.provider == "none"
            && matches!(config.namespace.as_str(), "managed" | "unmanaged")
            && matches!(config.image.as_str(), "materialized" | "extents")
            && matches!(config.minimum.as_str(), "quorum" | "s3")
            && matches!(config.occupancy, 1 | 2),
        "unsupported guest named acceptance profile"
    );
    let mut slots = execution.plan().slots.clone();
    slots.sort_by_key(|slot| slot.slot);
    ensure!(
        slots.len() == 3
            && slots
                .iter()
                .enumerate()
                .all(|(index, slot)| slot.slot == index as u64 && slot.role == "voter"),
        "guest named acceptance requires three independent voters"
    );
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()?;
    let secrets =
        std::env::var_os(evidence::SECRETS_ENV).context("missing primitive secrets directory")?;
    let token = std::fs::read_to_string(std::path::Path::new(&secrets).join("token"))?;
    let token = token.trim();
    let public = |slot: usize, path: &str| format!("{}{path}", slots[slot].endpoints.public);
    let receipt = |slot: usize, stage: &str| {
        client
            .get(format!(
                "{}/named-retry/{stage}",
                slots[slot].endpoints.observation
            ))
            .bearer_auth(token)
    };
    let zero = json!({"count":0,"writes":0});
    read_reply(
        client.get(public(2, TARGET)).send().await?,
        StatusCode::OK,
        &zero,
    )
    .await?;
    let initial: Value = receipt(1, "before-write")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let target_incarnation = initial["target_incarnation"]
        .as_str()
        .filter(|value| hex_identity(value))
        .context("named target has no enrolled incarnation")?;
    ensure!(
        initial["source_absent"] == true,
        "named source was not fresh"
    );
    read_reply(
        client.get(public(0, SOURCE)).send().await?,
        StatusCode::OK,
        &zero,
    )
    .await?;

    let additional_cells = [("/cells/two", 7, 1), ("/peer-cells/two", 9, 2)];
    if config.occupancy == 2 {
        for (path, delta, slot) in additional_cells {
            read_reply(
                client
                    .post(public(slot, path))
                    .json(&json!({"id":"neighbor","delta":delta}))
                    .send()
                    .await?,
                StatusCode::OK,
                &json!({"count":delta,"writes":1}),
            )
            .await?;
        }
    }
    let probe = Probe::new(&client, &slots, token, config);
    let owners = probe.separate_owners().await?;
    let original_groups = observe_rf3(&client, &slots, token, config).await?;
    let mut recovered = Vec::with_capacity(ROUNDS.len());
    for (index, (round, symbol)) in ROUNDS.into_iter().zip(symbols).enumerate() {
        let sequence = index as u64 + 1;
        let expected = json!({"count":round.count,"writes":sequence});
        let request = client
            .post(public(owners.0.slot, round.path))
            .json(&json!({"id":round.id,"delta":round.delta}));
        let cut = probe
            .recover(
                &owners,
                Some(round.probe),
                sequence,
                request,
                &expected,
                RecoveryTarget {
                    group: &original_groups[1],
                    cell_incarnation: target_incarnation,
                },
            )
            .await?;
        ensure!(
            probe.owners(true).await? == owners,
            "the source or target leader changed during the {} child cut",
            round.stage
        );
        let original: Receipt = receipt(cut.observer, round.stage)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            original.client.starts_with("52434231")
                && hex_identity(&original.client)
                && hex_identity(&original.source_incarnation)
                && original.target_incarnation == target_incarnation
                && original.client == cut.proof.client
                && original.sequence == cut.proof.sequence
                && original.result_sha256 == cut.proof.result_sha256
                && original.row == expected,
            "independent {} receipt did not match the exact discarded reply: {original:?}",
            round.stage
        );
        read_reply(
            client.get(public(cut.observer, TARGET)).send().await?,
            StatusCode::OK,
            &expected,
        )
        .await?;
        recovered.push(Recovered {
            round,
            symbol,
            cut,
            receipt: original,
        });
    }
    let [first, second] = recovered.as_slice() else {
        anyhow::bail!("guest named retry did not recover both replies");
    };
    ensure!(
        first.cut.observer == second.cut.observer
            && first.receipt.client == second.receipt.client
            && first.receipt.source_incarnation == second.receipt.source_incarnation
            && first.cut.proof.plan_sha256 != second.cut.proof.plan_sha256
            && first.receipt.result_sha256 != second.receipt.result_sha256,
        "the two named calls did not reuse one source lane with distinct replies"
    );

    let observer = first.cut.observer;
    let expected_state = json!({"count":9,"writes":3});
    read_reply(
        client
            .post(public(owners.1.slot, TARGET))
            .json(&json!({"id":"later","delta":4}))
            .send()
            .await?,
        StatusCode::OK,
        &expected_state,
    )
    .await?;
    for Recovered {
        round,
        receipt: original,
        ..
    } in &recovered
    {
        let retained: Receipt = receipt(observer, round.stage)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            retained == *original,
            "a later write changed the {} child receipt",
            round.stage
        );
        read_reply(
            receipt(observer, &format!("{}-changed-input", round.stage))
                .send()
                .await?,
            StatusCode::OK,
            &json!({"code":"CommandConflict"}),
        )
        .await?;
    }
    let observed_state = read_reply(
        client.get(public(observer, TARGET)).send().await?,
        StatusCode::OK,
        &expected_state,
    )
    .await?;
    if config.occupancy == 2 {
        for (path, delta, _) in additional_cells {
            read_reply(
                client.get(public(observer, path)).send().await?,
                StatusCode::OK,
                &json!({"count":delta,"writes":1}),
            )
            .await?;
        }
    }
    ensure!(
        probe.owners(true).await? == owners,
        "the observed group ownership changed before receipt readback completed"
    );
    let groups = observe_rf3(&client, &slots, token, config).await?;
    ensure!(
        groups == original_groups,
        "the observed RF3 histories or occupancy changed across the two named child cuts"
    );
    let voters: Vec<_> = slots.iter().map(|slot| slot.process.as_str()).collect();
    let minimum = config.minimum.clone();
    let ledger = &mut execution.cells_mut()[0];
    for group in groups {
        ledger.group(&group.history, &voters, u64::from(group.cells))?;
    }
    let state_hash = evidence::sha256(&serde_json::to_vec(&expected_state)?);
    let observed_hash = evidence::sha256(&serde_json::to_vec(&observed_state)?);
    for Recovered {
        symbol,
        cut,
        receipt,
        ..
    } in recovered
    {
        let identity = format!("named-child/{}/{}", cut.proof.client, cut.proof.sequence);
        let expected = committed(cut.proof.result_sha256.clone(), state_hash.clone());
        let observed = committed(receipt.result_sha256, observed_hash.clone());
        let witness = EventEvidence::GuestNamedChild {
            guest_named_child: GuestNamedChildEvidence {
                child: cut.proof,
                observer: slots[observer].process.clone(),
                source_term: owners.0.term,
                target_term: owners.1.term,
            },
        };
        ledger.event_with_evidence(
            "commit-reply-lost",
            &[&identity, symbol],
            Some(witness.clone()),
        )?;
        ledger.event_with_evidence("same-id-reconciled", &[&identity, symbol], Some(witness))?;
        ledger.record(symbol, &identity, expected, observed, &minimum, 0)?;
    }
    execution.finish()?;
    Ok(())
}

fn committed(result_sha256: String, state_sha256: String) -> Outcome {
    Outcome {
        outcome: OutcomeKind::Committed,
        result_sha256,
        state_sha256,
        error_code: None,
        checkpoints: None,
    }
}
