// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Guest storage retry on the runner's independent voters.
use super::{evidence, primitive_relay::Relay};
use anyhow::{ensure, Context as _, Result};
use evidence::{
    EventEvidence, GuestArchiveCut, GuestArchiveEvidence, Outcome, OutcomeKind, OutcomeKind::*,
};
use reqwest::{Client, Response, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

pub const CASE: &str = "primitives_storage_sql_kv_atomicity";
const JAVASCRIPT: &str = "javascript-cell-storage";
const PYTHON: &str = "python-cell-storage";
const PRIMARY: &str = "/cells/one";
const PEER: &str = "/peer-cells/one";
const PRIMARY_STORAGE: &str = "/cells/one/storage";
const PEER_STORAGE: &str = "/peer-cells/one/storage";
const IDENTITY: &str = "cells/one/original";
const NEXT: &str = "cells/one/next";
const V8_SYMBOLS: [&str; 4] = [
    "@cellule/sdk::Context.storage.read",
    "@cellule/sdk::Context.storage.apply",
    "@cellule/sdk::Context.storage.sql",
    "@cellule/sdk::Context.storage.sync",
];
const PYTHON_SYMBOLS: [&str; 4] = [
    "cellule.Storage.read_json",
    "cellule.Storage.apply",
    "cellule.Storage.sql",
    "cellule.Storage.sync",
];
const INITIAL: &str = "cellule.Context.initial_storage";
const BATCH: &str = "cellule.Storage.read_json_many";
const GET: &str = "cellule.Storage.get_json";
const PUT: &str = "cellule.Storage.put_json";
const DELETE: &str = "cellule.Storage.delete";

#[path = "cell_group_primitive_guest_storage_leader.rs"]
pub(super) mod leader;
#[path = "cell_group_primitive_python_readback.rs"]
mod readback;

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub(super) struct Group {
    pub(super) history: String,
    voters: Vec<u64>,
    pub(super) cells: u32,
}

#[derive(Deserialize)]
struct Observation {
    slot: usize,
    mode: String,
    image: String,
    minimum: String,
    groups: Vec<Group>,
}

pub(super) async fn read_reply(
    response: Response,
    status: StatusCode,
    expected: &Value,
) -> Result<Value> {
    let url = response.url().clone();
    let actual_status = response.status();
    let body: Value = response.json().await?;
    ensure!(
        actual_status == status && &body == expected,
        "{url}: {actual_status}: {body}"
    );
    Ok(body)
}

/// Observe the probe group, then each `services` group in order, on all three voters.
pub(super) async fn observe_rf3(
    client: &Client,
    slots: &[evidence::Slot],
    token: &str,
    config: &evidence::Configuration,
    services: &[&str],
) -> Result<Vec<Group>> {
    let mut groups = None;
    for (index, slot) in slots.iter().enumerate() {
        let observation: Observation = client
            .get(&slot.endpoints.observation)
            .bearer_auth(token)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            observation.slot == index
                && observation.mode == config.namespace
                && observation.image == config.image
                && observation.minimum == config.minimum
                && observation.groups.len() == services.len() + 1
                && std::iter::once(&"probe")
                    .chain(services)
                    .zip(&observation.groups)
                    .all(|(name, group)| group.history.starts_with(&format!("{name}/")))
                && observation
                    .groups
                    .iter()
                    .all(|group| u64::from(group.cells) == config.occupancy
                        && group.voters == [1, 2, 3]),
            "guest voter {index} reported the wrong RF3 storage deployment"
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
    groups.context("no guest groups observed")
}

async fn archive_cut(
    client: &Client,
    slots: &[evidence::Slot],
    slot: usize,
    token: &str,
    original: bool,
    image: &str,
    occupancy: u64,
) -> Result<GuestArchiveEvidence> {
    let (stage, operation, count, writes) = if original {
        ("original", IDENTITY, 2, 1)
    } else {
        ("later", NEXT, 6, 2)
    };
    let endpoint = &slots[slot].endpoints.observation;
    ensure!(
        endpoint.ends_with("/observe"),
        "invalid guest archive observer"
    );
    let cut: GuestArchiveCut = client
        .post(format!("{endpoint}/archive/{stage}"))
        .bearer_auth(token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        cut.slot == slot
            && cut.stage == stage
            && cut.image == image
            && u64::from(cut.cells) == occupancy
            && cut
                .cell
                .strip_prefix("StorageProbe:")
                .is_some_and(evidence::is_sha256)
            && evidence::is_sha256(&cut.cut_sha256)
            && cut.cut_sha256.bytes().any(|byte| byte != b'0')
            && cut.index > 0
            && cut.term > 0
            && cut.membership_revision > 0
            && cut.membership_revision <= cut.index
            && cut.count == count
            && cut.writes == writes,
        "guest archive did not prove the {stage} write"
    );
    Ok(GuestArchiveEvidence {
        observer: slots[slot].process.clone(),
        operation,
        cut,
    })
}

pub async fn run(execution: Option<evidence::Execution>) -> Result<()> {
    let Some(mut execution) = execution else {
        // The ordinary native test suite has no packaged guest voters.
        ensure!(
            evidence::inventory_symbols(JAVASCRIPT)?
                == V8_SYMBOLS.into_iter().map(str::to_owned).collect()
                && evidence::inventory_symbols(PYTHON)?
                    == PYTHON_SYMBOLS
                        .into_iter()
                        .chain([INITIAL, BATCH, GET, PUT, DELETE])
                        .map(str::to_owned)
                        .collect(),
            "guest storage driver does not cover its inventory"
        );
        return Ok(());
    };
    let [cell] = execution.cells() else {
        anyhow::bail!("guest storage retry needs one exact cell");
    };
    let context = cell.context();
    let config = cell.configuration();
    let ([read_symbol, apply_symbol, sql_symbol, sync_symbol], python) =
        match (context.entry.as_str(), config.feature.as_str()) {
            (JAVASCRIPT, "javascript") => (V8_SYMBOLS, false),
            (PYTHON, "python") => (PYTHON_SYMBOLS, true),
            _ => anyhow::bail!("unsupported guest storage feature"),
        };
    let namespace = config.namespace.clone();
    let supported_profile = matches!(
        (
            namespace.as_str(),
            config.image.as_str(),
            config.minimum.as_str(),
            config.occupancy
        ),
        (
            "managed" | "unmanaged",
            "materialized" | "extents",
            "quorum" | "s3",
            1 | 2
        )
    );
    ensure!(
        context.scenario == "retry"
            && config.backend == "cell-group-raft"
            && supported_profile
            && config.path == "sdk"
            && config.provider == "none",
        "unsupported guest storage retry cell"
    );
    let image = config.image.clone();
    let occupancy = config.occupancy;
    let durability = config.minimum.clone();
    let mut slots = execution.plan().slots.clone();
    slots.sort_by_key(|slot| slot.slot);
    ensure!(
        slots.len() == 3
            && slots
                .iter()
                .enumerate()
                .all(|(i, slot)| slot.slot == i as u64 && slot.role == "voter"),
        "guest storage needs three independent voters"
    );
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()?;
    let token = evidence::read_runner_token()?;
    let token = token.trim();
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
    let additional_cells = (occupancy == 2).then_some([
        ("/cells/two", 7, 1, json!({"count": 7, "writes": 1})),
        ("/peer-cells/two", 9, 2, json!({"count": 9, "writes": 1})),
    ]);
    let expected_put = readback::expected(Some(2), Some(2));
    let expected_delete = readback::expected(Some(6), None);
    if python {
        read_reply(
            read(2, PRIMARY_STORAGE).send().await?,
            StatusCode::OK,
            &readback::expected(None, None),
        )
        .await?;
    }
    read_reply(
        write(url(1, PEER), "original", 5).send().await?,
        StatusCode::OK,
        &other,
    )
    .await?;
    for (path, delta, slot, expected) in additional_cells.iter().flatten() {
        read_reply(
            write(url(*slot, path), "original", *delta).send().await?,
            StatusCode::OK,
            expected,
        )
        .await?;
        read_reply(
            read((slot + 1) % slots.len(), path).send().await?,
            StatusCode::OK,
            expected,
        )
        .await?;
    }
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
    let original_archive = if durability == "s3" {
        Some(archive_cut(&client, &slots, 2, token, true, &image, occupancy).await?)
    } else {
        None
    };
    let committed = read_reply(read(2, PRIMARY).send().await?, StatusCode::OK, &first).await?;
    let put = if python {
        Some(
            read_reply(
                read(2, PRIMARY_STORAGE).send().await?,
                StatusCode::OK,
                &expected_put,
            )
            .await?,
        )
    } else {
        None
    };
    let next = read_reply(
        write(url(0, PRIMARY), "next", 4).send().await?,
        StatusCode::OK,
        &later,
    )
    .await?;
    let later_archive = if durability == "s3" {
        Some(archive_cut(&client, &slots, 1, token, false, &image, occupancy).await?)
    } else {
        None
    };
    let deleted = if python {
        Some(
            read_reply(
                read(2, PRIMARY_STORAGE).send().await?,
                StatusCode::OK,
                &expected_delete,
            )
            .await?,
        )
    } else {
        None
    };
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
    if python {
        read_reply(
            read(1, PRIMARY_STORAGE).send().await?,
            StatusCode::OK,
            &expected_delete,
        )
        .await?;
        read_reply(
            read(0, PEER_STORAGE).send().await?,
            StatusCode::OK,
            &readback::expected(Some(5), Some(5)),
        )
        .await?;
    }
    for (path, _, slot, expected) in additional_cells.iter().flatten() {
        read_reply(
            read((slot + 2) % slots.len(), path).send().await?,
            StatusCode::OK,
            expected,
        )
        .await?;
    }
    let groups = observe_rf3(&client, &slots, token, config, &["sql"]).await?;
    let voters: Vec<_> = slots.iter().map(|slot| slot.process.as_str()).collect();
    if let (Some(original), Some(later)) = (&original_archive, &later_archive) {
        let primary = &groups[0].history;
        ensure!(
            format!("probe/{}/{}", original.cut.group, original.cut.incarnation) == *primary
                && format!("probe/{}/{}", later.cut.group, later.cut.incarnation) == *primary
                && original.cut.cell == later.cut.cell
                && original.cut.index < later.cut.index
                && original.cut.term <= later.cut.term
                && original.cut.membership_revision == later.cut.membership_revision
                && original.cut.cut_sha256 != later.cut.cut_sha256,
            "guest archive did not prove ordered cuts of the same physical cell"
        );
    }
    let ledger = &mut execution.cells_mut()[0];
    ledger.event_with_evidence(
        "commit-reply-lost",
        &[IDENTITY],
        original_archive.map(|guest_archive| EventEvidence::GuestArchive { guest_archive }),
    )?;
    ledger.event_with_evidence(
        "same-id-reconciled",
        &[IDENTITY],
        later_archive.map(|guest_archive| EventEvidence::GuestArchive { guest_archive }),
    )?;
    for group in groups {
        ledger.group(&group.history, &voters, u64::from(group.cells))?;
    }
    for (symbol, kind, expected, observed, expected_state, state) in [
        (
            read_symbol,
            Observed,
            &first["count"],
            &committed["count"],
            &later,
            &current,
        ),
        (apply_symbol, Committed, &first, &replay, &later, &current),
        (
            sql_symbol,
            Observed,
            &first["writes"],
            &committed["writes"],
            &later,
            &current,
        ),
        (sync_symbol, Committed, &first, &replay, &first, &committed),
    ] {
        record(
            ledger,
            IDENTITY,
            symbol,
            kind,
            (expected, expected_state),
            (observed, state),
            &durability,
        )?;
    }
    if let (Some(put), Some(deleted)) = (put, deleted) {
        for (symbol, field) in [(INITIAL, "initial"), (BATCH, "batch"), (GET, "marker")] {
            record(
                ledger,
                IDENTITY,
                symbol,
                Observed,
                (&expected_put[field], &expected_delete[field]),
                (&put[field], &deleted[field]),
                &durability,
            )?;
        }
        record(
            ledger,
            IDENTITY,
            PUT,
            Committed,
            (&first, &expected_put),
            (&replay, &put),
            &durability,
        )?;
        record(
            ledger,
            NEXT,
            DELETE,
            Committed,
            (&later, &expected_delete),
            (&next, &deleted),
            &durability,
        )?;
    }
    if !python && durability == "s3" {
        for symbol in [apply_symbol, sync_symbol] {
            record(
                ledger,
                NEXT,
                symbol,
                Committed,
                (&later, &later),
                (&next, &current),
                &durability,
            )?;
        }
    }
    execution.finish()?;
    Ok(())
}

fn record(
    ledger: &mut evidence::Evidence,
    operation: &str,
    symbol: &str,
    kind: OutcomeKind,
    expected: (&Value, &Value),
    observed: (&Value, &Value),
    durability: &str,
) -> Result<()> {
    let outcome = |(result, state): (&Value, &Value)| -> Result<Outcome> {
        Ok(Outcome::new(
            kind,
            &serde_json::to_vec(result)?,
            &serde_json::to_vec(state)?,
            None,
        ))
    };
    ledger.record(
        symbol,
        &format!("{operation}/{symbol}"),
        outcome(expected)?,
        outcome(observed)?,
        if kind == Committed {
            durability
        } else {
            "none"
        },
        0,
    )
}
