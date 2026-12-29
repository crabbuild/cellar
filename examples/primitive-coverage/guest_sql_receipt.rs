// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Read the original SQL child receipt without submitting another command.
use crate::{
    configuration::{cluster, Namespace},
    guest_binding_receipt::{self, Child},
};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    engine_api::sql_cell_scope,
    sdk::consensus::{CellHistory, CellId, CommandId, Durability, QueryOptions, RaftCells},
};
use cellule_native::{clone::StructuredValue, sql::SqlPreparedResult};
use serde::Deserialize;
use serde_json::{json, Value};

const DATABASE: &str = "guest-db";
const INSERT: &str = concat!(
    "INSERT OR IGNORE INTO guest_operations SELECT ?, ?, COALESCE(SUM(delta), 0) + ? FROM guest_operations ",
    "RETURNING id, delta, result"
);

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Stage {
    BeforeWrite,
    Original,
    ChangedInput,
}

pub(super) async fn observe(
    service: &RaftCells,
    source: CellId,
    stage: Stage,
    minimum: Durability,
) -> Result<Value> {
    let source = guest_binding_receipt::source_history(service, source).await?;
    let target = target_history(service).await?;
    if matches!(stage, Stage::BeforeWrite) {
        ensure!(source.is_none(), "guest source cell already exists");
        let target_incarnation = hex::encode(target.incarnation.bytes());
        return Ok(json!({"source_absent":true, "target_incarnation":target_incarnation}));
    }

    let source = source.context("guest source history")?;
    let child = Child {
        id: child_id(&source)?,
        target,
        contract: "__sqlQuery",
    };
    if matches!(stage, Stage::ChangedInput) {
        return child.conflict(service, insert_request(3)?, minimum).await;
    }
    let result = child.receipt(service, insert_request(2)?, minimum).await?;
    let mut observed = child.identity(&source, minimum, &result);
    observed["row"] = original_row(&result)?;
    Ok(observed)
}

pub(super) async fn target_history(service: &RaftCells) -> Result<CellHistory> {
    let cluster = cluster()?;
    service
        .resolve_cell_history(
            cluster,
            Namespace::Sql.id()?,
            CellId::new(sql_cell_scope(DATABASE))?,
            QueryOptions::default(),
        )
        .await?
        .context("guest database history")
}

pub(super) fn child_id(source: &CellHistory) -> Result<CommandId> {
    // Setup and state reads are stateless. The first write in the fresh
    // source owns its first binding lane and destination sequence.
    guest_binding_receipt::first_lane(source, 1)
}

pub(super) fn insert_request(delta: u8) -> Result<Vec<u8>> {
    let args = StructuredValue::from_json(json!([[{
        "sql": INSERT, "params": ["original", delta, delta], "first": false,
    }]]))?;
    guest_binding_receipt::named_request(DATABASE, &args)
}

fn original_row(bytes: &[u8]) -> Result<Value> {
    let results: Vec<SqlPreparedResult> =
        serde_json::from_value(guest_binding_receipt::named_reply(bytes)?)?;
    let [result] = results.as_slice() else {
        anyhow::bail!("expected one SQL statement result");
    };
    ensure!(
        result.columns == ["id", "delta", "result"]
            && result.rows == [vec![json!("original"), json!(2), json!(2)]],
        "the original child receipt changed its returned row"
    );
    Ok(json!({"id":"original", "delta":2, "result":2}))
}
