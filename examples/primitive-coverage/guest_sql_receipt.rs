// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Read the original SQL child receipt without submitting another command.
use crate::configuration::{cluster, Namespace, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellar::{
    application::{
        consensus::verification::cell_groups::cell_image_history_digest, decode_rpc_result,
        encode_rpc,
    },
    engine_api::{sql_cell_scope, RpcData},
    sdk::consensus::{
        CellHistory, CellId, CellReceiptRequest, ClientId, CommandFailure, CommandId, Durability,
        QueryOptions, RaftCells,
    },
};
use cellar_native::{clone::StructuredValue, sql::SqlPreparedResult};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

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

pub(super) async fn observe(service: &RaftCells, source: CellId, stage: Stage) -> Result<Value> {
    let source = source_history(service, source).await?;
    let target = target_history(service).await?;
    let target_incarnation = hex::encode(target.incarnation.bytes());
    if matches!(stage, Stage::BeforeWrite) {
        ensure!(source.is_none(), "guest source cell already exists");
        return Ok(json!({"source_absent":true, "target_incarnation":target_incarnation}));
    }

    let source = source.context("guest source history")?;
    let id = child_id(&source)?;
    let target = service.cell(target)?;
    let changed = matches!(stage, Stage::ChangedInput);
    let receipt = target
        .receipt(
            CellReceiptRequest {
                id,
                contract: target.contract("__sqlQuery")?,
                input: insert_request(if changed { 3 } else { 2 })?,
                durability: Durability::Quorum,
            },
            TIMEOUT,
        )
        .await;
    if changed {
        let error = receipt
            .err()
            .context("changed SQL input returned a receipt")?;
        ensure!(
            error.refusal() == Some(&CommandFailure::CommandConflict),
            "receipt lookup did not prove a conflicting SQL input"
        );
        return Ok(json!({"code":"CommandConflict"}));
    }

    let response = receipt?;
    ensure!(
        response.command() == id
            && response.observation().version.history == *target.history()
            && response.durability() == Durability::Quorum,
        "unexpected SQL child identity, history or durability"
    );
    let stored = response.receipt().context("original SQL child receipt")?;
    ensure!(stored.command() == id && stored.minimum_durability() == Durability::Quorum);
    let bytes = stored.result();
    let row = original_row(bytes)?;
    Ok(json!({
        "client": hex::encode(id.client.bytes()),
        "sequence": id.sequence(),
        "source_incarnation": hex::encode(source.incarnation.bytes()),
        "target_incarnation": target_incarnation,
        "minimum": "quorum",
        "result_sha256": hex::encode(Sha256::digest(bytes)),
        "row": row,
    }))
}

pub(super) async fn source_history(
    service: &RaftCells,
    source: CellId,
) -> Result<Option<CellHistory>> {
    Ok(service
        .resolve_cell_history(
            cluster()?,
            Namespace::Probe.id()?,
            source,
            QueryOptions::default(),
        )
        .await?)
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
    let mut identity = Sha256::new();
    identity.update(b"cellar-native-binding-client-1");
    identity.update(cell_image_history_digest(source));
    identity.update(0_u64.to_be_bytes());
    let mut client: [u8; 16] = identity.finalize()[..16].try_into()?;
    client[..4].copy_from_slice(b"RCB1");
    Ok(CommandId::new(ClientId::new(client)?, 1)?)
}

pub(super) fn insert_request(delta: u8) -> Result<Vec<u8>> {
    let args = StructuredValue::from_json(json!([[{
        "sql": INSERT, "params": ["original", delta, delta], "first": false,
    }]]))?;
    let RpcData::Structured(args) = encode_rpc(&args)? else {
        anyhow::bail!("expected structured SQL arguments");
    };
    // Match the native named-binding request framing for these fixed arguments.
    let mut bytes = b"CRPC\x01\x01\x01".to_vec();
    bytes.extend_from_slice(&u32::try_from(DATABASE.len())?.to_le_bytes());
    bytes.extend_from_slice(DATABASE.as_bytes());
    bytes.push(2);
    bytes.extend_from_slice(&u32::try_from(args.len())?.to_le_bytes());
    bytes.extend_from_slice(&args);
    Ok(bytes)
}

fn original_row(bytes: &[u8]) -> Result<Value> {
    let (length, value) = bytes
        .strip_prefix(b"CRPC\x01\x02\x02")
        .and_then(|bytes| bytes.split_at_checked(4))
        .context("expected a structured SQL child result")?;
    ensure!(u32::from_le_bytes(length.try_into()?) as usize == value.len());
    let results: Vec<SqlPreparedResult> = serde_json::from_value(
        decode_rpc_result(&RpcData::Structured(value.to_vec().into()))?.to_json()?,
    )?;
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
