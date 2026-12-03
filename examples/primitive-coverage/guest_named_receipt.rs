// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Observe the exact buffered and streamed named calls from the guest package.
use crate::{
    configuration::{cluster, Namespace, TIMEOUT},
    guest_binding_receipt,
};
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::consensus::{
    CellHistory, CellId, CellReceiptRequest, CommandFailure, CommandId, Durability, QueryOptions,
    RaftCells,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub(super) struct Cells {
    pub source: CellId,
    pub target: CellId,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Stage {
    BeforeWrite,
    Buffered,
    Stream,
    BufferedChangedInput,
    StreamChangedInput,
}

pub(super) async fn observe(
    service: &RaftCells,
    cells: &Cells,
    stage: Stage,
    minimum: Durability,
) -> Result<Value> {
    let source = guest_binding_receipt::source_history(service, cells.source.clone()).await?;
    let target = target_history(service, cells.target.clone()).await?;
    let target_incarnation = hex::encode(target.incarnation.bytes());
    let (streamed, changed) = match stage {
        Stage::BeforeWrite => {
            ensure!(source.is_none(), "named source already exists");
            return Ok(json!({"source_absent":true,"target_incarnation":target_incarnation}));
        }
        Stage::Buffered => (false, false),
        Stage::Stream => (true, false),
        Stage::BufferedChangedInput => (false, true),
        Stage::StreamChangedInput => (true, true),
    };
    let source = source.context("named source history")?;
    let id = child_id(&source, streamed)?;
    let target = service.cell(target)?;
    let result = target
        .receipt(
            CellReceiptRequest {
                id,
                contract: target.contract("__cellar_fetch")?,
                input: request(streamed, changed)?,
                durability: minimum,
            },
            TIMEOUT,
        )
        .await;
    if changed {
        let error = result.err().context("changed child returned a receipt")?;
        ensure!(
            error.refusal() == Some(&CommandFailure::CommandConflict),
            "changed input must conflict on the same named child identity"
        );
        return Ok(json!({"code":"CommandConflict"}));
    }
    let response = result?;
    ensure!(
        response.command() == id
            && response.observation().version.history == *target.history()
            && response.durability() == minimum,
        "unexpected named child identity, history or durability"
    );
    let stored = response.receipt().context("original named child receipt")?;
    ensure!(stored.command() == id && stored.minimum_durability() == minimum);
    let bytes = stored.result();
    let row = response_body(bytes)?;
    Ok(json!({
        "client":hex::encode(id.client.bytes()),
        "sequence":id.sequence(),
        "source_incarnation":hex::encode(source.incarnation.bytes()),
        "target_incarnation":target_incarnation,
        "result_sha256":hex::encode(Sha256::digest(bytes)),
        "row":row,
    }))
}

pub(super) async fn target_history(service: &RaftCells, target: CellId) -> Result<CellHistory> {
    service
        .resolve_cell_history(
            cluster()?,
            Namespace::Sql.id()?,
            target,
            QueryOptions::default(),
        )
        .await?
        .context("named target must be enrolled before the probe")
}

pub(super) fn child_id(source: &CellHistory, streamed: bool) -> Result<CommandId> {
    // The driver runs one source call at a time against the same pre-enrolled
    // peer. The first settled call releases lane zero for the second sequence.
    guest_binding_receipt::first_lane(source, if streamed { 2 } else { 1 })
}

pub(super) fn request(streamed: bool, changed: bool) -> Result<Vec<u8>> {
    let (url, id, delta) = if streamed {
        ("http://storage-peer/named-child/stream", "stream", 3)
    } else {
        ("http://storage-peer/named-child/buffered", "original", 2)
    };
    let delta = if changed { delta + 1 } else { delta };
    let body = format!(r#"{{"id":"{id}","delta":{delta}}}"#);
    // Fixed values use the framework's named Fetch request framing.
    let mut output = b"CHTP\x01\x01\x01".to_vec();
    append(&mut output, b"one")?;
    append(&mut output, b"POST")?;
    append(&mut output, url.as_bytes())?;
    output.extend_from_slice(&1_u32.to_be_bytes());
    append(&mut output, b"content-type")?;
    append(&mut output, b"application/json")?;
    append(&mut output, body.as_bytes())?;
    Ok(output)
}

fn append(output: &mut Vec<u8>, value: &[u8]) -> Result<()> {
    output.extend_from_slice(&u32::try_from(value.len())?.to_be_bytes());
    output.extend_from_slice(value);
    Ok(())
}

fn response_body(input: &[u8]) -> Result<Value> {
    let mut bytes = input
        .strip_prefix(b"CHTP\x01\x02\x00\xc8")
        .context("committed HTTP 200 response")?;
    let count = length(&mut bytes)?;
    ensure!(
        count <= bytes.len() / 8,
        "invalid named response header count"
    );
    let mut json_body = false;
    for _ in 0..count {
        let name = field(&mut bytes)?;
        let value = field(&mut bytes)?;
        json_body |=
            name.eq_ignore_ascii_case(b"content-type") && value.starts_with(b"application/json");
    }
    let body = field(&mut bytes)?;
    ensure!(
        json_body && bytes.is_empty(),
        "expected one buffered JSON body in the receipt"
    );
    Ok(serde_json::from_slice(body)?)
}

fn length(bytes: &mut &[u8]) -> Result<usize> {
    let (length, rest) = bytes
        .split_at_checked(4)
        .context("HTTP receipt field length")?;
    *bytes = rest;
    Ok(u32::from_be_bytes(length.try_into()?) as usize)
}

fn field<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8]> {
    let length = length(bytes)?;
    let (field, rest) = bytes
        .split_at_checked(length)
        .context("HTTP receipt field")?;
    *bytes = rest;
    Ok(field)
}
