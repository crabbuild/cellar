// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A transfer receipt binds the complete immutable payload, even after its row is gone.

use super::{sql::*, wire};
use crate::application::storage::SqlRow;
use crate::engine_api::RpcData;
use anyhow::{ensure, Result};
use cellar_native::clone::{StructuredValue, Value};
use serde_json::json;
use sha2::{Digest, Sha256};

pub(super) const ACCEPT: &str = "__queueDlqAcceptBatch";

pub(super) fn encode_batch(rows: &[&SqlRow], source: &str) -> Result<RpcData> {
    let transfers = rows
        .iter()
        .map(|row| {
            let dead_letter_source =
                (text(row, "transfer_kind")? == "dead-letter").then_some(source);
            Ok(json!({
                "transferId": text(row, "dlq_transfer_id")?,
                "deadLetterSource": dead_letter_source,
                "entry": {
                    "id": text(row, "id")?,
                    "body": null,
                    "contentType": text(row, "content_type")?,
                    "size": number(row, "size")?,
                },
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut graph = StructuredValue::from_json(json!([{ "transfers": transfers }]))?;
    let body = wire::array(&graph, &graph.root)?[0].clone();
    let objects = wire::array(&graph, wire::field(&graph, &body, "transfers"))?;
    for (object, row) in objects.iter().zip(rows) {
        let entry = wire::field(&graph, object, "entry").clone();
        wire::set_buffer(&mut graph, &entry, "body", blob(row, "body")?)?;
    }
    crate::application::encode_rpc(&graph)
}

/// Pick a ready prefix that fits the actual structured wire. A body is stored
/// uncompressed in this wire, so its size can bound the first encoding attempt.
/// The fitted prefix is claimed only after this check.
pub(super) fn fit_batch(
    rows: &[&SqlRow],
    source: &str,
    limit: usize,
) -> Result<Option<(usize, RpcData)>> {
    let mut count = 0;
    let mut remaining = limit;
    for row in rows {
        let size = usize::try_from(number(row, "size")?)?;
        let Some(available) = remaining.checked_sub(size) else {
            break;
        };
        remaining = available;
        count += 1;
    }
    while count != 0 {
        let args = encode_batch(&rows[..count], source)?;
        if args.payload_bytes() <= limit {
            return Ok(Some((count, args)));
        }
        count /= 2;
    }
    Ok(None)
}

/// Expected request refusals are distinct from storage and durability failures.
#[derive(Debug)]
pub(super) enum Refusal {
    Invalid(String),
    Conflict,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::Conflict => f.write_str(
                "QUEUE_ERROR: a DLQ transfer collided with another message payload or identity",
            ),
        }
    }
}

impl std::error::Error for Refusal {}

impl Refusal {
    pub fn invalid(error: anyhow::Error) -> Self {
        Self::Invalid(error.to_string())
    }
}

pub(super) struct Transfer {
    pub id: String,
    pub message: String,
    pub source: Option<String>,
    pub content_type: String,
    pub body: Vec<u8>,
    pub fingerprint: [u8; 32],
}

impl Transfer {
    pub fn decode(graph: &StructuredValue, value: &Value, maximum: usize) -> Result<Self> {
        let field = |name| wire::field(graph, value, name);
        let id = wire::string(field("transferId")).map_err(Refusal::invalid)?;
        ensure!(
            matches!(field("deadLetterSource"), Value::Null | Value::String(_)),
            Refusal::Invalid(
                "QUEUE_ERROR: a Queue transfer has an invalid dead-letter source".into()
            )
        );
        let source = wire::optional_string(field("deadLetterSource")).map_err(Refusal::invalid)?;
        let entry = field("entry");
        let field = |name| wire::field(graph, entry, name);
        let message = wire::string(field("id")).map_err(Refusal::invalid)?;
        let content_type = wire::string(field("contentType")).map_err(Refusal::invalid)?;
        let body = wire::bytes(graph, field("body")).map_err(Refusal::invalid)?;
        ensure!(
            body.len() <= maximum,
            "QUEUE_ERROR: transferred message body exceeds the host limit"
        );
        ensure!(
            matches!(field("size"), Value::Number(size) if *size == body.len() as f64),
            Refusal::Invalid(
                "QUEUE_ERROR: transferred message size does not match its body".into()
            )
        );
        let mut hash = Sha256::new();
        hash.update(b"cellar-queue-transfer-payload-1\0");
        Self::field(&mut hash, id.as_bytes());
        Self::field(&mut hash, message.as_bytes());
        hash.update([u8::from(source.is_some())]);
        if let Some(source) = &source {
            Self::field(&mut hash, source.as_bytes());
        }
        Self::field(&mut hash, content_type.as_bytes());
        // Hash decoded bytes: ArrayBuffer and array wire representations must
        // identify the same transfer. No second full-sized encoding is needed.
        Self::field(&mut hash, &body);
        Ok(Self {
            id,
            message,
            source,
            content_type,
            body,
            fingerprint: hash.finalize().into(),
        })
    }

    fn field(hash: &mut Sha256, bytes: &[u8]) {
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(size: f64) -> StructuredValue {
        StructuredValue::from_json(serde_json::json!({
            "transferId":"transfer", "deadLetterSource":null,
            "entry":{"id":"message","body":[1,2],"contentType":"bytes","size":size}
        }))
        .unwrap()
    }

    #[test]
    fn host_capacity_is_not_a_durable_payload_refusal() {
        let graph = input(2.0);
        let error = Transfer::decode(&graph, &graph.root, 1)
            .err()
            .expect("host ceiling");
        assert!(
            !error.is::<Refusal>(),
            "a local capacity failure became a permanent reply"
        );
    }

    fn pending(id: &str, size: usize) -> SqlRow {
        use crate::application::storage::SqlValue;
        SqlRow::from([
            ("id".into(), format!("message-{id}").into()),
            ("body".into(), SqlValue::Blob(vec![7; size])),
            ("content_type".into(), "bytes".into()),
            ("size".into(), (size as i64).into()),
            ("dlq_transfer_id".into(), id.to_owned().into()),
            ("transfer_kind".into(), "dead-letter".into()),
        ])
    }

    #[test]
    fn transfer_batches_fit_named_route_without_changing_identities() -> Result<()> {
        use crate::application::consensus::native_rpc;
        let rows = [
            pending("first", 7000),
            pending("second", 7000),
            pending("third", 7000),
        ];
        let rows = rows.iter().collect::<Vec<_>>();
        let destination = Some("destination");
        let max_bytes = 16 * 1024;
        let limit = native_rpc::request_argument_limit(destination, max_bytes)?;
        assert!(native_rpc::encode_request(
            destination,
            &encode_batch(&rows, "source")?,
            max_bytes
        )
        .is_err());

        let mut remaining = rows.as_slice();
        let mut observed = Vec::new();
        let mut batches = 0;
        while !remaining.is_empty() {
            let (count, args) = fit_batch(remaining, "source", limit)?.expect("fitting transfer");
            let encoded = native_rpc::encode_request(destination, &args, max_bytes)?;
            let request = native_rpc::decode_request(&encoded)?;
            let request = crate::application::decode_rpc(&request.args)?;
            let first = &wire::array(&request, &request.root)?[0];
            for value in wire::array(&request, wire::field(&request, first, "transfers"))? {
                let transferred = Transfer::decode(&request, &value, max_bytes)?;
                assert_eq!(transferred.message, format!("message-{}", transferred.id));
                assert_eq!(transferred.source.as_deref(), Some("source"));
                assert_eq!(transferred.body, vec![7; 7000]);
                observed.push(transferred.id);
            }
            remaining = &remaining[count..];
            batches += 1;
        }
        assert_eq!(batches, 2);
        assert_eq!(observed, ["first", "second", "third"]);

        let oversized = pending("oversized", 16 * 1024);
        assert!(fit_batch(&[&oversized, rows[0]], "source", limit)?.is_none());
        assert!(fit_batch(&[rows[0]], "source", limit)?.is_some());
        Ok(())
    }

    #[test]
    fn malformed_payload_is_a_durable_refusal() {
        let graph = input(2.5);
        let error = Transfer::decode(&graph, &graph.root, 2)
            .err()
            .expect("fractional size");
        assert!(matches!(
            error.downcast_ref::<Refusal>(),
            Some(Refusal::Invalid(_))
        ));
    }
}
