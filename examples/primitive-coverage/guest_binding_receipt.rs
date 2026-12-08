// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Exact receipt identities and lookups for the package's sequential named calls.
use crate::configuration::{cluster, Namespace, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellar::{
    application::{
        consensus::verification::cell_groups::cell_image_history_digest, decode_rpc_result,
        encode_rpc,
    },
    engine_api::RpcData,
    sdk::consensus::{
        CellDispatchError, CellHistory, CellId, CellReceiptRequest, CellReceiptResponse, ClientId,
        CommandFailure, CommandId, Durability, QueryOptions, RaftCells,
    },
};
use cellar_native::clone::StructuredValue;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(super) fn first_lane(source: &CellHistory, sequence: u64) -> Result<CommandId> {
    let mut identity = Sha256::new();
    identity.update(b"cellar-native-binding-client-1");
    identity.update(cell_image_history_digest(source));
    identity.update(0_u64.to_be_bytes());
    let mut client: [u8; 16] = identity.finalize()[..16].try_into()?;
    client[..4].copy_from_slice(b"RCB1");
    Ok(CommandId::new(ClientId::new(client)?, sequence)?)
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

/// Frame structured arguments as the native named-binding request to `name`.
pub(super) fn named_request(name: &str, args: &StructuredValue) -> Result<Vec<u8>> {
    let RpcData::Structured(args) = encode_rpc(args)? else {
        anyhow::bail!("expected structured named-binding arguments");
    };
    let mut bytes = b"CRPC\x01\x01\x01".to_vec();
    bytes.extend_from_slice(&u32::try_from(name.len())?.to_le_bytes());
    bytes.extend_from_slice(name.as_bytes());
    bytes.push(2);
    bytes.extend_from_slice(&u32::try_from(args.len())?.to_le_bytes());
    bytes.extend_from_slice(&args);
    Ok(bytes)
}

/// Decode one structured named-binding reply.
pub(super) fn named_reply(bytes: &[u8]) -> Result<Value> {
    let (length, value) = bytes
        .strip_prefix(b"CRPC\x01\x02\x02")
        .and_then(|bytes| bytes.split_at_checked(4))
        .context("expected a structured named-binding reply")?;
    ensure!(u32::from_le_bytes(length.try_into()?) as usize == value.len());
    decode_rpc_result(&RpcData::Structured(value.to_vec().into()))?.to_json()
}

/// One child command the guest submitted through a named binding.
pub(super) struct Child {
    pub id: CommandId,
    pub target: CellHistory,
    pub contract: &'static str,
}

impl Child {
    async fn lookup(
        &self,
        service: &RaftCells,
        input: Vec<u8>,
        minimum: Durability,
    ) -> Result<Result<CellReceiptResponse, Arc<CellDispatchError>>> {
        let target = service.cell(self.target.clone())?;
        Ok(target
            .receipt(
                CellReceiptRequest {
                    id: self.id,
                    contract: target.contract(self.contract)?,
                    input,
                    durability: minimum,
                },
                TIMEOUT,
            )
            .await)
    }

    /// The child's stored reply for exactly `input`, read without submitting
    /// another command.
    pub(super) async fn receipt(
        &self,
        service: &RaftCells,
        input: Vec<u8>,
        minimum: Durability,
    ) -> Result<Vec<u8>> {
        let response = self.lookup(service, input, minimum).await??;
        ensure!(
            response.command() == self.id
                && response.observation().version.history == self.target
                && response.durability() == minimum,
            "unexpected {} child identity, history or durability",
            self.contract
        );
        let stored = response.receipt().context("original child receipt")?;
        ensure!(stored.command() == self.id && stored.minimum_durability() == minimum);
        Ok(stored.result().to_vec())
    }

    /// Changed `input` under the child's identity must conflict.
    pub(super) async fn conflict(
        &self,
        service: &RaftCells,
        input: Vec<u8>,
        minimum: Durability,
    ) -> Result<Value> {
        let error = self
            .lookup(service, input, minimum)
            .await?
            .err()
            .context("changed input returned a receipt")?;
        ensure!(
            error.refusal() == Some(&CommandFailure::CommandConflict),
            "receipt lookup did not prove a conflicting {} input",
            self.contract
        );
        Ok(json!({"code":"CommandConflict"}))
    }

    /// The identity and digest of the child's stored `result`.
    pub(super) fn identity(
        &self,
        source: &CellHistory,
        minimum: Durability,
        result: &[u8],
    ) -> Value {
        json!({
            "client": hex::encode(self.id.client.bytes()),
            "sequence": self.id.sequence(),
            "source_incarnation": hex::encode(source.incarnation.bytes()),
            "target_incarnation": hex::encode(self.target.incarnation.bytes()),
            "minimum": match minimum {
                Durability::Quorum => "quorum",
                Durability::S3 => "s3",
            },
            "result_sha256": hex::encode(Sha256::digest(result)),
        })
    }
}
