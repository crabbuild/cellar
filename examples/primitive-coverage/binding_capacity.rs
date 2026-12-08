// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Application-owned cut and observations for the opt-in RF3 diagnostic.
use crate::configuration::{
    Namespace, BINDING_CLIENTS, BINDING_IMAGE_BYTES, BINDING_RECEIPTS, FORWARDED_CAPACITY_CLASS,
    PROBE, SCRIPT,
};
use anyhow::{ensure, Context as _, Result};
use cellar::application::consensus::verification::cell_groups::cell_image_history_digest;
use cellar::engine_api::RpcData;
use cellar::sdk::{consensus::*, Cell, Context, HandlerFuture, Invocation, Output, Storage};
use cellar_native::cell_id::Namespace as CellNamespace;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

pub(crate) const SEED: &str = "CapacitySeed";
pub(crate) const HOLD: &str = "CapacityHold";
pub(crate) const RELAY: &str = "CapacityRelay";
pub(crate) const STATE: &str = "CapacityState";
pub(crate) const BINDING: &str = "CAPACITY_TARGET";
const TARGET: &str = "capacity-target";
const VALUE: &str = "capacity-value";

pub(crate) struct Cut {
    pub(crate) forwarded: bool,
    observation: Mutex<Option<Value>>,
}

impl Cut {
    pub(crate) fn new(forwarded: bool) -> Self {
        Self {
            forwarded,
            observation: Mutex::new(None),
        }
    }

    pub(crate) fn observation(&self) -> Result<Option<Value>> {
        Ok(self
            .observation
            .lock()
            .map_err(|_| anyhow::anyhow!("capacity cut poisoned"))?
            .clone())
    }
}

fn valid_challenge(challenge: &str) -> bool {
    challenge.len() == 32
        && challenge
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(crate) fn target(forwarded: bool) -> Result<CellHistory> {
    let (namespace, class) = if forwarded {
        (Namespace::Sql, FORWARDED_CAPACITY_CLASS)
    } else {
        (Namespace::Probe, PROBE)
    };
    let scope = CellNamespace::new(class, format!("cells:v1:{}:{SCRIPT}:{class}", SCRIPT.len()));
    Ok(CellHistory {
        cluster: crate::configuration::cluster()?,
        namespace: namespace.id()?,
        cell: CellId::new(scope.id_from_name(TARGET).scope())?,
        incarnation: IncarnationId::new([133; 16])?,
    })
}

pub(crate) struct TargetCell(pub(crate) Arc<Cut>);

impl Cell for TargetCell {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc {
                method,
                args: RpcData::Json(input),
            } = invocation
            else {
                anyhow::bail!("capacity targets accept JSON cell RPC only");
            };
            ensure!(
                matches!(method.as_str(), SEED | HOLD),
                "unknown capacity target operation"
            );
            invoke(&self.0, &context, &method, &input).await
        })
    }
}

pub(crate) fn receipt(
    cell: &RaftCellHandle,
    durability: Durability,
    challenge: &str,
) -> Result<CellReceiptRequest> {
    ensure!(
        valid_challenge(challenge),
        "invalid original parent challenge"
    );
    // The diagnostic runs the first named invocation from fresh source p0.
    // Match the public request's canonical envelope and the first destination
    // sequence. The exact retained receipt read independently authenticates both.
    let source = crate::ingress::probe("p0")?;
    let mut digest = Sha256::new();
    digest.update(b"cellar-native-binding-client-1");
    digest.update(cell_image_history_digest(&source));
    digest.update(0_u64.to_be_bytes());
    let mut client: [u8; 16] = digest.finalize()[..16].try_into()?;
    client[..4].copy_from_slice(b"RCB1");
    let mut input = b"CRPC\x01\x01\x01".to_vec();
    input.extend_from_slice(&u32::try_from(TARGET.len())?.to_le_bytes());
    input.extend_from_slice(TARGET.as_bytes());
    input.push(1);
    let args = serde_json::to_vec(challenge)?;
    input.extend_from_slice(&u32::try_from(args.len())?.to_le_bytes());
    input.extend_from_slice(&args);
    Ok(CellReceiptRequest {
        id: CommandId::new(ClientId::new(client)?, 1)?,
        contract: cell.contract(HOLD)?,
        input,
        durability,
    })
}

pub(crate) async fn invoke(
    cut: &Cut,
    context: &Context,
    method: &str,
    input: &str,
) -> Result<Output> {
    if method != SEED {
        let challenge = serde_json::from_str::<String>(input)?;
        ensure!(valid_challenge(&challenge) && input == serde_json::to_string(&challenge)?);
    }
    if method == RELAY {
        let result = context
            .namespace(BINDING)?
            .get_by_name(TARGET)
            .rpc(context, HOLD, RpcData::Json(input.into()))
            .await?;
        return Ok(Output::Rpc(result));
    }
    let storage = context.storage()?;
    if method == SEED {
        ensure!(input == "{}", "capacity seed expects empty JSON");
        storage.sql(
            "CREATE TABLE IF NOT EXISTS pressure(id INTEGER PRIMARY KEY, body BLOB NOT NULL)",
            &[],
        )?;
        if storage.get_json(VALUE)?.is_none() {
            storage.put_json(VALUE, &json!(0))?;
        }
        return Ok(Output::Rpc(RpcData::Json(
            storage.get_json(VALUE)?.context("seed state")?.to_string(),
        )));
    }

    let identity = context.identity().context("named dependent target")?;
    ensure!(
        method == HOLD
            && identity.name.as_deref() == Some(TARGET)
            && identity.scope == target(cut.forwarded)?.cell.as_str()
            && storage.get_json(VALUE)? == Some(json!(0))
    );
    storage.put_json(VALUE, &json!(1))?;

    const PAGE_BYTES: u64 = 4096;
    let remaining = BINDING_IMAGE_BYTES
        .checked_sub(storage.sql_database_size()?)
        .context("binding image already exceeds its configured ceiling")?;
    ensure!(remaining != 0 && remaining.is_multiple_of(PAGE_BYTES));
    // The existing leaf absorbs the row header. Each overflow page uses
    // four bytes for its next-page pointer.
    let blob_bytes = (remaining / PAGE_BYTES) * (PAGE_BYTES - 4);
    storage.sql(
        "INSERT INTO pressure VALUES(1,zeroblob(?1))",
        &[json!(blob_bytes)],
    )?;
    ensure!(storage.sql_database_size()? == BINDING_IMAGE_BYTES);
    storage.sync().await?;
    storage.put_json(VALUE, &json!(2))?;
    // These are the actual native callback fields. The driver checks their
    // challenge against the held public request before it kills this process.
    {
        let mut observation = cut
            .observation
            .lock()
            .map_err(|_| anyhow::anyhow!("capacity cut poisoned"))?;
        ensure!(
            observation.is_none(),
            "target entered the held callback twice"
        );
        *observation = Some(json!({
            "request_sha256": hex::encode(Sha256::digest(input)),
            "cell": identity.scope,
            "name": identity.name
        }));
    }
    std::future::pending().await
}

pub(crate) fn state(storage: &Storage) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&json!({
        "value": storage.get_json(VALUE)?,
        "bytes": storage.sql_database_size()?,
        "limits": {"bytes": BINDING_IMAGE_BYTES, "receipts": BINDING_RECEIPTS,
                   "clients": BINDING_CLIENTS},
    }))?)
}
