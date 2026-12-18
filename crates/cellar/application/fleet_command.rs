// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Opt-in native commands on a protected Fleet root cell. Forward the
//! entire envelope unchanged. A bucket receipt covers this cell, but
//! recovery of the predecessor session can still require a live witness.

use super::{storage::SqlValue, Context, Storage};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// The least proof that can release the application receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Minimum {
    /// The deployment's configured peer or bucket proof.
    Fleet,
    /// Require a direct per-cell prefix and a current owner as well.
    Bucket,
}

/// The application must use a stable operation identifier and version its
/// payload when changing command semantics. Retry the same input on ambiguity.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub operation_id: String,
    pub payload: String,
    pub minimum: Minimum,
}

/// A completed command, including the strongest minimum retained for
/// its identity. A replay returns the original application result.
#[derive(Debug, Serialize)]
pub struct Receipt {
    pub result: Value,
    pub minimum: Minimum,
    pub replayed: bool,
}

/// A pure synchronous transition from the current JSON document and
/// (operation ID, payload) to (new document, application receipt).
/// No external effects are permitted in the transition.
pub type Transition = fn(Option<Value>, &str, &str) -> Result<(Value, Value)>;

impl Command {
    fn fingerprint(&self, key: &str) -> Result<String> {
        ensure!(
            (1..=128).contains(&self.operation_id.len())
                && self
                    .operation_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                && (1..=128).contains(&key.len())
                && self.payload.len() <= 65536,
            "invalid Fleet command"
        );
        Ok(format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&(key, &self.payload))?)
        ))
    }

    fn commit(
        &self,
        storage: &Storage,
        key: &str,
        digest: &str,
        minimum: Minimum,
        apply: Transition,
    ) -> Result<Receipt> {
        storage.system_sql_schema(
            "CREATE TABLE IF NOT EXISTS __sys_fleet_receipts (
                operation TEXT PRIMARY KEY, digest TEXT NOT NULL,
                bucket INTEGER NOT NULL CHECK(bucket IN (0,1)), result BLOB NOT NULL
            ) WITHOUT ROWID",
        )?;
        storage.transaction_sync(|tx| {
            let id = SqlValue::Text(self.operation_id.clone());
            let rows = tx.system_sql_read(
                "SELECT digest,bucket,result FROM __sys_fleet_receipts WHERE operation=?",
                std::slice::from_ref(&id),
            )?;
            if let Some(row) = rows.first() {
                ensure!(
                    matches!(row.get("digest"), Some(SqlValue::Text(value)) if value == digest),
                    "conflicting command receipt"
                );
                // Fail closed if an inconsistent restore lost the stronger
                // binding. A legitimate upgrade changes only the proof floor.
                match (row.get("bucket"), minimum) {
                    (Some(SqlValue::Integer(0)), Minimum::Bucket) => {
                        tx.system_sql(
                            "UPDATE __sys_fleet_receipts SET bucket=1 WHERE operation=?",
                            std::slice::from_ref(&id),
                        )?;
                    }
                    (Some(SqlValue::Integer(0)), Minimum::Fleet)
                    | (Some(SqlValue::Integer(1)), Minimum::Bucket) => {}
                    _ => anyhow::bail!("inconsistent command minimum"),
                }
                let Some(SqlValue::Blob(bytes)) = row.get("result") else {
                    anyhow::bail!("invalid command receipt")
                };
                return Ok(Receipt {
                    result: serde_json::from_slice(bytes)?,
                    minimum,
                    replayed: true,
                });
            }
            let (document, result) = apply(tx.get_json(key)?, &self.operation_id, &self.payload)?;
            let bytes = serde_json::to_vec(&result)?;
            ensure!(bytes.len() <= 65536, "command receipt too large");
            tx.put_json(key, &document)?;
            tx.system_sql(
                "INSERT INTO __sys_fleet_receipts (operation,digest,bucket,result) VALUES (?,?,?,?)",
                &[
                    id,
                    SqlValue::Text(digest.into()),
                    SqlValue::Integer(i64::from(minimum == Minimum::Bucket)),
                    SqlValue::Blob(bytes),
                ],
            )?;
            Ok(Receipt {
                result,
                minimum,
                replayed: false,
            })
        })
    }
}

impl Context {
    /// Apply one command to a JSON document in this root cell. Only this
    /// method may own the operation ID. A retry reads the original receipt
    /// and may strengthen its proof. The future joins the output gate before
    /// exposing the receipt to the caller, including nested callers.
    pub async fn fleet_command(
        &self,
        key: &str,
        command: Command,
        apply: Transition,
    ) -> Result<Receipt> {
        self.check_turn()?;
        ensure!(
            self.raft_storage.is_none() && self.facet.is_none(),
            "Fleet commands require a native root cell"
        );
        let storage = self.storage()?;
        let scope = storage.scope()?.to_owned();
        let frame = crate::host_gates::current_cell_event(&self.io)
            .ok_or_else(|| anyhow::anyhow!("no running cell event"))?;
        ensure!(
            frame.root.is_none() && frame.storage == scope,
            "unsupported Fleet command scope"
        );
        let sample = crate::storage::sync_sample(&scope)?
            .ok_or_else(|| anyhow::anyhow!("cell is not resident"))?;
        ensure!(!sample.in_transaction, "Fleet command inside a transaction");
        let digest = command.fingerprint(key)?;
        let manager = self
            .io
            .host_services()
            .gates()
            .command_log
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| anyhow::anyhow!("Fleet commands require protected Fleet"))?;
        let key = key.to_owned();
        let epoch = sample.epoch;
        let timeout = manager.replication().command_timeout_ms();
        let deadline = crate::asyncrt::mono_ms().saturating_add(timeout);
        self.block_concurrency_while(move |context| async move {
            let execution = async {
                let id = &command.operation_id;
                manager.verify_command_owner(&scope, epoch).await?;
                let strong = manager
                    .bind_command(&scope, id, &digest, command.minimum == Minimum::Bucket)
                    .await?;
                context.check_turn()?;
                ensure!(
                    crate::asyncrt::mono_ms() < deadline,
                    "command expired before dispatch"
                );
                let minimum = if strong {
                    Minimum::Bucket
                } else {
                    Minimum::Fleet
                };
                let mut receipt = command.commit(&storage, &key, &digest, minimum, apply)?;
                // Join the normal barrier even for a receipt lookup. A peer
                // credit or a coalesced bundle is insufficient for Bucket.
                storage.sync().await?;
                if strong || manager.bind_command(&scope, id, &digest, false).await? {
                    let remaining = deadline.saturating_sub(crate::asyncrt::mono_ms());
                    ensure!(
                        remaining > 0
                            && matches!(
                                manager
                                    .replication()
                                    .sync_wait(
                                        &scope,
                                        epoch,
                                        std::time::Duration::from_millis(remaining)
                                    )
                                    .await,
                                crate::replication::SyncWait::Durable
                            ),
                        "per-cell command coverage unproven"
                    );
                    manager.verify_command_owner(&scope, epoch).await?;
                    receipt.minimum = Minimum::Bucket;
                }
                context.check_turn()?;
                ensure!(
                    crate::asyncrt::mono_ms() < deadline,
                    "command expired before release"
                );
                Ok::<_, anyhow::Error>(receipt)
            };
            crate::asyncrt::timeout_at(deadline, execution)
                .await
                .map_err(|_| anyhow::anyhow!("Fleet command proof timed out"))
        })
        .await?
    }
}
