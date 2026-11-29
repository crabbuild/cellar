// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A unique checkpoint proposal capability, without SQLite or continuation
//! authority. The original SQL owner keeps its writer until this work joins.

use super::*;
use std::sync::Arc;

pub(crate) struct CellCheckpointGrant {
    authority: Arc<CellExecutionAuthority>,
    stamp: Arc<()>,
    receipt: Option<StoredReceipt>,
}

pub(crate) struct CellCheckpointPrepared {
    authority: Arc<CellExecutionAuthority>,
    stamp: Arc<()>,
    pending: PendingCell,
    receipt: Option<StoredReceipt>,
}

impl CellPrivateExecutor {
    pub(super) fn checkpoint_grant(
        &mut self,
        input: &CellPrivatePreparation,
        receipt: Option<StoredReceipt>,
    ) -> Result<CellCheckpointGrant, ExecutionError> {
        match &self.preparing {
            Some(PreparationOwner::Local(stamp))
                if self.pending.is_none() && Arc::ptr_eq(stamp, input.stamp()) => {}
            _ => return Err(ExecutionError::Invalid("checkpoint preparation producer")),
        }
        let stamp = input.stamp().clone();
        self.preparing = Some(PreparationOwner::Checkpoint(stamp.clone()));
        Ok(CellCheckpointGrant {
            authority: self.authority.clone(),
            stamp,
            receipt,
        })
    }

    pub(crate) fn adopt_checkpoint(
        &mut self,
        prepared: CellCheckpointPrepared,
    ) -> Result<(), ExecutionError> {
        if self.pending.is_some()
            || !Arc::ptr_eq(&self.authority, &prepared.authority)
            || !matches!(&self.preparing, Some(PreparationOwner::Checkpoint(stamp))
                if Arc::ptr_eq(stamp, &prepared.stamp))
        {
            return Err(ExecutionError::Invalid("checkpoint return producer"));
        }
        // A submitted checkpoint can already have advanced the selected leaf
        // or lost its term. Adoption retains reconciliation custody only; it
        // grants no execution or acknowledgement authority.
        self.pending = Some(prepared.pending);
        self.preparing = None;
        self.poisoned = false;
        Ok(())
    }
}

impl CellCheckpointGrant {
    pub(crate) fn complete(
        self,
        image: CellPrivatePrepared,
    ) -> Result<CellCheckpointPrepared, ExecutionError> {
        let matches = image.matches_stamp(&self.stamp);
        let image = image.checked(if matches {
            Ok(())
        } else {
            Err(ExecutionError::Invalid("checkpoint preparation producer"))
        })?;
        let mut pending = image.into_pending(&self.authority)?;
        match &self.receipt {
            Some(receipt) => {
                if pending.request.durability != Durability::S3
                    || receipt.rpc_step != pending.rpc_step
                    || receipt.rpc_step.is_none()
                    || !receipt.result().is_empty()
                    || receipt.id != pending.request.id
                    || receipt.operation != pending.request.operation
                    || receipt.contract_digest != pending.request.contract_digest
                    || receipt.request_digest != pending.request.request_digest
                    || receipt.minimum_durability != pending.request.durability
                    || receipt.retry_until_ms != pending.request.retry_until_ms
                {
                    return Err(ExecutionError::Invalid("checkpoint captured receipt"));
                }
            }
            None if pending.request.durability == Durability::S3 => {
                return Err(ExecutionError::Invalid(
                    "checkpoint captured receipt missing",
                ));
            }
            None => (),
        }
        pending.submitted = true;
        Ok(CellCheckpointPrepared {
            authority: self.authority,
            stamp: self.stamp,
            pending,
            receipt: self.receipt,
        })
    }
}

impl CellCheckpointPrepared {
    /// Only exact applied authority can queue verification of captured metadata.
    /// The SQL owner still adopts, rereads and retires this producer itself.
    pub(crate) fn archive_receipt(
        &self,
        committed: &CellExecutionAuthority,
        reconciliation: &CellReconciliationAuthority,
    ) -> Result<Option<CellCommittedReceipt>, ExecutionError> {
        let Some(receipt) = &self.receipt else {
            return Ok(None);
        };
        if !self.pending.submitted
            || committed.route() != self.authority.route()
            || committed.term() != self.authority.term()
            || committed.cell().version != self.pending.result
            || reconciliation.term() != committed.term()
            || reconciliation.cell().version != self.pending.result
        {
            return Err(ExecutionError::Uncertain);
        }
        if !self.authority.accepts_reconciliation(reconciliation)
            || !committed.accepts_reconciliation(reconciliation)
        {
            return Err(ExecutionError::Invalid("cell reconciliation identity"));
        }
        reconciliation.check().map_err(|error| match error {
            RuntimeError::NotReady => ExecutionError::Uncertain,
            error => authority_failure(error),
        })?;
        committed.check().map_err(authority_failure)?;
        Ok(Some(CellCommittedReceipt {
            receipt: receipt.clone(),
            version: committed.cell().version.clone(),
            position: committed.cell().last_mutation,
            witness: committed.cell().witness,
        }))
    }

    pub(crate) fn command(&self) -> &CellPreparedCommand {
        &self.pending.prepared
    }

    pub(crate) fn expected(&self) -> &CellVersion {
        &self.pending.result
    }
}
