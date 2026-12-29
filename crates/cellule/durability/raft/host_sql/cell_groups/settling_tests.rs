// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

/// What a call learns from the settlement that its group requested, or could
/// not request.
async fn settled(reply: Option<SqlReply>) -> Result<Option<CellSqlReconciliation>, ExecutionError> {
    let (sender, receiver) = oneshot::channel();
    match reply {
        Some(reply) => assert!(sender.send(reply).is_ok()),
        None => drop(sender),
    }
    CellSqlSettling(receiver).wait().await
}

#[tokio::test]
async fn a_call_asks_again_unless_its_settlement_is_final() {
    for unresolved in [
        None,
        Some(Ok(CellSqlOutcome::ReconciliationPending)),
        Some(Ok(CellSqlOutcome::ReconciliationRetained)),
        Some(Err(ExecutionError::Uncertain)),
        Some(Err(ExecutionError::Busy)),
        Some(Err(ExecutionError::Refused(CommandFailure::Overloaded))),
    ] {
        assert!(matches!(settled(unresolved).await, Ok(None)));
    }
    let resolved = CellSqlOutcome::Reconciled(CellSqlReconciliation::NotCommitted);
    assert!(matches!(
        settled(Some(Ok(resolved))).await,
        Ok(Some(CellSqlReconciliation::NotCommitted))
    ));
    // A private writer that could not be cleaned up must reach the controller,
    // which then stops using the group.
    let failed = ExecutionError::Storage(anyhow::anyhow!("writer cleanup"));
    assert!(matches!(
        settled(Some(Err(failed))).await,
        Err(ExecutionError::Storage(_))
    ));
}
