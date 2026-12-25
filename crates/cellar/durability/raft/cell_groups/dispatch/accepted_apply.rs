// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Suppress SQL probes that cannot yet observe a known accepted entry.
use super::*;
use tokio::sync::{oneshot, watch};

/// Wait for the group's apply notice. `None` means the group can no longer send
/// it, and ordinary reconciliation decides the outcome.
pub(super) async fn notice(
    mut notice: oneshot::Receiver<CellReconciliationAuthority>,
    progress: &mut watch::Receiver<()>,
) -> Result<Option<CellReconciliationAuthority>, CellDispatchError> {
    loop {
        crate::asyncrt::select! {
            result = &mut notice => return Ok(result.ok()),
            result = progress.changed() => result.map_err(|_| closed())?,
        }
    }
}

pub(super) async fn wait(
    runtime: &CellGroupRuntime,
    accepted: Option<&CellGroupProposal>,
    progress: &mut watch::Receiver<()>,
) -> Result<(), CellDispatchError> {
    let Some(accepted) = accepted else {
        // A lost acceptance has no scheduling hint. Retain normal reconciliation.
        return Ok(());
    };
    let Ok(group) = runtime.log().cell_group(&accepted.group) else {
        return Ok(());
    };
    let member = group.identity().member.get();
    let Ok(mut applied) = runtime.watch_apply(accepted.group).await else {
        return Ok(());
    };
    loop {
        let status = *applied.borrow_and_update();
        if status.term != accepted.position.term
            || status.leader != member
            || status.applied >= accepted.position.index
        {
            return Ok(());
        }
        // Keep observing controller shutdown. Unrelated groups, ticks and
        // archive events no longer enqueue another status RPC. Losing the
        // group subscription falls back to normal receipt reconciliation.
        crate::asyncrt::select! {
            result = progress.changed() => result.map_err(|_| closed())?,
            result = applied.changed() => if result.is_err() { return Ok(()); },
        }
    }
}
