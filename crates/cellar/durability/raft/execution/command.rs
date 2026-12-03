// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Receipt admission and one atomic business/receipt transaction for both owners.

use super::*;

#[cfg(test)]
#[path = "command_tests.rs"]
mod tests;

pub(super) enum Admission {
    Duplicate,
    New(Option<crate::raft::receipt_maintenance::Plan>),
}

pub(super) fn prepare(
    connection: &rusqlite::Connection,
    limits: ExecutionLimits,
    cursor: &mut Option<ClientId>,
    attempt: &CommandAttempt,
    allow_new: bool,
    invocation_owner: Option<ClientId>,
) -> Result<Admission, ExecutionError> {
    if attempt.request.operation.is_empty() || attempt.request.operation.len() > 128 {
        return Err(ExecutionError::Invalid("command operation"));
    }
    if receipts::preflight_identity(connection, &attempt.request, &limits, invocation_owner)?
        .is_some()
    {
        return Ok(Admission::Duplicate);
    }
    // An owner transition exchanges a reservation for its receipt. The final
    // check sees both changes in the same transaction, including stale work.
    let operation = attempt.request.operation.as_str();
    let reserved = invocation_owner == Some(attempt.request.id.client)
        && (operation == receipts::SETTLE_INVOCATION
            || crate::storage::raft_binding_recovery::uses_reserved_receipt(operation));
    prepare_new(connection, limits, cursor, attempt, allow_new, reserved)
}

pub(super) fn prepare_reserved_binding(
    connection: &rusqlite::Connection,
    limits: ExecutionLimits,
    cursor: &mut Option<ClientId>,
    attempt: &CommandAttempt,
    allow_new: bool,
    source_claim: [u8; 32],
) -> Result<Admission, ExecutionError> {
    if receipts::preflight_binding_rpc(connection, &attempt.request, source_claim, &limits)? {
        return Ok(Admission::Duplicate);
    }
    prepare_new(connection, limits, cursor, attempt, allow_new, true)
}

fn prepare_new(
    connection: &rusqlite::Connection,
    limits: ExecutionLimits,
    cursor: &mut Option<ClientId>,
    attempt: &CommandAttempt,
    allow_new: bool,
    reserved: bool,
) -> Result<Admission, ExecutionError> {
    let count = receipts::occupied_slots(connection)?;
    let ceiling = limits.max_retained_receipts;
    let maintenance = match limits.receipt_maintenance {
        Some(limits) if count >= ceiling - ceiling / 4 => {
            let plan = crate::raft::receipt_maintenance::plan(
                connection,
                attempt.inputs.now_unix_millis,
                limits,
                *cursor,
            )?;
            *cursor = plan.next_cursor;
            Some(plan)
        }
        _ => None,
    };
    let removed = maintenance
        .as_ref()
        .map_or(0, |plan| plan.reclaimed_slots());
    if count
        .checked_sub(removed)
        .and_then(|count| count.checked_add(usize::from(!reserved)))
        .is_none_or(|count| count > ceiling)
    {
        return Err(ExecutionError::Refused(CommandFailure::Overloaded));
    }
    if attempt.request.retry_until_ms < attempt.inputs.now_unix_millis
        || attempt
            .request
            .retry_until_ms
            .checked_sub(attempt.inputs.now_unix_millis)
            .is_none_or(|window| window > limits.max_retry_window_ms)
    {
        return Err(ExecutionError::Invalid("command retry window"));
    }
    // Duplicate receipt lookup above remains available under archive
    // pressure. A known refusal has not mutated SQL or capture state and
    // must not force the next request to reconstruct the private image.
    if !allow_new {
        return Err(ExecutionError::Refused(CommandFailure::Overloaded));
    }
    Ok(Admission::New(maintenance))
}

pub(super) fn apply(
    database: &mut crate::storage::CommandDatabase,
    limits: ExecutionLimits,
    attempt: &CommandAttempt,
    maintenance: Option<crate::raft::receipt_maintenance::Plan>,
    invocation_owner: Option<ClientId>,
    command: impl FnOnce(&CommandTransaction<'_>) -> anyhow::Result<Vec<u8>>,
) -> Result<(), ExecutionError> {
    database
        .transaction(attempt.inputs, |transaction| {
            maintain(attempt, maintenance, transaction)?;
            let result = command(transaction)?;
            record(limits, attempt, result, transaction, invocation_owner)
        })
        .map_err(private_failure)?;
    Ok(())
}

pub(super) fn maintain(
    attempt: &CommandAttempt,
    maintenance: Option<crate::raft::receipt_maintenance::Plan>,
    transaction: &CommandTransaction<'_>,
) -> anyhow::Result<()> {
    if let Some(maintenance) = maintenance {
        maintenance
            .apply(&*transaction.framework()?, attempt.inputs.now_unix_millis)
            .map_err(anyhow::Error::new)?;
    }
    Ok(())
}

pub(super) fn record(
    limits: ExecutionLimits,
    attempt: &CommandAttempt,
    result: Vec<u8>,
    transaction: &CommandTransaction<'_>,
    invocation_owner: Option<ClientId>,
) -> anyhow::Result<()> {
    if result.len() > limits.max_result_bytes {
        return Err(anyhow::Error::new(CommandFailure::Overloaded));
    }
    let connection = transaction.framework()?;
    if let Some(id) = transaction.binding_receipt_pin() {
        anyhow::ensure!(id == attempt.request.id, CommandFailure::CorruptState);
        receipts::record_pinned_binding_recovery(&connection, &attempt.request, result)?;
    } else {
        receipts::record(&connection, &attempt.request, result)?;
    }
    finish(limits, &connection, invocation_owner)
}

/// A command may have pruned the last unfinished receipt during admission.
/// Keep its reserved floor until all writes in this transaction are complete.
pub(super) fn finish(
    limits: ExecutionLimits,
    connection: &rusqlite::Connection,
    invocation_owner: Option<ClientId>,
) -> anyhow::Result<()> {
    if let Some(owner) = invocation_owner {
        receipts::release_unused_owner_identity(connection, owner)?;
    }
    anyhow::ensure!(
        receipts::occupied_slots(connection)? <= limits.max_retained_receipts,
        CommandFailure::Overloaded
    );
    if limits.receipt_reserve_bytes != 0 {
        let usage = crate::storage::CommandDatabase::capacity(connection, limits.max_image_bytes)?;
        limits
            .check_capacity(
                usage.application_bytes,
                usage.receipt_bytes,
                usage.structural_reserve_bytes,
            )
            .map_err(anyhow::Error::new)?;
    }
    Ok(())
}
