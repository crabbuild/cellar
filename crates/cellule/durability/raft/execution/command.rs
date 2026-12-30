// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Receipt admission and one atomic business/receipt transaction for both owners.

use super::*;
use crate::raft::source_receipt_bank;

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
    let scoped = invocation_owner == Some(attempt.request.id.client);
    let source = scoped && crate::storage::raft_binding_recovery::uses_reserved_receipt(operation);
    let funded = source && source_receipt_bank::funded(connection, attempt.request.id)?;
    if source
        && !funded
        && crate::storage::raft_binding_recovery::reserved_slots(connection).map_err(storage)? != 0
    {
        return Err(receipts::corrupt());
    }
    let slots = if funded {
        SlotUse::FundedRecovery
    } else if scoped && operation == receipts::SETTLE_INVOCATION {
        SlotUse::Reserved
    } else {
        SlotUse::New
    };
    prepare_new(connection, limits, cursor, attempt, allow_new, slots)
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
    prepare_new(
        connection,
        limits,
        cursor,
        attempt,
        allow_new,
        SlotUse::Reserved,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotUse {
    New,
    Reserved,
    FundedRecovery,
}

fn prepare_new(
    connection: &rusqlite::Connection,
    limits: ExecutionLimits,
    cursor: &mut Option<ClientId>,
    attempt: &CommandAttempt,
    allow_new: bool,
    slots: SlotUse,
) -> Result<Admission, ExecutionError> {
    let count = receipts::occupied_slots(connection)?;
    let ceiling = limits.max_retained_receipts;
    // Variable-sized receipts can exhaust the byte reserve before the row
    // watermark. Both signals schedule the same bounded, expiry-checked plan.
    // Neither changes the final quota check or spends funded recovery slots.
    let reserve = limits.receipt_reserve_bytes;
    let maintenance = match limits.receipt_maintenance {
        Some(limits)
            if slots != SlotUse::FundedRecovery
                && (count >= ceiling - ceiling / 4
                    || (reserve != 0
                        && crate::storage::CommandDatabase::receipt_pressure(
                            connection,
                            reserve - reserve / 4,
                        )
                        .map_err(storage)?)) =>
        {
            let plan = crate::raft::receipt_maintenance::plan(
                connection,
                attempt.inputs.now_unix_millis,
                limits,
                *cursor,
            )?;
            if plan.rows_removed > 0 {
                tracing::debug!(target: "cellule::raft::admission", count, ceiling, reserve, rows = plan.rows_removed, "selected expired receipt prefix");
            }
            *cursor = plan.next_cursor;
            Some(plan)
        }
        Some(limits) if slots != SlotUse::FundedRecovery => {
            crate::raft::receipt_maintenance::plan_stateless(
                connection,
                attempt.inputs.now_unix_millis,
                limits,
                *cursor,
            )?
        }
        _ => None,
    };
    let removed = maintenance
        .as_ref()
        .map_or(0, |plan| plan.reclaimed_slots());
    if count
        .checked_sub(removed)
        .and_then(|count| count.checked_add(usize::from(slots == SlotUse::New)))
        .is_none_or(|count| count > ceiling)
    {
        tracing::debug!(target: "cellule::raft::admission", count, ceiling, removed, "receipt slots exhausted");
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
    let binding_slots = crate::storage::raft_binding_recovery::reserved_slots(connection)?;
    // Only the shared cell executor can derive the exact source owner and
    // preserve its funding at each committed checkpoint.
    anyhow::ensure!(
        binding_slots == 0 || invocation_owner.is_some(),
        CommandFailure::UnsupportedCapability
    );
    anyhow::ensure!(
        receipts::occupied_with_bindings(connection, binding_slots)?
            <= limits.max_retained_receipts,
        CommandFailure::Overloaded
    );
    if let Some(owner) = invocation_owner {
        receipts::reconcile_source_recovery(connection, owner, binding_slots)?;
    }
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
