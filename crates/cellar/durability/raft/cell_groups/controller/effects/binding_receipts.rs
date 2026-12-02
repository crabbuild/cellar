// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Recover a dependent call with the exact receipts of its source transitions.
use super::{turn, Registration, Shared};
use crate::raft::cell_groups::{
    CellCommandResponse, CellEffectAuthority, CellExecutionAuthority, CellReceiptRequest,
    CellRoutingLimits, CellSqlOptions,
};
use crate::storage::raft_binding_recovery::{
    self as recovery, Confirmation, Pending, ReceiptReference, RecoveryReceipt, Settlement,
};
use cellar_logic::{
    cell_group::{CellHistory, GroupRoute},
    consensus::{ClientId, CommandId, Durability},
};
use std::{sync::Arc, time::Duration};

/// Created only from an actual command response or fresh receipt proof.
struct Proven(Confirmation);

async fn settled(
    shared: &Arc<Shared>,
    registration: &Registration,
    cell: &CellHistory,
    options: CellSqlOptions,
    owner: (GroupRoute, CellEffectAuthority),
    pending: Pending,
    (response, candidate_lost): (CellCommandResponse, bool),
) -> Result<(), turn::Error> {
    turn::check_result(response.result())?;
    let local = response
        .local_receipt()
        .ok_or(turn::Error::Invalid("local settlement receipt"))?;
    if local.version.history != *cell
        || response.durability()
            < pending
                .minimum()
                .map_err(|_| turn::Error::Invalid("settlement minimum"))?
    {
        return Err(turn::Error::Invalid("settlement response proof"));
    }
    let receipt = ReceiptReference {
        client: local.receipt.command().client.bytes(),
        sequence: local.receipt.command().sequence(),
        retry_until_ms: local.receipt.retry_until_ms(),
        durability: if local.receipt.minimum_durability() == Durability::S3 {
            2
        } else {
            1
        },
        candidate_lost,
    };
    let proven = Proven(Confirmation {
        key: pending.key,
        digest: pending.digest,
        receipt,
    });
    // The next private mutation needs the same SQL/archive response capacity.
    drop(response);
    finish(shared, registration, cell, options, owner, proven).await
}

pub(super) async fn resume(
    shared: &Arc<Shared>,
    registration: &Registration,
    cell: &CellHistory,
    options: CellSqlOptions,
    execution: CellExecutionAuthority,
    pending: &Pending,
    receipt: &RecoveryReceipt,
) -> Result<(), turn::Error> {
    let route = execution.route().clone();
    let version = execution.cell().version.clone();
    let term = execution.term();
    let authority = execution
        .effect_authority(&version, term)
        .map_err(turn::Error::Runtime)?;
    let (receipt, operation, input) = match receipt {
        RecoveryReceipt::Claim(reference) => {
            (reference, recovery::CLAIM, serde_json::to_vec(&pending.key))
        }
        RecoveryReceipt::Settlement(reference) => (
            reference,
            recovery::SETTLE,
            serde_json::to_vec(&Settlement {
                key: pending.key.clone(),
                digest: pending.digest,
                candidate_lost: reference.candidate_lost,
            }),
        ),
    };
    let minimum = recovery::durability(receipt.durability)
        .map_err(|_| turn::Error::Invalid("binding receipt policy"))?;
    if minimum
        < pending
            .minimum()
            .map_err(|_| turn::Error::Invalid("source recovery policy"))?
    {
        return Err(turn::Error::Invalid("downgraded binding receipt reference"));
    }
    let id = CommandId::new(
        ClientId::new(receipt.client)
            .map_err(|_| turn::Error::Invalid("binding receipt client"))?,
        receipt.sequence,
    )
    .map_err(|_| turn::Error::Invalid("binding receipt sequence"))?;
    let invocation = registration
        .dispatcher
        .lookup_system_receipt(
            cell.clone(),
            CellReceiptRequest {
                id,
                contract: registration
                    .class
                    .system_contract(operation)
                    .ok_or(turn::Error::Invalid("binding receipt contract"))?,
                input: input.map_err(|_| turn::Error::Invalid("binding receipt input"))?,
                durability: minimum,
            },
            CellRoutingLimits {
                timeout: Duration::from_millis(registration.options.operation_timeout_ms),
                max_attempts: 4,
            },
        )
        .map_err(|error| turn::Error::BindingReceipt(Box::new(error)))?;
    authority.check().map_err(turn::Error::Runtime)?;
    // One ordinary bounded read per scheduler turn. Failure retains the row and
    // its receipt pin; other groups keep their normal scheduling opportunity.
    let response = super::super::receipt_routes::execute(shared, invocation, options.clone(), None)
        .await
        .map_err(|error| turn::Error::BindingReceipt(Box::new(error)))?;
    authority.check().map_err(turn::Error::Runtime)?;
    let stored = response.receipt().ok_or(turn::Error::Invalid(
        "binding recovery receipt absence remains unknown",
    ))?;
    if response.command() != id
        || stored.command() != id
        || response.durability() < minimum
        || stored.minimum_durability() != minimum
        || stored.retry_until_ms() != receipt.retry_until_ms
    {
        return Err(turn::Error::Invalid(
            "binding recovery receipt identity/policy",
        ));
    }
    if operation == recovery::CLAIM {
        let claimed: Pending = serde_json::from_slice::<Option<Pending>>(stored.result())
            .map_err(|_| turn::Error::Invalid("binding claim receipt output"))?
            .ok_or(turn::Error::Invalid("empty binding claim receipt"))?;
        if claimed.key != pending.key
            || claimed.digest != pending.digest
            || claimed.recovery.is_some()
        {
            return Err(turn::Error::Invalid(
                "binding claim receipt names another intent",
            ));
        }
        drop(response);
        return retire_claim(
            shared,
            registration,
            cell,
            options,
            (route, authority),
            claimed,
        )
        .await;
    }
    turn::check_result(stored.result())?;
    let proven = Proven(Confirmation {
        key: pending.key.clone(),
        digest: pending.digest,
        receipt: receipt.clone(),
    });
    drop(response);
    finish(
        shared,
        registration,
        cell,
        options,
        (route, authority),
        proven,
    )
    .await
}

pub(super) async fn retire_claim(
    shared: &Arc<Shared>,
    registration: &Registration,
    cell: &CellHistory,
    options: CellSqlOptions,
    (route, authority): (GroupRoute, CellEffectAuthority),
    pending: Pending,
) -> Result<(), turn::Error> {
    authority.check().map_err(turn::Error::Runtime)?;
    let host = registration
        .dispatcher
        .bindings
        .get()
        .ok_or(turn::Error::Invalid("binding recovery host"))?;
    let candidate_lost = host
        .retire(
            pending.clone(),
            Duration::from_millis(registration.options.operation_timeout_ms),
        )
        .await
        .map_err(turn::Error::BindingRetirement)?;
    authority.check().map_err(turn::Error::Runtime)?;
    // Self-calls and concurrent target maintenance share this allocator.
    let deadline = turn::clock(shared)?
        .checked_add(registration.options.operation_timeout_ms)
        .ok_or(turn::Error::Invalid("binding settlement deadline"))?;
    let next = super::super::binding_recovery::next_system(
        shared,
        &registration.dispatcher,
        options.clone(),
        cell.clone(),
        route.clone(),
        deadline,
    )
    .await
    .map_err(|error| turn::Error::BindingAllocator(Box::new(error)))?;
    authority.check().map_err(turn::Error::Runtime)?;
    let minimum = pending
        .minimum()
        .map_err(|_| turn::Error::Invalid("binding settlement minimum"))?;
    let input = serde_json::to_vec(&Settlement {
        key: pending.key.clone(),
        digest: pending.digest,
        candidate_lost,
    })
    .map_err(|_| turn::Error::Invalid("binding settlement input"))?;
    let retry_until = turn::wall()?
        .checked_add(registration.options.retry_window_ms)
        .ok_or(turn::Error::Invalid("binding settlement retry horizon"))?;
    let receipt = turn::command(
        shared,
        registration,
        cell,
        options.clone(),
        turn::request(
            registration,
            next,
            recovery::SETTLE,
            input,
            minimum,
            retry_until,
        )?,
    )
    .await?;
    settled(
        shared,
        registration,
        cell,
        options,
        (route, authority),
        pending,
        (receipt, candidate_lost),
    )
    .await
}

async fn finish(
    shared: &Arc<Shared>,
    registration: &Registration,
    cell: &CellHistory,
    options: CellSqlOptions,
    (route, authority): (GroupRoute, CellEffectAuthority),
    Proven(confirmation): Proven,
) -> Result<(), turn::Error> {
    authority.check().map_err(turn::Error::Runtime)?;
    // Historical proof observation, not authority or an exact row count. Logical
    // settlement already released its lane; only bounded physical GC remains.
    shared.runtime.log().performance().increment(
        crate::raft::performance::Counter::CellBindingRecoverySettlements,
        1,
    );
    let deadline = turn::clock(shared)?
        .checked_add(registration.options.operation_timeout_ms)
        .ok_or(turn::Error::Invalid("binding confirmation deadline"))?;
    let next = super::super::binding_recovery::next_system(
        shared,
        &registration.dispatcher,
        options.clone(),
        cell.clone(),
        route,
        deadline,
    )
    .await
    .map_err(|error| turn::Error::BindingAllocator(Box::new(error)))?;
    authority.check().map_err(turn::Error::Runtime)?;
    let minimum = recovery::durability(confirmation.receipt.durability)
        .map_err(|_| turn::Error::Invalid("confirmation minimum"))?;
    let input = serde_json::to_vec(&confirmation)
        .map_err(|_| turn::Error::Invalid("binding confirmation input"))?;
    let retry_until = turn::wall()?
        .checked_add(registration.options.retry_window_ms)
        .ok_or(turn::Error::Invalid("binding confirmation retry horizon"))?;
    let response = turn::command(
        shared,
        registration,
        cell,
        options,
        turn::request(
            registration,
            next,
            recovery::CONFIRM,
            input,
            minimum,
            retry_until,
        )?,
    )
    .await?;
    turn::check_result(response.result())
}
