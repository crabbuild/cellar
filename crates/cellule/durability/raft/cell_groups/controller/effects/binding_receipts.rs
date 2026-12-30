// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Recover a dependent call with the exact receipts of its source transitions.
use super::{turn, Registration, Shared};
use crate::raft::budget::Permit;
use crate::raft::cell_groups::{
    CellCommandResponse, CellEffectAuthority, CellExecutionAuthority, CellReadConsistency,
    CellReceiptRequest, CellRoutingLimits, CellSqlOptions,
};
use crate::raft::completion::RuntimeError;
use crate::raft::execution::binding_seal::{
    self, ExpectedSourceDecision, PrepareRead, PrepareSource,
};
use crate::raft::host_sql::cell_groups::ReadRetention;
use crate::storage::raft_binding_recovery::{
    self as recovery, ClaimOutcome, Confirmation, Pending, ReceiptReference, RecoveryReceipt,
    Settlement, SourceDecision,
};
use cellule_logic::{
    cell_group::{CellHistory, GroupRoute},
    consensus::{ClientId, CommandId, Durability},
};
use std::{sync::Arc, time::Duration};

/// Created only from an actual command response or fresh receipt proof.
struct Proven(Confirmation);

pub(super) fn receipt_reference(
    committed: &crate::raft::execution::CellCommittedReceipt,
    candidate_lost: bool,
    outcome: ClaimOutcome,
) -> ReceiptReference {
    let receipt = &committed.receipt;
    ReceiptReference {
        client: receipt.command().client.bytes(),
        sequence: receipt.command().sequence(),
        retry_until_ms: receipt.retry_until_ms(),
        durability: if receipt.minimum_durability() == Durability::S3 {
            2
        } else {
            1
        },
        candidate_lost,
        outcome,
    }
}

async fn settled(
    shared: &Arc<Shared>,
    registration: &Registration,
    cell: &CellHistory,
    options: CellSqlOptions,
    owner: (GroupRoute, CellEffectAuthority),
    pending: Pending,
    (response, candidate_lost, outcome): (CellCommandResponse, bool, ClaimOutcome),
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
    let receipt = receipt_reference(local, candidate_lost, outcome);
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
    (pending, receipt): (&Pending, &RecoveryReceipt),
    metadata: Arc<Permit>,
) -> Result<(), turn::Error> {
    let route = execution.route().clone();
    let version = execution.cell().version.clone();
    let term = execution.term();
    let authority = execution
        .effect_authority(&version, term)
        .map_err(turn::Error::Runtime)?;
    let (receipt, operation, input) = match receipt {
        RecoveryReceipt::Claim(reference) => (
            reference,
            recovery::CLAIM,
            serde_json::to_vec(&pending.claim_request()),
        ),
        RecoveryReceipt::Settlement(reference) => (
            reference,
            reference.outcome.settlement_operation(),
            serde_json::to_vec(&Settlement {
                key: pending.key.clone(),
                digest: pending.digest,
                candidate_lost: reference.candidate_lost,
            }),
        ),
    };
    let minimum = recovery::durability(receipt.durability)
        .map_err(|_| turn::Error::Invalid("binding receipt policy"))?;
    recovery::validate_source(
        pending,
        cell,
        recovery::Origin {
            group: route.history,
            term: term.get(),
        },
        minimum,
    )
    .map_err(turn::effect)?;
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
        if ClaimOutcome::from_result(stored.result()) != Some(receipt.outcome) {
            return Err(turn::Error::Invalid("binding claim receipt output"));
        }
        // Receipt lookup verified the original key and digest in the command
        // input. Retire the same committed intent without duplicating its body
        // in the claim receipt.
        let mut claimed = pending.clone();
        claimed.recovery = None;
        drop(response);
        return retire_claim(
            shared,
            registration,
            cell,
            options,
            (route, authority),
            (claimed, receipt.clone()),
            metadata,
        )
        .await;
    }
    turn::check_result(stored.result())?;
    #[cfg(feature = "qualification-sql-reply-loss")]
    if minimum == Durability::S3 {
        if let Some(parent) = qualification_parent(pending) {
            crate::raft::verification::binding_settlement_probe::receipt_proved(cell, parent, id);
        }
    }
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
    (pending, proven_claim): (Pending, ReceiptReference),
    metadata: Arc<Permit>,
) -> Result<(), turn::Error> {
    authority.check().map_err(turn::Error::Runtime)?;
    let deadline = turn::clock(shared)?
        .checked_add(registration.options.operation_timeout_ms)
        .ok_or(turn::Error::Invalid("binding retirement deadline"))?;
    let read = shared
        .runtime
        .read_authority(
            route.history,
            cell.clone(),
            CellReadConsistency::Linearizable,
            deadline,
        )
        .await
        .map_err(turn::Error::Runtime)?;
    if read.route() != &route || read.cell().version.history != *cell {
        return Err(turn::Error::Runtime(RuntimeError::NotReady));
    }
    let sql = shared
        .sql
        .upgrade()
        .ok_or(turn::Error::Runtime(RuntimeError::Closed))?;
    let minimum = recovery::durability(proven_claim.durability)
        .map_err(|_| turn::Error::Invalid("binding source decision policy"))?;
    let outcome = proven_claim.outcome;
    let selected = sql
        .observe_binding_source(
            options.clone(),
            read,
            (
                pending.claim_request(),
                SourceDecision::Claimed(proven_claim.clone()),
            ),
            minimum,
            ReadRetention::new(metadata.clone()),
        )
        .await
        .map_err(turn::Error::Execution)?;
    // The proven command receipt supplies the claim's durability. A fresh
    // read also requires that the same intent still refers to that claim.
    if selected.result() != [1] {
        return Err(turn::Error::Runtime(RuntimeError::NotReady));
    }
    // Release the source response credit before a same-group target uses it.
    drop(selected);
    authority.check().map_err(turn::Error::Runtime)?;
    let remaining = || -> Result<Duration, turn::Error> {
        let remaining = deadline
            .checked_sub(turn::clock(shared)?)
            .filter(|ms| *ms != 0)
            .ok_or(turn::Error::Runtime(RuntimeError::DeadlineExceeded))?;
        Ok(Duration::from_millis(remaining))
    };
    let candidate_lost = match outcome {
        ClaimOutcome::BeforeDispatch => false,
        ClaimOutcome::AbortReservation | ClaimOutcome::RetireReservation => {
            let target = pending.target_history().map_err(turn::effect)?;
            let mut request = PrepareRead::from_pending(&pending).map_err(turn::effect)?;
            let retired_arm = outcome == ClaimOutcome::RetireReservation;
            request.expected = if retired_arm {
                ExpectedSourceDecision::Retiring {
                    arm: pending
                        .reservation_arm
                        .ok_or(turn::Error::Invalid("binding retirement arm"))?,
                    claim: proven_claim.clone(),
                }
            } else {
                ExpectedSourceDecision::Aborted(proven_claim.clone())
            };
            let source = Box::new(PrepareSource::new(
                cell,
                route.schema_digest,
                proven_claim.durability,
                request,
            ));
            let operation = if retired_arm {
                binding_seal::TargetOperation::RetireReservation(source)
            } else {
                binding_seal::TargetOperation::Abort(source)
            };
            let kind = operation.kind();
            let operation_digest = operation.proof_digest().map_err(turn::effect)?;
            let host = registration
                .dispatcher
                .bindings
                .get()
                .ok_or(turn::Error::Invalid("binding settlement host"))?;
            let proved = host
                .binding_target(target.clone(), pending.body.schema, operation, remaining()?)
                .await
                .map_err(turn::Error::BindingRetirement)?;
            if proved.kind != kind
                || proved.operation_digest != operation_digest
                || proved.observation.version.history != target
                || proved.durability
                    < recovery::durability(pending.body.durability).map_err(turn::effect)?
            {
                return Err(turn::Error::Invalid("binding settlement proof"));
            }
            false
        }
        ClaimOutcome::Gone => return Err(turn::Error::Invalid("binding claim removed the intent")),
        ClaimOutcome::RetireChild => {
            let host = registration
                .dispatcher
                .bindings
                .get()
                .ok_or(turn::Error::Invalid("binding recovery host"))?;
            host.retire(pending.clone(), remaining()?)
                .await
                .map_err(turn::Error::BindingRetirement)?
        }
    };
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
            outcome.settlement_operation(),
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
        (receipt, candidate_lost, outcome),
    )
    .await
}

#[cfg(feature = "qualification-sql-reply-loss")]
fn qualification_parent(pending: &Pending) -> Option<CommandId> {
    CommandId::new(
        ClientId::new(pending.key.client).ok()?,
        pending.key.sequence,
    )
    .ok()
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
