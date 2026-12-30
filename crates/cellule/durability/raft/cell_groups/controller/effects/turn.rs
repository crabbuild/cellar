// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Every turn rereads committed state. Discovery hints never authorize sends.

use super::*;
use crate::raft::cell_groups::{
    CellCommandRequest, CellCommandResponse, CellEffectAuthority, CellReadConsistency,
    CellRoutingLimits, DispatchFailure, DispatchFault, EffectSummary,
};
use crate::raft::effects::{outbox, scan::DueEffect, RaftDeliveryRequest, RaftEffectSink};
use cellule_logic::consensus::{CommandFailure, CommandId, Durability};
use std::{sync::Arc, time::Duration};

#[cfg(all(test, not(cellule_internal_tests)))]
#[path = "turn_tests.rs"]
mod tests;

#[derive(Debug)]
pub(super) enum Error {
    Runtime(RuntimeError),
    Execution(ExecutionError),
    Command(Arc<crate::raft::cell_groups::CellCommandError>),
    BindingRetirement(anyhow::Error),
    BindingAllocator(Box<crate::raft::cell_groups::CellDispatchError>),
    BindingReceipt(Box<crate::raft::cell_groups::CellDispatchError>),
    InvocationSettlement(Box<crate::raft::cell_groups::CellDispatchError>),
    Effect(CommandFailure),
    Invalid(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Runtime(e) => std::fmt::Display::fmt(e, f),
            Self::Execution(e) => std::fmt::Display::fmt(e, f),
            Self::Command(e) => std::fmt::Display::fmt(e, f),
            Self::BindingRetirement(e) => write!(f, "binding retirement: {e:#}"),
            Self::BindingAllocator(e) => write!(f, "binding settlement allocator: {e}"),
            Self::BindingReceipt(e) => write!(f, "binding recovery receipt: {e}"),
            Self::InvocationSettlement(e) => write!(f, "invocation expiry: {e}"),
            Self::Effect(e) => std::fmt::Display::fmt(e, f),
            Self::Invalid(e) => f.write_str(e),
        }
    }
}

/// Scheduling after one completed turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AfterTurn {
    /// The turn executed work: start the next turn at once.
    Continue,
    /// Drop the group from discovery until its next synced publication; the
    /// node's next turn starts at once.
    Dequeue,
    /// Only this group waits the effect interval, or less if it publishes
    /// again first, and its cell cursor stays put; the node's next turn starts
    /// at once.
    Defer,
    /// Wait the effect interval before the node's next turn.
    Delay,
}

/// Only a group's leader executes effects. A follower turn proves only that
/// nothing is runnable on this replica, so it must not delay the groups this
/// node leads or keep rediscovering the same group. Followers apply every
/// committed entry, and a new leader applies its own term entry, so the next
/// synced publication observes the group again. A led group that is not ready,
/// usually because committed entries are still applying, proves nothing about
/// the node's other groups, so it waits alone. Its cell cursor stays where the
/// turn found it, so the cell it selected keeps its place. Other failures keep
/// the node-wide backoff; productive turns continue immediately.
pub(super) fn after_turn(result: &Result<bool, Error>) -> AfterTurn {
    match result {
        Ok(true) => AfterTurn::Continue,
        Err(Error::Runtime(RuntimeError::NotLeader)) => AfterTurn::Dequeue,
        Err(Error::Runtime(RuntimeError::NotReady)) => AfterTurn::Defer,
        Ok(false) | Err(_) => AfterTurn::Delay,
    }
}

fn open(shared: &Shared) -> Result<(), Error> {
    if shared.closing.load(Ordering::Acquire) {
        Err(Error::Runtime(RuntimeError::Closed))
    } else {
        Ok(())
    }
}

pub(super) fn clock(shared: &Shared) -> Result<u64, Error> {
    shared
        .domain
        .mono_ms()
        .map_err(|_| Error::Runtime(RuntimeError::Closed))
}

pub(super) fn wall() -> Result<u64, Error> {
    u64::try_from(crate::asyncrt::wall_ms()).map_err(|_| Error::Runtime(RuntimeError::Closed))
}

pub(super) fn effect(error: anyhow::Error) -> Error {
    Error::Effect(
        error
            .downcast_ref::<CommandFailure>()
            .cloned()
            .unwrap_or(CommandFailure::CorruptState),
    )
}

/// Whether native callback work for `cell` may proceed now. A cell whose own
/// callback is still retained gives way to the other due cells in its group.
/// While every node slot is held, the turn returns the cell's discovery
/// position, so its group admits it first once a slot is released instead of
/// passing over it until another full rotation. Skipping never adds attempts.
pub(super) fn callback_admissible(
    callbacks: &super::super::admission::CallbackCells,
    cell: &CellHistory,
    cursor: &mut Option<CellId>,
) -> Result<bool, Error> {
    use super::super::admission::Blocked;
    match callbacks.blocked(cell).map_err(Error::Runtime)? {
        None => Ok(true),
        Some(Blocked::Cell) => Ok(false),
        Some(Blocked::Full) => {
            *cursor = None;
            Ok(false)
        }
    }
}

fn native_callback_only(class: &RaftClass, effects: EffectSummary, now: u64) -> bool {
    // KV service operations and admitted KV bindings can journal payload
    // dependencies. Their retirement is not represented in EffectSummary, so
    // those cells must retain discovery even after their callback's SQL joins.
    // Without a pending call, the call hint is an owned invocation's deadline:
    // the scan's only work for it is that expiry, once due.
    class.name() != crate::deploy::KV_CLASS
        && class
            .cell_binding_classes()
            .is_none_or(|classes| !classes.contains(crate::deploy::KV_CLASS))
        && class.alarm_limits().is_none()
        && effects.next_alarm_unix_millis.is_some()
        && effects.next_call_unix_millis.is_none_or(|due| due > now)
        && effects.next_outbox_unix_millis.is_none()
        && effects.pending_calls == 0
        && effects.pending_outbox == 0
        && effects.pending_inbox == 0
}

fn wraps_effect_cursor(after: Option<&CellId>, cell: &CellHistory) -> bool {
    use crate::application::consensus::cell_routing_key;
    after.is_some_and(|after| {
        cell_routing_key(cell.namespace, &cell.cell) <= cell_routing_key(cell.namespace, after)
    })
}

pub(super) async fn run(
    group: GroupHistory,
    after: Option<CellId>,
    registration: &Registration,
    shared: &Arc<Shared>,
    reservation: crate::raft::budget::Permit,
    cursor: &mut Option<CellId>,
    recovery_preference: &mut RecoveryScanPreference,
) -> Result<bool, Error> {
    open(shared)?;
    let now = wall()?;
    let Some(execution) = shared
        .runtime
        .next_effect(group, now, after.clone())
        .await
        .map_err(Error::Runtime)?
    else {
        return Ok(false);
    };
    if execution.route().schema_digest != registration.schema {
        return Err(Error::Invalid("effect group schema"));
    }
    let cell = execution.cell().version.history.clone();
    // Each pass gives one recovery lane priority regardless of what the
    // previous pass committed. A full ordinary bank cannot mask due recovery.
    if wraps_effect_cursor(after.as_ref(), &cell) {
        *recovery_preference = recovery_preference.next();
    }
    *cursor = Some(cell.cell.clone());
    // One physically retained callback already excludes another native work
    // command for this cell, and admission refuses while every node callback
    // slot is retained. If that is the only possible due work, do not compete
    // with foreground writers for a fresh barrier and SQL scan first.
    // This is only a scheduling omission, never execution or output authority.
    // A skipped turn marks the slots, so their next release wakes discovery
    // instead of waiting for the effect interval, and a cell skipped only
    // because every slot was held keeps its place in its group's rotation.
    // Independent alarm capabilities, possible KV payload retirement and any
    // binding/outbox/inbox work keep the ordinary scan; its exact callback
    // check and atomic slot admission remain below as well.
    if native_callback_only(&registration.class, execution.cell().effects, now)
        && !callback_admissible(&shared.callback_cells, &cell, cursor)?
    {
        return Ok(false);
    }
    // Retain this coherent image and original leader fence through delivery.
    let sql = shared
        .sql
        .upgrade()
        .ok_or(Error::Runtime(RuntimeError::Closed))?;
    let factory = registration.sql.clone();
    let factory_cell = cell.clone();
    let options = shared
        .domain
        .blocking(move || factory(&factory_cell))
        .map_err(|_| Error::Runtime(RuntimeError::Closed))?
        .await
        .map_err(|_| Error::Runtime(RuntimeError::Closed))?
        .map_err(Error::Execution)?;
    options.limits().validate().map_err(Error::Execution)?;
    let limits = options.limits();
    if registration.options.retry_window_ms > limits.max_retry_window_ms {
        return Err(Error::Invalid(
            "effect retry window exceeds execution limit",
        ));
    }
    if let Some(alarms) = registration.class.alarm_limits() {
        if limits.envelope.max_payload_bytes < 1024
            || limits.max_client_identities < 2
            || limits.max_retained_receipts < 2
            || alarms
                .max_payload_bytes
                .checked_mul(alarms.max_alarms)
                .and_then(|n| n.checked_add(128 * 1024))
                .is_none_or(|n| n as u64 > limits.max_image_bytes)
        {
            return Err(Error::Invalid("alarm execution capacity"));
        }
    }
    if let Some(outbox) = registration.class.outbox_definition() {
        if limits.envelope.max_payload_bytes < 32 * 1024
            || limits.max_result_bytes < 33 + crate::raft::effects::delivery::MAX_REQUEST
            || limits.max_client_identities < 2
            || limits.max_retained_receipts < 3
            || (outbox.limits.max_total_bytes as u64)
                .checked_add(128 * 1024)
                .is_none_or(|n| n > limits.max_image_bytes)
        {
            return Err(Error::Invalid("effect execution capacity"));
        }
    }
    open(shared)?;
    let deadline = clock(shared)?
        .checked_add(registration.options.operation_timeout_ms)
        .ok_or(Error::Invalid("effect deadline"))?;
    let authority = shared
        .runtime
        .read_authority(
            group,
            cell.clone(),
            CellReadConsistency::Linearizable,
            deadline,
        )
        .await
        .map_err(Error::Runtime)?;
    let scan = sql
        .scan_effects(
            options.clone(),
            authority,
            registration.class.clone(),
            wall()?,
            *recovery_preference,
            reservation,
        )
        .await
        .map_err(Error::Execution)?;
    let crate::raft::effects::scan::EffectScan {
        next,
        due,
        _reservation: metadata,
        ..
    } = *scan.into_scan();
    let mut due = match due {
        Some(DueEffect::Invocation(staged)) => {
            use crate::raft::cell_groups::CellDispatchError;
            let expiry_deadline = clock(shared)?
                .checked_add(registration.options.operation_timeout_ms)
                .ok_or(Error::Invalid("invocation expiry deadline"))?;
            super::super::binding_settlement::expire_invocation(
                shared,
                &registration.dispatcher,
                options,
                &execution,
                staged,
                expiry_deadline,
            )
            .await
            .map_err(|error| match error {
                CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(error))) => {
                    Error::Runtime(error)
                }
                CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(error))) => {
                    Error::Execution(error)
                }
                other => Error::InvocationSettlement(Box::new(other)),
            })?;
            return Ok(true);
        }
        Some(due) => due,
        None => return Ok(false),
    };
    let next = next.ok_or(Error::Invalid("effect system command ID missing"))?;
    if let DueEffect::Binding(pending) = &due {
        if let Some(reference) = &pending.recovery {
            super::binding_receipts::resume(
                shared,
                registration,
                &cell,
                options,
                execution,
                (pending, reference),
                Arc::new(metadata),
            )
            .await?;
            return Ok(true);
        }
    }
    let native_callback = matches!(due, DueEffect::Work { .. });
    if native_callback && !callback_admissible(&shared.callback_cells, &cell, cursor)? {
        return Ok(false);
    }
    let callback_window = registration.options.callback_timeout_ms + 1000;
    if let DueEffect::Work { work, .. } = &mut due {
        work.lease_ms = callback_window;
    }
    if native_callback && callback_window > limits.max_retry_window_ms {
        return Err(Error::Invalid(
            "callback retry window exceeds execution limit",
        ));
    }
    let minimum = due.minimum().map_err(effect)?;
    let (operation, input) = due.command().map_err(effect)?;
    let retry_until = wall()?
        .checked_add(if native_callback {
            callback_window.max(registration.options.retry_window_ms)
        } else {
            registration.options.retry_window_ms
        })
        .ok_or(Error::Invalid("effect retry window"))?;
    let prepared_request = request(registration, next, &operation, input, minimum, retry_until)?;
    if native_callback {
        // Admission transfers the entire invocation to the joined controller.
        // Dropping its response does not cancel it. Discovery remains available
        // for other queues while a long callback holds one of the bounded slots.
        let invocation = registration
            .dispatcher
            .system_command(
                cell.clone(),
                prepared_request,
                CellRoutingLimits {
                    timeout: Duration::from_millis(registration.options.callback_timeout_ms),
                    max_attempts: 4,
                },
            )
            .await
            .map_err(|error| Error::Command(Arc::new(error)))?;
        let call = commands::admit(shared, invocation, options).map_err(|error| {
            // Refused before the controller owned the callback, as when the
            // last slot was taken after the check: the cell keeps its place.
            *cursor = None;
            Error::Command(Arc::new(error.error))
        })?;
        drop(call);
        return Ok(true);
    }
    let receipt = command(
        shared,
        registration,
        &cell,
        options.clone(),
        prepared_request,
    )
    .await?;
    let local = receipt
        .local_receipt()
        .ok_or(Error::Invalid("local effect receipt"))?;
    match due {
        DueEffect::Binding(pending) => {
            use crate::storage::raft_binding_recovery::ClaimOutcome;
            let outcome = ClaimOutcome::from_result(receipt.result())
                .ok_or(Error::Invalid("binding claim receipt output"))?;
            if outcome == ClaimOutcome::Gone {
                return Ok(false);
            }
            let route = execution.route().clone();
            let authority = execution
                .effect_authority(&local.version, local.position.term)
                .map_err(Error::Runtime)?;
            let reference = super::binding_receipts::receipt_reference(local, false, outcome);
            // Release the source proof's SQL/archive response slot before a
            // loopback target needs the same admission bank.
            drop(receipt);
            authority.check().map_err(Error::Runtime)?;
            shared.runtime.log().performance().increment(
                crate::raft::performance::Counter::CellBindingRecoveryClaims,
                1,
            );
            super::binding_receipts::retire_claim(
                shared,
                registration,
                &cell,
                options,
                (route, authority),
                (*pending, reference),
                Arc::new(metadata),
            )
            .await?;
            Ok(true)
        }
        DueEffect::Alarm(_) | DueEffect::Work { .. } => {
            check_result(receipt.result())?;
            Ok(true)
        }
        DueEffect::Invocation(_) => Err(Error::Invalid(
            "invocation expiry used the system command path",
        )),
        DueEffect::Delivery {
            selected,
            definition,
            ..
        } => {
            let Some(claimed) = outbox::claimed(
                &definition,
                &cell,
                registration.schema,
                &selected,
                receipt.result(),
            )
            .map_err(effect)?
            else {
                return Ok(false);
            };
            let authority = execution
                .effect_authority(&local.version, local.position.term)
                .map_err(Error::Runtime)?;
            // The committed claim has been consumed into bounded delivery
            // metadata and fenced image custody. Release its response admission
            // before a loopback receiver or source completion needs the same
            // one-slot SQL/archive lane. Published S3 durability survives a
            // consumer dropping its response; the durable Dispatched row stays.
            drop(receipt);
            let proof = deliver(
                shared,
                authority,
                claimed.request.clone(),
                claimed.sink,
                registration.options.operation_timeout_ms,
            )
            .await?;
            claimed.request.verify_receipt(&proof).map_err(effect)?;
            let input =
                outbox::completion_input(selected, claimed.generation, &proof).map_err(effect)?;
            let next = CommandId::new(
                next.client,
                next.sequence()
                    .checked_add(1)
                    .ok_or(Error::Effect(CommandFailure::Overloaded))?,
            )
            .map_err(|_| Error::Effect(CommandFailure::Overloaded))?;
            let receipt = command(
                shared,
                registration,
                &cell,
                options,
                request(
                    registration,
                    next,
                    outbox::COMPLETE,
                    input,
                    minimum,
                    retry_until,
                )?,
            )
            .await?;
            check_result(receipt.result())?;
            Ok(true)
        }
    }
}

pub(super) fn check_result(result: &[u8]) -> Result<(), Error> {
    if result == [0] || result == [1] {
        Ok(())
    } else {
        Err(Error::Effect(CommandFailure::CorruptState))
    }
}

pub(super) fn request(
    registration: &Registration,
    id: CommandId,
    operation: &str,
    input: Vec<u8>,
    durability: Durability,
    retry_until_ms: u64,
) -> Result<CellCommandRequest, Error> {
    let contract = registration
        .class
        .system_contract(operation)
        .ok_or(Error::Invalid("effect system operation"))?;
    Ok(CellCommandRequest {
        id,
        contract,
        input,
        durability,
        retry_until_ms,
    })
}

pub(super) async fn command(
    shared: &Arc<Shared>,
    registration: &Registration,
    cell: &CellHistory,
    options: CellSqlOptions,
    request: CellCommandRequest,
) -> Result<CellCommandResponse, Error> {
    open(shared)?;
    if wall()? >= request.retry_until_ms {
        return Err(Error::Effect(CommandFailure::Unavailable));
    }
    let invocation = registration
        .dispatcher
        .system_command(
            cell.clone(),
            request,
            CellRoutingLimits {
                timeout: Duration::from_millis(registration.options.operation_timeout_ms),
                max_attempts: 4,
            },
        )
        .await
        .map_err(|error| Error::Command(Arc::new(error)))?;
    let call = commands::admit(shared, invocation, options)
        .map_err(|error| Error::Command(Arc::new(error.error)))?;
    let response = call.response();
    tokio::pin!(response);
    loop {
        open(shared)?;
        let timer = shared
            .domain
            .sleep_until(clock(shared)?.saturating_add(100))
            .map_err(|_| Error::Runtime(RuntimeError::Closed))?;
        crate::asyncrt::select! {
            result = &mut response => return result.map_err(Error::Command),
            _ = timer => (),
        }
    }
}

async fn deliver(
    shared: &Shared,
    authority: CellEffectAuthority,
    request: RaftDeliveryRequest,
    sink: Arc<dyn RaftEffectSink>,
    timeout: u64,
) -> Result<Vec<u8>, Error> {
    let deadline = clock(shared)?
        .checked_add(timeout)
        .ok_or(Error::Invalid("delivery deadline"))?;
    let mut send = None;
    let mut proof = None;
    loop {
        open(shared)?;
        if clock(shared)? >= deadline {
            return Err(Error::Effect(CommandFailure::Unavailable));
        }
        // Apply lag and unrelated business mutations do not revoke this
        // committed dispatch. Term, route, activation, membership and cell
        // lineage still must cover the claim before send and reply acceptance.
        authority.check().map_err(Error::Runtime)?;
        if let Some(proof) = proof {
            return Ok(proof);
        }
        if send.is_none() {
            send = Some(sink.deliver(request.clone()));
        }
        let timer = shared
            .domain
            .sleep_until(clock(shared)?.saturating_add(100).min(deadline))
            .map_err(|_| Error::Runtime(RuntimeError::Closed))?;
        let pending = send.as_mut().ok_or(Error::Invalid("delivery waiter"))?;
        crate::asyncrt::select_biased! { "source authority is rechecked before accepting a late delivery";
            _ = timer => (),
            result = pending => { proof = Some(result.map_err(Error::Effect)?); }
        }
    }
}
