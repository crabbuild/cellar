// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Discover work only from the published committed image. Both adapters share
//! one client allocator, one metadata reservation and one owned scheduler turn.
use super::{alarm, outbox, RaftOutbox};
use crate::{
    application::consensus::RaftClass,
    raft::{budget::Permit, receipts, source_receipt_bank},
};
use anyhow::{ensure, Result};
use cellar_logic::consensus::{ClientId, CommandFailure, CommandId, Durability};
use rusqlite::OptionalExtension;
use std::sync::Arc;

#[cfg(all(test, not(cellar_internal_tests)))]
#[path = "effect_scan_tests.rs"]
mod tests;

pub(crate) enum DueEffect {
    Alarm(alarm::DueAlarm),
    Work {
        work: crate::application::consensus::native_work::Work,
        minimum: Durability,
    },
    Binding(Box<crate::storage::raft_binding_recovery::Pending>),
    Invocation(receipts::StagedInvocationExpiry),
    Delivery {
        selected: outbox::Selected,
        minimum: Durability,
        definition: Arc<RaftOutbox>,
    },
}

impl DueEffect {
    pub fn minimum(&self) -> Result<Durability> {
        match self {
            Self::Alarm(due) => Ok(due.minimum),
            Self::Work { minimum, .. } => Ok(*minimum),
            Self::Invocation(staged) => Ok(staged.original().durability),
            Self::Binding(pending) => pending.minimum(),
            Self::Delivery { minimum, .. } => Ok(*minimum),
        }
    }

    pub fn command(&self) -> Result<(String, Vec<u8>)> {
        Ok(match self {
            Self::Alarm(due) => (due.operation.clone(), due.input.clone()),
            Self::Work { work, .. } => (
                crate::application::consensus::native_work::OPERATION.into(),
                serde_json::to_vec(work)?,
            ),
            Self::Binding(pending) => {
                ensure!(
                    pending.recovery.is_none(),
                    CommandFailure::UnsupportedCapability
                );
                (
                    crate::storage::raft_binding_recovery::CLAIM.into(),
                    serde_json::to_vec(&pending.claim_request())?,
                )
            }
            Self::Invocation(_) => anyhow::bail!(CommandFailure::UnsupportedCapability),
            Self::Delivery { selected, .. } => {
                (outbox::CLAIM.into(), serde_json::to_vec(selected)?)
            }
        })
    }
}

/// First choice for one pass through a group's due cells. Rotate across
/// attempts, since a refused or receipt-free turn need not update the last
/// committed private receipt.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(crate) enum RecoveryScanPreference {
    #[default]
    PreviousOperation,
    Invocation,
    Binding,
}

impl RecoveryScanPreference {
    pub(crate) fn next(self) -> Self {
        match self {
            Self::PreviousOperation => Self::Invocation,
            Self::Invocation => Self::Binding,
            Self::Binding => Self::PreviousOperation,
        }
    }

    fn first_due<T>(
        self,
        invocation: impl FnOnce() -> Result<Option<T>>,
        binding: impl FnOnce() -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        match self {
            Self::PreviousOperation => Ok(None),
            Self::Invocation => invocation(),
            Self::Binding => binding(),
        }
    }
}

pub(crate) struct EffectScan {
    pub next: Option<CommandId>,
    pub due: Option<DueEffect>,
    pub _reservation: Permit,
}

fn scan_connection(
    connection: &rusqlite::Connection,
    scope: &cellar_logic::cell_group::CellHistory,
    class: &RaftClass,
    now: u64,
    previous: Option<&str>,
    (binding_ready, preference): (bool, RecoveryScanPreference),
    reservation: Permit,
) -> Result<EffectScan> {
    let delivery = || -> Result<Option<DueEffect>> {
        let Some(definition) = class.outbox_definition() else {
            return Ok(None);
        };
        Ok(
            outbox::due(connection, definition, scope, class.schema_digest(), now)?.map(
                |(selected, minimum)| DueEffect::Delivery {
                    selected,
                    minimum,
                    definition: definition.clone(),
                },
            ),
        )
    };
    let alarm = || -> Result<Option<DueEffect>> {
        let native = if class
            .system_contract(crate::application::consensus::native_work::OPERATION)
            .is_some()
        {
            crate::application::consensus::native_work::due(connection, now)?
                .map(|work| {
                    let minimum = if work.reason == "resource-reconciliation" {
                        crate::storage::container_maintenance::next_minimum(connection)?
                    } else if work.reason == "sandbox-cleanup" {
                        crate::storage::sandbox_shared::next_minimum(connection)?
                    } else {
                        Durability::Quorum
                    };
                    Ok::<_, anyhow::Error>(DueEffect::Work { work, minimum })
                })
                .transpose()?
        } else {
            None
        };
        let compiled = alarm::due(connection, class, now)?.map(DueEffect::Alarm);
        Ok(
            if previous == Some(crate::application::consensus::native_work::OPERATION) {
                compiled.or(native)
            } else {
                native.or(compiled)
            },
        )
    };
    let binding = || -> Result<Option<DueEffect>> {
        // The SQL owner has already observed that a live/parked private frame
        // would refuse retirement. Leave that obligation intact and discover
        // runnable work instead; the claim still rechecks exclusion at entry.
        if !binding_ready {
            return Ok(None);
        }
        if class.has_binding_maintenance() {
            if let Some(pending) = crate::storage::raft_binding_recovery::due(connection, now)? {
                pending.minimum()?;
                return Ok(Some(DueEffect::Binding(Box::new(pending))));
            }
        }
        Ok(None)
    };
    let invocation = || -> Result<Option<DueEffect>> {
        if !binding_ready || !class.has_invocation_expiry() {
            return Ok(None);
        }
        let Some((selection, minimum)) = receipts::due_invocation(connection, now)? else {
            return Ok(None);
        };
        Ok(
            receipts::stage_invocation_expiry(connection, selection, minimum, now)?
                .map(DueEffect::Invocation),
        )
    };
    // Alternate existing work with binding recovery. A hot binding lane cannot
    // indefinitely starve alarms/outbox work in the same cell.
    let previous_binding = previous.is_some_and(|operation| {
        crate::storage::raft_binding_recovery::uses_reserved_receipt(operation)
    });
    let mut due = preference.first_due(&invocation, &binding)?;
    if due.is_none() {
        let other = if previous.is_some_and(|operation| {
            operation.starts_with("__sys_raft_alarm_")
                || operation == crate::application::consensus::native_work::OPERATION
        }) {
            delivery()?.or(alarm()?)
        } else {
            alarm()?.or(delivery()?)
        };
        let due_binding = if preference == RecoveryScanPreference::Binding {
            None
        } else {
            binding()?
        };
        due = if previous_binding {
            other.or(due_binding)
        } else {
            due_binding.or(other)
        };
    }
    if due.is_none() && preference != RecoveryScanPreference::Invocation {
        due = invocation()?;
    }
    let next = if matches!(&due, Some(DueEffect::Invocation(_))) {
        None
    } else {
        match next_command(connection, scope) {
            Ok(next) => Some(next),
            Err(error)
                if error.downcast_ref::<CommandFailure>() == Some(&CommandFailure::Overloaded) =>
            {
                due = invocation()?;
                if due.is_none() {
                    return Err(error);
                }
                None
            }
            Err(error) => return Err(error),
        }
    };
    ensure!(
        due.is_none() || class.has_system_commands(),
        CommandFailure::CorruptState
    );
    Ok(EffectScan {
        next,
        due,
        _reservation: reservation,
    })
}

/// Read only the fixed-size allocator row. Maintenance must not discover or
/// decode pending effects merely to allocate its next private command identity.
pub(crate) fn next_command(
    connection: &rusqlite::Connection,
    scope: &cellar_logic::cell_group::CellHistory,
) -> Result<CommandId> {
    next_client_command(connection, super::system_client(scope)?)
}

pub(crate) fn next_client_command(
    connection: &rusqlite::Connection,
    client: ClientId,
) -> Result<CommandId> {
    let last:Option<Vec<u8>>=connection.query_row("SELECT CASE WHEN typeof(last_sequence)='blob' AND length(last_sequence)=8 THEN last_sequence ELSE NULL END FROM __sys_raft_clients WHERE client_id=?1",[client.bytes().as_slice()],|row|row.get(0)).optional()?;
    let last = last
        .map(|bytes| {
            bytes
                .try_into()
                .map(u64::from_be_bytes)
                .map_err(|_| CommandFailure::CorruptState)
        })
        .transpose()?
        .unwrap_or(0);
    Ok(CommandId::new(
        client,
        last.checked_add(1).ok_or(CommandFailure::Overloaded)?,
    )?)
}

/// Alternate adapter preference using the last committed private operation.
/// Placement, process restarts and the number of other cells do not affect it.
pub(crate) fn scan_connection_fair(
    connection: &rusqlite::Connection,
    scope: &cellar_logic::cell_group::CellHistory,
    class: &RaftClass,
    now: u64,
    binding_ready: bool,
    preference: RecoveryScanPreference,
    reservation: Permit,
) -> Result<EffectScan> {
    let client = super::system_client(scope)?;
    let previous: Option<String> = connection.query_row(
        "SELECT CASE WHEN typeof(r.operation)='text' AND length(CAST(r.operation AS BLOB)) BETWEEN 1 AND 128 THEN r.operation ELSE NULL END FROM __sys_raft_clients c JOIN __sys_raft_receipts r ON r.client_id=c.client_id AND r.sequence=c.last_sequence WHERE c.client_id=?1",
        [client.bytes().as_slice()], |row| row.get(0),
    ).optional()?;
    let compact = source_receipt_bank::latest_operation(connection, client)?;
    ensure!(
        previous.is_none() || compact.is_none(),
        CommandFailure::CorruptState
    );
    scan_connection(
        connection,
        scope,
        class,
        now,
        previous.as_deref().or(compact),
        (binding_ready, preference),
        reservation,
    )
}
