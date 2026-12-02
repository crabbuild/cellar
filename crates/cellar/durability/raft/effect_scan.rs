// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Discover work only from the published committed image. Both adapters share
//! one client allocator, one metadata reservation and one owned scheduler turn.
use super::{alarm, outbox, RaftOutbox};
use crate::raft::invocation_settlement as invocation;
use crate::{application::consensus::RaftClass, raft::budget::Permit};
use anyhow::{ensure, Result};
use cellar_logic::consensus::{CommandFailure, CommandId, Durability};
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
    Invocation {
        key: invocation::Key,
        minimum: Durability,
    },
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
            Self::Invocation { minimum, .. } => Ok(*minimum),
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
                    pending.confirmation.is_none(),
                    CommandFailure::UnsupportedCapability
                );
                (
                    crate::storage::raft_binding_recovery::CLAIM.into(),
                    serde_json::to_vec(&pending.key)?,
                )
            }
            Self::Invocation { key, .. } => {
                (invocation::OPERATION.into(), serde_json::to_vec(key)?)
            }
            Self::Delivery { selected, .. } => {
                (outbox::CLAIM.into(), serde_json::to_vec(selected)?)
            }
        })
    }
}

pub(crate) struct EffectScan {
    pub next: CommandId,
    pub due: Option<DueEffect>,
    pub _reservation: Permit,
}

fn scan_connection(
    connection: &rusqlite::Connection,
    scope: &cellar_logic::cell_group::CellHistory,
    class: &RaftClass,
    now: u64,
    previous: Option<&str>,
    binding_ready: bool,
    reservation: Permit,
) -> Result<EffectScan> {
    let next = next_command(connection, scope)?;
    let client = next.client;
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
        let child = || -> Result<Option<DueEffect>> {
            if !class.has_binding_maintenance() {
                return Ok(None);
            }
            Ok(crate::storage::raft_binding_recovery::due(connection, now)?
                .map(|pending| DueEffect::Binding(Box::new(pending))))
        };
        let parent = || -> Result<Option<DueEffect>> {
            if !class.has_invocation_settlement() {
                return Ok(None);
            }
            Ok(invocation::due(connection, now)?
                .map(|(key, minimum)| DueEffect::Invocation { key, minimum }))
        };
        // Discovery and the eventual writer admission both exclude live frames.
        // Rediscovering one parent cannot starve a child's recovery obligation.
        if !binding_ready {
            return Ok(None);
        }
        if previous == Some(invocation::OPERATION) {
            match child()? {
                Some(work) => Ok(Some(work)),
                None => parent(),
            }
        } else {
            match parent()? {
                Some(work) => Ok(Some(work)),
                None => child(),
            }
        }
    };
    // Alternate existing work with binding recovery. A hot binding lane cannot
    // indefinitely starve alarms/outbox work in the same cell.
    let previous_binding:bool=connection.query_row("SELECT EXISTS(SELECT 1 FROM __sys_raft_receipts r JOIN __sys_raft_clients c ON r.client_id=c.client_id AND r.sequence=c.last_sequence WHERE c.client_id=?1 AND r.operation IN('__sys_raft_binding_claim','__sys_raft_binding_settle','__sys_raft_binding_confirm',?2))",rusqlite::params![client.bytes().as_slice(),invocation::OPERATION],|row|row.get(0))?;
    let other = if previous.is_some_and(|operation| {
        operation.starts_with("__sys_raft_alarm_")
            || operation == crate::application::consensus::native_work::OPERATION
    }) {
        delivery()?.or(alarm()?)
    } else {
        alarm()?.or(delivery()?)
    };
    let due = if previous_binding {
        other.or(binding()?)
    } else {
        binding()?.or(other)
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
    let client = super::system_client(scope)?;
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
    reservation: Permit,
) -> Result<EffectScan> {
    let client = super::system_client(scope)?;
    let previous: Option<String> = connection.query_row(
        "SELECT CASE WHEN typeof(r.operation)='text' AND length(CAST(r.operation AS BLOB)) BETWEEN 1 AND 128 THEN r.operation ELSE NULL END FROM __sys_raft_clients c JOIN __sys_raft_receipts r ON r.client_id=c.client_id AND r.sequence=c.last_sequence WHERE c.client_id=?1",
        [client.bytes().as_slice()], |row| row.get(0),
    ).optional()?;
    scan_connection(
        connection,
        scope,
        class,
        now,
        previous.as_deref(),
        binding_ready,
        reservation,
    )
}
