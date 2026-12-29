// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Framework-owned binding state in the private Raft transaction.

use super::raft_binding_recovery::{RECOVERY_REFERENCE_BYTES, RECOVERY_REFERENCE_SLOT};
use super::*;
use crate::application::cell_bindings::{Intent, Route, Source};
use crate::application::consensus::{CellHistory, ClientId, CommandFailure, CommandId};
use crate::application::storage::RaftDispatch;
use crate::raft::execution::binding_seal::{PrepareRead, PrepareSource, TargetReceipt};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

#[cfg(test)]
#[path = "raft_bindings_tests.rs"]
mod tests;

/// The binding schema and the committed effect projection validate the same phases.
pub(crate) const MAX_INTENT_PHASE: u8 = 8;

pub(crate) fn install(connection: &Connection) -> Result<()> {
    // The intent stays in a rowid table. Its large body lives on the table's
    // leaf pages, and the parent identity and due indexes carry only keys.
    as_framework_sql(|| {
        // Parsing these definitions on every command costs more than finding
        // them, and a writer that has them needs nothing more.
        let present: i64 = connection.cached_row(
            "SELECT count(*) FROM sqlite_schema WHERE name IN ('__sys_raft_binding_intents',
             '__sys_raft_binding_due','__sys_raft_binding_lanes','__sys_raft_binding_sequences')",
            [],
            |row| row.get(0),
        )?;
        if present == 4 {
            return Ok(());
        }
        connection.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS __sys_raft_binding_intents(
          parent_client BLOB NOT NULL CHECK(typeof(parent_client)='blob' AND length(parent_client)=16),
          parent_sequence BLOB NOT NULL CHECK(typeof(parent_sequence)='blob' AND length(parent_sequence)=8),
          ordinal BLOB NOT NULL CHECK(typeof(ordinal)='blob' AND length(ordinal)=8),
          format INTEGER NOT NULL CHECK(format=1),fingerprint BLOB NOT NULL,body BLOB NOT NULL,
          phase INTEGER NOT NULL CHECK(typeof(phase)='integer' AND phase BETWEEN 0 AND {MAX_INTENT_PHASE}),selected BLOB,result_digest BLOB,
          next_at INTEGER NOT NULL CHECK(typeof(next_at)='integer' AND next_at>=0),
          recovery_receipt BLOB NOT NULL DEFAULT (zeroblob({RECOVERY_REFERENCE_SLOT})),reservation_arm BLOB,
          CHECK(typeof(recovery_receipt)='blob' AND
            ((phase IN(4,5) AND length(recovery_receipt) BETWEEN {RECOVERY_REFERENCE_BYTES} AND {RECOVERY_REFERENCE_SLOT})
            OR (phase NOT IN(4,5) AND recovery_receipt=zeroblob({RECOVERY_REFERENCE_SLOT})))),
          CHECK((phase=7 AND typeof(reservation_arm)='blob' AND reservation_arm=zeroblob(32))
            OR (phase IN(4,5,8) AND typeof(reservation_arm)='blob' AND length(reservation_arm)=32)
            OR (phase NOT IN(7,8) AND reservation_arm IS NULL)),
          PRIMARY KEY(parent_client,parent_sequence,ordinal));
         CREATE INDEX IF NOT EXISTS __sys_raft_binding_due ON __sys_raft_binding_intents(next_at,parent_client,parent_sequence,ordinal);
         CREATE TABLE IF NOT EXISTS __sys_raft_binding_lanes(
          epoch BLOB NOT NULL,lane INTEGER NOT NULL CHECK(lane BETWEEN 0 AND 63),
          sequence BLOB NOT NULL,busy INTEGER NOT NULL CHECK(busy IN(0,1)),
          PRIMARY KEY(epoch,lane)) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS __sys_raft_binding_sequences(
          destination BLOB PRIMARY KEY CHECK(typeof(destination)='blob' AND length(destination)=56),
          sequence BLOB NOT NULL CHECK(typeof(sequence)='blob' AND length(sequence)=8)) WITHOUT ROWID;",
    ))
    })?;
    Ok(())
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IntentWire {
    pub epoch: [u8; 16],
    pub lane: u64,
    pub serial: u64,
    pub source_cluster: [u8; 16],
    pub source_namespace: [u8; 16],
    pub source_group: [u8; 16],
    pub source_group_incarnation: [u8; 16],
    pub source_term: u64,
    pub source_durability: u8,
    pub deadline_unix_ms: u64,
    pub cluster: [u8; 16],
    pub namespace: [u8; 16],
    pub cell: String,
    pub schema: [u8; 32],
    pub operation: String,
    pub contract: [u8; 32],
    pub durability: u8,
    pub enroll: bool,
    pub candidate: [u8; 16],
    pub creation: [u8; 16],
    pub child_client: [u8; 16],
    pub child_sequence: u64,
    pub request_digest: [u8; 32],
    pub retry_until_ms: u64,
}

/// Prepare the durable intent and owned task admission in one synchronous
/// savepoint. A resolved target can open its reservation in this same source
/// checkpoint. The callback may enqueue work, never poll or dispatch it.
pub(crate) fn prepare<T>(
    source: &Source,
    route: Route,
    input: Vec<u8>,
    ordinal: u64,
    schedule: impl FnOnce(Intent, Option<PrepareRead>) -> Result<T>,
) -> Result<T> {
    command::with(|connection| as_framework_sql(|| {
        control(connection, "SAVEPOINT __sys_raft_binding_prepare")?;
        let result = (|| {
        let epoch = source.history.incarnation.bytes();
        let mut available = None;
        for lane in 0_u64..64 {
            let prior: Option<(Vec<u8>, bool)> = connection.query_row(
                "SELECT sequence,busy FROM __sys_raft_binding_lanes WHERE epoch=?1 AND lane=?2",
                rusqlite::params![epoch.as_slice(), lane], |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()?;
            let sequence = match prior {
                Some((_, true)) => continue,
                Some((bytes, false)) => {
                    let value = u64::from_be_bytes(bytes.as_slice().try_into()?);
                    let Some(value) = value.checked_add(1) else { continue; };
                    value
                }
                None => 1,
            };
            available = Some((lane, sequence));
            break;
        }
        let (lane, sequence) = available.ok_or(crate::application::consensus::CommandFailure::Overloaded)?;
        let mut intent = Intent::prepare(source, route, input, ordinal, lane, sequence)?;
        let destination = DestinationSequence::tentative(connection, epoch, lane, &intent.candidate)?;
        intent.child = CommandId::new(intent.child.client, destination.next)?;
        let claimed = connection.execute(
            "INSERT INTO __sys_raft_binding_lanes VALUES(?1,?2,?3,1) ON CONFLICT(epoch,lane) DO UPDATE SET sequence=excluded.sequence,busy=1 WHERE busy=0",
            rusqlite::params![epoch.as_slice(), lane, sequence.to_be_bytes().as_slice()],
        )?;
        ensure!(claimed == 1, CommandFailure::CommandConflict);
            let now = u64::try_from(crate::asyncrt::wall_ms()).map_err(|_| CommandFailure::Unavailable)?;
            let opened = stage_intent(connection, &intent, now)?;
            schedule(intent, opened)
        })();
        if result.is_ok() {
            if let Err(error) = control(connection, "RELEASE __sys_raft_binding_prepare") {
                command::poison(format!("binding intent release failed: {error}"));
                return Err(error.into());
            }
        } else if let Err(error) = control(connection, "ROLLBACK TO __sys_raft_binding_prepare; RELEASE __sys_raft_binding_prepare") {
            command::poison(format!("binding intent rollback failed: {error}"));
            return Err(error.into());
        }
        result
    })).ok_or_else(|| anyhow::anyhow!("cell binding has no active command"))?
}

fn stage_intent(connection: &Connection, intent: &Intent, now: u64) -> Result<Option<PrepareRead>> {
    let body = wire(intent)?;
    connection.execute(
        "INSERT INTO __sys_raft_binding_intents(parent_client,parent_sequence,ordinal,format,fingerprint,body,phase,selected,result_digest,next_at) VALUES(?1,?2,?3,1,?4,?5,0,NULL,NULL,?6)",
        rusqlite::params![intent.parent.client.bytes().as_slice(), intent.parent.sequence().to_be_bytes().as_slice(),
            intent.ordinal.to_be_bytes().as_slice(), intent.fingerprint.as_slice(), body, i64::try_from(intent.deadline_unix_ms)?],
    )?;
    if intent.enroll {
        Ok(None)
    } else {
        open_reservation_in(connection, intent, &intent.candidate, now).map(Some)
    }
}

pub(crate) fn select(intent: &mut Intent, history: &CellHistory) -> Result<()> {
    ensure!(
        history.cluster == intent.route.cluster
            && history.namespace == intent.route.namespace
            && history.cell == intent.route.cell,
        "cell binding resolution scope differs"
    );
    let prior = intent.child;
    let result = command::with(|connection| as_framework_sql(|| {
        control(connection, "SAVEPOINT __sys_raft_binding_select")?;
        let result = (|| {
            let destination = DestinationSequence::tentative(connection, intent.epoch, intent.lane, history)?;
            intent.child = CommandId::new(intent.child.client, destination.next)?;
            let changed = connection.execute(
                "UPDATE __sys_raft_binding_intents SET selected=?5,phase=2,body=?6
                 WHERE parent_client=?1 AND parent_sequence=?2 AND ordinal=?3 AND fingerprint=?4 AND format=1 AND phase=0
                 AND EXISTS (SELECT 1 FROM __sys_raft_binding_lanes WHERE epoch=?7 AND lane=?8 AND sequence=?9 AND busy=1)",
                rusqlite::params![intent.parent.client.bytes().as_slice(), intent.parent.sequence().to_be_bytes().as_slice(),
                    intent.ordinal.to_be_bytes().as_slice(), intent.fingerprint.as_slice(), history.incarnation.bytes().as_slice(),
                    wire(intent)?, intent.epoch.as_slice(), intent.lane, intent.serial.to_be_bytes().as_slice()],
            )?;
            ensure!(changed == 1, CommandFailure::CommandConflict);
            Ok(())
        })();
        if result.is_ok() {
            if let Err(error) = control(connection, "RELEASE __sys_raft_binding_select") {
                command::poison(format!("binding selection release failed: {error}"));
                return Err(error.into());
            }
        } else if let Err(error) = control(connection, "ROLLBACK TO __sys_raft_binding_select; RELEASE __sys_raft_binding_select") {
            command::poison(format!("binding selection rollback failed: {error}"));
            return Err(error.into());
        }
        result
    })).ok_or_else(|| anyhow::anyhow!("cell binding has no active command"))?;
    if result.is_err() {
        intent.child = prior;
    }
    result
}

/// Open the exact source intent for target reservation without consuming its
/// destination sequence. The owning RPC must prove this source checkpoint
/// before asking the target to reserve the returned identity.
pub(crate) fn open_reservation(
    dispatch: &RaftDispatch,
    intent: &Intent,
    history: &CellHistory,
) -> Result<PrepareRead> {
    require_intent_owner(dispatch, intent)?;
    let now = u64::try_from(crate::asyncrt::wall_ms()).map_err(|_| CommandFailure::Unavailable)?;
    command::with(|connection| {
        as_framework_sql(|| open_reservation_in(connection, intent, history, now))
    })
    .ok_or_else(|| anyhow::anyhow!(CommandFailure::Unavailable))?
}

/// Advance the destination counter only when this exact open intent has a
/// target reservation proof. The caller proves the resulting checkpoint
/// before presenting the returned arm to the target business writer.
pub(crate) fn arm_reservation(
    dispatch: &RaftDispatch,
    intent: &Intent,
    history: &CellHistory,
    receipt: &TargetReceipt,
) -> Result<PrepareRead> {
    let source = require_intent_owner(dispatch, intent)?;
    let schema = dispatch.source_schema()?;
    let now = u64::try_from(crate::asyncrt::wall_ms()).map_err(|_| CommandFailure::Unavailable)?;
    command::with(|connection| {
        as_framework_sql(|| {
            arm_reservation_in(
                connection,
                intent,
                history,
                (&source.history, schema),
                now,
                receipt,
            )
        })
    })
    .ok_or_else(|| anyhow::anyhow!(CommandFailure::Unavailable))?
}

fn require_intent_owner(dispatch: &RaftDispatch, intent: &Intent) -> Result<Source> {
    let source = dispatch.binding_source()?;
    ensure!(
        source.parent == intent.parent
            && source.history.incarnation.bytes() == intent.epoch
            && source.group == intent.source_group
            && source.term == intent.source_term
            && source.durability == intent.source_durability
            && source.deadline_unix_ms == Some(intent.deadline_unix_ms)
            && source.retry_until_ms == intent.retry_until_ms,
        CommandFailure::CommandConflict
    );
    Ok(source)
}

fn open_reservation_in(
    connection: &Connection,
    intent: &Intent,
    history: &CellHistory,
    now: u64,
) -> Result<PrepareRead> {
    use super::raft_binding_recovery::{read, Key};

    let destination = exact_reservation_destination(connection, intent, history, now)?;
    let key = Key {
        client: intent.parent.client.bytes(),
        sequence: intent.parent.sequence(),
        ordinal: intent.ordinal,
        fingerprint: intent.fingerprint,
    };
    let selected = history.incarnation.bytes();
    let body = wire(intent)?;
    reservation_savepoint(connection, || {
        let changed = connection.execute(
            "UPDATE __sys_raft_binding_intents SET phase=7,selected=?5,reservation_arm=zeroblob(32)
             WHERE parent_client=?1 AND parent_sequence=?2 AND ordinal=?3 AND fingerprint=?4 AND format=1 AND body=?6
             AND ((phase=0 AND selected IS NULL AND ?7) OR (phase=2 AND selected=?5))
             AND EXISTS (SELECT 1 FROM __sys_raft_binding_lanes WHERE epoch=?8 AND lane=?9 AND sequence=?10 AND busy=1)",
            rusqlite::params![key.client.as_slice(), key.sequence.to_be_bytes().as_slice(),
                key.ordinal.to_be_bytes().as_slice(), key.fingerprint.as_slice(), selected.as_slice(),
                body, history == &intent.candidate, intent.epoch.as_slice(), intent.lane, intent.serial.to_be_bytes().as_slice()],
        )?;
        ensure!(changed == 1, CommandFailure::CommandConflict);
        destination.reserve(connection)?;
        let (pending, phase) = read(connection, &key)?.ok_or(CommandFailure::CorruptState)?;
        ensure!(
            phase == 7 && pending.selected == Some(selected),
            CommandFailure::CorruptState
        );
        PrepareRead::from_pending(&pending)
    })
}

fn arm_reservation_in(
    connection: &Connection,
    intent: &Intent,
    history: &CellHistory,
    (source, schema): (&CellHistory, [u8; 32]),
    now: u64,
    receipt: &TargetReceipt,
) -> Result<PrepareRead> {
    use super::raft_binding_recovery::{read, Key};
    use crate::raft::execution::binding_seal::ExpectedSourceDecision;

    let destination = exact_reservation_destination(connection, intent, history, now)?;
    let key = Key {
        client: intent.parent.client.bytes(),
        sequence: intent.parent.sequence(),
        ordinal: intent.ordinal,
        fingerprint: intent.fingerprint,
    };
    let (pending, phase) = read(connection, &key)?.ok_or(CommandFailure::CommandConflict)?;
    ensure!(
        phase == 7 && pending.selected == Some(history.incarnation.bytes()),
        CommandFailure::CommandConflict
    );
    let mut prepared = PrepareRead::from_pending(&pending)?;
    let source_minimum = pending.body.source_durability;
    let arm = receipt.arm_digest(PrepareSource::new(
        source,
        schema,
        source_minimum,
        prepared.clone(),
    ))?;
    reservation_savepoint(connection, || {
        let changed = connection.execute(
            "UPDATE __sys_raft_binding_intents SET phase=8,reservation_arm=?7
             WHERE parent_client=?1 AND parent_sequence=?2 AND ordinal=?3 AND fingerprint=?4 AND format=1 AND body=?5
             AND phase=7 AND selected=?6 AND reservation_arm=zeroblob(32)
             AND EXISTS (SELECT 1 FROM __sys_raft_binding_lanes WHERE epoch=?8 AND lane=?9 AND sequence=?10 AND busy=1)",
            rusqlite::params![key.client.as_slice(), key.sequence.to_be_bytes().as_slice(),
                key.ordinal.to_be_bytes().as_slice(), key.fingerprint.as_slice(), wire(intent)?,
                history.incarnation.bytes().as_slice(), arm.as_slice(), intent.epoch.as_slice(),
                intent.lane, intent.serial.to_be_bytes().as_slice()],
        )?;
        ensure!(changed == 1, CommandFailure::CommandConflict);
        destination.advance(connection)?;
        prepared.expected = ExpectedSourceDecision::Armed(arm);
        Ok(prepared)
    })
}

fn exact_reservation_destination(
    connection: &Connection,
    intent: &Intent,
    history: &CellHistory,
    now: u64,
) -> Result<DestinationSequence> {
    ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
    ensure!(
        now < intent.deadline_unix_ms.min(intent.retry_until_ms),
        CommandFailure::CommandExpired
    );
    ensure!(
        history.cluster == intent.route.cluster
            && history.namespace == intent.route.namespace
            && history.cell == intent.route.cell,
        CommandFailure::WrongIncarnation
    );
    let destination = DestinationSequence::read(connection, intent.epoch, intent.lane, history)?;
    ensure!(
        destination.next == intent.child.sequence(),
        CommandFailure::CommandConflict
    );
    Ok(destination)
}

fn reservation_savepoint<T>(
    connection: &Connection,
    write: impl FnOnce() -> Result<T>,
) -> Result<T> {
    control(connection, "SAVEPOINT __sys_raft_binding_reservation")?;
    let result = write();
    let finished = if result.is_ok() {
        control(connection, "RELEASE __sys_raft_binding_reservation")
    } else {
        control(
            connection,
            "ROLLBACK TO __sys_raft_binding_reservation; RELEASE __sys_raft_binding_reservation",
        )
    };
    if let Err(error) = finished {
        command::poison(format!(
            "binding reservation savepoint cleanup failed: {error}"
        ));
        return Err(error.into());
    }
    result
}

pub(crate) fn complete(intent: &Intent, history: &CellHistory, result: &[u8]) -> Result<()> {
    use sha2::{Digest, Sha256};
    let digest: [u8; 32] = Sha256::digest(result).into();
    command::with_binding_completion(|connection| as_framework_sql(|| {
        control(connection, "SAVEPOINT __sys_raft_binding_complete")?;
        let result = (|| {
        let changed = connection.execute(
            "UPDATE __sys_raft_binding_intents SET phase=3,result_digest=?6,reservation_arm=NULL WHERE parent_client=?1 AND parent_sequence=?2 AND ordinal=?3 AND fingerprint=?4 AND format=1 AND phase=8 AND selected=?5",
            rusqlite::params![intent.parent.client.bytes().as_slice(), intent.parent.sequence().to_be_bytes().as_slice(),
                intent.ordinal.to_be_bytes().as_slice(), intent.fingerprint.as_slice(), history.incarnation.bytes().as_slice(), digest.as_slice()],
        )?;
        ensure!(changed == 1, "cell binding completion is stale");
        let released = connection.execute(
            "UPDATE __sys_raft_binding_lanes SET busy=0 WHERE epoch=?1 AND lane=?2 AND sequence=?3 AND busy=1",
            rusqlite::params![intent.epoch.as_slice(), intent.lane, intent.serial.to_be_bytes().as_slice()],
        )?;
        ensure!(released == 1, "cell binding lane is stale");
        Ok(())
        })();
        if result.is_ok() {
            if let Err(error) = control(connection, "RELEASE __sys_raft_binding_complete") {
                command::poison(format!("binding completion release failed: {error}"));
                return Err(error.into());
            }
        } else if let Err(error) = control(connection, "ROLLBACK TO __sys_raft_binding_complete; RELEASE __sys_raft_binding_complete") {
            command::poison(format!("binding completion rollback failed: {error}"));
            return Err(error.into());
        }
        result
    })).ok_or_else(|| anyhow::anyhow!("cell binding has no active command"))?
}

pub(crate) fn clear_resolved(connection: &Connection, parent: CommandId) -> Result<()> {
    as_framework_sql(|| {
        if present(connection)? {
            connection.cached_execute("DELETE FROM __sys_raft_binding_intents WHERE parent_client=?1 AND parent_sequence=?2 AND phase=3 AND format=1",
                rusqlite::params![parent.client.bytes().as_slice(), parent.sequence().to_be_bytes().as_slice()])?;
        }
        Ok(())
    })
}

/// A parent whose receipt has expired can no longer finish its own cleanup.
/// Completed children can be removed with the floor. Other phases still
/// belong to the binding recovery owner.
pub(crate) fn prune_resolved(
    connection: &Connection,
    client: ClientId,
    through: u64,
) -> Result<()> {
    as_framework_sql(|| {
        if present(connection)? {
            connection.execute(
                "DELETE FROM __sys_raft_binding_intents
                 WHERE parent_client=?1 AND parent_sequence<=?2 AND phase=3 AND format=1",
                rusqlite::params![client.bytes().as_slice(), through.to_be_bytes().as_slice()],
            )?;
        }
        Ok(())
    })
}

pub(crate) fn check_clear(connection: &Connection) -> Result<()> {
    as_framework_sql(|| {
        if present(connection)? {
            // Phase 5 is already logically settled, just as phase 3 is a
            // completed child. Its remaining row owns receipt-proof/GC work;
            // it can never authorize another target business dispatch.
            let pending: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM __sys_raft_binding_intents WHERE phase NOT IN(3,5) OR format!=1)", [], |row| row.get(0))?;
            ensure!(
                !pending,
                crate::application::consensus::CommandFailure::Unavailable
            );
        }
        Ok(())
    })
}

fn present(connection: &Connection) -> rusqlite::Result<bool> {
    connection.cached_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='__sys_raft_binding_intents')",
        [],
        |row| row.get(0),
    )
}

pub(crate) fn cell_name(connection: &Connection, incoming: Option<&str>) -> Result<Option<String>> {
    as_framework_sql(|| {
        let present: bool = connection.cached_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='__sys_raft_cell_name')",
            [],
            |row| row.get(0),
        )?;
        let prior: Option<(u32, String)> = if present {
            connection
                .cached_row(
                    "SELECT format,name FROM __sys_raft_cell_name WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?
        } else {
            None
        };
        if let Some((format, name)) = prior {
            ensure!(
                format == 1 && name.len() <= 1024,
                "invalid Raft cell name state"
            );
            ensure!(
                incoming.is_none_or(|value| value == name),
                "Raft cell name conflict"
            );
            return Ok(Some(name));
        }
        let Some(name) = incoming else {
            return Ok(None);
        };
        ensure!(name.len() <= 1024, "cell routing name exceeds its bound");
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS __sys_raft_cell_name(id INTEGER PRIMARY KEY CHECK(id=1),format INTEGER NOT NULL CHECK(format=1),name TEXT NOT NULL)",
        )?;
        connection.execute("INSERT INTO __sys_raft_cell_name VALUES(1,1,?1)", [name])?;
        Ok(Some(name.to_owned()))
    })
}

// The authorizer grants transaction control independently from access to the
// framework tables. Only these fixed savepoint statements receive that grant.
fn control(connection: &Connection, statement: &'static str) -> rusqlite::Result<()> {
    as_storage_transaction(|| connection.execute_batch(statement))
}

const MAX_DESTINATION_LANES: u64 = 65_536;

/// Store the source scope and exact target history in a fixed-width key so
/// the destination row fits on the smallest SQLite page.
pub(super) fn destination_key(epoch: [u8; 16], lane: u64, history: &CellHistory) -> [u8; 56] {
    let mut key = [0; 56];
    key[..16].copy_from_slice(&epoch);
    key[16..24].copy_from_slice(&lane.to_be_bytes());
    key[24..].copy_from_slice(&crate::raft::cell_groups::cell_image_history_digest(
        history,
    ));
    key
}

pub(super) struct DestinationSequence {
    key: [u8; 56],
    previous: Option<[u8; 8]>,
    next: u64,
}

impl DestinationSequence {
    /// Identify the next destination sequence without publishing it.
    fn tentative(
        connection: &Connection,
        epoch: [u8; 16],
        lane: u64,
        history: &CellHistory,
    ) -> Result<Self> {
        let destination = Self::read(connection, epoch, lane, history)?;
        ensure!(
            destination.previous != Some([0; 8]),
            CommandFailure::CorruptState
        );
        Ok(destination)
    }

    fn read(
        connection: &Connection,
        epoch: [u8; 16],
        lane: u64,
        history: &CellHistory,
    ) -> Result<Self> {
        let key = destination_key(epoch, lane, history);
        let previous: Option<Vec<u8>> = connection
            .query_row(
                "SELECT sequence FROM __sys_raft_binding_sequences WHERE destination=?1",
                [key.as_slice()],
                |row| row.get(0),
            )
            .optional()?;
        let previous: Option<[u8; 8]> = previous
            .map(|bytes| bytes.try_into().map_err(|_| CommandFailure::CorruptState))
            .transpose()?;
        let next = match previous {
            Some(bytes) => {
                let prior = u64::from_be_bytes(bytes);
                prior.checked_add(1).ok_or(CommandFailure::Overloaded)?
            }
            None => 1,
        };
        Ok(Self {
            key,
            previous,
            next,
        })
    }

    /// Fund a vacant predecessor before a target can reserve its sequence.
    /// Zero occupies the destination slot while the source lane remains busy.
    fn reserve(self, connection: &Connection) -> Result<()> {
        ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
        ensure!(
            self.previous != Some([0; 8]),
            CommandFailure::CommandConflict
        );
        if self.previous.is_some() {
            return Ok(());
        }
        let count: u64 = connection.query_row(
            "SELECT COUNT(*) FROM __sys_raft_binding_sequences",
            [],
            |row| row.get(0),
        )?;
        ensure!(count < MAX_DESTINATION_LANES, CommandFailure::Overloaded);
        let changed = connection.execute(
            "INSERT INTO __sys_raft_binding_sequences VALUES(?1,zeroblob(8))
             ON CONFLICT(destination) DO NOTHING",
            [self.key.as_slice()],
        )?;
        ensure!(changed == 1, CommandFailure::CommandConflict);
        Ok(())
    }

    /// Publish the successor without allocating a destination row.
    fn advance(self, connection: &Connection) -> Result<()> {
        ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
        let previous = self.previous.ok_or(CommandFailure::CommandConflict)?;
        let changed = connection.execute(
            "UPDATE __sys_raft_binding_sequences SET sequence=?2
             WHERE destination=?1 AND sequence=?3",
            rusqlite::params![
                self.key.as_slice(),
                self.next.to_be_bytes().as_slice(),
                previous.as_slice()
            ],
        )?;
        ensure!(changed == 1, CommandFailure::CommandConflict);
        Ok(())
    }

    /// Pre-arm settlement releases a slot that never committed a sequence.
    pub(super) fn release_unarmed(self, connection: &Connection) -> Result<()> {
        ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
        if self.previous == Some([0; 8]) {
            let changed = remove_destination(connection, self.key, 0)?;
            ensure!(changed == 1, CommandFailure::CommandConflict);
        }
        Ok(())
    }
}

fn remove_destination(
    connection: &Connection,
    key: [u8; 56],
    sequence: u64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "DELETE FROM __sys_raft_binding_sequences WHERE destination=?1 AND sequence=?2",
        rusqlite::params![key.as_slice(), sequence.to_be_bytes().as_slice()],
    )
}

pub(super) fn release_lost_candidate(
    connection: &Connection,
    body: &IntentWire,
    history: &CellHistory,
) -> Result<()> {
    ensure!(!connection.is_autocommit(), CommandFailure::CorruptState);
    let changed = remove_destination(
        connection,
        destination_key(body.epoch, body.lane, history),
        1,
    )?;
    ensure!(changed == 1, CommandFailure::CorruptState);
    Ok(())
}

/// A proved reservation-open image must contain the exact funded predecessor.
pub(super) fn reserved_destination(
    connection: &Connection,
    body: &IntentWire,
    history: &CellHistory,
) -> Result<DestinationSequence> {
    let destination = DestinationSequence::read(connection, body.epoch, body.lane, history)?;
    ensure!(
        destination.previous.is_some() && destination.next == body.child_sequence,
        CommandFailure::CorruptState
    );
    Ok(destination)
}

fn wire(intent: &Intent) -> Result<Vec<u8>> {
    use crate::application::consensus::Durability;
    let durability = |value| match value {
        Durability::Quorum => 1,
        Durability::S3 => 2,
    };
    Ok(serde_json::to_vec(&IntentWire {
        epoch: intent.epoch,
        lane: intent.lane,
        serial: intent.serial,
        source_cluster: intent.source_group.cluster.bytes(),
        source_namespace: intent.source_group.namespace.bytes(),
        source_group: intent.source_group.group.bytes(),
        source_group_incarnation: intent.source_group.incarnation.bytes(),
        source_term: intent.source_term,
        source_durability: durability(intent.source_durability),
        deadline_unix_ms: intent.deadline_unix_ms,
        cluster: intent.route.cluster.bytes(),
        namespace: intent.route.namespace.bytes(),
        cell: intent.route.cell.as_str().to_owned(),
        schema: intent.route.schema,
        operation: intent.route.contract.operation.clone(),
        contract: intent.route.contract.digest,
        durability: durability(intent.route.durability),
        enroll: intent.enroll,
        candidate: intent.candidate.incarnation.bytes(),
        creation: intent.creation.bytes(),
        child_client: intent.child.client.bytes(),
        child_sequence: intent.child.sequence(),
        request_digest: crate::application::consensus::command_request_digest(&intent.input),
        retry_until_ms: intent.retry_until_ms,
    })?)
}
