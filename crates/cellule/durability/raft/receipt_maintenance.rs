// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded, read-only selection of expired receipt prefixes for a command's
//! existing private transaction. Scheduling cursors carry no mutation authority.
use super::execution::{storage, ExecutionError};
use super::receipts;
use cellule_logic::consensus::ClientId;
use rusqlite::{params, Connection};

/// Work bounds for opportunistic receipt maintenance near the receipt ceiling
/// and for expired stateless calls. Every contiguous client's latest receipt
/// remains protected. No client floor is removed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiptMaintenanceLimits {
    pub max_clients_per_command: usize,
    pub max_rows_per_command: usize,
}

impl Default for ReceiptMaintenanceLimits {
    fn default() -> Self {
        Self {
            max_clients_per_command: 8,
            max_rows_per_command: 128,
        }
    }
}

impl ReceiptMaintenanceLimits {
    pub(crate) fn validate(self) -> Result<(), ExecutionError> {
        if !(1..=64).contains(&self.max_clients_per_command)
            || !(1..=1024).contains(&self.max_rows_per_command)
        {
            return Err(ExecutionError::Invalid("receipt maintenance limits"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Prefix {
    client: ClientId,
    last: u64,
    floor: u64,
    through: u64,
}

#[derive(Debug)]
pub(super) struct Plan {
    now: u64,
    prefixes: Vec<Prefix>,
    pub next_cursor: Option<ClientId>,
    pub rows_removed: usize,
    reservations_removed: usize,
    pub clients_scanned: usize,
    pub rows_scanned: usize,
}

impl Plan {
    pub fn reclaimed_slots(&self) -> usize {
        self.rows_removed + self.reservations_removed
    }

    /// Apply only inside the same command transaction and captured input clock.
    /// The normal receipt check revalidates deadlines and contiguous floors.
    pub fn apply(&self, connection: &Connection, now: u64) -> Result<(), ExecutionError> {
        if now != self.now {
            return Err(ExecutionError::Invalid("receipt maintenance clock"));
        }
        if connection.is_autocommit() {
            return Err(ExecutionError::Invalid(
                "receipt maintenance requires transaction",
            ));
        }
        for prefix in &self.prefixes {
            if (prefix.through >= prefix.last && !receipts::stateless(prefix.client))
                || receipts::client(connection, prefix.client)? != Some((prefix.last, prefix.floor))
            {
                return Err(corrupt());
            }
            receipts::prune(connection, prefix.client, prefix.through, now)?;
        }
        Ok(())
    }
}

fn corrupt() -> ExecutionError {
    ExecutionError::Refused(cellule_logic::consensus::CommandFailure::CorruptState)
}

fn number(value: Vec<u8>) -> Result<u64, ExecutionError> {
    Ok(u64::from_be_bytes(value.try_into().map_err(|_| corrupt())?))
}

struct Client {
    id: ClientId,
    last: u64,
    floor: u64,
}

fn clients(
    connection: &Connection,
    cursor: Option<ClientId>,
    limit: usize,
) -> Result<Vec<Client>, ExecutionError> {
    let mut selected = Vec::with_capacity(limit);
    let after = cursor.map(|id| id.bytes());
    // Both ranges use the primary key and disjoint bounds. A wrapped scan
    // visits each identity at most once, including when the cursor disappeared.
    let sql = if after.is_some() {
        "SELECT client_id,last_sequence,expired_through,owner_reserved FROM __sys_raft_clients
         WHERE client_id>?1 ORDER BY client_id LIMIT ?2"
    } else {
        "SELECT client_id,last_sequence,expired_through,owner_reserved FROM __sys_raft_clients
         WHERE ?1 IS NULL ORDER BY client_id LIMIT ?2"
    };
    read_clients(
        connection,
        sql,
        after.as_ref().map(|id| id.as_slice()),
        limit,
        &mut selected,
    )?;
    if after.is_some() && selected.len() < limit {
        read_clients(
            connection,
            "SELECT client_id,last_sequence,expired_through,owner_reserved FROM __sys_raft_clients
             WHERE client_id<=?1 ORDER BY client_id LIMIT ?2",
            after.as_ref().map(|id| id.as_slice()),
            limit - selected.len(),
            &mut selected,
        )?;
    }
    Ok(selected)
}

fn read_clients(
    connection: &Connection,
    sql: &str,
    bound: Option<&[u8]>,
    limit: usize,
    selected: &mut Vec<Client>,
) -> Result<(), ExecutionError> {
    let mut statement = connection.prepare(sql).map_err(storage)?;
    let mut rows = statement
        .query(params![bound, limit as i64])
        .map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let id: Vec<u8> = row.get(0).map_err(storage)?;
        let id = ClientId::new(id.try_into().map_err(|_| corrupt())?).map_err(|_| corrupt())?;
        let last = number(row.get(1).map_err(storage)?)?;
        let floor = number(row.get(2).map_err(storage)?)?;
        receipts::validate_client_floor(connection, id, last, floor, row.get(3).map_err(storage)?)?;
        selected.push(Client { id, last, floor });
    }
    Ok(())
}

/// A hold blocks every prefix that reaches it. Find the longest free prefix of
/// the already scanned expired records, with bounded extra probes.
fn prunable_prefix(
    connection: &Connection,
    client: ClientId,
    expired: &[u64],
) -> Result<usize, ExecutionError> {
    let Some(last) = expired.last() else {
        return Ok(0);
    };
    if receipts::dependents_prunable(connection, client, *last)? {
        return Ok(expired.len());
    }
    let mut free = 0;
    let mut blocked = expired.len();
    while blocked - free > 1 {
        let candidate = free + (blocked - free) / 2;
        if receipts::dependents_prunable(connection, client, expired[candidate - 1])? {
            free = candidate;
        } else {
            blocked = candidate;
        }
    }
    Ok(free)
}

pub(super) fn plan(
    connection: &Connection,
    now: u64,
    limits: ReceiptMaintenanceLimits,
    cursor: Option<ClientId>,
) -> Result<Plan, ExecutionError> {
    limits.validate()?;
    let mut plan = Plan::new(now, cursor);
    for client in clients(connection, cursor, limits.max_clients_per_command)? {
        if plan.rows_scanned == limits.max_rows_per_command {
            break;
        }
        plan.next_cursor = Some(client.id);
        plan.scan(connection, limits, &client, false)?;
    }
    Ok(plan)
}

/// Stateless callers never return after their retry deadline, yet a busy cell
/// adds one receipt per call. Drop expired rows in batches long before the
/// ceiling, so the image and every scan of the table stay at the retry window's
/// size. The wait lets one command's batch cover many calls' pages. An open
/// invocation keeps its row, and every later one, for the pressure plan above.
const STATELESS_BATCH_MS: u64 = 15_000;

pub(super) fn plan_stateless(
    connection: &Connection,
    now: u64,
    limits: ReceiptMaintenanceLimits,
    cursor: Option<ClientId>,
) -> Result<Option<Plan>, ExecutionError> {
    if !receipts::stateless_expired(connection, now.saturating_sub(STATELESS_BATCH_MS))? {
        return Ok(None);
    }
    limits.validate()?;
    let id = crate::application::consensus::sql_ingress_identity::client();
    let (last, floor) = receipts::client(connection, id)?.ok_or_else(corrupt)?;
    let mut plan = Plan::new(now, cursor);
    plan.scan(connection, limits, &Client { id, last, floor }, true)?;
    Ok(Some(plan))
}

impl Plan {
    fn new(now: u64, cursor: Option<ClientId>) -> Self {
        Self {
            now,
            prefixes: Vec::new(),
            next_cursor: cursor,
            rows_removed: 0,
            reservations_removed: 0,
            clients_scanned: 0,
            rows_scanned: 0,
        }
    }

    fn scan(
        &mut self,
        connection: &Connection,
        limits: ReceiptMaintenanceLimits,
        client: &Client,
        settled: bool,
    ) -> Result<(), ExecutionError> {
        self.clients_scanned += 1;
        let stateless = receipts::stateless(client.id);
        let budget = limits.max_rows_per_command - self.rows_scanned;
        // A contiguous stream says how many rows precede its protected last one.
        let (end, maximum) = if stateless {
            (u64::MAX, budget)
        } else {
            let older = client.last.saturating_sub(client.floor).saturating_sub(1);
            (client.last, older.min(budget as u64) as usize)
        };
        if maximum == 0 {
            return Ok(());
        }
        let mut statement = connection
            .prepare(
                "SELECT sequence,retry_until,binding_recovery_pin,rpc_owner!=0 FROM __sys_raft_receipts
               WHERE client_id=?1 AND sequence>?2 AND sequence<?3
             UNION ALL
             SELECT sequence,substr(body,65,8),substr(body,73,1)>=X'80',0
               FROM __sys_raft_recovery_receipts
               WHERE client_id=?1 AND sequence>?2 AND sequence<?3 AND body!=zeroblob(73)
             ORDER BY sequence LIMIT ?4",
            )
            .map_err(storage)?;
        let mut rows = statement
            .query(params![
                client.id.bytes().as_slice(),
                client.floor.to_be_bytes().as_slice(),
                end.to_be_bytes().as_slice(),
                maximum as i64
            ])
            .map_err(storage)?;
        let mut expired = Vec::new();
        let mut retained = false;
        while let Some(row) = rows.next().map_err(storage)? {
            let sequence = number(row.get(0).map_err(storage)?)?;
            let deadline = number(row.get(1).map_err(storage)?)?;
            let pinned: bool = row.get(2).map_err(storage)?;
            let open: bool = row.get(3).map_err(storage)?;
            let previous = expired.last().copied().unwrap_or(client.floor);
            if !stateless && previous.checked_add(1) != Some(sequence) {
                return Err(corrupt());
            }
            self.rows_scanned += 1;
            if deadline >= self.now || pinned || (settled && open) {
                retained = true;
                break;
            }
            expired.push(sequence);
        }
        if !retained && !stateless && expired.len() != maximum {
            return Err(corrupt());
        }
        expired.truncate(prunable_prefix(connection, client.id, &expired)?);
        if let Some(through) = expired.last().copied() {
            self.rows_removed += expired.len();
            self.reservations_removed += connection
                .query_row(
                    "SELECT count(*) FROM __sys_raft_receipts
                     WHERE client_id=?1 AND sequence>?2 AND sequence<=?3 AND rpc_owner=1",
                    params![
                        client.id.bytes().as_slice(),
                        client.floor.to_be_bytes().as_slice(),
                        through.to_be_bytes().as_slice()
                    ],
                    |row| row.get::<_, usize>(0),
                )
                .map_err(storage)?;
            self.prefixes.push(Prefix {
                client: client.id,
                last: client.last,
                floor: client.floor,
                through,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "receipt_maintenance_tests.rs"]
mod tests;
