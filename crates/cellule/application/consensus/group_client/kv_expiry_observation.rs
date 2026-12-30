// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A bounded qualification witness for autonomous KV expiry.

use super::{names::DiscoveryCredit, QueryOptions, RaftCells};
use crate::raft::{cell_groups::CellReadConsistency, completion::RuntimeError};
use anyhow::{ensure, Context as _, Result};
use cellule_logic::{cell_group::GroupHistory, kv::MAX_KEY_BYTES};
use rusqlite::{Connection, OptionalExtension as _};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// The stored row state before wall-clock filtering.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KvExpiryRow {
    Absent,
    Permanent,
    ExpiresAt(i64),
}

/// Three row states in input order from one quorum-selected committed image.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KvExpiryWitness {
    pub index: u64,
    pub term: u64,
    pub cutoff_ms: Option<i64>,
    pub rows: [KvExpiryRow; 3],
}

/// Inspect one enrolled KV cell on its local leader without invoking a
/// business read, sampling wall time or advancing the expiry cutoff.
pub async fn kv_expiry_witness(
    cells: &RaftCells,
    history: GroupHistory,
    scope: &str,
    keys: [String; 3],
    timeout: Duration,
) -> Result<KvExpiryWitness> {
    let (class, identity) = scope.split_once(':').context("KV expiry witness scope")?;
    ensure!(
        class == crate::deploy::KV_CLASS
            && identity.len() == 64
            && identity.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid KV expiry witness scope"
    );
    ensure!(
        keys.iter()
            .all(|key| !key.is_empty() && key.len() <= MAX_KEY_BYTES)
            && keys[0] != keys[1]
            && keys[0] != keys[2]
            && keys[1] != keys[2],
        "KV expiry witness requires three distinct bounded keys"
    );
    let (deadline, memory) = cells.metadata_admission(timeout, 8192 + 3 * MAX_KEY_BYTES)?;
    let core = &cells.handle.core;
    let route = core.host.sql_ingress_route(scope, "__kvPut", &core.log)?;
    ensure!(
        route.cluster == history.cluster && route.namespace == history.namespace,
        "KV expiry witness namespace"
    );
    let cell = match route.history_hint {
        Some(cell) => cell,
        None => {
            let remaining = deadline
                .checked_sub(cells.handle.domain.mono_ms()?)
                .filter(|remaining| *remaining != 0)
                .ok_or(RuntimeError::DeadlineExceeded)?;
            cells
                .locate_resource_history(
                    route.cluster,
                    route.namespace,
                    route.cell.clone(),
                    QueryOptions {
                        timeout: Duration::from_millis(remaining),
                        ..QueryOptions::default()
                    },
                    false,
                    DiscoveryCredit::Admitted,
                )
                .await?
                .ok_or(RuntimeError::NotFound)?
        }
    };
    let options = core.host.cell(cell.clone())?.kv_expiry_witness_options()?;
    let authority = core
        .runtime
        .read_authority(history, cell, CellReadConsistency::Linearizable, deadline)
        .await?;
    let barrier = authority.barrier().ok_or(RuntimeError::NotReady)?;
    ensure!(
        authority.is_local_leader_read()
            && authority.route().history == history
            && authority.route().schema_digest == route.schema,
        RuntimeError::NotReady
    );
    let index = authority.applied().index.get();
    let term = barrier.term.get();
    let keys = keys.map(String::into_boxed_str);
    let selected = core
        .resources
        .sql
        .query(options, authority, move |image, _version| {
            let _memory = memory;
            let (cutoff_ms, rows) = read_expiry(image.connection(), &keys)?;
            Ok(serde_json::to_vec(&KvExpiryWitness {
                index,
                term,
                cutoff_ms,
                rows,
            })?)
        })
        .await?;
    Ok(serde_json::from_slice(selected.result())?)
}

fn read_expiry(
    database: &Connection,
    keys: &[Box<str>; 3],
) -> Result<(Option<i64>, [KvExpiryRow; 3])> {
    let cutoff_ms = database
        .query_row(
            "SELECT value FROM __sys_kv_meta WHERE name='expiry-cutoff'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    ensure!(
        cutoff_ms.is_none_or(|cutoff| cutoff >= 0),
        "invalid KV expiry cutoff"
    );
    let mut row_query = database.prepare("SELECT expires_at FROM __sys_kv WHERE name=?")?;
    let mut rows = [KvExpiryRow::Absent; 3];
    for (key, row) in keys.iter().zip(&mut rows) {
        *row = match row_query
            .query_row([key.as_ref()], |row| row.get::<_, Option<i64>>(0))
            .optional()?
        {
            None => KvExpiryRow::Absent,
            Some(None) => KvExpiryRow::Permanent,
            Some(Some(expiry_ms)) => {
                ensure!(expiry_ms >= 0, "invalid KV row expiry");
                KvExpiryRow::ExpiresAt(expiry_ms)
            }
        };
    }
    Ok((cutoff_ms, rows))
}
