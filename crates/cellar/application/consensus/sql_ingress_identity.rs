// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Stateless calls share one persistent client per database. Each call mints its
//! own time-ordered sequence, so no call reads the stream before it writes. A
//! consumed fingerprint can prove a competing request owns a sequence. Missing
//! or pruned receipts never establish that a submitted request cannot commit.

use anyhow::{ensure, Result};
use cellar_logic::consensus::{ClientId, CommandId};
use rand::RngCore as _;
use rusqlite::{Connection, OptionalExtension};

pub(super) const OPERATION: &str = "__sqlIngressSequence";

pub(super) fn native_digest() -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(b"cellar-native-cell-ingress-sequence-1").into()
}

const CLIENT: [u8; 16] = *b"SQLIngressLane01";

/// Random low bits separate calls minted in one millisecond. The clock keeps 42
/// bits, so a sequence also fits a signed 64-bit integer.
const TIE_BITS: u32 = 21;

pub(crate) fn client() -> ClientId {
    ClientId::new(CLIENT).expect("nonzero compiled SQL ingress identity")
}

/// Name one new call. Equal sequences are possible but harmless: the receipt's
/// fingerprint refuses the second call, which then proves the conflict and mints
/// again. Order follows the clock only so receipts expire in sequence order.
pub(crate) fn mint() -> Result<CommandId> {
    let clock = u64::try_from(crate::asyncrt::wall_ms())?;
    let tie = crate::asyncrt::rng("stateless-ingress-sequence").next_u64() >> (64 - TIE_BITS);
    Ok(CommandId::new(client(), sequence(clock, tie)?)?)
}

fn sequence(clock_ms: u64, tie: u64) -> Result<u64> {
    ensure!(
        clock_ms != 0 && clock_ms < 1 << (63 - TIE_BITS) && tie < 1 << TIE_BITS,
        super::CommandFailure::Unavailable
    );
    Ok(clock_ms << TIE_BITS | tie)
}

/// The request fingerprint committed at one exact sequence, if any.
pub(crate) struct Observation(Option<[u8; 32]>);

impl Observation {
    pub fn decode(input: &[u8]) -> Result<Self> {
        Ok(Self(match input {
            [0] => None,
            [1, digest @ ..] => Some(digest.try_into()?),
            _ => anyhow::bail!("SQL sequence reply marker"),
        }))
    }

    /// The observation must come from a fresh quorum query of the selected
    /// history. This proof never authorizes retry of an absent/unknown request.
    pub fn consumed_other(&self, fingerprint: [u8; 32]) -> bool {
        self.0.is_some_and(|actual| actual != fingerprint)
    }
}

pub(crate) fn observe(
    connection: &Connection,
    cell_sequence: u64,
    input: &[u8],
) -> Result<Vec<u8>> {
    let sequence = u64::from_be_bytes(input.try_into()?);
    ensure!(sequence != 0, super::CommandFailure::CorruptState);
    let tables: u8 = connection.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('__sys_raft_clients','__sys_raft_receipts','__sys_raft_recovery_receipts')",
        [], |row| row.get(0),
    )?;
    if tables == 0 && cell_sequence == 1 {
        return Ok(vec![0]);
    }
    ensure!(tables == 3, super::CommandFailure::CorruptState);
    let consumed: Option<[u8; 32]> = connection
        .query_row(
            "SELECT request_digest FROM __sys_raft_receipts WHERE client_id=?1 AND sequence=?2",
            rusqlite::params![CLIENT.as_slice(), sequence.to_be_bytes().as_slice()],
            |row| row.get(0),
        )
        .optional()?;
    let mut output = vec![u8::from(consumed.is_some())];
    output.extend(consumed.into_iter().flatten());
    Ok(output)
}

#[cfg(test)]
#[path = "sql_ingress_identity_tests.rs"]
mod tests;
