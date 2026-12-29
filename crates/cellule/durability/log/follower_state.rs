// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Integrity and identity for the independent acknowledged-range/seal barrier.
use super::{validate_log_leader, FollowerState};
use sha2::{Digest, Sha256};
use std::path::Path;

#[cfg(test)]
#[path = "follower_state_tests.rs"]
mod tests;

const MAX_BYTES: usize = 4096;

/// The journal file whose records follow a state, and the chain before the
/// first of them.
#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JournalStart {
    pub(super) file: usize,
    pub(super) chain: [u8; 32],
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    format: u32,
    leader: String,
    node: String,
    state: FollowerState,
    // Journal names are meaningful only after this independent barrier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    journal: Option<JournalStart>,
    checksum: String,
}

fn checksum(
    leader: &str,
    node: &str,
    state: FollowerState,
    journal: Option<JournalStart>,
) -> anyhow::Result<String> {
    validate_log_leader(leader)?;
    anyhow::ensure!(
        leader.len() <= 1024 && !node.is_empty() && node.len() <= 1024,
        "invalid follower state identity length"
    );
    anyhow::ensure!(
        state.base <= state.end && (state.fragment_epoch != 0 || state.base == 0 && state.end == 0),
        "invalid follower state range"
    );
    let mut hash = Sha256::new();
    hash.update(b"cellule-follower-state\0");
    hash.update(1_u32.to_le_bytes());
    for identity in [leader, node] {
        hash.update((identity.len() as u32).to_le_bytes());
        hash.update(identity.as_bytes());
    }
    for number in [state.fragment_epoch, state.base, state.end, state.sealed_to] {
        hash.update(number.to_le_bytes());
    }
    if let Some(JournalStart { file, chain }) = journal {
        anyhow::ensure!(file < 2, "invalid follower journal file");
        hash.update(b"chained-journal-1");
        hash.update([file as u8]);
        hash.update(chain);
    }
    Ok(format!("{:x}", hash.finalize()))
}

#[cfg(test)]
pub(super) fn encode(leader: &str, node: &str, state: FollowerState) -> anyhow::Result<Vec<u8>> {
    encode_checkpoint(leader, node, state, None)
}

pub(super) fn encode_checkpoint(
    leader: &str,
    node: &str,
    state: FollowerState,
    journal: Option<JournalStart>,
) -> anyhow::Result<Vec<u8>> {
    let bytes = serde_json::to_vec(&Record {
        format: 1,
        leader: leader.to_owned(),
        node: node.to_owned(),
        state,
        journal,
        checksum: checksum(leader, node, state, journal)?,
    })?;
    anyhow::ensure!(
        bytes.len() <= MAX_BYTES,
        "follower state exceeds format bound"
    );
    Ok(bytes)
}

pub(super) fn decode(
    bytes: &[u8],
    leader: &str,
    node: &str,
) -> anyhow::Result<(FollowerState, Option<JournalStart>)> {
    anyhow::ensure!(
        bytes.len() <= MAX_BYTES,
        "follower state exceeds format bound"
    );
    let record: Record = serde_json::from_slice(bytes)?;
    anyhow::ensure!(
        record.format == 1,
        "unsupported follower state format; recreate development state"
    );
    anyhow::ensure!(
        record.leader == leader && record.node == node,
        "follower state identity mismatch"
    );
    anyhow::ensure!(
        record.checksum == checksum(leader, node, record.state, record.journal)?,
        "follower state checksum mismatch"
    );
    Ok((record.state, record.journal))
}

pub(super) fn read(
    filesystem: &dyn cellule_ltx::FileSystem,
    path: &Path,
) -> anyhow::Result<Option<Vec<u8>>> {
    super::follower_file::read(filesystem, path, MAX_BYTES, "follower state")
}

pub(super) fn load(
    filesystem: &dyn cellule_ltx::FileSystem,
    path: &Path,
    leader: &str,
    node: &str,
) -> anyhow::Result<Option<(FollowerState, Option<JournalStart>)>> {
    read(filesystem, path)?
        .map(|bytes| decode(&bytes, leader, node))
        .transpose()
}
