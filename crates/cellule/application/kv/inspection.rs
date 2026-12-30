// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Conditional operator edits share the namespace's revision and transaction.
use super::*;

/// How many revisions one write sets aside.
const BLOCK: i64 = 1024;

/// Revisions that the stored counter already covers and that no put has used.
#[derive(Default)]
pub(super) struct Revisions(std::ops::Range<i64>);

pub(super) fn raft_revision(
    history: &super::super::consensus::CellHistory,
    revision: i64,
) -> String {
    format!(
        "cg1:{}:{revision}",
        hex::encode(crate::raft::cell_groups::cell_image_history_digest(history))
    )
}

impl NamespaceCell {
    pub(super) fn revision(&self, revision: i64) -> Result<String> {
        if !self.storage.is_raft() {
            return Ok(revision.to_string());
        }
        let history = crate::storage::capture_raft_dispatch()?
            .ok_or(super::super::consensus::CommandFailure::UnsupportedCapability)?
            .source_history()?;
        Ok(raft_revision(&history, revision))
    }

    pub(super) fn observed_revision(
        &self,
        key: &str,
        at: i64,
    ) -> Result<(Option<String>, Option<i64>)> {
        let row = self
            .exec(
                "SELECT revision,expires_at FROM __sys_kv WHERE name=? AND (expires_at IS NULL OR expires_at>?)",
                &[key.to_string().into(), at.into()],
            )?
            .into_iter()
            .next();
        match row {
            Some(row) => Ok((
                Some(self.revision(integer(&row, "revision")?)?),
                optional_integer(&row, "expires_at")?,
            )),
            None => Ok((None, None)),
        }
    }

    /// Take the next revision inside the transaction that stores it.
    ///
    /// A revision only has to be new. The stored counter therefore moves on by
    /// a block at a time, and most puts change no page but their own. A new
    /// activation skips the rest of the old block. A Raft command keeps nothing
    /// in memory, because another replica can run the next one.
    pub(super) fn next_revision(&self, revisions: &mut Revisions) -> Result<i64> {
        if revisions.0.is_empty() {
            let block = if self.storage.is_raft() { 1 } else { BLOCK };
            let row = self
                .exec(
                    "INSERT INTO __sys_kv_meta(name,value) VALUES ('revision',?) ON CONFLICT(name) DO UPDATE SET value=value+excluded.value WHERE value<9223372036854775807-excluded.value RETURNING value",
                    &[block.into()],
                )?
                .into_iter()
                .next()
                .ok_or_else(|| error("namespace revision range exhausted"))?;
            let last = integer(&row, "value")?;
            revisions.0 = last - block + 1..last + 1;
        }
        revisions
            .0
            .next()
            .ok_or_else(|| error("namespace revision range exhausted"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::consensus::{
        CellHistory, CellId, ClusterId, IncarnationId, NamespaceId,
    };

    #[test]
    fn raft_revisions_distinguish_cells_with_the_same_incarnation() -> Result<()> {
        let cluster = ClusterId::new([1; 16])?;
        let namespace = NamespaceId::new([2; 16])?;
        let incarnation = IncarnationId::new([3; 16])?;
        let revision = |name| -> Result<_> {
            Ok(raft_revision(
                &CellHistory {
                    cluster,
                    namespace,
                    incarnation,
                    cell: CellId::new(name)?,
                },
                17,
            ))
        };
        let first = revision("__KV:first")?;
        let second = revision("__KV:second")?;
        assert_ne!(first, second);
        for revision in [first, second] {
            RevisionCondition {
                revision: Some(revision),
            }
            .validate()?;
        }
        Ok(())
    }
}
