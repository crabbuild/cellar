// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The staged L0 cuts of a database, apart from its connections.

use crate::{ltx, ltx_file_path, ltx_level_dir, Result, TXID};
use std::path::{Path, PathBuf};

/// The local L0 files of one database.
///
/// A published cut never changes, so a reader needs no exclusive access to the
/// database. A cut can go away: its owner may remove it once a merged object
/// covers it, and a closed database takes the whole folder with it.
#[derive(Clone)]
pub struct StagedCuts {
    host: crate::LtxHost,
    meta_path: PathBuf,
}

impl StagedCuts {
    /// The cuts below this metadata folder. See [`super::Db::meta_path_for_path`].
    pub fn new(host: crate::LtxHost, meta_path: impl Into<PathBuf>) -> Self {
        Self {
            host,
            meta_path: meta_path.into(),
        }
    }

    /// Measure one staged cut on the handle used for the read. The caller must
    /// reserve the exact length before any payload is allocated.
    pub fn read_if(
        &self,
        txid: TXID,
        reserve: impl FnOnce(u64) -> bool,
    ) -> Result<Option<Vec<u8>>> {
        let path = ltx_file_path(&self.meta_path.to_string_lossy(), 0, txid, txid);
        let mut file = self.host.open(Path::new(&path))?;
        let len = file.file_len()?;
        if !reserve(len) {
            return Ok(None);
        }
        let size = usize::try_from(len).map_err(|_| std::io::Error::other("L0 too large"))?;
        let bytes = file.read_exact_at(0, size)?;
        if bytes.len() != size || file.file_len()? != len {
            return Err(std::io::Error::other("staged L0 changed during read").into());
        }
        Ok(Some(bytes))
    }

    /// The files that nothing needs once other objects cover `covered`, oldest
    /// first. The newest cut is never one of them, because the next capture and
    /// a reopened database both continue from it.
    pub fn redundant(&self, covered: TXID) -> Result<Vec<PathBuf>> {
        let folder = ltx_level_dir(&self.meta_path.to_string_lossy(), 0);
        let entries = match self.host.read_dir(Path::new(&folder)) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut cuts: Vec<_> = entries
            .into_iter()
            .filter_map(|entry| {
                let (_, last) = ltx::parse_filename(entry.file_name.to_str()?).ok()?;
                Some((last, entry.path))
            })
            .collect();
        cuts.sort_unstable();
        cuts.pop();
        let end = cuts.partition_point(|(last, _)| *last <= covered);
        cuts.truncate(end);
        Ok(cuts.into_iter().map(|(_, path)| path).collect())
    }
}
