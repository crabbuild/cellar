// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Zero-filled files that the engine's new log files are made from.
//!
//! Appending into one changes no file length, so flushing the log needs no
//! filesystem metadata commit. A spare is written and synced off the storage
//! worker, and renamed into the log when the engine rotates.

use crate::asyncrt::DomainToken;
use cellar_ltx::FileSystem;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const CHUNK_BYTES: u64 = 1024 * 1024;
/// Bounds the files removed at open; a process leaves at most one behind.
const MAX_LEFTOVERS: usize = 64;

pub(super) struct SpareFiles {
    shared: Arc<Shared>,
    domain: DomainToken,
}

struct Shared {
    filesystem: Arc<dyn FileSystem>,
    directory: PathBuf,
    bytes: u64,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    made: u64,
    ready: Option<PathBuf>,
    /// A fill is queued or running.
    filling: bool,
    /// Disconnects when the fill now writing returns.
    writing: Option<mpsc::Receiver<()>>,
    closed: bool,
}

impl SpareFiles {
    /// Own `directory`, which must be on the log's filesystem.
    pub(super) fn open(
        filesystem: Arc<dyn FileSystem>,
        directory: PathBuf,
        bytes: u64,
        domain: DomainToken,
    ) -> io::Result<Self> {
        filesystem.create_dir_all(&directory)?;
        // A leftover may be partly written, so none is used again.
        for entry in filesystem.read_dir_iter(&directory)?.take(MAX_LEFTOVERS) {
            filesystem.remove_file(&entry?.path)?;
        }
        Ok(Self {
            shared: Arc::new(Shared {
                filesystem,
                directory,
                bytes,
                state: Mutex::default(),
            }),
            domain,
        })
    }

    /// A ready spare, which the caller moves away.
    pub(super) fn take(&self) -> Option<PathBuf> {
        self.shared.state().ready.take()
    }

    /// Fill a spare on another thread, unless one is ready or being filled.
    pub(super) fn fill(&self) {
        let path = {
            let mut state = self.shared.state();
            if state.ready.is_some() || state.filling {
                return;
            }
            state.filling = true;
            state.made += 1;
            self.shared.directory.join(format!("spare-{}", state.made))
        };
        let shared = self.shared.clone();
        // A closing domain refuses the work, and the log appends as before.
        if self.domain.blocking(move || shared.fill(path)).is_err() {
            self.shared.state().filling = false;
        }
    }
}

impl Drop for SpareFiles {
    fn drop(&mut self) {
        // No fill writes after this returns. A queued one is not waited for:
        // it may need the thread that is dropping the log.
        let writing = {
            let mut state = self.shared.state();
            state.closed = true;
            state.writing.take()
        };
        if let Some(finished) = writing {
            let _ = finished.recv();
        }
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn fill(&self, path: PathBuf) {
        // Dropped on every return, which releases a waiting `Drop`.
        let (_writing, finished) = mpsc::channel::<()>();
        {
            let mut state = self.state();
            if state.closed {
                return;
            }
            state.writing = Some(finished);
        }
        let written = self.write_zeros(&path);
        if let Err(error) = &written {
            tracing::warn!(%error, "could not prepare a zero-filled Raft log file");
            let _ = self.filesystem.remove_file(&path);
        }
        let mut state = self.state();
        state.filling = false;
        state.ready = written.is_ok().then_some(path);
    }

    fn write_zeros(&self, path: &Path) -> io::Result<()> {
        let mut file = self.filesystem.create_new(path)?;
        let zeros = vec![0; CHUNK_BYTES.min(self.bytes) as usize];
        let mut written = 0;
        while written < self.bytes {
            let length = (self.bytes - written).min(zeros.len() as u64);
            file.write_all_at(written, &zeros[..length as usize])?;
            written += length;
        }
        file.sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellar_ltx::DirectFileSystem;

    #[test]
    fn a_queued_fill_neither_blocks_the_drop_nor_writes() -> anyhow::Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?;
        let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
        let token = domain
            .services()
            .domain_token()
            .ok_or_else(|| anyhow::anyhow!("no domain token"))?;
        let root = tempfile::tempdir()?;
        let directory = root.path().join("log-spare");
        let spares_in = directory.clone();
        // The owner holds the only blocking thread, so its fill stays queued.
        let owner = domain.blocking(move || {
            let spares = SpareFiles::open(Arc::new(DirectFileSystem), spares_in, 4096, token)?;
            spares.fill();
            drop(spares);
            io::Result::Ok(())
        })?;
        runtime.block_on(owner)??;
        runtime.block_on(domain.shutdown());
        assert!(DirectFileSystem.read_dir_iter(&directory)?.next().is_none());
        Ok(())
    }
}
