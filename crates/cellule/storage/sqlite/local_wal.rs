// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Give large local writers a head start on SQLite's automatic checkpoint.
//! A passive backfill is maintenance only. It neither supplies a durability
//! proof nor changes the writer's synchronous or autocheckpoint settings.
use rusqlite::{ffi, Connection, OpenFlags};
use std::sync::{Arc, Mutex, Weak};

// Leave room for several more blob writes before SQLite's 1000-frame
// fallback. Never queue behind other cells or a previous backfill.
const START: i32 = 600;
static WORKERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

#[derive(Default)]
pub(super) struct Backfill {
    running: Weak<Mutex<bool>>,
}

impl Drop for Backfill {
    fn drop(&mut self) {
        // Fence queued work and join any open file before the writer closes.
        // A worker never calls the actor or needs its connection.
        if let Some(active) = self.running.upgrade() {
            *active.lock().unwrap_or_else(|e| e.into_inner()) = false;
        }
    }
}

impl Backfill {
    fn request(&mut self, writer: &Connection) -> Option<crate::asyncrt::TaskHandle<()>> {
        if self.running.upgrade().is_some() || !due(writer) {
            return None;
        }
        let path = writer
            .path()
            .filter(|path| std::path::Path::new(path).is_absolute())?;
        let permit = WORKERS.try_acquire().ok()?;
        let path = path.to_owned();
        let active = Arc::new(Mutex::new(true));
        self.running = Arc::downgrade(&active);
        crate::asyncrt::try_blocking(move || {
            let _permit = permit;
            let open = active.lock().unwrap_or_else(|e| e.into_inner());
            if *open {
                // BUSY, shutdown, or an unavailable secondary connection all
                // leave checkpointing to the original writer as before.
                let _ = passive(&path);
            }
        })
        .ok()
    }
}

fn due(writer: &Connection) -> bool {
    if !writer.is_autocommit() {
        return false;
    }
    let (mut frames, mut copied) = (0, 0);
    // SAFETY: the actor owns this live handle. NOOP only samples counters
    // into two distinct stack locations and never runs a checkpoint.
    let result = unsafe {
        ffi::sqlite3_wal_checkpoint_v2(
            writer.handle(),
            c"main".as_ptr(),
            ffi::SQLITE_CHECKPOINT_NOOP,
            &mut frames,
            &mut copied,
        )
    };
    // SQLite triggers the writer's automatic checkpoint on the full WAL
    // length. A reader or concurrent commit can leave a small uncopied
    // tail after a passive pass. Until that tail is copied the writer
    // cannot restart the log, even if most frames are already backfilled.
    result == ffi::SQLITE_OK && frames >= START && (0..frames).contains(&copied)
}

fn passive(path: &str) -> rusqlite::Result<()> {
    // No creation, URI parameters, or shared cache. Only ordinary local
    // files qualify. Open the schema before asking SQLite to checkpoint.
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_PRIVATE_CACHE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    db.busy_timeout(std::time::Duration::ZERO)?;
    db.pragma_update(None, "synchronous", "NORMAL")?;
    db.query_row("PRAGMA main.wal_checkpoint(PASSIVE)", [], |_| Ok(()))
}

pub(crate) fn on_sync(scope: &str) {
    super::dbs(|dbs| {
        if let Some(cell) = dbs.borrow_mut().get_mut(scope) {
            if let Some(job) = cell
                .local_wal
                .as_mut()
                .and_then(|work| work.request(&cell.connection))
            {
                // The domain joins the task. Backfill fences its database
                // access if the activation is evicted before domain shutdown.
                job.detach();
            }
        }
    });
}

#[cfg(test)]
#[path = "local_wal_tests.rs"]
mod tests;
