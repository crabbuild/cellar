// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Pre-sync large relation files that PostgreSQL has already written.
//! This is opportunistic. Only PostgreSQL performs WAL ordering and
//! checkpoints. No maintenance completion constitutes a durability proof.

use super::{admission::Admission, collection::Cursor};
use crate::asyncrt;
use std::{io, path::PathBuf, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::sync::mpsc;

pub(super) enum Request {
    Flush,
    Collect(super::collection::Sweep),
}

/// Do not compete with WAL publication on the same store. A quiet interval
/// covers gaps between successive requests from a single client. Under
/// sustained traffic allow one object per second to avoid starving cleanup.
struct Pacing {
    seen: u64,
    quiet_at: u64,
    due: u64,
}

impl Pacing {
    fn new(now: u64, seen: u64) -> Self {
        Self {
            seen,
            quiet_at: now.saturating_add(25),
            due: now.saturating_add(1000),
        }
    }

    fn ready(&mut self, now: u64, requests: u64, busy: bool) -> bool {
        if busy || self.seen != requests {
            self.seen = requests;
            self.quiet_at = now.saturating_add(25);
        }
        if now < self.quiet_at && now < self.due {
            return false;
        }
        self.due = now.saturating_add(1000);
        true
    }
}

pub(super) async fn run(
    root: Arc<TempDir>,
    queue: Arc<Admission>,
    metrics: Arc<super::operations::Metrics>,
    mut requests: mpsc::Receiver<Request>,
) -> anyhow::Result<()> {
    let fs = asyncrt::fs();
    let count = || metrics.requests.load(std::sync::atomic::Ordering::Relaxed);
    let mut collecting: Option<(Cursor, Pacing)> = None;
    while !requests.is_closed() {
        // Prioritize flushes and closure without cancelling an in-flight
        // store operation. A later verified snapshot supersedes an old
        // cursor and scans every older generation against its own live set.
        if let Some((cursor, pace)) = collecting.as_mut().filter(|_| requests.is_empty()) {
            let now = asyncrt::mono_ms();
            if !pace.ready(now, count(), queue.oldest_ms(now).is_some()) {
                asyncrt::sleep(Duration::from_millis(10)).await;
                continue;
            }
            match cursor.step().await {
                Ok(Some(bytes)) => {
                    metrics
                        .reclaimed
                        .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
                }
                Ok(None) => collecting = None,
                Err(error) => {
                    tracing::warn!(%error, "PostgreSQL collection deferred");
                    collecting = None;
                }
            }
            continue;
        }
        let Some(request) = requests.recv().await else {
            break;
        };
        if requests.is_closed() {
            break;
        }
        if let Request::Collect(sweep) = request {
            collecting = Some((sweep.start(), Pacing::new(asyncrt::mono_ms(), count())));
            continue;
        }
        let guard = root.clone();
        let pressure = queue.clone();
        let host = fs.clone();
        let files = asyncrt::try_blocking(move || -> io::Result<Vec<PathBuf>> {
            let mut paths = Vec::new();
            for db in host.read_dir(&guard.path().join("data/base"))? {
                if !db.is_dir
                    || !db
                        .file_name
                        .as_encoded_bytes()
                        .iter()
                        .all(u8::is_ascii_digit)
                {
                    continue;
                }
                for entry in host.read_dir(&db.path)? {
                    if !pressure.may_sync(asyncrt::mono_ms()) {
                        return Ok(paths);
                    }
                    if entry.is_dir
                        || !entry
                            .file_name
                            .as_encoded_bytes()
                            .first()
                            .is_some_and(u8::is_ascii_digit)
                    {
                        continue;
                    }
                    match host.metadata(&entry.path) {
                        Ok(info) if info.is_file && info.len >= 1024 * 1024 => {
                            paths.push(entry.path)
                        }
                        Ok(_) => {}
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e),
                    }
                }
            }
            Ok(paths)
        })?
        .await??;
        for file in files {
            if requests.is_closed() || !queue.may_sync(asyncrt::mono_ms()) {
                break;
            }
            let host = fs.clone();
            let pressure = queue.clone();
            let guard = root.clone();
            let telemetry = metrics.clone();
            let slow = asyncrt::try_blocking(move || -> io::Result<bool> {
                let _private_dir = guard;
                let started = asyncrt::mono_ms();
                if !pressure.may_sync(started) {
                    return Ok(false);
                }
                let before = asyncrt::mono_us();
                match host.sync_all(&file) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
                telemetry.stages.sync.finish(before);
                Ok(asyncrt::mono_ms().saturating_sub(started) >= 2)
            })?
            .await??;
            if slow {
                asyncrt::sleep(Duration::from_millis(5)).await;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_yields_between_requests_and_progresses_under_load() {
        let mut pace = Pacing::new(0, 1);
        assert!(!pace.ready(12, 1, false));
        assert!(!pace.ready(25, 2, false));
        assert!(!pace.ready(45, 2, true));
        assert!(!pace.ready(69, 2, false));
        assert!(pace.ready(70, 2, false));
        assert!(pace.ready(71, 2, false));
        assert!(!pace.ready(1070, 20, true));
        assert!(pace.ready(1071, 21, true));
        assert!(!pace.ready(1072, 22, true));
    }

    #[tokio::test]
    async fn closure_leaves_deferred_objects_for_the_next_sweep() -> anyhow::Result<()> {
        use object_store::{memory::InMemory, path::Path, ObjectStore};
        let store = Arc::new(InMemory::new());
        let key = Path::from(format!("test/data/1/{}", "a".repeat(64)));
        store.put(&key, vec![1, 2, 3].into()).await?;
        let sweep = super::super::collection::Sweep {
            store: store.clone(),
            prefix: Path::from("test/data"),
            before: 2,
            live: Default::default(),
        };
        let (sender, receiver) = mpsc::channel(1);
        assert!(sender.try_send(Request::Collect(sweep)).is_ok());
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let queue = Arc::new(Admission::default());
        let _busy = queue.reserve(0).unwrap();
        let root = Arc::new(tempfile::tempdir()?);
        let result = domain
            .run(async move {
                let close = async move {
                    // Capacity returns only once the worker has taken the sweep.
                    drop(sender.reserve().await.unwrap());
                    drop(sender);
                };
                let (result, ()) = futures_util::future::join(
                    run(root, queue, Default::default(), receiver),
                    close,
                )
                .await;
                result
            })
            .await;
        domain.shutdown().await;
        result??;
        assert_eq!(store.head(&key).await?.size, 3);
        Ok(())
    }
}
