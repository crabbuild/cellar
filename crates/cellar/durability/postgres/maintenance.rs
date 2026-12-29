// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Pre-sync large relation files that PostgreSQL has already written.
//! This is opportunistic. Only PostgreSQL performs WAL ordering and
//! checkpoints. No maintenance completion constitutes a durability proof.

use super::admission::Admission;
use crate::asyncrt;
use std::{io, path::PathBuf, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::sync::mpsc;

pub(super) enum Request {
    Flush,
    Collect(super::collection::Sweep),
}

pub(super) async fn run(
    root: Arc<TempDir>,
    queue: Arc<Admission>,
    metrics: Arc<super::operations::Metrics>,
    mut requests: mpsc::Receiver<Request>,
) -> anyhow::Result<()> {
    let fs = asyncrt::fs();
    while let Some(request) = requests.recv().await {
        if requests.is_closed() {
            break;
        }
        if let Request::Collect(sweep) = request {
            match sweep.run().await {
                Ok(bytes) => {
                    metrics
                        .reclaimed
                        .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
                }
                Err(error) => tracing::warn!(%error, "PostgreSQL collection deferred"),
            }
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
