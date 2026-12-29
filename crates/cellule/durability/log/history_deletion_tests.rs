// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A node deletes replaced history only while the bucket's ownership record
//! names it. A facet has no record, so the one of its root counts.
use super::*;
use crate::ltx_replication::Replication;
use crate::ownership_store::BucketOwnership;
use crate::replication::{ActivationOptions, SyncWait};
use crate::sdk::{
    CompactionConfig, ExecutionDomain, ReplicaStorage, ReplicaStorageOptions, ReplicationOptions,
};
use cellule_logic::history::KEEP_REPLACED_MS;
use cellule_logic::{CasGuard, CasOutcome};
use std::time::Duration;

const ROOT: &str = "Account:busy";
const FACET: &str = "Account:busy/facets/ledger";
const LIMIT: Duration = Duration::from_secs(30);

struct NoPeers;

impl LogTransport for NoPeers {
    fn post<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: Vec<u8>,
        _: Option<Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async { anyhow::bail!("this node has no peers") })
    }
}

fn ownership(bucket: &Bucket, node: &str) -> BucketOwnership {
    let generation = format!("{node}-generation");
    BucketOwnership::new(bucket.clone(), bucket.clone(), node.into(), generation)
}

/// Writes to a cell until merges have replaced files of level 0.
async fn keep_busy(manager: &NodeLogManager, cell: &str, path: &Path) -> anyhow::Result<()> {
    for _ in 0..4 {
        let path = path.to_owned();
        crate::asyncrt::blocking(move || {
            rusqlite::Connection::open(path)?.execute_batch(
                "CREATE TABLE IF NOT EXISTS data(n); INSERT INTO data VALUES (randomblob(100))",
            )
        })
        .await??;
        let synced = manager.ltx.sync_wait(cell, 1, LIMIT).await;
        anyhow::ensure!(matches!(synced, SyncWait::Durable));
    }
    eventually(async || Ok(uploads(manager, cell).await? >= 3 && is_due(manager, cell))).await
}

/// Waits for merges, which run in the background.
async fn eventually(ready: impl AsyncFn() -> anyhow::Result<bool>) -> anyhow::Result<()> {
    crate::asyncrt::timeout(LIMIT, async {
        while !ready().await? {
            crate::asyncrt::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    })
    .await?
}

/// A minute from now.
fn later() -> u64 {
    mono_ms() + KEEP_REPLACED_MS
}

fn is_due(manager: &NodeLogManager, cell: &str) -> bool {
    let due = manager.ltx.replaced_history_due(later());
    due.iter().any(|history| history.cell() == cell)
}

/// The files of level 0.
async fn uploads(manager: &NodeLogManager, cell: &str) -> anyhow::Result<usize> {
    let level_zero = format!("cells/{cell}/ltx/e1/0000/");
    Ok(manager.bucket.list(&level_zero).await?.len())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_recorded_owner_deletes_replaced_history() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let checked = domain
        .run(async {
            let bucket = Bucket::open_dev(&directory.path().join("objects.sqlite"))?;
            let bucket = Arc::new(bucket);
            let owner = Arc::new(ownership(&bucket, "owner"));
            owner.prepare_lineage().await?;
            let storage = ReplicaStorageOptions {
                prefix: bucket.prefix.clone(),
                ..Default::default()
            };
            let replica = Replication::start(
                &directory.path().join("replicas"),
                ReplicaStorage::new(bucket.store.clone(), storage)?,
                ReplicationOptions {
                    flush_interval: Duration::ZERO,
                    compaction: Some(CompactionConfig {
                        min_txids: 2,
                        min_bytes: 1 << 20,
                        concurrency: 1,
                    }),
                    ..Default::default()
                },
            )?;
            let manager = Arc::new(NodeLogManager::new(
                &owner.log_session()?,
                bucket.clone(),
                Arc::new(OwnLog {
                    ownership: owner.clone(),
                    nudge: Box::new(|| {}),
                    write_lock: tokio::sync::Mutex::new(()),
                }),
                replica.ltx(),
                Arc::new(NoPeers),
                LogOptions::default(),
            )?);
            let mut tasks = DurabilityOwner::new(manager.clone(), false);
            let result = check(&manager, &owner).await;
            tasks.shutdown_local().await;
            result
        })
        .await;
    domain.shutdown().await;
    checked?
}

async fn check(manager: &NodeLogManager, owner: &BucketOwnership) -> anyhow::Result<()> {
    let claimed = owner.cas_owner(ROOT, CasGuard::Absent, 1).await?;
    anyhow::ensure!(claimed == CasOutcome::Applied);
    let mut cells = Vec::new();
    for cell in [ROOT, FACET] {
        let options = ActivationOptions {
            cell,
            epoch: 1,
            fresh: true,
            took_over: false,
            resume_local: false,
            prior: None,
        };
        cells.push((cell, manager.ltx.activate(options).await?.path));
    }

    for (cell, path) in &cells {
        keep_busy(manager, cell, path).await?;
    }
    // Nothing goes before its minute is over.
    manager.delete_replaced_history(mono_ms()).await;
    for (cell, _) in &cells {
        anyhow::ensure!(uploads(manager, cell).await? >= 3, "{cell}: too early");
    }
    for (cell, _) in &cells {
        // The newest one can wait for a merge that the next write starts.
        eventually(async || {
            manager.delete_replaced_history(later()).await;
            Ok(uploads(manager, cell).await? <= 1)
        })
        .await?;
    }

    // From here on another node owns the root, and this one does not know it.
    for (cell, path) in &cells {
        keep_busy(manager, cell, path).await?;
    }
    let next = ownership(&manager.bucket, "next");
    next.prepare_lineage().await?;
    let record = next.read_owner(ROOT).await?.unwrap();
    let guard = CasGuard::Match(record.etag);
    anyhow::ensure!(next.cas_owner(ROOT, guard, 2).await? == CasOutcome::Applied);
    manager.delete_replaced_history(later()).await;
    for (cell, _) in &cells {
        anyhow::ensure!(uploads(manager, cell).await? >= 3, "{cell}: not its own");
    }
    Ok(())
}
