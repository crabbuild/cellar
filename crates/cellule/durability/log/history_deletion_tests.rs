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

/// Writes to a cell. Two transactions are enough for a merge of level 0.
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
    Ok(())
}

/// Waits for merges, which run in the background.
async fn eventually(mut ready: impl AsyncFnMut() -> anyhow::Result<bool>) -> anyhow::Result<()> {
    crate::asyncrt::timeout(LIMIT, async {
        while !ready().await? {
            crate::asyncrt::sleep(Duration::from_millis(1)).await;
        }
        Ok(())
    })
    .await?
}

/// Whether a merge has replaced files that may go a minute from now.
fn is_due(manager: &NodeLogManager, cell: &str) -> bool {
    let due = manager
        .ltx
        .replaced_history_due(mono_ms() + KEEP_REPLACED_MS);
    due.iter().any(|history| history.cell() == cell)
}

/// The files of level 0 that the root and its facet have.
async fn uploads(manager: &NodeLogManager) -> anyhow::Result<Vec<String>> {
    let mut uploads = Vec::new();
    for cell in [ROOT, FACET] {
        let level_zero = format!("cells/{cell}/ltx/e1/0000/");
        let files = manager.bucket.list(&level_zero).await?;
        uploads.extend(files.into_iter().map(|file| file.location.to_string()));
    }
    Ok(uploads)
}

/// Makes this node the recorded owner of the root.
async fn take_over(node: &BucketOwnership, epoch: u64) -> anyhow::Result<()> {
    let record = node.read_owner(ROOT).await?.unwrap();
    let guard = CasGuard::Match(record.etag);
    anyhow::ensure!(node.cas_owner(ROOT, guard, epoch).await? == CasOutcome::Applied);
    Ok(())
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
        eventually(async || Ok(is_due(manager, cell))).await?;
    }
    let uploaded = uploads(manager).await?;

    // Nothing goes before its minute is over.
    manager.delete_replaced_history(mono_ms()).await;
    anyhow::ensure!(uploads(manager).await? == uploaded, "too early");

    // Another node owns the root now, and this one does not know it.
    let next = ownership(&manager.bucket, "next");
    next.prepare_lineage().await?;
    take_over(&next, 2).await?;
    let mut now_ms = mono_ms() + KEEP_REPLACED_MS;
    manager.delete_replaced_history(now_ms).await;
    anyhow::ensure!(uploads(manager).await? == uploaded, "not its own");

    // Once the record names this node again, the same files go. Only a merge
    // makes a deletion due. One that ends during a deletion does not count here,
    // because this clock is ahead of the merges' own. So the writes go on.
    take_over(owner, 1).await?;
    eventually(async || {
        for (cell, path) in &cells {
            keep_busy(manager, cell, path).await?;
        }
        now_ms += KEEP_REPLACED_MS;
        manager.delete_replaced_history(now_ms).await;
        let left = uploads(manager).await?;
        Ok(uploaded.iter().all(|file| !left.contains(file)))
    })
    .await
}
