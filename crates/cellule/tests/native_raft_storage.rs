// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real-engine persistence, crash cuts, identity isolation and host lifetime.
#![allow(clippy::disallowed_methods)]
#[path = "support/raft_storage_fault.rs"]
mod fault;
#[path = "support/raft_log_reclaim.rs"]
mod log_reclaim;
#[path = "support/raft_node_registration_storage.rs"]
mod registration_storage;

use ::raft::prelude::{Entry, HardState, Snapshot};
use ::raft::{GetEntriesContext, Storage};
use anyhow::{bail, ensure, Context as _, Result};
use cellule::raft::verification::{
    DurableApply, GroupBootstrap, GroupLog, GroupWrite, JoiningMember, LogError, LogOpenMode,
    ReplicaLog, ReplicaLogOptions, SnapshotChange,
};
use cellule::sdk::ExecutionDomain;
use cellule_logic::consensus::*;
use cellule_ltx::{DirectFileSystem, FileSystem};
use fault::*;
use protobuf::Message as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

fn options(path: &Path, mode: LogOpenMode, process: u8) -> ReplicaLogOptions {
    ReplicaLogOptions::new(
        path.to_owned(),
        NodeId::new([5; 16]).unwrap(),
        DiskLineage::new([6; 16]).unwrap(),
        ProcessGeneration::new([process; 16]).unwrap(),
        mode,
    )
}

fn bootstrap(id: u8) -> GroupBootstrap {
    GroupBootstrap {
        scope: GroupScope {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            cell: format!("Counter:{id}"),
            group: GroupId::new([id; 16]).unwrap(),
            incarnation: IncarnationId::new([4; 16]).unwrap(),
        },
        member: MemberId::new(1).unwrap(),
        birth_digest: [9; 32],
        voters: (1..=3).map(|id| MemberId::new(id).unwrap()).collect(),
        learners: Vec::new(),
    }
}

fn entry(index: u64, term: u64, payload: &[u8]) -> Entry {
    Entry {
        index,
        term,
        data: payload.to_vec().into(),
        ..Default::default()
    }
}

fn hard(group: &GroupLog, term: u64, vote: u64, commit: u64) -> Result<HardState> {
    let mut hard = group.initial_state()?.hard_state;
    hard.term = term;
    hard.vote = vote;
    hard.commit = commit;
    Ok(hard)
}

async fn start(
    domain: &ExecutionDomain,
    options: ReplicaLogOptions,
    fs: Arc<dyn FileSystem>,
) -> Result<ReplicaLog> {
    Ok(domain.run(ReplicaLog::open(options, fs)).await??)
}

fn operation_count(log: &ReplicaLog, name: &str) -> Result<u64> {
    let performance = log.performance_snapshot();
    ensure!(performance.available && !performance.saturated);
    Ok(performance
        .operations
        .iter()
        .find(|operation| operation.name == name)
        .ok_or_else(|| anyhow::anyhow!("missing operation {name}"))?
        .count)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_purge_preserves_ineligible_engine_fences() -> Result<()> {
    let mut directory = tempfile::tempdir()?;
    directory.disable_cleanup(true);
    eprintln!(
        "retained periodic purge disk: {}",
        directory.path().display()
    );
    let path = directory.path().join("node");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut configuration = options(&path, LogOpenMode::Create, 1);
    configuration.purge_interval_ms = Some(25);
    let log = start(&domain, configuration, Arc::new(DirectFileSystem)).await?;
    let checked = async {
        let group = log.create_group(bootstrap(10)).await?;
        let before = log.segment_inventory().await?;
        let syncs = operation_count(&log, "engine_file_sync")?;
        let purges = operation_count(&log, "engine_purge")?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let idle = log.segment_inventory().await?;
        let idle_syncs = operation_count(&log, "engine_file_sync")?;
        let idle_purges = operation_count(&log, "engine_purge")?;

        // A real durable write rearms periodic maintenance. An engine below
        // its purge threshold still has no physical rewrite/delete work.
        let mut write = GroupWrite::new(&group);
        write.entries = vec![entry(2, 7, b"retained")];
        write.hard_state = Some(hard(&group, 7, 2, 2)?);
        log.persist(OperationId::new(1), vec![write]).await?;
        let written = log.segment_inventory().await?;
        let written_syncs = operation_count(&log, "engine_file_sync")?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let after = log.segment_inventory().await?;
        let after_syncs = operation_count(&log, "engine_file_sync")?;
        let after_purges = operation_count(&log, "engine_purge")?;

        // Explicit purge retains its physical fence even when no files can
        // be reclaimed. The optimization belongs only to periodic scheduling.
        log.purge().await?;
        let explicit = log.segment_inventory().await?;
        let explicit_syncs = operation_count(&log, "engine_file_sync")?;
        let explicit_purges = operation_count(&log, "engine_purge")?;
        ensure!(group.initial_state()?.hard_state.commit == 2);
        ensure!(group.entries(2, 3, None, GetEntriesContext::empty(false))?[0].data == b"retained"[..]);
        eprintln!(
            "periodic purge observations: idle_purges={} idle_syncs={} rearmed_purges={} rearmed_total_syncs={} explicit_purges={} explicit_syncs={}",
            idle_purges - purges, idle_syncs - syncs, after_purges - idle_purges,
            after_syncs - idle_syncs, explicit_purges - after_purges,
            explicit_syncs - after_syncs,
        );
        ensure!(
            before.durable_sequence == idle.durable_sequence
                && idle_syncs == syncs
                && idle_purges == purges,
            "ineligible periodic purge added an idle engine fence"
        );
        ensure!(
            after.durable_sequence == written.durable_sequence
                && after_syncs == written_syncs
                && after_purges == idle_purges,
            "ineligible periodic purge added a fence after durable write"
        );
        ensure!(written.durable_sequence > idle.durable_sequence && written_syncs > idle_syncs);
        ensure!(
            explicit.durable_sequence > after.durable_sequence
                && explicit_syncs > after_syncs
                && explicit_purges == after_purges + 1,
            "explicit purge lost its physical fence"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let closed = log.close().await;
    domain.shutdown().await;
    checked?;
    closed?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_purge_reclaims_eligible_files_and_preserves_live_history() -> Result<()> {
    let mut directory = tempfile::tempdir()?;
    directory.disable_cleanup(true);
    eprintln!(
        "retained eligible purge disk: {}",
        directory.path().display()
    );
    let path = directory.path().join("node");
    seed_purge(&path).await?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut configuration = purge_options(&path, LogOpenMode::Resume, 2);
    configuration.purge_interval_ms = Some(100);
    let log = start(&domain, configuration, Arc::new(DirectFileSystem)).await?;
    let checked = async {
        let before = log.segment_inventory().await?;
        let after = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let after = log.segment_inventory().await?;
                if before
                    .files()
                    .iter()
                    .any(|file| !after.files().iter().any(|next| next.id == file.id))
                {
                    break Ok::<_, anyhow::Error>(after);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        ensure!(operation_count(&log, "engine_purge")? > 0);
        ensure!(after.durable_sequence > before.durable_sequence);
        check_purge_group(&log)?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let closed = log.close().await;
    domain.shutdown().await;
    checked?;
    closed?;
    verify_after_purge(&path).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vote_survives_restart() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        options(&path, LogOpenMode::Create, 1),
        Arc::new(DirectFileSystem),
    )
    .await?;
    let group = log.create_group(bootstrap(10)).await?;
    let mut write = GroupWrite::new(&group);
    write.hard_state = Some(hard(&group, 7, 2, 1)?);
    let receipt = log.persist(OperationId::new(1), vec![write]).await?;
    assert_eq!(receipt.operation, OperationId::new(1));
    assert_eq!(receipt.groups, vec![group.identity().clone()]);
    let previous_source = log.performance_snapshot().source;
    log.close().await?;
    assert!(log.performance_snapshot().available);
    assert!(group.initial_state().is_err());
    let log = start(
        &domain,
        options(&path, LogOpenMode::Resume, 2),
        Arc::new(DirectFileSystem),
    )
    .await?;
    assert_ne!(log.performance_snapshot().source, previous_source);
    let group = log.group(&bootstrap(10).scope)?;
    assert_eq!(group.initial_state()?.hard_state.vote, 2);
    assert_eq!(group.initial_state()?.hard_state.term, 7);
    let mut conflict = GroupWrite::new(&group);
    conflict.hard_state = Some(hard(&group, 7, 3, 1)?);
    assert!(matches!(
        log.persist(OperationId::new(2), vec![conflict]).await,
        Err(LogError::Invalid(_))
    ));
    assert_eq!(group.initial_state()?.hard_state.vote, 2);
    log.close().await?;
    domain.shutdown().await;

    for cut in ["before-sync", "after-sync", "after-reply"] {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("node");
        seed(&path).await?;
        kill_at_cut(&path, cut).await?;
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let log = start(
            &domain,
            options(&path, LogOpenMode::Resume, 3),
            Arc::new(DirectFileSystem),
        )
        .await?;
        let group = log.group(&bootstrap(10).scope)?;
        let state = group.initial_state()?.hard_state;
        assert_eq!(state.vote, 2, "a process kill must not reset a stable vote");
        if cut == "before-sync" {
            assert!([7, 9].contains(&state.term));
        } else {
            assert_eq!(state.term, 9);
        }
        if state.term == 9 {
            assert_eq!(state.commit, 2);
            assert_eq!(group.last_index()?, 2);
            assert_eq!(
                &group.entries(2, 3, None, GetEntriesContext::empty(false))?[0].data[..],
                b"committed-cut"
            );
        } else {
            assert_eq!(state.commit, 1);
            assert_eq!(group.last_index()?, 1);
        }
        log.close().await?;
        domain.shutdown().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_sync_boundary() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let gate = Gate::new(None);
    let fs = Arc::new(FaultFileSystem { gate: gate.clone() });
    let log = start(
        &domain,
        options(&directory.path().join("node"), LogOpenMode::Create, 1),
        fs,
    )
    .await?;
    let group = log.create_group(bootstrap(10)).await?;
    let sync = |log: &ReplicaLog| {
        log.performance_snapshot()
            .operations
            .into_iter()
            .find(|op| op.name == "engine_file_sync")
            .unwrap()
    };
    let before = sync(&log);
    let release = gate.arm(HOLD_SYNC);
    let mut write = GroupWrite::new(&group);
    write.entries = vec![entry(2, 2, b"uncommitted")];
    write.hard_state = Some(hard(&group, 2, 1, 2)?);
    let selected = log.clone();
    let mut pending =
        domain.spawn(async move { selected.persist(OperationId::new(1), vec![write]).await })?;
    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
    assert_eq!(
        group.last_index()?,
        1,
        "a stalled append cannot publish its cache"
    );
    assert_eq!(group.initial_state()?.hard_state.commit, 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut pending)
            .await
            .is_err()
    );
    let held = sync(&log);
    assert_eq!(held.started, before.started + 1);
    assert_eq!(
        (held.succeeded, held.failed, held.count),
        (before.succeeded, before.failed, before.count)
    );
    drop(release);
    pending.await??;
    let durable = sync(&log);
    assert_eq!(durable.succeeded, before.succeeded + 1);
    assert_eq!(durable.count, before.count + 1);
    assert!(durable.sum_us >= before.sum_us + 30_000);
    assert_eq!(group.last_index()?, 2);
    assert_eq!(group.initial_state()?.hard_state.commit, 2);
    let _failure = gate.arm(FAIL_SYNC);
    let mut write = GroupWrite::new(&group);
    write.hard_state = Some(hard(&group, 3, 2, 2)?);
    assert!(matches!(
        log.persist(OperationId::new(2), vec![write]).await,
        Err(LogError::Io(_))
    ));
    assert!(
        group.initial_state().is_err(),
        "a failed sync quarantines cached reads as well"
    );
    let failed = sync(&log);
    assert_eq!(failed.failed, durable.failed + 1);
    assert_eq!(failed.succeeded, durable.succeeded);
    let sample = log.performance_snapshot();
    let counter = |name| {
        sample
            .counters
            .iter()
            .find(|counter| counter.name == name)
            .unwrap()
            .value
    };
    assert_eq!(counter("engine_persist_groups"), 1);
    assert_eq!(counter("engine_persist_entries"), 1);
    assert_eq!(
        counter("engine_persist_entry_bytes"),
        u64::from(entry(2, 2, b"uncommitted").compute_size())
    );
    assert!(
        counter("engine_file_write_requested_bytes")
            >= counter("engine_file_write_completed_bytes")
    );
    assert!(counter("engine_file_write_completed_bytes") > 0);
    assert!(matches!(
        log.persist(OperationId::new(3), Vec::new()).await,
        Err(LogError::Closed)
    ));
    domain.shutdown().await;

    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let gate = Gate::new(None);
    let _failure = gate.arm(FAIL_DIRECTORY_SYNC);
    let result = start(
        &domain,
        options(&directory.path().join("node"), LogOpenMode::Create, 1),
        Arc::new(FaultFileSystem { gate }),
    )
    .await;
    assert!(
        result.is_err(),
        "initial queue directory sync cannot be bypassed"
    );
    domain.shutdown().await;
    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let gate = Gate::new(None);
    *gate.sync_path.lock().unwrap() = Some(directory.path().to_owned());
    let _failure = gate.arm(FAIL_PARENT_SYNC);
    let result = start(
        &domain,
        options(
            &directory.path().join("new/parent/node"),
            LogOpenMode::Create,
            1,
        ),
        Arc::new(FaultFileSystem { gate }),
    )
    .await;
    assert!(
        result.is_err(),
        "new directory ancestry must survive a parent-directory sync boundary"
    );
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicting_suffix_replaced() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        options(&path, LogOpenMode::Create, 1),
        Arc::new(DirectFileSystem),
    )
    .await?;
    let group = log.create_group(bootstrap(10)).await?;
    let mut write = GroupWrite::new(&group);
    write.entries = vec![
        entry(2, 2, b""),
        entry(3, 2, b"old"),
        entry(4, 2, b"discard"),
    ];
    write.hard_state = Some(hard(&group, 2, 1, 2)?);
    log.persist(OperationId::new(1), vec![write]).await?;
    let mut write = GroupWrite::new(&group);
    write.entries = vec![entry(3, 3, b"new")];
    write.hard_state = Some(hard(&group, 3, 2, 2)?);
    log.persist(OperationId::new(2), vec![write]).await?;
    assert_eq!(group.last_index()?, 3);
    let mut forbidden = GroupWrite::new(&group);
    forbidden.entries = vec![entry(2, 3, b"changed committed history")];
    assert!(matches!(
        log.persist(OperationId::new(3), vec![forbidden]).await,
        Err(LogError::Invalid(_))
    ));
    let mut write = GroupWrite::new(&group);
    write.applied = Some(DurableApply {
        position: LogPosition {
            index: LogIndex::new(2),
            term: Term::new(2),
        },
        image: None,
    });
    log.persist(OperationId::new(4), vec![write]).await?;
    let mut snapshot = Snapshot::default();
    snapshot.mut_metadata().index = 2;
    snapshot.mut_metadata().term = 2;
    snapshot
        .mut_metadata()
        .set_conf_state(group.initial_state()?.conf_state);
    let mut write = GroupWrite::new(&group);
    write.snapshot = Some(SnapshotChange::Checkpoint(snapshot));
    log.persist(OperationId::new(5), vec![write]).await?;
    log.purge().await?;
    log.close().await?;
    let log = start(
        &domain,
        options(&path, LogOpenMode::Resume, 2),
        Arc::new(DirectFileSystem),
    )
    .await?;
    let group = log.group(&bootstrap(10).scope)?;
    assert_eq!(group.first_index()?, 3);
    assert_eq!(group.term(2)?, 2);
    assert!(group.term(1).is_err());
    assert_eq!(group.last_index()?, 3);
    let entries = group.entries(3, 4, Some(0), GetEntriesContext::empty(false))?;
    assert_eq!(
        entries.len(),
        1,
        "size zero must still yield the first available entry"
    );
    assert_eq!(&entries[0].data[..], b"new");
    assert!(group
        .entries(4, 5, None, GetEntriesContext::empty(false))
        .is_err());
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_group_isolation() -> Result<()> {
    assert!(
        Entry::parse_from_bytes(&[0x08, 99]).is_err(),
        "unknown entry enums retain the upstream strict decoder contract"
    );
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        options(&path, LogOpenMode::Create, 1),
        Arc::new(DirectFileSystem),
    )
    .await?;
    let mut groups = Vec::new();
    for id in 10..13 {
        groups.push(log.create_group(bootstrap(id)).await?);
    }
    assert_eq!(
        groups.iter().map(GroupLog::numeric_key).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(log.create_group(bootstrap(10)).await?.numeric_key(), 1);
    let writes = groups
        .iter()
        .enumerate()
        .map(|(id, group)| {
            let mut write = GroupWrite::new(group);
            write.entries = vec![entry(2, 2, &[id as u8])];
            write.hard_state = Some(hard(group, 2, 1, 2).unwrap());
            write
        })
        .collect();
    log.persist(OperationId::new(1), writes).await?;
    let other = start(
        &domain,
        options(&directory.path().join("other"), LogOpenMode::Create, 1),
        Arc::new(DirectFileSystem),
    )
    .await?;
    let foreign = other.create_group(bootstrap(10)).await?;
    assert!(matches!(
        log.persist(OperationId::new(2), vec![GroupWrite::new(&foreign)])
            .await,
        Err(LogError::WrongIdentity)
    ));
    other.close().await?;
    let mut alias = bootstrap(10);
    alias.scope.cell = "Counter:forged-alias".into();
    assert!(matches!(
        log.create_group(alias).await,
        Err(LogError::WrongIdentity)
    ));
    log.close().await?;
    let log = start(
        &domain,
        options(&path, LogOpenMode::Resume, 2),
        Arc::new(DirectFileSystem),
    )
    .await?;
    for (id, key) in [(10, 1), (11, 2), (12, 3)] {
        let group = log.group(&bootstrap(id).scope)?;
        assert_eq!(group.numeric_key(), key);
        assert_eq!(
            &group.entries(2, 3, None, GetEntriesContext::empty(false))?[0].data[..],
            &[id - 10]
        );
    }
    assert_eq!(log.create_group(bootstrap(13)).await?.numeric_key(), 4);
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disk_loss_identity() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    seed(&path).await?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut wrong = options(&path, LogOpenMode::Resume, 2);
    wrong.disk = DiskLineage::new([55; 16])?;
    assert!(matches!(
        domain
            .run(ReplicaLog::open(wrong, Arc::new(DirectFileSystem)))
            .await?,
        Err(LogError::WrongIdentity)
    ));
    assert!(matches!(
        domain
            .run(ReplicaLog::open(
                options(&path, LogOpenMode::Create, 2),
                Arc::new(DirectFileSystem)
            ))
            .await?,
        Err(LogError::AlreadyExists)
    ));
    let log = start(
        &domain,
        options(&path, LogOpenMode::Resume, 2),
        Arc::new(DirectFileSystem),
    )
    .await?;
    assert!(
        domain
            .run(ReplicaLog::open(
                options(&path, LogOpenMode::Resume, 3),
                Arc::new(DirectFileSystem)
            ))
            .await?
            .is_err(),
        "directory ownership must exclude a second engine"
    );
    log.close().await?;
    std::fs::remove_dir_all(path.join("log"))?;
    assert!(matches!(
        domain
            .run(ReplicaLog::open(
                options(&path, LogOpenMode::Resume, 3),
                Arc::new(DirectFileSystem)
            ))
            .await?,
        Err(LogError::LostStableState)
    ));
    std::fs::create_dir(path.join("log"))?;
    assert!(matches!(
        domain
            .run(ReplicaLog::open(
                options(&path, LogOpenMode::Resume, 3),
                Arc::new(DirectFileSystem)
            ))
            .await?,
        Err(LogError::LostStableState)
    ));
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_storage_refused() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    seed(&path).await?;
    kill_at_cut(&path, "torn-write").await?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(ReplicaLog::open(
            options(&path, LogOpenMode::Resume, 3),
            Arc::new(DirectFileSystem),
        ))
        .await?;
    assert!(
        matches!(result, Err(LogError::Corrupt(_))),
        "a torn frame cannot become an empty voter"
    );
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn birth_sync_retry_reuses_numeric_key() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        options(&path, LogOpenMode::Create, 1),
        Arc::new(DirectFileSystem),
    )
    .await?;
    log.close().await?;
    domain.shutdown().await;
    kill_at_cut(&path, "birth-after-sync").await?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        options(&path, LogOpenMode::Resume, 3),
        Arc::new(DirectFileSystem),
    )
    .await?;
    assert_eq!(log.groups()?.len(), 1);
    assert_eq!(log.create_group(bootstrap(11)).await?.numeric_key(), 1);
    assert_eq!(log.create_group(bootstrap(12)).await?.numeric_key(), 2);
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_metadata_survives_process_kill() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    seed(&path).await?;
    kill_at_cut(&path, "snapshot-after-sync").await?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        options(&path, LogOpenMode::Resume, 3),
        Arc::new(DirectFileSystem),
    )
    .await?;
    let group = log.group(&bootstrap(10).scope)?;
    let state = group.initial_state()?;
    assert_eq!(state.hard_state.term, 9);
    assert_eq!(state.hard_state.commit, 8);
    assert_eq!(state.conf_state.learners, vec![4]);
    assert_eq!(group.first_index()?, 9);
    assert_eq!(group.last_index()?, 9);
    assert_eq!(group.term(8)?, 7);
    assert_eq!(group.applied()?.position.index.get(), 8);
    assert_eq!(
        group
            .snapshot(8, 1)?
            .get_metadata()
            .get_conf_state()
            .learners,
        vec![4]
    );
    assert_eq!(
        &group.entries(9, 10, None, GetEntriesContext::empty(false))?[0].data[..],
        b"snapshot-tail"
    );
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

fn purge_options(path: &Path, mode: LogOpenMode, process: u8) -> ReplicaLogOptions {
    let mut configuration = options(path, mode, process);
    configuration.target_file_bytes = 4096;
    configuration.purge_threshold_bytes = 8192;
    configuration.purge_interval_ms = None;
    configuration
}

async fn seed_purge(path: &Path) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        purge_options(path, LogOpenMode::Create, 1),
        Arc::new(DirectFileSystem),
    )
    .await?;
    let group = log.create_group(bootstrap(10)).await?;
    for index in 2..=17 {
        let mut write = GroupWrite::new(&group);
        write.entries = vec![entry(index, 7, &vec![index as u8; 4096])];
        write.hard_state = Some(hard(&group, 7, 2, index)?);
        log.persist(OperationId::new(index), vec![write]).await?;
    }
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

async fn verify_after_purge(path: &Path) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        options(path, LogOpenMode::Resume, 3),
        Arc::new(DirectFileSystem),
    )
    .await?;
    check_purge_group(&log)?;
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

fn check_purge_group(log: &ReplicaLog) -> Result<()> {
    let group = log.group(&bootstrap(10).scope)?;
    assert_eq!(group.initial_state()?.hard_state.commit, 17);
    let entries = group.entries(2, 18, None, GetEntriesContext::empty(false))?;
    assert_eq!(entries.len(), 16);
    for entry in entries {
        assert!(entry.data.iter().all(|&byte| byte == entry.index as u8));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_purge_preserves_group() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    seed_purge(&path).await?;
    kill_at_cut(&path, "purge-delete").await?;
    verify_after_purge(&path).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn segment_purge_receipt_resumes_and_replays_after_process_kill() -> Result<()> {
    use raft_engine::FileNameExt as _;

    for (cut, completed_process) in [("purge-journal-delete", 3), ("purge-journal-reply", 2)] {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("node");
        seed_purge(&path).await?;
        let before = log_reclaim::inventory(&path)?;
        kill_at_cut(&path, cut).await?;
        let at_cut = log_reclaim::inventory(&path)?;
        let absent_at_cut: Vec<_> = before
            .keys()
            .filter(|name| !at_cut.contains_key(*name))
            .collect();
        ensure!(!absent_at_cut.is_empty());

        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let log = start(
            &domain,
            purge_options(&path, LogOpenMode::Resume, 3),
            Arc::new(DirectFileSystem),
        )
        .await?;
        if completed_process == 3 {
            ensure!(matches!(
                log.purge_segments(2).await,
                Err(LogError::Invalid(_))
            ));
        }
        let receipt = log.purge_segments(1).await?;
        let after = log.segment_inventory().await?;
        ensure!(receipt.number == 1 && receipt.engine == after.engine);
        ensure!(receipt.node == after.node && receipt.disk == after.disk);
        ensure!(receipt.prepared_process == ProcessGeneration::new([2; 16])?);
        ensure!(receipt.completed_process == ProcessGeneration::new([completed_process; 16])?);
        ensure!(receipt.completed_sequence > receipt.prepared_sequence);
        ensure!(after.durable_sequence >= receipt.completed_sequence);
        ensure!(!receipt.removed_files().is_empty());
        for removed in receipt.removed_files() {
            let name = std::ffi::OsString::from(removed.id.build_file_name());
            ensure!(before.get(&name) == Some(&removed.bytes));
            ensure!(after.files().iter().all(|file| file.id != removed.id));
        }
        for name in absent_at_cut {
            ensure!(receipt
                .removed_files()
                .iter()
                .any(|row| { std::ffi::OsString::from(row.id.build_file_name()) == *name }));
        }
        if completed_process == 2 {
            let returned =
                std::fs::read_to_string(directory.path().join("purge-journal-reply.receipt"))?;
            ensure!(format!("{receipt:?}") == returned);
        }
        ensure!(log.purge_segments(1).await? == receipt);
        ensure!(log.segment_inventory().await?.durable_sequence == after.durable_sequence);
        check_purge_group(&log)?;
        log.close().await?;
        domain.shutdown().await;

        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let log = start(
            &domain,
            purge_options(&path, LogOpenMode::Resume, 4),
            Arc::new(DirectFileSystem),
        )
        .await?;
        ensure!(log.purge_segments(1).await? == receipt);
        let next = log.purge_segments(2).await?;
        ensure!(next.number == 2 && next.prepared_sequence > receipt.completed_sequence);
        ensure!(next
            .removed_files()
            .iter()
            .all(|new| { receipt.removed_files().iter().all(|old| old.id != new.id) }));
        ensure!(matches!(
            log.purge_segments(1).await,
            Err(LogError::Invalid(_))
        ));
        check_purge_group(&log)?;
        log.close().await?;
        domain.shutdown().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn purge_requires_directory_sync_after_unlink() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    seed_purge(&path).await?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let gate = Gate::new(None);
    let log = start(
        &domain,
        purge_options(&path, LogOpenMode::Resume, 2),
        Arc::new(FaultFileSystem { gate: gate.clone() }),
    )
    .await?;
    let _release = gate.arm(FAIL_DIRECTORY_SYNC_AFTER_DELETE);
    let result = log.purge().await;
    let closed = log.close().await;
    domain.shutdown().await;
    ensure!(
        matches!(&result, Err(LogError::Io(message)) if message.contains("injected Raft directory sync failure")),
        "purge must report its post-unlink sync failure, got {result:?}"
    );
    ensure!(matches!(closed, Err(LogError::Io(_))));
    verify_after_purge(&path).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_budget_and_domain_close() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut configuration = options(&directory.path().join("node"), LogOpenMode::Create, 1);
    configuration.max_entries_per_group = 1;
    configuration.max_groups = 1;
    let log = start(&domain, configuration, Arc::new(DirectFileSystem)).await?;
    let group = log.create_group(bootstrap(10)).await?;
    assert!(matches!(
        log.create_group(bootstrap(11)).await,
        Err(LogError::Overloaded)
    ));
    let mut write = GroupWrite::new(&group);
    write.entries = vec![entry(2, 2, b"first"), entry(3, 2, b"exceeds bound")];
    write.hard_state = Some(hard(&group, 2, 1, 1)?);
    assert!(matches!(
        log.persist(OperationId::new(1), vec![write]).await,
        Err(LogError::Invalid(_))
    ));
    assert_eq!(group.last_index()?, 1);
    tokio::time::timeout(Duration::from_secs(5), domain.shutdown()).await?;
    assert!(matches!(log.groups(), Err(LogError::Closed)));
    assert!(group.last_index().is_err());
    // Retained public handles cannot keep a shutdown engine or directory lock.
    let next = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &next,
        options(&directory.path().join("node"), LogOpenMode::Resume, 2),
        Arc::new(DirectFileSystem),
    )
    .await?;
    log.close().await?;
    next.shutdown().await;
    Ok(())
}

async fn seed(path: &Path) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = start(
        &domain,
        options(path, LogOpenMode::Create, 1),
        Arc::new(DirectFileSystem),
    )
    .await?;
    let group = log.create_group(bootstrap(10)).await?;
    let mut write = GroupWrite::new(&group);
    write.hard_state = Some(hard(&group, 7, 2, 1)?);
    log.persist(OperationId::new(1), vec![write]).await?;
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

struct Child(std::process::Child);

impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn kill_at_cut(path: &Path, cut: &str) -> Result<()> {
    let signal = path.parent().unwrap().join(format!("{cut}.signal"));
    let output = path.parent().unwrap().join(format!("{cut}.log"));
    let file = std::fs::File::create(&output)?;
    let mut child = Child(
        std::process::Command::new(std::env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                "storage_process_fixture",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("CELLULE_RAFT_TEST_ROOT", path)
            .env("CELLULE_RAFT_TEST_CUT", cut)
            .env("CELLULE_RAFT_TEST_SIGNAL", &signal)
            .stdout(file.try_clone()?)
            .stderr(file)
            .spawn()?,
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        while !signal.exists() {
            if let Some(status) = child.0.try_wait()? {
                bail!(
                    "child exited before {cut}: {status}; {}",
                    std::fs::read_to_string(&output)?
                );
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    child.0.kill()?;
    let status = child.0.wait()?;
    ensure!(
        !status.success(),
        "fixture must be killed, not shut down normally"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "process-kill fixture, launched only by parent persistence tests"]
async fn storage_process_fixture() -> Result<()> {
    let path = std::path::PathBuf::from(std::env::var("CELLULE_RAFT_TEST_ROOT")?);
    let cut = std::env::var("CELLULE_RAFT_TEST_CUT")?;
    let signal = std::path::PathBuf::from(std::env::var("CELLULE_RAFT_TEST_SIGNAL")?);
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let gate = Gate::new(Some(signal.clone()));
    let configuration = if cut.starts_with("purge-") {
        purge_options(&path, LogOpenMode::Resume, 2)
    } else {
        options(&path, LogOpenMode::Resume, 2)
    };
    let log = start(
        &domain,
        configuration,
        Arc::new(FaultFileSystem { gate: gate.clone() }),
    )
    .await?;
    if cut.starts_with("node-fence-") {
        return registration_storage::child_node_fence(&log, &gate, &path, &signal, &cut).await;
    }
    if cut == "birth-after-sync" {
        let _release = gate.arm(CRASH_AFTER_SYNC);
        log.create_group(bootstrap(11)).await?;
        bail!("birth sync gate did not hold");
    }
    let group = log.group(&bootstrap(10).scope)?;
    let mode = match cut.as_str() {
        "before-sync" => CRASH_BEFORE_SYNC,
        "after-sync" | "snapshot-after-sync" => CRASH_AFTER_SYNC,
        "after-reply" | "purge-journal-reply" => OFF,
        "torn-write" => TORN_WRITE,
        "purge-delete" | "purge-journal-delete" => CRASH_AFTER_DELETE,
        _ => bail!("unknown crash cut"),
    };
    let _release = gate.arm(mode);
    if cut == "purge-delete" {
        log.purge().await?;
        bail!("purge did not reach an actual obsolete-file deletion");
    } else if cut.starts_with("purge-journal-") {
        let receipt = log.purge_segments(1).await?;
        ensure!(
            cut == "purge-journal-reply",
            "purge did not reach the unlink cut"
        );
        ensure!(!receipt.removed_files().is_empty());
        std::fs::write(signal.with_extension("receipt"), format!("{receipt:?}"))?;
    } else {
        let mut write = GroupWrite::new(&group);
        if cut == "snapshot-after-sync" {
            let mut snapshot = Snapshot::default();
            snapshot.mut_metadata().index = 8;
            snapshot.mut_metadata().term = 7;
            let mut conf = group.initial_state()?.conf_state;
            let before = conf.clone();
            conf.learners.push(4);
            let membership = group.membership()?;
            let mut change = ::raft::prelude::ConfChangeV2::default();
            change
                .mut_changes()
                .push(::raft::prelude::ConfChangeSingle {
                    node_id: 4,
                    change_type: ::raft::prelude::ConfChangeType::AddLearnerNode,
                    ..Default::default()
                });
            membership.bind_change(
                &mut change,
                &[JoiningMember {
                    member: MemberId::new(4)?,
                    node: NodeId::new([4; 16])?,
                    disk: DiskLineage::new([14; 16])?,
                }],
            )?;
            write.membership =
                Some(membership.applied(&change, &before, &conf, LogIndex::new(8))?);
            snapshot.mut_metadata().set_conf_state(conf);
            write.snapshot = Some(SnapshotChange::Install {
                snapshot,
                applied: DurableApply {
                    position: LogPosition {
                        index: LogIndex::new(8),
                        term: Term::new(7),
                    },
                    image: None,
                },
            });
            write.entries = vec![entry(9, 9, b"snapshot-tail")];
            write.hard_state = Some(hard(&group, 9, 2, 8)?);
        } else {
            write.entries = vec![entry(2, 9, b"committed-cut")];
            write.hard_state = Some(hard(&group, 9, 2, 2)?);
        }
        log.persist(OperationId::new(2), vec![write]).await?;
    }
    std::fs::write(&signal, b"reply observed")?;
    std::fs::File::open(&signal)?.sync_all()?;
    loop {
        std::thread::park();
    }
}

const SPARE_FILE_BYTES: u64 = 64 * 1024;

/// Small log files, so a node rotates into spare files within a few writes.
fn spare_options(path: &Path, mode: LogOpenMode, process: u8) -> ReplicaLogOptions {
    let mut configuration = options(path, mode, process);
    configuration.target_file_bytes = SPARE_FILE_BYTES;
    configuration.purge_threshold_bytes = 64 * SPARE_FILE_BYTES;
    configuration.purge_interval_ms = None;
    configuration
}

fn block(index: u64) -> Vec<u8> {
    vec![index as u8 | 1; 4096]
}

async fn append_block(log: &ReplicaLog, group: &GroupLog, index: u64) -> Result<()> {
    let mut write = GroupWrite::new(group);
    write.entries = vec![entry(index, 7, &block(index))];
    write.hard_state = Some(hard(group, 7, 2, index)?);
    log.persist(OperationId::new(index), vec![write]).await?;
    Ok(())
}

/// The newest append file of a node's log, with its length.
fn newest_log(path: &Path) -> Result<(PathBuf, u64)> {
    let mut files = Vec::new();
    for found in std::fs::read_dir(path.join("log"))? {
        let found = found?;
        if found.path().extension().is_some_and(|ext| ext == "raftlog") {
            files.push((found.path(), found.metadata()?.len()));
        }
    }
    files.sort();
    files.pop().ok_or_else(|| anyhow::anyhow!("no append file"))
}

/// Append until the newest file came from a spare, so unwritten zeros end it.
async fn append_into_spare(log: &ReplicaLog, group: &GroupLog, path: &Path) -> Result<u64> {
    append_until_spare(log, group, path, 2, SPARE_FILE_BYTES).await
}

/// Append from `first` until the newest file came from a spare of `length`.
async fn append_until_spare(
    log: &ReplicaLog,
    group: &GroupLog,
    path: &Path,
    first: u64,
    length: u64,
) -> Result<u64> {
    for index in first..first + 500 {
        append_block(log, group, index).await?;
        let (file, bytes) = newest_log(path)?;
        if bytes == length && std::fs::read(file)?.ends_with(&[0; 64]) {
            return Ok(index);
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    bail!("no log file was made from a spare")
}

fn check_blocks(log: &ReplicaLog, last: u64) -> Result<()> {
    let group = log.group(&bootstrap(10).scope)?;
    ensure!(group.last_index()? == last, "lost the log tail");
    ensure!(group.initial_state()?.hard_state.commit == last);
    let entries = group.entries(2, last + 1, None, GetEntriesContext::empty(false))?;
    ensure!(entries.len() as u64 == last - 1);
    for found in entries {
        ensure!(found.data[..] == block(found.index)[..], "changed entry");
    }
    Ok(())
}

/// Copy a node's files. Each acknowledged write is synced, so a copy taken
/// while the node runs holds what a crash would leave.
fn copy_tree(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for found in std::fs::read_dir(from)? {
        let found = found?;
        if found.file_type()?.is_dir() {
            copy_tree(&found.path(), &to.join(found.file_name()))?;
        } else {
            std::fs::copy(found.path(), to.join(found.file_name()))?;
        }
    }
    Ok(())
}

async fn spare_node(
    domain: &ExecutionDomain,
    path: &Path,
    mode: LogOpenMode,
    process: u8,
) -> Result<ReplicaLog> {
    start(
        domain,
        spare_options(path, mode, process),
        Arc::new(DirectFileSystem),
    )
    .await
}

async fn refused(domain: &ExecutionDomain, path: &Path) -> Result<bool> {
    let result = domain
        .run(ReplicaLog::open(
            spare_options(path, LogOpenMode::Resume, 2),
            Arc::new(DirectFileSystem),
        ))
        .await?;
    Ok(matches!(result, Err(LogError::Corrupt(_))))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_image_of_a_spare_backed_log_recovers_and_keeps_appending() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let image = directory.path().join("image");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = spare_node(&domain, &path, LogOpenMode::Create, 1).await?;
    let group = log.create_group(bootstrap(10)).await?;
    let last = append_into_spare(&log, &group, &path).await?;
    copy_tree(&path, &image)?;
    log.close().await?;

    let leftover = image.join("log-spare").join("spare-0");
    std::fs::write(&leftover, b"partly written")?;
    let log = spare_node(&domain, &image, LogOpenMode::Resume, 2).await?;
    ensure!(!leftover.exists(), "an earlier spare was kept");
    check_blocks(&log, last)?;
    let group = log.group(&bootstrap(10).scope)?;
    append_block(&log, &group, last + 1).await?;
    log.close().await?;

    // The new write followed the last record; after the zeros it would be refused.
    let log = spare_node(&domain, &image, LogOpenMode::Resume, 3).await?;
    check_blocks(&log, last + 1)?;
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_image_recovers_after_the_log_file_length_changes() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let image = directory.path().join("image");
    let unrecorded = directory.path().join("unrecorded");
    let again = directory.path().join("again");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = spare_node(&domain, &path, LogOpenMode::Create, 1).await?;
    let group = log.create_group(bootstrap(10)).await?;
    let last = append_into_spare(&log, &group, &path).await?;
    copy_tree(&path, &image)?;
    copy_tree(&path, &unrecorded)?;
    log.close().await?;

    // Without the record, nothing explains the zeros.
    std::fs::remove_file(unrecorded.join("log-spare-length"))?;
    ensure!(
        refused(&domain, &unrecorded).await?,
        "opened an unexplained tail"
    );

    // The zeros have the length of the first process, not of this one.
    let mut longer = spare_options(&image, LogOpenMode::Resume, 2);
    longer.target_file_bytes = 2 * SPARE_FILE_BYTES;
    let log = start(&domain, longer, Arc::new(DirectFileSystem)).await?;
    check_blocks(&log, last)?;
    let group = log.group(&bootstrap(10).scope)?;
    let last = append_until_spare(&log, &group, &image, last + 1, 2 * SPARE_FILE_BYTES).await?;
    copy_tree(&image, &again)?;
    log.close().await?;

    // The record followed the second length.
    let log = spare_node(&domain, &again, LogOpenMode::Resume, 3).await?;
    check_blocks(&log, last)?;
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn data_past_unwritten_zeros_is_refused() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let image = directory.path().join("image");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = spare_node(&domain, &path, LogOpenMode::Create, 1).await?;
    let group = log.create_group(bootstrap(10)).await?;
    append_into_spare(&log, &group, &path).await?;
    copy_tree(&path, &image)?;
    log.close().await?;

    let (file, _) = newest_log(&image)?;
    let mut contents = std::fs::read(&file)?;
    *contents.last_mut().context("empty log file")? = 1;
    std::fs::write(&file, contents)?;
    ensure!(refused(&domain, &image).await?, "opened past a torn tail");
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unwritten_newest_file_is_started_again() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = spare_node(&domain, &path, LogOpenMode::Create, 1).await?;
    let group = log.create_group(bootstrap(10)).await?;
    for index in 2..=4 {
        append_block(&log, &group, index).await?;
    }
    log.close().await?;

    // A crash after a spare was renamed into the log, before its header.
    let (file, _) = newest_log(&path)?;
    let sequence: u64 = file
        .file_stem()
        .and_then(|stem| stem.to_str())
        .context("unnamed log file")?
        .parse()?;
    let next = path
        .join("log")
        .join(format!("{:016}.raftlog", sequence + 1));
    std::fs::write(&next, vec![0; SPARE_FILE_BYTES as usize])?;

    let log = spare_node(&domain, &path, LogOpenMode::Resume, 2).await?;
    check_blocks(&log, 4)?;
    let group = log.group(&bootstrap(10).scope)?;
    append_block(&log, &group, 5).await?;
    log.close().await?;
    let log = spare_node(&domain, &path, LogOpenMode::Resume, 3).await?;
    check_blocks(&log, 5)?;
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zeros_after_a_closed_log_are_refused() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("node");
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = spare_node(&domain, &path, LogOpenMode::Create, 1).await?;
    let group = log.create_group(bootstrap(10)).await?;
    append_block(&log, &group, 2).await?;
    log.close().await?;

    // A closed log has no preallocated tail, so zeros here replaced records.
    let (file, bytes) = newest_log(&path)?;
    ensure!(bytes + 4096 != SPARE_FILE_BYTES);
    std::fs::OpenOptions::new()
        .write(true)
        .open(file)?
        .set_len(bytes + 4096)?;
    ensure!(refused(&domain, &path).await?, "opened a zeroed tail");
    domain.shutdown().await;
    Ok(())
}
