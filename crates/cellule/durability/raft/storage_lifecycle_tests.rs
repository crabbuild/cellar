// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Lifecycle guards use the real serialized engine, fsync and retained reopen.
use super::*;
use crate::asyncrt::ExecutionDomain;
use crate::raft::fleet_stop::{BootBinding, StopSelector};
use cellule_logic::consensus::{DiskLineage, NodeId, ProcessGeneration};

use crate::raft::storage_fault as fault;

fn options(root: &std::path::Path) -> ReplicaLogOptions {
    ReplicaLogOptions::new(
        root.join("log"),
        NodeId::new([1; 16]).unwrap(),
        DiskLineage::new([2; 16]).unwrap(),
        ProcessGeneration::new([3; 16]).unwrap(),
        LogOpenMode::Create,
    )
}

fn boot(log: &ReplicaLog, epoch: u64, nonce: u8) -> anyhow::Result<BootBinding> {
    Ok(BootBinding {
        catalog: [4; 32],
        fleet: [5; 16],
        node: log.limits().node.bytes(),
        disk: log.limits().disk.bytes(),
        engine: log.storage_instance()?.bytes(),
        boot: [nonce; 16],
        process: log.limits().process.bytes(),
        epoch,
        join_key: crate::peer_probe::PeerProbeSigner::from_secret([6; 32]).public_key_bytes(),
    })
}

fn deadline(log: &ReplicaLog) -> anyhow::Result<u64> {
    Ok(log.domain().mono_ms()? + 5000)
}

fn stop(boot: &BootBinding, epoch: u64) -> StopSelector {
    StopSelector {
        purpose: crate::raft::fleet_stop::LifecyclePurpose::Evacuation,
        boot: boot.clone(),
        epoch,
        operation: [10; 16],
        finalization: [11; 16],
        request: [12; 16],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_maintenance_stop_requires_exact_gate_and_retains_acceptance(
) -> anyhow::Result<()> {
    use crate::raft::fleet_stop::LifecyclePurpose;
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut options = options(root.path());
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let binding = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: binding.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    let mut gate = stop(&binding, 2);
    assert!(log.lifecycle_guard()?.unwrap().admits_group_start(&binding));
    let mut other_boot = binding.clone();
    other_boot.boot = [99; 16];
    assert!(!log
        .lifecycle_guard()?
        .unwrap()
        .admits_group_start(&other_boot));
    gate.purpose = LifecyclePurpose::Maintenance;
    let mut selector = gate.clone();
    selector.finalization = [13; 16];
    selector.request = [14; 16];
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Stop {
            selector: selector.clone(),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::MaintenanceStop {
            selector: selector.clone(),
            quiescence: Box::new(gate.clone()),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    log.update_lifecycle(LifecycleUpdate::Quiesce {
        selector: gate.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(!log.lifecycle_guard()?.unwrap().admits_group_start(&binding));
    let mut foreign = gate.clone();
    foreign.request = [15; 16];
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::MaintenanceStop {
            selector: selector.clone(),
            quiescence: Box::new(foreign),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    for _ in 0..2 {
        log.update_lifecycle(LifecycleUpdate::MaintenanceStop {
            selector: selector.clone(),
            quiescence: Box::new(gate.clone()),
            deadline: deadline(&log)?,
        })
        .await?;
    }
    assert_eq!(log.lifecycle_guard()?.unwrap().accepted(), Some(&selector));
    assert!(!log.lifecycle_guard()?.unwrap().admits_group_start(&binding));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Fence {
            boot: binding,
            epoch: gate.epoch,
            operation: gate.operation,
            request: [16; 16],
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::AlreadyExists)
    ));
    log.close().await?;
    options.mode = LogOpenMode::Resume;
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    assert_eq!(log.lifecycle_guard()?.unwrap().accepted(), Some(&selector));
    log.close().await?;
    options.process = ProcessGeneration::new([4; 16])?;
    let log = domain
        .run(ReplicaLog::open(
            options,
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let next = boot(&log, 3, 8)?;
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Boot {
            boot: next.clone(),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    let mut returned = stop(&next, 4);
    returned.purpose = LifecyclePurpose::Maintenance;
    log.update_lifecycle(LifecycleUpdate::MaintenanceBoot {
        stop: Box::new(selector.clone()),
        quiescence: Box::new(returned.clone()),
        deadline: deadline(&log)?,
    })
    .await?;
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&returned));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::MaintenanceStop {
            selector,
            quiescence: Box::new(gate),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    assert!(log.lifecycle_guard()?.unwrap().accepted().is_none());
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_maintenance_stop_refuses_fenced_newer_and_expired_gates(
) -> anyhow::Result<()> {
    use crate::raft::fleet_stop::LifecyclePurpose;
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            options(root.path()),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let binding = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: binding.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    let mut gate = stop(&binding, 2);
    gate.purpose = LifecyclePurpose::Maintenance;
    let mut selector = gate.clone();
    selector.finalization = [13; 16];
    selector.request = [14; 16];
    log.update_lifecycle(LifecycleUpdate::Quiesce {
        selector: gate.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(log
        .update_lifecycle(LifecycleUpdate::MaintenanceStop {
            selector: selector.clone(),
            quiescence: Box::new(gate.clone()),
            deadline: 0
        })
        .await
        .is_err());
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&gate));
    log.update_lifecycle(LifecycleUpdate::Fence {
        boot: binding,
        epoch: gate.epoch,
        operation: gate.operation,
        request: [15; 16],
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::MaintenanceStop {
            selector: selector.clone(),
            quiescence: Box::new(gate.clone()),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    let mut newer = gate.clone();
    newer.epoch += 1;
    newer.operation = [16; 16];
    log.update_lifecycle(LifecycleUpdate::Quiesce {
        selector: newer.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::MaintenanceStop {
            selector,
            quiescence: Box::new(gate),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&newer));
    assert!(log.lifecycle_guard()?.unwrap().accepted().is_none());
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_quiesce_and_same_epoch_fence_survive_reopen() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut options = options(root.path());
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let binding = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: binding.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    let mut selector = stop(&binding, 2);
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Quiesce {
            selector: selector.clone(),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    selector.purpose = crate::raft::fleet_stop::LifecyclePurpose::Maintenance;
    for _ in 0..2 {
        log.update_lifecycle(LifecycleUpdate::Quiesce {
            selector: selector.clone(),
            deadline: deadline(&log)?,
        })
        .await?;
    }
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&selector));
    assert!(log.lifecycle_guard()?.unwrap().accepted().is_none());
    log.close().await?;
    options.mode = LogOpenMode::Resume;
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&selector));
    for _ in 0..2 {
        log.update_lifecycle(LifecycleUpdate::Fence {
            boot: binding.clone(),
            epoch: selector.epoch,
            operation: selector.operation,
            request: [13; 16],
            deadline: deadline(&log)?,
        })
        .await?;
    }
    log.close().await?;
    let log = domain
        .run(ReplicaLog::open(
            options,
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    assert!(log.lifecycle_guard()?.unwrap().quiescing().is_none());
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Quiesce {
            selector: selector.clone(),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Stop {
            selector: stop(&binding, 2),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Fence {
            boot: binding,
            epoch: selector.epoch,
            operation: selector.operation,
            request: [14; 16],
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    selector.epoch += 1;
    log.update_lifecycle(LifecycleUpdate::Quiesce {
        selector: selector.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&selector));
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_fences_and_boot_nonce_survive_reopen() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut options = options(root.path());
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let first = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: first.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    log.update_lifecycle(LifecycleUpdate::Fence {
        boot: first.clone(),
        epoch: 2,
        operation: [10; 16],
        request: [13; 16],
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Stop {
            selector: stop(&first, 2),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    log.close().await?;
    options.mode = LogOpenMode::Resume;
    // Deliberately reuse the process hint: the boot nonce must still fence old
    // requests independently of a caller's process-generation convention.
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let rebound = boot(&log, 3, 7)?;
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Boot {
            boot: rebound,
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    let second = boot(&log, 3, 8)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: second.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Stop {
            selector: stop(&first, 2),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    let accepted = stop(&second, 4);
    log.update_lifecycle(LifecycleUpdate::Stop {
        selector: accepted.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    log.update_lifecycle(LifecycleUpdate::Stop {
        selector: accepted.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Fence {
            boot: second,
            epoch: 5,
            operation: [10; 16],
            request: [14; 16],
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::AlreadyExists)
    ));
    log.close().await?;
    assert_eq!(log.lifecycle_guard()?.unwrap().accepted(), Some(&accepted));
    let log = domain
        .run(ReplicaLog::open(
            options,
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    assert_eq!(log.lifecycle_guard()?.unwrap().accepted(), Some(&accepted));
    let mut foreign = boot(&log, 6, 9)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: foreign.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Stop {
            selector: accepted,
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    foreign.catalog = [90; 32];
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Boot {
            boot: foreign,
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_expired_queued_stop_has_no_effect() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let gate = fault::Gate::new(None);
    let log = domain
        .run(ReplicaLog::open(
            options(root.path()),
            Arc::new(fault::FaultFileSystem { gate: gate.clone() }),
        ))
        .await??;
    let binding = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: binding.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    let release = gate.arm(fault::HOLD_SYNC);
    let writer = log.clone();
    let prior = domain.spawn(async move { writer.reserve_node_revision().await })?;
    domain
        .run(crate::asyncrt::timeout(
            Duration::from_secs(5),
            gate.entered.notified(),
        ))
        .await??;
    let mut pending = Box::pin(log.update_lifecycle(LifecycleUpdate::Stop {
        selector: stop(&binding, 2),
        deadline: log.domain().mono_ms()? + 25,
    }));
    assert!(futures_util::poll!(pending.as_mut()).is_pending());
    domain
        .run(async { crate::asyncrt::sleep(Duration::from_millis(75)).await })
        .await?;
    drop(release);
    prior.await??;
    assert!(
        matches!(pending.await, Err(LogError::Invalid(reason)) if reason == "expired node lifecycle command")
    );
    assert!(log.lifecycle_guard()?.unwrap().accepted().is_none());
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_failed_sync_grants_no_cached_acceptance() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let gate = fault::Gate::new(None);
    let log = domain
        .run(ReplicaLog::open(
            options(root.path()),
            Arc::new(fault::FaultFileSystem { gate: gate.clone() }),
        ))
        .await??;
    let binding = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: binding.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    let release = gate.arm(fault::FAIL_SYNC);
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Stop {
            selector: stop(&binding, 2),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::Io(_))
    ));
    drop(release);
    assert!(log.close().await.is_err());
    assert!(log.lifecycle_guard()?.unwrap().accepted().is_none());
    // A failed sync is ambiguous on disk; this test does not assert that the
    // mutation failed to commit. It asserts only the absence of cached proof.
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_missing_record_refuses_resume() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut options = options(root.path());
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let performance = log.performance();
    log.close().await?;
    let dir = options.directory.join("log").to_string_lossy().into_owned();
    domain
        .blocking(move || -> anyhow::Result<()> {
            let engine = Engine::open_with_file_system(
                raft_engine::Config {
                    dir,
                    ..Default::default()
                },
                Arc::new(EngineFileSystem::new(
                    Arc::new(cellule_ltx::DirectFileSystem),
                    performance,
                )),
            )?;
            let mut batch = LogBatch::default();
            batch.delete(0, LIFECYCLE_KEY.to_vec());
            engine.write(&mut batch, true)?;
            Ok(())
        })?
        .await??;
    options.mode = LogOpenMode::Resume;
    assert!(matches!(
        domain
            .run(ReplicaLog::open(
                options,
                Arc::new(cellule_ltx::DirectFileSystem)
            ))
            .await?,
        Err(LogError::LostStableState)
    ));
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_return_requires_exact_stop_and_persists_closed_gate() -> anyhow::Result<()>
{
    use crate::raft::fleet_stop::LifecyclePurpose;
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut options = options(root.path());
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let first = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: first.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    let mut gate = stop(&first, 2);
    gate.purpose = LifecyclePurpose::Maintenance;
    let mut accepted = gate.clone();
    accepted.request = [14; 16];
    log.update_lifecycle(LifecycleUpdate::Quiesce {
        selector: gate.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    log.update_lifecycle(LifecycleUpdate::MaintenanceStop {
        selector: accepted.clone(),
        quiescence: Box::new(gate),
        deadline: deadline(&log)?,
    })
    .await?;
    log.close().await?;
    options.mode = LogOpenMode::Resume;
    options.process = ProcessGeneration::new([4; 16])?;
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let next = boot(&log, 3, 8)?;
    let mut returned = stop(&next, 4);
    returned.purpose = LifecyclePurpose::Maintenance;
    let mut foreign = accepted.clone();
    foreign.request = [15; 16];
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::MaintenanceBoot {
            stop: Box::new(foreign),
            quiescence: Box::new(returned.clone()),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    let mut changed = returned.clone();
    changed.operation = [16; 16];
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::MaintenanceBoot {
            stop: Box::new(accepted.clone()),
            quiescence: Box::new(changed),
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::MaintenanceBoot {
            stop: Box::new(accepted.clone()),
            quiescence: Box::new(returned.clone()),
            deadline: log.domain().mono_ms()?
        })
        .await,
        Err(LogError::Invalid(message)) if message == "expired node lifecycle command"
    ));
    assert_eq!(log.lifecycle_guard()?.unwrap().accepted(), Some(&accepted));
    for _ in 0..2 {
        log.update_lifecycle(LifecycleUpdate::MaintenanceBoot {
            stop: Box::new(accepted.clone()),
            quiescence: Box::new(returned.clone()),
            deadline: deadline(&log)?,
        })
        .await?;
    }
    log.close().await?;
    let log = domain
        .run(ReplicaLog::open(
            options,
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&returned));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Boot {
            boot: boot(&log, 5, 9)?,
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Fence {
            boot: first,
            epoch: returned.epoch,
            operation: returned.operation,
            request: [17; 16],
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&returned));
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_resume_requires_exact_gate_and_survives_reopen() -> anyhow::Result<()> {
    use crate::raft::fleet_stop::LifecyclePurpose;
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut options = options(root.path());
    let log = domain
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let binding = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: binding.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    let mut gate = stop(&binding, 2);
    gate.purpose = LifecyclePurpose::Maintenance;
    let mut resume = gate.clone();
    resume.request = [19; 16];
    log.update_lifecycle(LifecycleUpdate::Quiesce {
        selector: gate.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    for field in 0..4 {
        let mut wrong = gate.clone();
        match field {
            0 => wrong.request = [20; 16],
            1 => wrong.operation = [20; 16],
            2 => wrong.finalization = [20; 16],
            _ => wrong.boot.boot = [20; 16],
        }
        assert!(matches!(
            log.update_lifecycle(LifecycleUpdate::Resume {
                selector: resume.clone(),
                quiescence: Box::new(wrong),
                deadline: deadline(&log)?
            })
            .await,
            Err(LogError::WrongIdentity)
        ));
    }
    assert!(log
        .update_lifecycle(LifecycleUpdate::Resume {
            selector: resume.clone(),
            quiescence: Box::new(gate.clone()),
            deadline: 0
        })
        .await
        .is_err());
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&gate));
    for _ in 0..2 {
        log.update_lifecycle(LifecycleUpdate::Resume {
            selector: resume.clone(),
            quiescence: Box::new(gate.clone()),
            deadline: deadline(&log)?,
        })
        .await?;
    }
    assert_eq!(
        log.lifecycle_guard()?.unwrap().resumed(),
        Some((&resume, &gate))
    );
    assert!(log.lifecycle_guard()?.unwrap().admits_group_start(&binding));
    assert!(matches!(
        log.update_lifecycle(LifecycleUpdate::Fence {
            boot: binding.clone(),
            epoch: gate.epoch,
            operation: gate.operation,
            request: [21; 16],
            deadline: deadline(&log)?
        })
        .await,
        Err(LogError::WrongIdentity)
    ));
    log.close().await?;
    options.mode = LogOpenMode::Resume;
    let log = domain
        .run(ReplicaLog::open(
            options,
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    assert_eq!(
        log.lifecycle_guard()?.unwrap().resumed(),
        Some((&resume, &gate))
    );
    assert!(log.lifecycle_guard()?.unwrap().accepted().is_none());
    let next = boot(&log, 3, 8)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: next.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(log
        .update_lifecycle(LifecycleUpdate::Resume {
            selector: resume,
            quiescence: Box::new(gate),
            deadline: deadline(&log)?
        })
        .await
        .is_err());
    assert_eq!(log.lifecycle_guard()?.unwrap().boot, next);
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_lifecycle_resume_refuses_cancelled_or_replaced_gate() -> anyhow::Result<()> {
    use crate::raft::fleet_stop::LifecyclePurpose;
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            options(root.path()),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let binding = boot(&log, 1, 7)?;
    log.update_lifecycle(LifecycleUpdate::Boot {
        boot: binding.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    let mut gate = stop(&binding, 2);
    gate.purpose = LifecyclePurpose::Maintenance;
    let mut resume = gate.clone();
    resume.request = [19; 16];
    log.update_lifecycle(LifecycleUpdate::Quiesce {
        selector: gate.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    log.update_lifecycle(LifecycleUpdate::Fence {
        boot: binding,
        epoch: gate.epoch,
        operation: gate.operation,
        request: [20; 16],
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(log
        .update_lifecycle(LifecycleUpdate::Resume {
            selector: resume.clone(),
            quiescence: Box::new(gate.clone()),
            deadline: deadline(&log)?
        })
        .await
        .is_err());
    let mut next = gate.clone();
    next.epoch += 1;
    next.operation = [21; 16];
    log.update_lifecycle(LifecycleUpdate::Quiesce {
        selector: next.clone(),
        deadline: deadline(&log)?,
    })
    .await?;
    assert!(log
        .update_lifecycle(LifecycleUpdate::Resume {
            selector: resume,
            quiescence: Box::new(gate),
            deadline: deadline(&log)?
        })
        .await
        .is_err());
    assert_eq!(log.lifecycle_guard()?.unwrap().quiescing(), Some(&next));
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}
