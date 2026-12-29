// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::{
    options::{LogOpenMode, ReplicaLogOptions},
    storage::ReplicaLog,
};
use cellule_logic::consensus::{DiskLineage, GroupId, IncarnationId, NodeId, ProcessGeneration};
use futures_util::FutureExt;

struct Fixture {
    admission: Arc<Admission>,
    log: ReplicaLog,
    domain: crate::asyncrt::ExecutionDomain,
    _root: tempfile::TempDir,
}

impl Fixture {
    #[allow(clippy::disallowed_methods)]
    async fn new(node_items: usize, group_items: usize) -> anyhow::Result<Self> {
        let root = tempfile::tempdir()?;
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let log = domain
            .run(ReplicaLog::open(
                ReplicaLogOptions::new(
                    root.path().join("raft"),
                    NodeId::new([1; 16])?,
                    DiskLineage::new([2; 16])?,
                    ProcessGeneration::new([3; 16])?,
                    LogOpenMode::Create,
                ),
                Arc::new(cellule_ltx::DirectFileSystem),
            ))
            .await??;
        let admission = Admission::new(
            CellSqlLimits {
                workers: 1,
                queue_per_worker: 4,
                max_pending_cells: node_items,
                group_pending_cells: group_items,
                node_bytes: 128,
                group_bytes: 64,
            },
            log.claim_sql_pool()?,
            2,
            log.performance(),
        );
        Ok(Self {
            _root: root,
            domain,
            log,
            admission,
        })
    }

    async fn close(self) -> anyhow::Result<()> {
        assert_eq!(self.admission.usage()?, (0, 0, 0));
        drop(self.admission);
        self.log.close().await?;
        self.domain.shutdown().await;
        Ok(())
    }
}

fn group(id: u8) -> anyhow::Result<GroupHistory> {
    Ok(GroupHistory {
        cluster: ClusterId::new([4; 16])?,
        namespace: NamespaceId::new([5; 16])?,
        group: GroupId::new([id; 16])?,
        incarnation: IncarnationId::new([id; 16])?,
    })
}

fn cell(group: GroupHistory, name: &str) -> anyhow::Result<CellHistory> {
    Ok(CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: CellId::new(name)?,
        incarnation: group.incarnation,
    })
}

fn refused(fixture: &Fixture, cell: &CellHistory, group: GroupHistory, bytes: usize) -> Failure {
    fixture
        .admission
        .reserve_stage(cell, group, bytes)
        .err()
        .expect("reservation refused")
}

#[tokio::test]
async fn queued_writer_bank_refusal_preserves_fitting_wait_proof() -> anyhow::Result<()> {
    let f = Fixture::new(2, 2).await?;
    let group = group(6)?;
    let (holder, mut physical) = f.admission.reserve(&cell(group, "a")?, group, 64)?;
    let failure = f
        .admission
        .reserve_queued(&cell(group, "b")?, group, 8)
        .await
        .err()
        .expect("full group bank refused before writer queueing");
    assert!(matches!(
        failure.error,
        ExecutionError::Refused(CommandFailure::Overloaded)
    ));
    let capacity = failure.wait.expect("queued path retains bank wait proof");
    assert_eq!(f.admission.usage()?, (1, 64, 1));
    {
        let mut wait = std::pin::pin!(capacity.released());
        assert!(wait.as_mut().now_or_never().is_none());
        Bytes::shrink(&mut physical, 56)?;
        assert!(wait.as_mut().now_or_never().is_some());
    }
    let admitted = f
        .admission
        .reserve_queued(&cell(group, "b")?, group, 8)
        .await
        .map_err(|failure| failure.error)?;
    assert_eq!(f.admission.usage()?, (2, 64, 2));
    drop((holder, physical, admitted, capacity));
    f.close().await
}

#[tokio::test]
async fn capacity_wait_wakes_after_shrink_and_last_retained_owner() -> anyhow::Result<()> {
    let f = Fixture::new(4, 4).await?;
    let group = group(6)?;
    let (lease, mut bytes) = f.admission.reserve(&cell(group, "a")?, group, 64)?;
    let capacity = refused(&f, &cell(group, "b")?, group, 16)
        .wait
        .expect("group capacity proof");
    drop(lease);
    assert_eq!(f.admission.usage()?, (0, 64, 1));
    {
        let mut wait = std::pin::pin!(capacity.released());
        assert!(wait.as_mut().now_or_never().is_none());
        Bytes::shrink(&mut bytes, 48)?;
        assert!(wait.as_mut().now_or_never().is_some());
    }
    let retained = bytes.clone();
    let (other, other_bytes) = f.admission.reserve(&cell(group, "b")?, group, 16)?;
    let final_credit = refused(&f, &cell(group, "c")?, group, 16)
        .wait
        .expect("retained output proof");
    {
        let mut wait = std::pin::pin!(final_credit.released());
        assert!(wait.as_mut().now_or_never().is_none());
        drop(bytes);
        assert!(
            wait.as_mut().now_or_never().is_none(),
            "one output clone still owns the credit"
        );
        drop(retained);
        assert!(wait.as_mut().now_or_never().is_some());
    }
    drop((other, other_bytes, capacity, final_credit));
    f.close().await
}

#[tokio::test]
async fn item_pressure_ignores_byte_shrink_until_owner_exits() -> anyhow::Result<()> {
    let f = Fixture::new(2, 1).await?;
    let group = group(6)?;
    let (lease, mut bytes) = f.admission.reserve(&cell(group, "a")?, group, 32)?;
    let capacity = refused(&f, &cell(group, "b")?, group, 1)
        .wait
        .expect("item capacity proof");
    {
        let mut wait = std::pin::pin!(capacity.released());
        assert!(wait.as_mut().now_or_never().is_none());
        drop(lease);
        Bytes::shrink(&mut bytes, 0)?;
        assert_eq!(f.admission.usage()?, (0, 0, 1));
        assert!(wait.as_mut().now_or_never().is_none());
        drop(bytes);
        assert!(wait.as_mut().now_or_never().is_some());
    }
    drop(capacity);
    f.close().await
}

#[tokio::test]
async fn late_fitting_waiters_recheck_after_a_consumed_signal() -> anyhow::Result<()> {
    let f = Fixture::new(4, 4).await?;
    let group = group(6)?;
    let (a, mut bytes) = f.admission.reserve(&cell(group, "a")?, group, 64)?;
    let first = refused(&f, &cell(group, "b")?, group, 8)
        .wait
        .expect("first wait");
    let second = refused(&f, &cell(group, "c")?, group, 16)
        .wait
        .expect("second wait");
    Bytes::shrink(&mut bytes, 40)?;
    assert!(first
        .bank
        .upgrade()
        .expect("live retained bank")
        .wake
        .notified()
        .now_or_never()
        .is_some());
    assert!(first.released().now_or_never().is_some());
    assert!(
        second.released().now_or_never().is_some(),
        "credit can fit multiple late waiters"
    );
    let b = f.admission.reserve(&cell(group, "b")?, group, 8)?;
    let c = f.admission.reserve(&cell(group, "c")?, group, 16)?;
    assert_eq!(f.admission.usage()?.1, 64);
    drop((a, bytes, b, c, first, second));
    f.close().await
}

#[tokio::test]
async fn nonfitting_waiter_preserves_fitting_cell_and_other_group_progress() -> anyhow::Result<()> {
    let f = Fixture::new(4, 4).await?;
    let hot = group(6)?;
    let cold = group(7)?;
    let (a, mut bytes) = f.admission.reserve(&cell(hot, "a")?, hot, 64)?;
    let large = refused(&f, &cell(hot, "b")?, hot, 32)
        .wait
        .expect("large wait");
    let small = refused(&f, &cell(hot, "c")?, hot, 8)
        .wait
        .expect("small wait");
    let other_group = f.admission.reserve(&cell(cold, "d")?, cold, 32)?;
    {
        let mut large_wait = std::pin::pin!(large.released());
        let mut small_wait = std::pin::pin!(small.released());
        assert!(large_wait.as_mut().now_or_never().is_none());
        assert!(small_wait.as_mut().now_or_never().is_none());
        Bytes::shrink(&mut bytes, 56)?;
        assert!(large_wait.as_mut().now_or_never().is_none());
        assert!(small_wait.as_mut().now_or_never().is_some());
    }
    let fitting = f.admission.reserve(&cell(hot, "c")?, hot, 8)?;
    assert_eq!(f.admission.usage()?.1, 96);
    drop((a, bytes, fitting, other_group, large, small));
    f.close().await
}

#[tokio::test]
async fn oversized_and_retired_reservations_never_grant_wait_proofs() -> anyhow::Result<()> {
    let f = Fixture::new(4, 4).await?;
    let group = group(6)?;
    for bytes in [65, 129] {
        let failure = refused(&f, &cell(group, "a")?, group, bytes);
        assert!(matches!(
            failure.error,
            ExecutionError::Refused(CommandFailure::Overloaded)
        ));
        assert!(failure.wait.is_none());
        assert_eq!(f.admission.usage()?, (0, 0, 0));
    }
    assert!(f.admission.retire(group)?);
    let retired = refused(&f, &cell(group, "a")?, group, 1);
    assert!(matches!(
        retired.error,
        ExecutionError::Refused(CommandFailure::Unavailable)
    ));
    assert!(retired.wait.is_none());
    f.close().await
}

#[tokio::test]
async fn retirement_wakes_waiter_without_refunding_physical_work() -> anyhow::Result<()> {
    let f = Fixture::new(4, 4).await?;
    let group = group(6)?;
    let physical = f.admission.reserve(&cell(group, "a")?, group, 64)?;
    let capacity = refused(&f, &cell(group, "b")?, group, 8)
        .wait
        .expect("wait proof");
    let mut progress = f.admission.writer_progress();
    {
        let mut wait = std::pin::pin!(capacity.released());
        assert!(wait.as_mut().now_or_never().is_none());
        assert!(!f.admission.retire(group)?);
        assert!(progress.changed().now_or_never().is_some());
        assert_eq!(f.admission.usage()?.1, 64);
        drop(physical);
        assert!(wait.as_mut().now_or_never().is_some());
    }
    assert!(f.admission.retire(group)?);
    assert!(
        capacity.released().now_or_never().is_some(),
        "an unpolled proof does not retain the retired owner"
    );
    drop(capacity);
    f.admission.release_reclaimed_group(group)?;
    f.close().await
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn writer_release_wakes_waiters_without_raft_apply() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                root.path().join("raft"),
                NodeId::new([1; 16])?,
                DiskLineage::new([2; 16])?,
                ProcessGeneration::new([3; 16])?,
                LogOpenMode::Create,
            ),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let group = GroupHistory {
        cluster: ClusterId::new([4; 16])?,
        namespace: NamespaceId::new([5; 16])?,
        group: GroupId::new([6; 16])?,
        incarnation: IncarnationId::new([7; 16])?,
    };
    let cell = CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: cellule_logic::cell_group::CellId::new("writer")?,
        incarnation: group.incarnation,
    };
    let admission = Admission::new(
        CellSqlLimits {
            workers: 1,
            queue_per_worker: 4,
            max_pending_cells: 4,
            group_pending_cells: 4,
            node_bytes: 16_384,
            group_bytes: 8192,
        },
        log.claim_sql_pool()?,
        2,
        log.performance(),
    );
    let mut progress = admission.writer_progress();
    let (mut first, first_bytes) = admission.reserve(&cell, group, 1024)?;
    assert!(matches!(
        admission.reserve(&cell, group, 1024),
        Err(ExecutionError::Busy)
    ));
    // No group exists and no Raft apply can wake this waiter. Parking must
    // publish local progress even while the original physical bytes stay held.
    first.park()?;
    domain
        .run(crate::asyncrt::timeout(
            std::time::Duration::from_secs(1),
            progress.changed(),
        ))
        .await???;
    let (second, second_bytes) = admission.reserve(&cell, group, 1024)?;
    assert!(std::future::poll_fn(|cx| first.resume(cx))
        .now_or_never()
        .is_none());
    drop(second);
    domain
        .run(crate::asyncrt::timeout(
            std::time::Duration::from_secs(1),
            progress.changed(),
        ))
        .await???;
    std::future::poll_fn(|cx| first.resume(cx)).await?;
    drop(first);
    domain
        .run(crate::asyncrt::timeout(
            std::time::Duration::from_secs(1),
            progress.changed(),
        ))
        .await???;
    assert_eq!(admission.usage()?.0, 0);
    assert_eq!(
        admission.usage()?.2,
        2,
        "physical ownership must stay charged after writer release"
    );
    drop((first_bytes, second_bytes, admission));
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn retirement_seals_late_sql_without_refunding_held_or_other_group_work() -> anyhow::Result<()>
{
    let root = tempfile::tempdir()?;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                root.path().join("raft"),
                NodeId::new([1; 16])?,
                DiskLineage::new([2; 16])?,
                ProcessGeneration::new([3; 16])?,
                LogOpenMode::Create,
            ),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let limits = CellSqlLimits {
        workers: 1,
        queue_per_worker: 4,
        max_pending_cells: 4,
        group_pending_cells: 2,
        node_bytes: 16_384,
        group_bytes: 8192,
    };
    let admission = Admission::new(limits, log.claim_sql_pool()?, 2, log.performance());
    let history = |id| -> anyhow::Result<GroupHistory> {
        Ok(GroupHistory {
            cluster: ClusterId::new([4; 16])?,
            namespace: NamespaceId::new([5; 16])?,
            group: GroupId::new([id; 16])?,
            incarnation: IncarnationId::new([id; 16])?,
        })
    };
    let first = history(6)?;
    let second = history(7)?;
    let response = admission.reserve_read(first, 1024)?;
    let physical = response.clone();
    assert!(!admission.retire(first)?);
    drop(response);
    assert!(!admission.retire(first)?);
    assert!(matches!(
        admission.reserve_read(first, 1024),
        Err(ExecutionError::Refused(CommandFailure::Unavailable))
    ));
    let unrelated = admission.reserve_read(second, 1024)?;
    drop(physical);
    assert!(admission.retire(first)?);
    assert_eq!(admission.usage()?.2, 1);
    assert!(!admission.retire(second)?);
    assert!(matches!(
        admission.retire(history(8)?),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    drop(unrelated);
    assert!(admission.retire(second)?);
    drop(admission);
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn queued_writers_precede_callback_resume_and_cancel_without_refunding_physical_work(
) -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                root.path().join("raft"),
                NodeId::new([1; 16])?,
                DiskLineage::new([2; 16])?,
                ProcessGeneration::new([3; 16])?,
                LogOpenMode::Create,
            ),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let admission = Admission::new(
        CellSqlLimits {
            workers: 1,
            queue_per_worker: 4,
            max_pending_cells: 4,
            group_pending_cells: 3,
            node_bytes: 16_384,
            group_bytes: 8192,
        },
        log.claim_sql_pool()?,
        2,
        log.performance(),
    );
    let group = GroupHistory {
        cluster: ClusterId::new([4; 16])?,
        namespace: NamespaceId::new([5; 16])?,
        group: GroupId::new([6; 16])?,
        incarnation: IncarnationId::new([7; 16])?,
    };
    let cell = CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: CellId::new("workflow:one")?,
        incarnation: group.incarnation,
    };
    let (mut callback, physical) = admission.reserve(&cell, group, 1024)?;
    let mut control = Box::pin(admission.reserve_queued(&cell, group, 1024));
    assert!(control.as_mut().now_or_never().is_none());
    assert!(callback.contended());
    assert_eq!(admission.usage()?, (1, 2048, 2));
    // Queued requests consume exactly the ordinary item and byte budgets.
    let mut cancelled = Box::pin(admission.reserve_queued(&cell, group, 1024));
    assert!(cancelled.as_mut().now_or_never().is_none());
    assert!(matches!(
        admission.reserve_read(group, 1024),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    drop(cancelled);
    assert_eq!(admission.usage()?, (1, 2048, 2));
    callback.park()?;
    // A ready callback cannot jump ahead of the control already in the FIFO.
    let mut resumed = Box::pin(std::future::poll_fn(|cx| callback.resume(cx)));
    assert!(resumed.as_mut().now_or_never().is_none());
    assert!(matches!(
        admission.reserve(&cell, group, 1024),
        Err(ExecutionError::Busy)
    ));
    let (control, control_bytes) = control.await.map_err(|failure| failure.error)?;
    assert!(resumed.as_mut().now_or_never().is_none());
    drop(control);
    resumed.await?;
    drop(control_bytes);
    assert_eq!(admission.usage()?, (1, 1024, 1));
    // Closing wakes a queued writer and refuses late requests; it does not
    // refund a callback or its retained output before physical ownership ends.
    let mut waiting = Box::pin(admission.reserve_queued(&cell, group, 1024));
    assert!(waiting.as_mut().now_or_never().is_none());
    admission.close();
    assert!(matches!(
        waiting.await.map_err(|failure| failure.error),
        Err(ExecutionError::Refused(CommandFailure::Unavailable))
    ));
    assert!(matches!(
        admission.reserve_read(group, 1024),
        Err(ExecutionError::Refused(CommandFailure::Unavailable))
    ));
    assert_eq!(admission.usage()?, (1, 1024, 1));
    drop(callback);
    assert_eq!(admission.usage()?, (0, 1024, 1));
    assert!(admission.state.lock().unwrap().writers.is_empty());
    drop(physical);
    assert_eq!(admission.usage()?, (0, 0, 0));
    drop(admission);
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn writer_contention_and_release_retain_physical_admission() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                root.path().join("raft"),
                NodeId::new([1; 16])?,
                DiskLineage::new([2; 16])?,
                ProcessGeneration::new([3; 16])?,
                LogOpenMode::Create,
            ),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let group = GroupHistory {
        cluster: ClusterId::new([4; 16])?,
        namespace: NamespaceId::new([5; 16])?,
        group: GroupId::new([6; 16])?,
        incarnation: IncarnationId::new([7; 16])?,
    };
    let cell = CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: cellule_logic::cell_group::CellId::new("writer")?,
        incarnation: group.incarnation,
    };
    let admission = Admission::new(
        CellSqlLimits {
            workers: 1,
            queue_per_worker: 4,
            max_pending_cells: 4,
            group_pending_cells: 4,
            node_bytes: 16_384,
            group_bytes: 8192,
        },
        log.claim_sql_pool()?,
        2,
        log.performance(),
    );
    let mut progress = admission.writer_progress();
    let (mut first, first_bytes) = admission.reserve(&cell, group, 1024)?;
    assert!(matches!(
        admission.reserve(&cell, group, 1024),
        Err(ExecutionError::Busy)
    ));
    assert!(!first.contended());
    let waiting = admission.note_writer_wait(&cell)?;
    assert!(
        first.contended(),
        "a synchronous writer must be able to force yielding"
    );
    drop(waiting);
    assert!(
        !first.contended(),
        "cancelled waiters must release their dependency"
    );
    // No group exists and no Raft apply can wake this waiter. Parking must
    // publish local progress even while the original physical bytes stay held.
    first.park()?;
    domain
        .run(crate::asyncrt::timeout(
            std::time::Duration::from_secs(1),
            progress.changed(),
        ))
        .await???;
    let (second, second_bytes) = admission.reserve(&cell, group, 1024)?;
    assert!(std::future::poll_fn(|cx| first.resume(cx))
        .now_or_never()
        .is_none());
    drop(second);
    domain
        .run(crate::asyncrt::timeout(
            std::time::Duration::from_secs(1),
            progress.changed(),
        ))
        .await???;
    std::future::poll_fn(|cx| first.resume(cx)).await?;
    drop(first);
    domain
        .run(crate::asyncrt::timeout(
            std::time::Duration::from_secs(1),
            progress.changed(),
        ))
        .await???;
    assert_eq!(admission.usage()?.0, 0);
    assert_eq!(
        admission.usage()?.2,
        2,
        "physical ownership must stay charged after writer release"
    );
    drop((first_bytes, second_bytes, admission));
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn joined_queries_release_only_unique_items_and_keep_retirement_pins() -> anyhow::Result<()> {
    for node_items in [1, 2] {
        let f = Fixture::new(node_items, 1).await?;
        let group = group(6)?;
        let mut output = f.admission.reserve_read(group, 32)?;
        let physical = output.clone();
        Bytes::retain_joined(&mut output);
        assert_eq!(f.admission.usage()?, (0, 32, 1));
        let capacity = refused(&f, &cell(group, "waiting-reader")?, group, 1)
            .wait
            .expect("the original node or group item is still occupied");
        {
            let mut wait = std::pin::pin!(capacity.released());
            assert!(wait.as_mut().now_or_never().is_none());
            drop(physical);
            assert!(wait.as_mut().now_or_never().is_none());
            Bytes::retain_joined(&mut output);
            assert!(wait.as_mut().now_or_never().is_some());
        }
        Bytes::retain_joined(&mut output);
        assert_eq!(f.admission.usage()?, (0, 32, 0));
        let mut other = f.admission.reserve_read(group, 32)?;
        assert_eq!(f.admission.usage()?, (0, 64, 1));
        Bytes::retain_joined(&mut other);
        assert_eq!(f.admission.usage()?, (0, 64, 0));
        assert!(matches!(
            f.admission.reserve_read(group, 1),
            Err(ExecutionError::Refused(CommandFailure::Overloaded))
        ));
        assert_eq!(f.admission.usage()?, (0, 64, 0));
        assert!(!f.admission.retire(group)?);
        assert!(matches!(
            f.admission.release_reclaimed_group(group),
            Err(ExecutionError::Busy)
        ));
        assert!(matches!(
            f.admission.reserve_read(group, 1),
            Err(ExecutionError::Refused(CommandFailure::Unavailable))
        ));
        drop((output, other, capacity));
        assert!(f.admission.retire(group)?);
        f.admission.release_reclaimed_group(group)?;
        f.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn one_returned_node_item_grants_one_retry_and_is_redeemed_once() -> anyhow::Result<()> {
    let f = Fixture::new(1, 1).await?;
    let group = group(6)?;
    let cell_a = cell(group, "a")?;
    let cell_b = cell(group, "b")?;
    let holder = f.admission.reserve(&cell_a, group, 32)?;
    let first = refused(&f, &cell_b, group, 32).wait.expect("node wait");
    let cell_c = cell(group, "c")?;
    let second = refused(&f, &cell_c, group, 16).wait.expect("node wait");
    {
        let mut first = std::pin::pin!(first.retry(true));
        let mut second = std::pin::pin!(second.retry(true));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());
        drop(holder);
        let credit = first.as_mut().now_or_never().flatten().expect("one credit");
        assert!(second.as_mut().now_or_never().is_none());
        assert_eq!(f.admission.usage()?, (0, 32, 1));
        let admitted = f
            .admission
            .reserve_retry(&cell_b, group, 32, Some(credit))
            .map_err(|failure| failure.error)?;
        assert_eq!(f.admission.usage()?, (1, 32, 1));
        assert!(second.as_mut().now_or_never().is_none());
        drop(admitted);
        let cancelled = second
            .as_mut()
            .now_or_never()
            .flatten()
            .expect("next credit");
        assert_eq!(f.admission.usage()?, (0, 16, 1));
        drop(cancelled);
    }
    f.close().await
}

#[tokio::test]
async fn retry_credit_cannot_bypass_group_retirement_or_change_size() -> anyhow::Result<()> {
    let f = Fixture::new(1, 1).await?;
    let group = group(6)?;
    let local = cell(group, "a")?;
    for retired in [false, true] {
        let holder = f.admission.reserve(&local, group, 32)?;
        let wait = refused(&f, &cell(group, "b")?, group, 32)
            .wait
            .expect("node wait");
        drop(holder);
        let credit = wait.retry(true).await.expect("node credit");
        if retired {
            assert!(f.admission.retire(group)?);
        }
        let bytes = if retired { 32 } else { 33 };
        let failure = f
            .admission
            .reserve_retry(&local, group, bytes, Some(credit))
            .err()
            .expect("refused");
        assert!(failure.wait.is_none());
        assert_eq!(f.admission.usage()?, (0, 0, 0));
    }
    f.close().await
}

#[tokio::test]
async fn dynamic_growth_charges_both_banks_and_rolls_back_on_group_refusal() -> anyhow::Result<()> {
    let f = Fixture::new(4, 4).await?;
    let group_a = group(10)?;
    let group_b = group(11)?;
    let (lease_a, mut bytes_a) = f.admission.reserve(&cell(group_a, "a")?, group_a, 16)?;
    let (lease_b, mut bytes_b) = f.admission.reserve(&cell(group_b, "b")?, group_b, 16)?;
    assert_eq!(f.admission.usage()?, (2, 32, 2));

    // Grow within both node (128) and group (64) bounds.
    Bytes::grow_at_least(&mut bytes_a, 48)?;
    assert_eq!(f.admission.usage()?, (2, 64, 2));

    // Growing past group_a's 64-byte cap must fail with Overloaded and leave
    // node-bank accounting completely rolled back to 64 bytes.
    let err = Bytes::grow_at_least(&mut bytes_a, 72).expect_err("exceeds group cap");
    assert!(matches!(
        err,
        ExecutionError::Refused(CommandFailure::Overloaded)
    ));
    assert_eq!(f.admission.usage()?, (2, 64, 2));

    // Grow group_b to fill node cap (48 + 64 = 112 <= 128), then adjust down.
    Bytes::adjust(&mut bytes_b, 64)?;
    assert_eq!(f.admission.usage()?, (2, 112, 2));
    Bytes::adjust(&mut bytes_a, 24)?;
    assert_eq!(f.admission.usage()?, (2, 88, 2));

    drop((lease_a, bytes_a, lease_b, bytes_b));
    assert_eq!(f.admission.usage()?, (0, 0, 0));
    f.close().await
}

#[tokio::test]
async fn equal_size_claims_queue_in_order_and_cancel_without_losing_credit() -> anyhow::Result<()> {
    let f = Fixture::new(1, 1).await?;
    let group = group(6)?;
    for cancel in [false, true] {
        let holder = f.admission.reserve(&cell(group, "a")?, group, 32)?;
        let first = refused(&f, &cell(group, "b")?, group, 32)
            .wait
            .expect("node wait");
        let next = refused(&f, &cell(group, "c")?, group, 32)
            .wait
            .expect("node wait");
        let mut first = Box::pin(first.retry(true));
        let mut next = Box::pin(next.retry(true));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(next.as_mut().now_or_never().is_none());
        drop(holder);
        assert!(next.as_mut().now_or_never().is_none());
        if !cancel {
            let credit = first.as_mut().now_or_never().flatten().expect("first turn");
            assert!(next.as_mut().now_or_never().is_none());
            drop(credit);
        }
        drop(first);
        let credit = next.as_mut().now_or_never().flatten().expect("next turn");
        assert_eq!(f.admission.usage()?, (0, 32, 1));
        drop(credit);
    }
    f.close().await
}

#[tokio::test]
async fn known_group_pressure_admits_initial_bytes_and_refuses_only_observed_growth(
) -> anyhow::Result<()> {
    let f = Fixture::new(4, 3).await?;
    let group = group(6)?;
    let local = cell(group, "a")?;
    let held = f.admission.reserve_read(group, 16)?;
    // The worst-case capture would not fit, but the initial estimate does.
    let (lease, mut bytes) = f
        .admission
        .reserve_retry(&local, group, 8, None)
        .map_err(|failure| failure.error)?;
    assert_eq!(f.admission.usage()?, (1, 24, 2));
    // Only an observed capture that exceeds the group refuses, atomically.
    assert!(matches!(
        Bytes::grow_at_least(&mut bytes, 56),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert_eq!(f.admission.usage()?, (1, 24, 2));
    drop(held);
    Bytes::grow_at_least(&mut bytes, 56)?;
    assert_eq!(f.admission.usage()?, (1, 56, 1));
    drop((lease, bytes));
    f.close().await
}

#[tokio::test]
async fn capture_growth_charges_both_banks_or_refunds_the_node() -> anyhow::Result<()> {
    let f = Fixture::new(4, 3).await?;
    let group = group(6)?;
    let charge = CaptureCharge {
        queued: 8,
        full: 56,
    };
    let (lease, mut bytes) = f
        .admission
        .reserve(&cell(group, "a")?, group, charge.queued)?;
    let held = f.admission.reserve_read(group, 16)?;
    assert!(matches!(
        Bytes::grow_capture(&mut bytes, charge),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert_eq!(f.admission.usage()?, (1, 24, 2));
    drop(held);
    let shared = bytes.clone();
    assert!(matches!(
        Bytes::grow_capture(&mut bytes, charge),
        Err(ExecutionError::Invalid(_))
    ));
    drop(shared);
    Bytes::grow_capture(&mut bytes, charge)?;
    assert_eq!(f.admission.usage()?, (1, 56, 1));
    assert!(f.admission.reserve_read(group, 9).is_err());
    Bytes::shrink(&mut bytes, 4)?;
    assert_eq!(f.admission.usage()?, (1, 4, 1));
    drop((lease, bytes));
    f.close().await
}

#[tokio::test]
async fn capture_growth_cannot_overdraw_the_node_or_leak_on_cancellation() -> anyhow::Result<()> {
    let f = Fixture::new(4, 3).await?;
    let local = group(6)?;
    let held = f.admission.reserve_read(group(7)?, 64)?;
    let other = f.admission.reserve_read(group(8)?, 16)?;
    let (lease, mut bytes) = f.admission.reserve(&cell(local, "a")?, local, 8)?;
    let charge = CaptureCharge {
        queued: 8,
        full: 56,
    };
    assert!(matches!(
        Bytes::grow_capture(&mut bytes, charge),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert_eq!(f.admission.usage()?, (1, 88, 3));
    drop((lease, bytes, held, other));
    assert_eq!(f.admission.usage()?, (0, 0, 0));
    f.close().await
}
