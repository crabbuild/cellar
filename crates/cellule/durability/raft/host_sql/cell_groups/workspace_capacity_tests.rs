// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A finite invocation can wait for physical workspace credit before SQL entry.

use super::*;

#[test]
fn settlement_cutoff_only_limits_entry() {
    let mode = CellSqlStageMode::InvokeWithSettlement {
        latest: 75,
        deadline: 100,
    };
    assert!(!mode.expired(74));
    assert!(mode.expired(75));
    assert!(!mode.entered().expired(75));
    assert!(mode.entered().expired(100));
}

fn occupy(
    fixture: &Fixture,
    token: &crate::asyncrt::DomainToken,
) -> anyhow::Result<Vec<RootPrivateOptions>> {
    let CellSqlOptions::Extents(options) = &fixture.options else {
        unreachable!("rooted fixture")
    };
    ["Counter:held-first", "Counter:held-second"]
        .into_iter()
        .map(|name| {
            let opening = fixture.opening(token, name)?;
            Ok(options.clone().prepare(&opening.cell)?)
        })
        .collect()
}

fn waits_for_release(byte_limit: bool) -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    // Exercise the two dimensions independently; neither ceiling changes while
    // the invocation is waiting or its earlier physical owner is cleaning up.
    let fixture = Fixture::with_capacity(if byte_limit { 3 } else { 2 }, |charge| {
        if byte_limit {
            2 * charge
        } else {
            3 * charge
        }
    })?;
    let mut roots = occupy(&fixture, &token)?;
    let _release = Release(fixture.files.clone());
    let mut opening = fixture
        .opening(&token, "Counter:waiting")?
        .wait_for_capacity_before(token.mono_ms()? + 10_000);
    let opened = AtomicUsize::new(0);
    let mut poll = |cx: &mut Context<'_>| {
        let result = opening.poll_with(cx, Ok(()), |root| {
            opened.fetch_add(1, Ordering::Relaxed);
            root.ok_or_else(unavailable)
        });
        if result.is_ready() {
            assert!(!opening.waiting_for_capacity());
        }
        result
    };
    let waker = waker();
    let mut cx = Context::from_waker(&waker);
    assert!(poll(&mut cx).is_pending());
    // The one physical worker has completed the real quota refusal before the
    // second poll. A queued future alone is not evidence of capacity waiting.
    runtime.block_on(token.blocking(|| ())?)?;
    let observed = poll(&mut cx);
    match &observed {
        Poll::Pending => (),
        Poll::Ready(Err(error)) => panic!("transient workspace capacity refused: {error:?}"),
        Poll::Ready(Ok(_)) => panic!("SQL entered without workspace capacity"),
    }
    assert_eq!(opened.load(Ordering::Relaxed), 0);

    fixture.files.cleanup.armed.store(true, Ordering::Release);
    let released = roots.pop().unwrap();
    let cleanup = token.blocking(move || drop(released))?;
    runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture.files.cleanup.entered.notified(),
        )
        .await
    })?;
    assert!(poll(&mut cx).is_pending());
    let usage = fixture.images.usage()?;
    assert_eq!(
        (usage.workspaces, usage.workspace_bytes, usage.quarantined),
        (2, 2 * fixture.charge, false)
    );
    assert_eq!(fixture.lane.available_permits(), 0);
    assert_eq!(opened.load(Ordering::Relaxed), 0);
    fixture.files.cleanup.release();
    runtime.block_on(cleanup)?;

    let admitted = runtime.block_on(std::future::poll_fn(poll))?;
    assert_eq!(opened.load(Ordering::Relaxed), 1);
    let usage = fixture.images.usage()?;
    assert_eq!(
        (usage.workspaces, usage.workspace_bytes, usage.quarantined),
        (2, 2 * fixture.charge, false)
    );
    opening.close(&waker)?;
    drop(opening);
    assert_eq!(fixture.lane.available_permits(), 1);
    drop(admitted);
    drop(roots);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}

#[test]
fn workspace_bytes_wait_for_joined_release() -> anyhow::Result<()> {
    waits_for_release(true)
}

#[test]
fn workspace_items_wait_for_joined_release() -> anyhow::Result<()> {
    waits_for_release(false)
}

#[test]
fn capacity_wait_keeps_original_deadline() -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    let fixture = Fixture::new()?;
    let roots = occupy(&fixture, &token)?;
    let mut opening = fixture
        .opening(&token, "Counter:deadline")?
        .wait_for_capacity_before(token.mono_ms()? + 10_000);
    let waker = waker();
    let mut cx = Context::from_waker(&waker);
    assert!(poll_root(&mut opening, &mut cx).is_pending());
    assert!(!opening.waiting_for_capacity());
    runtime.block_on(token.blocking(|| ())?)?;
    assert!(poll_root(&mut opening, &mut cx).is_pending());
    assert!(opening.waiting_for_capacity());
    let opened = AtomicUsize::new(0);
    let result = runtime.block_on(std::future::poll_fn(|cx| {
        opening.poll_with::<RootPrivateOptions>(
            cx,
            Err(crate::raft::execution::authority_failure(
                RuntimeError::DeadlineExceeded,
            )),
            |_| {
                opened.fetch_add(1, Ordering::Relaxed);
                Err(unavailable())
            },
        )
    }));
    assert!(matches!(result, Err(ExecutionError::Storage(ref error))
        if matches!(error.downcast_ref::<RuntimeError>(), Some(RuntimeError::DeadlineExceeded))));
    assert_eq!(opened.load(Ordering::Relaxed), 0);
    opening.close(&waker)?;
    drop(opening);
    assert_eq!(fixture.images.usage()?.workspaces, 2);
    assert_eq!(fixture.lane.available_permits(), 1);
    drop(roots);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}

#[test]
fn capacity_wait_closes_before_sql_entry() -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    let fixture = Fixture::new()?;
    let roots = occupy(&fixture, &token)?;
    let mut opening = fixture
        .opening(&token, "Counter:closing")?
        .wait_for_capacity_before(token.mono_ms()? + 10_000);
    let waker = waker();
    let mut cx = Context::from_waker(&waker);
    assert!(poll_root(&mut opening, &mut cx).is_pending());
    runtime.block_on(token.blocking(|| ())?)?;
    assert!(poll_root(&mut opening, &mut cx).is_pending());
    opening.close(&waker)?;
    drop(opening);
    assert_eq!(fixture.images.usage()?.workspaces, 2);
    assert_eq!(fixture.lane.available_permits(), 1);
    drop(roots);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}

#[test]
fn expired_capacity_wait_enters_no_workspace_io() -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    let fixture = Fixture::new()?;
    fixture.files.create.armed.store(true, Ordering::Release);
    fixture.files.create.release();
    let mut opening = fixture
        .opening(&token, "Counter:already-expired")?
        .wait_for_capacity_before(token.mono_ms()?);
    let result = runtime.block_on(std::future::poll_fn(|cx| poll_root(&mut opening, cx)));
    assert!(matches!(result, Err(ExecutionError::Storage(ref error))
        if matches!(error.downcast_ref::<RuntimeError>(), Some(RuntimeError::DeadlineExceeded))));
    assert_eq!(fixture.files.create.calls.load(Ordering::Acquire), 0);
    opening.close(&waker())?;
    drop(opening);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}

#[test]
fn permanently_oversized_workspace_refuses() -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    let fixture = Fixture::with_capacity(2, |charge| charge - 1)?;
    let mut opening = fixture
        .opening(&token, "Counter:oversized")?
        .wait_for_capacity_before(token.mono_ms()? + 10_000);
    let result = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(5),
            std::future::poll_fn(|cx| poll_root(&mut opening, cx)),
        )
        .await
    })?;
    assert!(matches!(
        result,
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    opening.close(&waker())?;
    drop(opening);
    assert_eq!(fixture.lane.available_permits(), 1);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}

#[test]
fn spent_refund_budget_refuses_only_a_contended_opening() -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    let fixture = Fixture::new()?;
    let mut roots = occupy(&fixture, &token)?;
    let open = || -> anyhow::Result<_> {
        Ok(fixture
            .opening(&token, "Counter:budget")?
            .growing_wal(true)
            .wait_for_capacity_before(token.mono_ms()? + 10_000)
            .reserve_completion_time(0, 0))
    };
    let mut blocked = open()?;
    assert!(matches!(
        poll_root(&mut blocked, &mut Context::from_waker(&waker())),
        Poll::Ready(Err(ExecutionError::Refused(CommandFailure::Overloaded)))
    ));
    drop(blocked);
    assert_eq!(fixture.lane.available_permits(), 1);
    drop(roots.pop());
    let mut ready = open()?;
    let opened = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(3),
            std::future::poll_fn(|cx| poll_root(&mut ready, cx)),
        )
        .await
    })??;
    drop(opened);
    drop(ready);
    drop(roots);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}

#[test]
fn full_item_bank_parks_growing_open_before_blocking_dispatch() -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    let fixture = Fixture::new()?;
    let mut roots = occupy(&fixture, &token)?;
    let mut opening = fixture
        .opening(&token, "Counter:preflight")?
        .growing_wal(true)
        .wait_for_capacity_before(token.mono_ms()? + 10_000);
    assert!(poll_root(&mut opening, &mut Context::from_waker(&waker())).is_pending());
    // The first poll already owns the release subscription, without
    // needing a failed blocking task and an extra SQL worker turn.
    assert!(opening.waiting_for_capacity());
    drop(roots.pop());
    let opened = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(3),
            std::future::poll_fn(|cx| poll_root(&mut opening, cx)),
        )
        .await
    })??;
    assert_eq!(fixture.images.usage()?.workspaces, 2);
    drop(opened);
    drop(opening);
    drop(roots);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}

#[test]
fn release_between_allocation_and_join_is_observed_without_polling() -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    // Leave an item slot so the real allocator encounters the byte limit.
    let fixture = Fixture::with_capacity(3, |charge| 2 * charge)?;
    let mut roots = occupy(&fixture, &token)?;
    assert!(!roots[0].workspace.has_headroom());
    let mut opening = fixture
        .opening(&token, "Counter:racing")?
        .growing_wal(true)
        .wait_for_capacity_before(token.mono_ms()? + 10_000);
    assert!(poll_root(&mut opening, &mut Context::from_waker(&waker())).is_pending());
    runtime.block_on(token.blocking(|| ())?)?;
    drop(roots.pop());
    assert!(roots[0].workspace.has_headroom());
    let result = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(3),
            std::future::poll_fn(|cx| poll_root(&mut opening, cx)),
        )
        .await
    })??;
    assert!(!result.workspace.has_headroom());
    assert_eq!(
        fixture.images.usage()?.workspace_bytes,
        fixture.charge + result.workspace.bounds().initial_reservation()?
    );
    drop(result);
    drop(opening);
    drop(roots);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}

#[test]
fn deferred_opener_keeps_completion_budget_without_taking_a_lane() -> anyhow::Result<()> {
    let runtime = runtime()?;
    let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
    let token = domain.services().domain_token().unwrap();
    let fixture = Fixture::new()?;
    let now = token.mono_ms()?;
    let deferred = |name, start, end| -> anyhow::Result<_> {
        let mut opening = fixture
            .opening(&token, name)?
            .growing_wal(true)
            .wait_for_capacity_before(now + 10_000)
            .reserve_completion_time(start, end);
        opening.defer();
        Ok(opening)
    };
    let mut first = deferred("Counter:first", now, now + 10_000)?;
    let mut expired = deferred("Counter:expired", 0, 0)?;
    let mut cancelled = deferred("Counter:cancelled", now, now + 10_000)?;
    assert!(!first.try_promote(false)?);
    assert!(first.deferred());
    assert!(matches!(
        expired.try_promote(true),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    cancelled.close(&waker())?;
    assert_eq!(fixture.lane.available_permits(), 1);
    fixture.empty()?;
    assert!(first.try_promote(true)?);
    assert!(!first.deferred());
    let root = runtime.block_on(std::future::poll_fn(|cx| poll_root(&mut first, cx)))?;
    assert_eq!(fixture.images.usage()?.workspaces, 1);
    drop(root);
    drop(first);
    drop(expired);
    fixture.empty()?;
    runtime.block_on(domain.shutdown());
    Ok(())
}
