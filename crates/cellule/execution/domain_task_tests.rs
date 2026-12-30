// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[tokio::test]
async fn joined_task_distinguishes_cancellation_from_panic_and_success() {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut cancelled = domain.spawn(std::future::pending::<()>()).unwrap();
    cancelled.abort();
    assert!((&mut cancelled).await.is_err());
    assert!(cancelled.was_cancelled());
    let mut panicked = domain
        .spawn(async { panic!("task panic fixture") })
        .unwrap();
    assert!((&mut panicked).await.is_err());
    assert!(!panicked.was_cancelled());
    let mut successful = domain.spawn(async { 7 }).unwrap();
    assert_eq!((&mut successful).await.unwrap(), 7);
    assert!(!successful.was_cancelled());
    domain.shutdown().await;
}

#[derive(Default)]
struct Woken(AtomicBool);

impl std::task::Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test]
async fn joins_wake_for_the_last_task_that_they_wait_for() {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let token = domain.services().domain_token().unwrap();
    let woken = Arc::new(Woken::default());
    let waker = std::task::Waker::from(woken.clone());
    let mut context = Context::from_waker(&waker);
    let stop = Arc::new(tokio::sync::Notify::new());
    let ends_with = |stop: &Arc<tokio::sync::Notify>| {
        let stop = stop.clone();
        async move { stop.notified().await }
    };
    let work = domain.spawn(ends_with(&stop)).unwrap();
    let mut quiet = Box::pin(token.wait_for_work());
    assert!(quiet.as_mut().poll(&mut context).is_pending());

    // Another task's end is no news while application work remains.
    domain.spawn(async {}).unwrap().await.unwrap();
    token.spawn_cleanup(async {}).unwrap().await.unwrap();
    assert!(!woken.0.load(Ordering::Acquire));

    let cleanup = token.spawn_cleanup(ends_with(&stop)).unwrap();
    tokio::task::yield_now().await;
    stop.notify_one();
    work.await.unwrap();
    assert!(woken.0.swap(false, Ordering::AcqRel));
    assert!(quiet.as_mut().poll(&mut context).is_ready());

    // Shutdown also waits for the cleanup that remains.
    let mut shutdown = Box::pin(domain.shutdown());
    assert!(shutdown.as_mut().poll(&mut context).is_pending());
    stop.notify_one();
    cleanup.await.unwrap();
    assert!(woken.0.load(Ordering::Acquire));
    assert!(shutdown.as_mut().poll(&mut context).is_ready());
}
