// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::asyncrt::ExecutionDomain;

/// Says when the task that holds it is dropped.
struct Held(Arc<AtomicBool>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn domain() -> (ExecutionDomain, DomainToken) {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let token = domain.services().domain_token().unwrap();
    (domain, token)
}

#[tokio::test]
async fn a_closed_owner_stops_its_tasks_and_drops_them_when_it_joins() {
    let (domain, token) = domain();
    let tasks = Arc::new(Tasks::default());
    let dropped = Arc::new(AtomicBool::new(false));
    let steps = Arc::new(AtomicUsize::new(0));
    let next = Arc::new(Notify::new());
    let (counted, wait) = (steps.clone(), next.clone());
    let started = tasks.start(&token, Held(dropped.clone()), move |held| async move {
        loop {
            wait.notified().await;
            counted.fetch_add(1, Ordering::AcqRel);
            if held.0.load(Ordering::Acquire) {
                return;
            }
        }
    });
    assert!(started.is_ok());
    next.notify_one();
    while steps.load(Ordering::Acquire) == 0 {
        tokio::task::yield_now().await;
    }

    tasks.close();
    next.notify_one();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(steps.load(Ordering::Acquire), 1, "stopped where it was");
    assert!(!dropped.load(Ordering::Acquire), "kept until the join");
    let refused = tasks.start(&token, 7, |_| std::future::ready(()));
    assert_eq!(refused, Err(7));

    tasks.join().await;
    assert!(dropped.load(Ordering::Acquire));
    domain.shutdown().await;
}

#[tokio::test]
async fn a_finished_task_leaves_its_owner() {
    let (domain, token) = domain();
    let tasks = Arc::new(Tasks::default());
    let finish = Arc::new(Notify::new());
    let wait = finish.clone();
    let started = tasks.start(&token, (), move |()| async move { wait.notified().await });
    assert!(started.is_ok());
    assert_eq!(lock(&tasks.running).tasks.len(), 1);
    finish.notify_one();
    while !lock(&tasks.running).tasks.is_empty() {
        tokio::task::yield_now().await;
    }
    domain.shutdown().await;
}

#[tokio::test]
async fn a_domain_that_is_gone_returns_the_input() {
    let (domain, token) = domain();
    domain.shutdown().await;
    drop(domain);
    let tasks = Arc::new(Tasks::default());
    let refused = tasks.start(&token, 7, |_| std::future::ready(()));
    assert_eq!(refused, Err(7));
    assert!(lock(&tasks.running).tasks.is_empty());
}

#[tokio::test]
async fn only_a_panic_or_unsettled_work_reaches_the_controller() {
    async fn panics() -> Completed {
        panic!("invocation panic fixture")
    }
    assert!(report(async { Completed::Settled }).await.is_none());
    assert!(matches!(
        report(panics()).await,
        Some(Err(CellGroupControllerError::Runtime(
            RuntimeError::Protocol(_)
        )))
    ));
}
