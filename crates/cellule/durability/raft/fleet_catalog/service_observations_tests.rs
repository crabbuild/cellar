// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;
use crate::asyncrt::ExecutionDomain;
use std::sync::atomic::{AtomicUsize, Ordering};

const RESOLVE: Group = Group {
    phase: CatalogPurpose::ClientResolve,
    generation: 1,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_before_io_and_never_reuse_completed_reads() {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let owner = domain.services().domain_token().unwrap();
    let queue = Queue::default();
    let (send, receive) = tokio::sync::oneshot::channel();
    let mut first = queue
        .enqueue(
            &owner,
            RESOLVE,
            None,
            async move { Ok(receive.await.unwrap()) },
        )
        .unwrap();
    let joined = queue
        .enqueue(&owner, RESOLVE, None, async { Ok(99) })
        .unwrap();
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(queue.pending.lock().is_empty());
    // A read that has started, but whose answer has yet to arrive, is
    // already too old to satisfy a caller joining now.
    let late = queue
        .enqueue(&owner, RESOLVE, None, async { Ok(2) })
        .unwrap();
    assert_eq!(late.await.unwrap(), 2);
    send.send(1).unwrap();
    assert_eq!(first.await.unwrap(), 1);
    assert_eq!(joined.await.unwrap(), 1);
    let next = queue
        .enqueue(&owner, RESOLVE, None, async { Ok(3) })
        .unwrap();
    assert_eq!(next.await.unwrap(), 3);
    domain.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_cut_coalesces_until_io_and_drops_cancelled_reads() {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let owner = domain.services().domain_token().unwrap();
    let queue = Queue::collecting(1);
    domain
        .run(async {
            let mut cancelled = queue
                .enqueue(&owner, RESOLVE, None, async { Ok(0) })
                .unwrap();
            assert!(futures_util::poll!(&mut cancelled).is_pending());
            drop(cancelled);
            let (start, started) = tokio::sync::oneshot::channel();
            let (finish, finished) = tokio::sync::oneshot::channel();
            let mut first = queue
                .enqueue(&owner, RESOLVE, None, async move {
                    start.send(()).unwrap();
                    Ok(finished.await.unwrap())
                })
                .unwrap();
            assert!(futures_util::poll!(&mut first).is_pending());
            let second = queue
                .enqueue(&owner, RESOLVE, None, async { Ok(2) })
                .unwrap();
            let check = async {
                started.await.unwrap();
                assert!(queue.pending.lock().is_empty());
                let late = queue
                    .enqueue(&owner, RESOLVE, None, async { Ok(3) })
                    .unwrap();
                assert_eq!(late.await.unwrap(), 3);
                finish.send(1).unwrap();
            };
            let (a, b, ()) = tokio::join!(first, second, check);
            assert_eq!((a.unwrap(), b.unwrap()), (1, 1));
        })
        .await
        .unwrap();
    domain.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolate_phase_owner_policy_and_read_generation() {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let other = ExecutionDomain::new(tokio::runtime::Handle::current());
    let a = domain.services().domain_token().unwrap();
    let b = other.services().domain_token().unwrap();
    let queue = Queue::default();
    let policy = Some(NonZeroU64::MIN);
    let cases = [
        (&a, RESOLVE, policy),
        (
            &a,
            Group {
                phase: CatalogPurpose::ClientConfirm,
                ..RESOLVE
            },
            policy,
        ),
        (
            &a,
            Group {
                phase: CatalogPurpose::ServerAdmit,
                ..RESOLVE
            },
            policy,
        ),
        (
            &a,
            Group {
                generation: 2,
                ..RESOLVE
            },
            policy,
        ),
        (&a, RESOLVE, NonZeroU64::new(2)),
        (&b, RESOLVE, policy),
    ];
    let mut reads = Vec::new();
    for (i, (owner, key, policy)) in cases.into_iter().enumerate() {
        reads.push(
            queue
                .enqueue(owner, key, policy, async move { Ok(i) })
                .unwrap(),
        );
    }
    for (i, read) in reads.into_iter().enumerate() {
        assert_eq!(read.await.unwrap(), i);
    }
    other.shutdown().await;
    domain.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_and_failure_do_not_authorize_or_retry() {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let owner = domain.services().domain_token().unwrap();
    let queue = Queue::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let read = || {
        let calls = calls.clone();
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(FleetCatalogError::Corrupt("missing receipt"))
        }
    };
    drop(queue.enqueue(&owner, RESOLVE, None, read()).unwrap());
    let first = queue.enqueue(&owner, RESOLVE, None, read()).unwrap();
    let other = queue.enqueue(&owner, RESOLVE, None, read()).unwrap();
    for waiter in [first, other] {
        assert!(matches!(
            waiter.await.map_err(failure),
            Err(FleetCatalogError::Corrupt("missing receipt"))
        ));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let readers: Vec<_> = (0..513)
        .map(|_| queue.enqueue(&owner, RESOLVE, None, read()).unwrap())
        .collect();
    assert_eq!(queue.pending.lock().len(), 8);
    for reader in readers {
        assert!(reader.await.is_err());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 10);
    assert!(queue.pending.lock().is_empty());
    domain.shutdown().await;
}
