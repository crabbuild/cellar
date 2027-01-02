// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[tokio::test]
async fn only_same_domain_and_key_before_dispatch_share_a_read() {
    let a = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let b = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let reads = Reads::default();
    let next = |domain: &asyncrt::ExecutionDomain, key, value| {
        reads.enqueue(
            domain.services().domain_token().unwrap(),
            key,
            false,
            async move { Ok(value) },
        )
    };
    let one = next(&a, 1, 1);
    let other = next(&b, 1, 2);
    let different = next(&a, 2, 3);
    let sibling = next(&a, 1, 4);
    assert_eq!(sibling.await.unwrap(), 1);
    assert_eq!(one.await.unwrap(), 1);
    assert_eq!(other.await.unwrap(), 2);
    assert_eq!(different.await.unwrap(), 3);
    assert_eq!(next(&a, 1, 5).await.unwrap(), 5);
    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn delayed_io_cannot_accept_new_waiters_or_outlive_the_last_one() {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let token = domain.services().domain_token().unwrap();
    let reads = Reads::default();
    let (start, started) = tokio::sync::oneshot::channel();
    let (release, stalled) = tokio::sync::oneshot::channel::<u32>();
    let mut first = reads.enqueue(token.clone(), 1, false, async move {
        let _ = start.send(());
        Ok(stalled.await?)
    });
    let sibling = reads.enqueue(token.clone(), 1, false, async { Ok(2) });
    let result = futures_util::future::select(started, &mut first).await;
    assert!(matches!(
        result,
        futures_util::future::Either::Left((Ok(()), _))
    ));
    assert_eq!(
        reads
            .enqueue(token.clone(), 1, false, async { Ok(3) })
            .await
            .unwrap(),
        3
    );
    drop(first);
    assert!(!release.is_closed());
    drop(sibling);
    assert!(release.is_closed());
    let failed = reads.enqueue(token.clone(), 1, false, async {
        anyhow::bail!("store offline")
    });
    let waiting = reads.enqueue(token.clone(), 1, false, async { Ok(4) });
    assert!(failed.await.is_err());
    assert!(waiting.await.is_err());
    assert_eq!(
        reads
            .enqueue(token, 1, false, async { Ok(5) })
            .await
            .unwrap(),
        5
    );
    domain.shutdown().await;
}
