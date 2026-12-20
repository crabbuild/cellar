// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
use super::*;

#[tokio::test]
async fn only_partial_followups_wait_and_never_advance_proof() -> anyhow::Result<()> {
    hydration_tests::in_domain(async {
        let stop = StopToken::new();
        let synced = AtomicU64::new(10);
        let requested = AtomicU64::new(10);
        let full = Notify::new();
        let collect = || collect_followup(&requested, &synced, &full, &stop);

        for pending in [0, DIRECT_GROUP, DIRECT_GROUP + 1] {
            requested.store(10 + pending, Ordering::SeqCst);
            assert!(futures_util::poll!(Box::pin(collect())).is_ready());
        }
        requested.store(11, Ordering::SeqCst);
        let mut partial = Box::pin(collect());
        assert!(futures_util::poll!(&mut partial).is_pending());
        requested.store(10 + DIRECT_GROUP, Ordering::SeqCst);
        full.notify_waiters();
        assert!(futures_util::poll!(&mut partial).is_ready());

        requested.store(11 + DIRECT_GROUP, Ordering::SeqCst);
        synced.store(10 + DIRECT_GROUP, Ordering::SeqCst);
        hydration_tests::within_limit("partial group deadline", collect()).await;
        let mut waiting = Box::pin(collect());
        assert!(futures_util::poll!(&mut waiting).is_pending());
        stop.request_stop();
        assert!(futures_util::poll!(&mut waiting).is_ready());
        assert_eq!(synced.load(Ordering::SeqCst), 10 + DIRECT_GROUP);
        Ok(())
    })
    .await
}
