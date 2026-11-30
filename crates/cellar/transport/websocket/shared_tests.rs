// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

struct Fence(AtomicBool);

impl SessionFence for Fence {
    fn current(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

fn fence() -> Arc<Fence> {
    Arc::new(Fence(AtomicBool::new(true)))
}

const KEY: SessionKey = SessionKey {
    cell: [3; 32],
    id: 9,
};

fn later() -> u64 {
    crate::asyncrt::mono_ms() + 60_000
}

/// The registry reads the execution-domain clock, as a node's owner does.
async fn in_domain(test: impl std::future::Future<Output = Result<()>>) -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(test).await?;
    domain.shutdown().await;
    result
}

#[tokio::test]
async fn only_the_reserving_ingress_claims_its_proven_session() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let fence = fence();
        assert!(!sessions.reserved(&[1; 16]));
        assert!(
            sessions
                .install([1; 16], KEY, [7; 32], fence.clone())
                .is_err(),
            "a command executed for a remote ingress has no local reservation"
        );
        let reservation = sessions.reserve([1; 16], later())?;
        assert!(
            sessions.reserve([1; 16], later()).is_err(),
            "nonces are unique"
        );
        assert!(sessions.reserved(&[1; 16]));
        sessions.install([1; 16], KEY, [7; 32], fence.clone())?;
        assert!(sessions.owns(&KEY, &[7; 32]));
        assert!(
            !sessions.owns(&KEY, &[8; 32]),
            "another term owns nothing here"
        );
        // Frames released by the open command wait for the claimed transport.
        assert!(sessions.deliver(&KEY, &[7; 32], vec![WsOut::Text("hello".into())]));
        assert!(!sessions.deliver(&KEY, &[8; 32], vec![WsOut::Text("stale".into())]));
        let mut claimed = reservation.claim(KEY).expect("claim");
        assert_eq!((claimed.key, claimed.owner), (KEY, [7; 32]));
        assert!(matches!(claimed.frames.recv().await, Some(WsOut::Text(text)) if text == "hello"));
        assert!(
            !sessions.reserved(&[1; 16]),
            "a claim consumes the reservation"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn abandoned_upgrades_release_their_transport_slot() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let reservation = sessions.reserve([2; 16], later())?;
        sessions.install([2; 16], KEY, [7; 32], fence())?;
        assert_eq!(sessions.sessions(), 1);
        drop(reservation);
        assert_eq!(sessions.sessions(), 0, "an unclaimed install is removed");
        assert!(!sessions.reserved(&[2; 16]));
        let expired = sessions.reserve([4; 16], crate::asyncrt::mono_ms())?;
        assert!(
            !sessions.reserved(&[4; 16]),
            "an expired reservation admits nothing"
        );
        assert!(sessions.install([4; 16], KEY, [7; 32], fence()).is_err());
        drop(expired);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_later_term_or_slow_client_cannot_receive_frames() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let fence = fence();
        let reservation = sessions.reserve([5; 16], later())?;
        sessions.install([5; 16], KEY, [7; 32], fence.clone())?;
        let mut claimed = reservation.claim(KEY).expect("claim");
        fence.0.store(false, Ordering::Release);
        assert!(!sessions.owns(&KEY, &[7; 32]));
        assert!(
            !sessions.deliver(&KEY, &[7; 32], vec![WsOut::Text("late".into())]),
            "a revoked leader term cannot send through its old session"
        );
        fence.0.store(true, Ordering::Release);
        let overflow: Vec<_> = (0..=MAX_PENDING_FRAMES)
            .map(|n| WsOut::Text(n.to_string()))
            .collect();
        assert!(!sessions.deliver(&KEY, &[7; 32], overflow));
        assert!(
            !sessions.owns(&KEY, &[7; 32]),
            "a full queue closes the session"
        );
        let mut data = 0;
        let mut last = None;
        while let Ok(frame) = claimed.frames.try_recv() {
            if matches!(frame, WsOut::Text(_)) {
                data += 1;
            }
            last = Some(frame);
        }
        assert_eq!(data, MAX_PENDING_FRAMES, "queued frames keep their order");
        assert!(
            matches!(last, Some(WsOut::Close(1008, _))),
            "overflow ends with a typed close"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn closing_a_cell_reports_its_code_and_clears_auto_responses() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let reservation = sessions.reserve([6; 16], later())?;
        sessions.install([6; 16], KEY, [7; 32], fence())?;
        let mut claimed = reservation.claim(KEY).expect("claim");
        sessions.set_auto_response(KEY.cell, Some(("ping".into(), "pong".into())));
        assert_eq!(
            sessions.auto_respond(&KEY, "ping", 12.0).as_deref(),
            Some("pong")
        );
        assert_eq!(sessions.auto_respond(&KEY, "other", 13.0), None);
        assert_eq!(sessions.auto_response_timestamp(&KEY), Some(12.0));
        sessions.close_cell(&KEY.cell, 1012, "service restart");
        assert!(
            matches!(claimed.frames.recv().await, Some(WsOut::Close(1012, reason)) if reason == "service restart")
        );
        assert_eq!(sessions.auto_respond(&KEY, "ping", 14.0), None);
        assert_eq!(sessions.sessions(), 0);
        Ok(())
    })
    .await
}
