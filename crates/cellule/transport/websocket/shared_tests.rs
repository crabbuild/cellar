// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;

const CELL: [u8; 32] = [3; 32];
const KEY: SessionKey = SessionKey { cell: CELL, id: 9 };
const OTHER: SessionKey = SessionKey { cell: CELL, id: 10 };

fn term(term: u64) -> Term {
    Term {
        group: [5; 32],
        term,
    }
}

fn later() -> u64 {
    crate::asyncrt::mono_ms() + 60_000
}

fn text(id: u64, text: &str) -> (u64, WsOut) {
    (id, WsOut::Text(text.into()))
}

fn frames(batch: Vec<(u64, WsOut)>) -> Batch {
    Batch {
        frames: batch,
        ..Batch::default()
    }
}

/// The registry reads the execution-domain clock, as a node's owner does.
async fn in_domain(test: impl std::future::Future<Output = Result<()>>) -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(test).await?;
    domain.shutdown().await;
    result
}

/// Open `key` through a released batch and claim its transport.
fn open(sessions: &Arc<SharedSessions>, key: SessionKey, nonce: u8, term: Term) -> Result<Claimed> {
    let reservation = sessions.reserve([nonce; 16], later())?;
    let batch = Batch {
        opens: vec![(key.id, [nonce; 16])],
        ..Batch::default()
    };
    let id = u64::from(nonce) << 8;
    assert_eq!(
        sessions.prepare(key.cell, term, id, batch),
        Outcome::Prepared
    );
    assert_eq!(sessions.release(key.cell, term, id), Outcome::Released);
    reservation
        .claim(key)
        .ok_or_else(|| anyhow::anyhow!("claim"))
}

fn closed(claimed: &mut Claimed) -> Option<u16> {
    match claimed.frames.try_recv() {
        Ok(WsOut::Close(code, _)) => Some(code),
        _ => None,
    }
}

#[tokio::test]
async fn only_a_released_open_installs_the_reserving_transport() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let reservation = sessions.reserve([1; 16], later())?;
        assert!(
            sessions.reserve([1; 16], later()).is_err(),
            "nonces are unique"
        );
        let hash = reservation.token_hash();
        assert_ne!(hash, [0; 32]);
        let batch = Batch {
            opens: vec![(KEY.id, [1; 16])],
            frames: vec![text(KEY.id, "hello")],
            auto_response: None,
        };
        assert_eq!(sessions.prepare(CELL, term(4), 1, batch), Outcome::Prepared);
        assert!(!sessions.owns(&KEY), "a pending open installs nothing");
        assert_eq!(sessions.release(CELL, term(4), 1), Outcome::Released);
        assert_eq!(
            sessions.release(CELL, term(4), 1),
            Outcome::Released,
            "a retried release is idempotent"
        );
        assert!(sessions.owns(&KEY));
        let mut claimed = reservation.claim(KEY).expect("claim");
        assert_eq!(claimed.key, KEY);
        assert_eq!(
            token_hash(&claimed.token),
            hash,
            "the descriptor's hash names the claimed token"
        );
        assert!(matches!(claimed.frames.recv().await, Some(WsOut::Text(text)) if text == "hello"));
        assert_eq!(claimed.ending(), Ending::Normal);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn receipt_before_release_joins_only_its_prepared_open() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let reservation = sessions.reserve([1; 16], later())?;
        let batch = Batch {
            opens: vec![(KEY.id, reservation.nonce())],
            frames: vec![text(KEY.id, "welcome")],
            auto_response: None,
        };
        assert_eq!(sessions.prepare(CELL, term(1), 7, batch), Outcome::Prepared);
        let unrelated = sessions.reserve([2; 16], later())?;
        assert!(matches!(
            futures_util::poll!(Box::pin(unrelated.claim_after_release(KEY))),
            std::task::Poll::Ready(None)
        ));
        let mut claim = Box::pin(reservation.claim_after_release(KEY));
        assert!(futures_util::poll!(&mut claim).is_pending());
        assert_eq!(
            sessions.prepare(CELL, term(1), 7, Batch::default()),
            Outcome::Prepared
        );
        assert_eq!(sessions.release(CELL, term(1), 8), Outcome::Refused);
        assert!(futures_util::poll!(&mut claim).is_pending());
        assert!(!sessions.owns(&KEY));
        assert_eq!(sessions.release(CELL, term(1), 7), Outcome::Released);
        let mut claimed = claim.await.expect("released session");
        assert!(matches!(claimed.frames.try_recv(), Ok(WsOut::Text(s)) if s == "welcome"));
        assert!(claimed.frames.try_recv().is_err());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn abandoned_or_cancelled_open_cannot_install_a_transport() -> Result<()> {
    in_domain(async {
        enum Interruption {
            Abort,
            HigherTerm,
            Cancel,
        }
        use Interruption::*;
        for interruption in [Abort, HigherTerm, Cancel] {
            let sessions = Arc::new(SharedSessions::default());
            let reservation = sessions.reserve([1; 16], later())?;
            let batch = Batch {
                opens: vec![(KEY.id, reservation.nonce())],
                ..Batch::default()
            };
            assert_eq!(sessions.prepare(CELL, term(1), 7, batch), Outcome::Prepared);
            let mut claim = Box::pin(reservation.claim_after_release(KEY));
            assert!(futures_util::poll!(&mut claim).is_pending());
            match interruption {
                Abort => {
                    assert_eq!(sessions.abort(CELL, term(1), 7, None), Outcome::Aborted);
                    assert!(matches!(
                        futures_util::poll!(&mut claim),
                        std::task::Poll::Ready(None)
                    ));
                    assert_eq!(sessions.release(CELL, term(1), 7), Outcome::Refused);
                }
                HigherTerm => {
                    assert_eq!(
                        sessions.prepare(CELL, term(2), 8, Batch::default()),
                        Outcome::Prepared
                    );
                    assert!(matches!(
                        futures_util::poll!(&mut claim),
                        std::task::Poll::Ready(None)
                    ));
                    assert_eq!(sessions.release(CELL, term(1), 7), Outcome::Stale);
                }
                Cancel => {
                    drop(claim);
                    assert_eq!(sessions.release(CELL, term(1), 7), Outcome::Released);
                }
            }
            assert!(!sessions.owns(&KEY));
            assert!(sessions.inner.lock().unwrap().reservations.is_empty());
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn opens_without_a_live_reservation_are_refused() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let batch = Batch {
            opens: vec![(KEY.id, [2; 16])],
            ..Batch::default()
        };
        assert_eq!(sessions.prepare(CELL, term(1), 1, batch), Outcome::Refused);
        assert_eq!(
            sessions.release(CELL, term(1), 1),
            Outcome::Refused,
            "nothing is pending"
        );
        assert!(!sessions.owns(&KEY));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn pending_frames_reach_a_client_only_after_release() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let mut claimed = open(&sessions, KEY, 1, term(1))?;
        let batch = frames(vec![text(KEY.id, "a"), text(KEY.id, "b")]);
        assert_eq!(sessions.prepare(CELL, term(1), 7, batch), Outcome::Prepared);
        assert_eq!(
            sessions.prepare(CELL, term(1), 7, Batch::default()),
            Outcome::Prepared,
            "a retried prepare keeps the original batch"
        );
        assert!(claimed.frames.try_recv().is_err(), "pending output waits");
        assert_eq!(sessions.abort(CELL, term(1), 7, None), Outcome::Aborted);
        assert_eq!(sessions.release(CELL, term(1), 7), Outcome::Refused);
        assert!(
            claimed.frames.try_recv().is_err(),
            "aborted output never leaves"
        );
        let batch = frames(vec![text(KEY.id, "c"), text(KEY.id, "d")]);
        assert_eq!(sessions.prepare(CELL, term(1), 8, batch), Outcome::Prepared);
        assert_eq!(sessions.release(CELL, term(1), 8), Outcome::Released);
        for expected in ["c", "d"] {
            assert!(matches!(claimed.frames.try_recv(), Ok(WsOut::Text(text)) if text == expected));
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_newer_term_closes_sessions_whose_batch_outcome_is_unknown() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let mut first = open(&sessions, KEY, 1, term(1))?;
        let mut second = open(&sessions, OTHER, 2, term(1))?;
        let batch = frames(vec![text(KEY.id, "maybe")]);
        assert_eq!(sessions.prepare(CELL, term(1), 7, batch), Outcome::Prepared);
        // The new leader's first contact cannot know whether batch 7 committed.
        let Outcome::Held(held) = sessions.probe(CELL, term(2), &[KEY.id, OTHER.id], None) else {
            anyhow::bail!("probe")
        };
        assert_eq!(held, [(OTHER.id, None)]);
        assert_eq!(closed(&mut first), Some(1012));
        assert_eq!(
            first.ending(),
            Ending::Lost,
            "the owner reports transport loss"
        );
        assert!(
            second.frames.try_recv().is_err(),
            "an untargeted session survives"
        );
        assert_eq!(
            sessions.release(CELL, term(1), 7),
            Outcome::Stale,
            "the deposed leader cannot release after the move"
        );
        assert_eq!(
            sessions.prepare(CELL, term(1), 9, frames(vec![text(OTHER.id, "old")])),
            Outcome::Stale
        );
        let batch = frames(vec![text(OTHER.id, "new")]);
        assert_eq!(sessions.prepare(CELL, term(2), 1, batch), Outcome::Prepared);
        assert_eq!(sessions.release(CELL, term(2), 1), Outcome::Released);
        assert!(matches!(second.frames.try_recv(), Ok(WsOut::Text(text)) if text == "new"));
        let other_group = Term {
            group: [6; 32],
            term: 9,
        };
        assert_eq!(
            sessions.probe(CELL, other_group, &[OTHER.id], None),
            Outcome::Refused,
            "a cell stays bound to the group of its first delivery"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_new_batch_while_one_is_pending_closes_the_older_targets() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let mut first = open(&sessions, KEY, 1, term(3))?;
        let mut second = open(&sessions, OTHER, 2, term(3))?;
        let batch = frames(vec![text(KEY.id, "lost release")]);
        assert_eq!(sessions.prepare(CELL, term(3), 7, batch), Outcome::Prepared);
        let batch = frames(vec![text(OTHER.id, "next")]);
        assert_eq!(sessions.prepare(CELL, term(3), 8, batch), Outcome::Prepared);
        assert_eq!(closed(&mut first), Some(1012));
        assert_eq!(sessions.release(CELL, term(3), 8), Outcome::Released);
        assert!(matches!(second.frames.try_recv(), Ok(WsOut::Text(text)) if text == "next"));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn failed_proofs_and_stale_fences_close_their_targets() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let mut first = open(&sessions, KEY, 1, term(1))?;
        let mut second = open(&sessions, OTHER, 2, term(1))?;
        let batch = frames(vec![text(KEY.id, "unproven")]);
        assert_eq!(sessions.prepare(CELL, term(1), 7, batch), Outcome::Prepared);
        assert_eq!(
            sessions.abort(CELL, term(1), 7, Some(1011)),
            Outcome::Aborted
        );
        assert_eq!(closed(&mut first), Some(1011));
        let batch = frames(vec![text(OTHER.id, "fenced")]);
        assert_eq!(sessions.prepare(CELL, term(1), 8, batch), Outcome::Prepared);
        assert_eq!(
            sessions.abort(CELL, term(1), 8, Some(1012)),
            Outcome::Aborted
        );
        assert_eq!(closed(&mut second), Some(1012));
        assert_eq!(sessions.sessions(), 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn probes_renew_the_pair_and_revoke_unlisted_transports() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let mut first = open(&sessions, KEY, 1, term(1))?;
        let mut second = open(&sessions, OTHER, 2, term(1))?;
        assert!(!sessions.lapsed(&KEY), "a release is leader contact");
        assert!(
            sessions.lapsed(&SessionKey {
                cell: [4; 32],
                id: 1
            }),
            "a cell without contact has no lease"
        );
        let pair = Some(("ping".to_owned(), "pong".to_owned()));
        let Outcome::Held(held) = sessions.probe(CELL, term(1), &[KEY.id, 77], pair) else {
            anyhow::bail!("probe")
        };
        assert_eq!(held, [(KEY.id, None)], "only held ids are reported");
        assert_eq!(closed(&mut second), Some(1012));
        assert_eq!(
            second.ending(),
            Ending::Revoked,
            "an unlisted row reports nothing"
        );
        assert_eq!(
            sessions.auto_respond(&KEY, "ping", 5.0).as_deref(),
            Some("pong")
        );
        assert_eq!(sessions.auto_response_at(&KEY), Some(5.0));
        assert!(sessions.send(&KEY, WsOut::Text("pong".into())));
        assert!(matches!(first.frames.try_recv(), Ok(WsOut::Text(text)) if text == "pong"));
        let Outcome::Held(held) = sessions.probe(CELL, term(1), &[KEY.id], None) else {
            anyhow::bail!("probe")
        };
        assert_eq!(held, [(KEY.id, Some(5.0))]);
        assert_eq!(
            sessions.auto_respond(&KEY, "ping", 6.0),
            None,
            "a probe carries the current replicated pair"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn renewals_extend_the_lease_without_resolving_or_revoking() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let mut first = open(&sessions, KEY, 1, term(1))?;
        let mut second = open(&sessions, OTHER, 2, term(1))?;
        let opened = sessions
            .contact_ms(&CELL)
            .ok_or_else(|| anyhow::anyhow!("contact"))?;
        crate::asyncrt::sleep(std::time::Duration::from_millis(5)).await;
        assert_eq!(
            sessions.prepare(CELL, term(1), 7, frames(vec![text(KEY.id, "held")])),
            Outcome::Prepared
        );
        let Outcome::Held(held) = sessions.renew(CELL, term(1), &[KEY.id, 77]) else {
            anyhow::bail!("renew")
        };
        assert_eq!(held, [(KEY.id, None)], "only held listed ids are reported");
        assert!(
            sessions
                .contact_ms(&CELL)
                .ok_or_else(|| anyhow::anyhow!("contact"))?
                > opened,
            "a renewal is leader contact"
        );
        assert_eq!(
            closed(&mut second),
            None,
            "an unlisted transport stays open"
        );
        assert_eq!(
            sessions.release(CELL, term(1), 7),
            Outcome::Released,
            "a renewal leaves the pending batch of its term pending"
        );
        assert!(matches!(first.frames.try_recv(), Ok(WsOut::Text(text)) if text == "held"));

        assert!(matches!(
            sessions.renew(CELL, term(2), &[KEY.id]),
            Outcome::Held(_)
        ));
        assert_eq!(
            sessions.prepare(CELL, term(1), 8, frames(vec![text(KEY.id, "old")])),
            Outcome::Stale,
            "a renewal adopts the newer term"
        );
        assert_eq!(sessions.renew(CELL, term(1), &[KEY.id]), Outcome::Stale);
        let foreign = Term {
            group: [6; 32],
            term: 3,
        };
        assert_eq!(sessions.renew(CELL, foreign, &[KEY.id]), Outcome::Refused);

        let unknown = [4; 32];
        assert_eq!(
            sessions.renew(unknown, term(1), &[1]),
            Outcome::Held(Vec::new())
        );
        assert_eq!(
            sessions.contact_ms(&unknown),
            None,
            "a renewal creates no stream for a cell without transports"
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
        let batch = Batch {
            opens: vec![(KEY.id, [2; 16])],
            ..Batch::default()
        };
        assert_eq!(sessions.prepare(CELL, term(1), 1, batch), Outcome::Prepared);
        assert_eq!(sessions.release(CELL, term(1), 1), Outcome::Released);
        assert_eq!(sessions.sessions(), 1);
        drop(reservation);
        assert_eq!(
            sessions.sessions(),
            0,
            "an unclaimed transport is forgotten"
        );
        let claimed = open(&sessions, KEY, 3, term(1))?;
        drop(claimed);
        assert_eq!(
            sessions.sessions(),
            0,
            "a finished connection forgets its session"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn slow_clients_close_instead_of_losing_frames() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let mut claimed = open(&sessions, KEY, 1, term(1))?;
        let flood = (0..=MAX_PENDING_FRAMES)
            .map(|n| text(KEY.id, &n.to_string()))
            .collect();
        assert_eq!(
            sessions.prepare(CELL, term(1), 7, frames(flood)),
            Outcome::Prepared
        );
        assert_eq!(sessions.release(CELL, term(1), 7), Outcome::Released);
        let mut received = 0;
        let mut code = None;
        while let Ok(frame) = claimed.frames.try_recv() {
            match frame {
                WsOut::Text(_) => received += 1,
                WsOut::Close(close, _) => code = Some(close),
                WsOut::Binary(_) => (),
            }
        }
        assert_eq!(received, MAX_PENDING_FRAMES);
        assert_eq!(code, Some(1008));
        assert!(!sessions.owns(&KEY));
        Ok(())
    })
    .await
}

#[test]
fn batches_name_each_target_once_and_count_frame_bytes() {
    let batch = Batch {
        opens: vec![(4, [1; 16])],
        frames: vec![
            text(4, "ab"),
            (5, WsOut::Binary(vec![0; 3])),
            (4, WsOut::Close(1000, "bye".into())),
        ],
        auto_response: None,
    };
    assert_eq!(batch.targets(), [4, 5]);
    assert_eq!(batch.frame_bytes(), 2 + 3 + 5);
    assert!(!batch.is_empty());
    assert!(Batch::default().is_empty());
}

/// Records the transport a released dial starts with.
struct Recorder(
    Arc<Mutex<Option<Transport>>>,
    Arc<std::sync::atomic::AtomicBool>,
);

impl Drop for Recorder {
    fn drop(&mut self) {
        self.1.store(true, std::sync::atomic::Ordering::Release);
    }
}

impl Dial for Recorder {
    fn start(self: Box<Self>, transport: Transport) {
        *self.0.lock().unwrap() = Some(transport);
    }
}

fn route() -> Route {
    Route {
        scope: "SocketCell:room".into(),
        name: Some("room".into()),
        configuration: [8; 32],
    }
}

#[tokio::test]
async fn a_released_dial_starts_its_claimed_session_with_the_cell_route() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let started = Arc::new(Mutex::new(None));
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reservation = sessions.reserve_dialed(
            later(),
            Box::new(Recorder(started.clone(), dropped.clone())),
            route(),
        )?;
        let hash = reservation.token_hash();
        let batch = Batch {
            opens: vec![(KEY.id, reservation.nonce())],
            frames: vec![text(KEY.id, "hello")],
            auto_response: None,
        };
        assert_eq!(sessions.prepare(CELL, term(1), 1, batch), Outcome::Prepared);
        assert!(
            started.lock().unwrap().is_none(),
            "a pending open starts nothing"
        );
        assert_eq!(sessions.release(CELL, term(1), 1), Outcome::Released);
        let mut transport = started.lock().unwrap().take().expect("started");
        assert_eq!(transport.claimed.key, KEY);
        assert_eq!(token_hash(&transport.claimed.token), hash);
        assert_eq!(
            (
                transport.scope.as_str(),
                transport.name.as_deref(),
                transport.configuration
            ),
            ("SocketCell:room", Some("room"), [8; 32])
        );
        assert!(
            matches!(transport.claimed.frames.try_recv(), Ok(WsOut::Text(text)) if text == "hello"),
            "the released batch reaches the dialed session"
        );
        drop(reservation);
        assert!(
            sessions.owns(&KEY),
            "a started dial survives the end of its opening invocation"
        );
        drop(transport);
        assert!(!sessions.owns(&KEY));
        assert!(dropped.load(std::sync::atomic::Ordering::Acquire));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_unreleased_dial_closes_with_its_invocation() -> Result<()> {
    in_domain(async {
        let sessions = Arc::new(SharedSessions::default());
        let started = Arc::new(Mutex::new(None));
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reservation = sessions.reserve_dialed(
            later(),
            Box::new(Recorder(started.clone(), dropped.clone())),
            route(),
        )?;
        let batch = Batch {
            opens: vec![(KEY.id, reservation.nonce())],
            ..Batch::default()
        };
        assert_eq!(sessions.prepare(CELL, term(1), 1, batch), Outcome::Prepared);
        assert_eq!(
            sessions.abort(CELL, term(1), 1, Some(1011)),
            Outcome::Aborted
        );
        drop(reservation);
        assert!(started.lock().unwrap().is_none());
        assert!(
            dropped.load(std::sync::atomic::Ordering::Acquire),
            "dropping the reservation drops the connection"
        );
        assert_eq!(sessions.sessions(), 0);
        Ok(())
    })
    .await
}
