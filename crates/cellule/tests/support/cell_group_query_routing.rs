// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Controller-owned attempts keep one invocation while expired physical SQL joins.
use super::remote_queries::{dispatcher, gateways, invocation, keys, wait_for};
use super::*;
use cellule::application::consensus::VersionError;
use cellule::raft::verification::cell_groups::{dispatch_fault, CellQueryRouting, DispatchFault};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};

pub(crate) async fn controller_routed_queries(rooted: bool) -> Result<()> {
    routed_queries(rooted, 0..4).await
}

pub(crate) async fn automatic_queries_leave_blocked_local(rooted: bool) -> Result<()> {
    routed_queries(rooted, 4..7).await
}

/// A replica slice starts failover without discarding useful work. Only the
/// first callback is released; every fallback stays physically blocked until
/// the original response has been observed and cleanup releases its owner.
pub(crate) async fn automatic_queries_keep_first_progress(rooted: bool) -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let (entered, mut entries) = tokio::sync::mpsc::unbounded_channel();
    let first = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let peers = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let count = calls.clone();
    let first_callback = first.clone();
    let peer_callback = peers.clone();
    let class = Arc::new(RaftClass::new("Counter", 1, [81; 32])?.query(
        "Get",
        [82; 32],
        move |ctx, _| {
            let ordinal = count.fetch_add(1, Ordering::SeqCst);
            let gate = if ordinal == 0 {
                &first_callback
            } else {
                &peer_callback
            };
            entered
                .send(ordinal)
                .map_err(|_| anyhow::anyhow!("entry observer"))?;
            let (lock, wake) = gate.as_ref();
            let released = wake
                .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(15), |released| {
                    !*released
                })
                .unwrap();
            anyhow::ensure!(*released.0, "query callback was not released");
            Ok(ctx
                .query_row("SELECT n FROM value", [], |r| r.get::<_, i64>(0))?
                .to_be_bytes()
                .to_vec())
        },
    )?);
    let (mut fixture, route, cell, _) = Box::pin(registered::setup(rooted, &class)).await?;
    // Automatic Strong prefers the observed leader. Start on that leader so the
    // first held callback is local and the failover slice reaches a peer.
    assert_eq!(
        fixture.runtimes[0].status(route.history).await?.leader,
        Some(1)
    );
    let controllers = controller::start_with_limits(&mut fixture, controller::limits()).await?;
    let owners = gateways(&fixture, &controllers, class.clone()).await?;
    let dispatch = dispatcher(&fixture, class.clone(), keys(190)?)?;
    let query = dispatch.query_routed(
        cell.clone(),
        CellQueryRequest {
            invocation: ProposalId::new([216; 16])?,
            contract: class.contract("Get").context("Get")?,
            input: vec![],
            consistency: CellQueryConsistency::Linearizable,
        },
        CellRoutingLimits {
            timeout: Duration::from_secs(2),
            max_attempts: 4,
        },
        None,
        CellQueryRouting::Automatic,
    )?;
    let call = controllers[0].query(query, fixture.cell_options_at(&cell, 0).await?)?;
    let result: Result<()> = async {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), entries.recv()).await?,
            Some(0)
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), entries.recv()).await?,
            Some(1)
        );
        *first.0.lock().unwrap() = true;
        first.1.notify_all();
        let response = call
            .response()
            .await
            .context("first query progress must survive replica failover")?;
        assert_eq!(response.result(), 0i64.to_be_bytes());
        assert_eq!(response.replica().member, MemberId::new(1)?);
        assert_eq!(response.observation().version.history, cell);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "at most two concurrent attempts"
        );
        drop(response);
        // The losing physical callback still owns its SQL and node admission.
        let physical = fixture.appliers[&(1, route.history)]
            .0
            .usage()?
            .retained_operations
            + fixture.appliers[&(2, route.history)]
                .0
                .usage()?
                .retained_operations;
        assert_eq!(physical, 1);
        Ok(())
    }
    .await;
    for gate in [&first, &peers] {
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
    }
    wait_for(async || {
        Ok(controllers
            .iter()
            .all(|owner| owner.usage().retained_commands == 0)
            && dispatch.usage() == (0, 0))
    })
    .await?;
    drop(owners);
    for controller in controllers {
        controller.close().await?;
    }
    fixture.close().await?;
    result
}

/// A replica holds the same deadline as its caller. The remaining time travels in
/// whole milliseconds, so a request sent just before one turns can expire on its
/// replica first, which closes the stream without a reply. The caller must still
/// report its own deadline: `Unavailable` would claim a refusal nobody sent.
pub(crate) async fn expired_replica_queries_report_their_deadline() -> Result<()> {
    const ATTEMPT: Duration = Duration::from_millis(20);
    const HELD: &[u8] = b"held";
    let class =
        Arc::new(
            RaftClass::new("Counter", 1, [81; 32])?.query("Get", [82; 32], |_, input| {
                if input == HELD {
                    // Outlast the attempt, so that every held query expires.
                    std::thread::sleep(ATTEMPT + Duration::from_millis(10));
                }
                Ok(input.to_vec())
            })?,
        );
    let (mut fixture, route, cell, _) = Box::pin(registered::setup(false, &class)).await?;
    let controllers = controller::start_with_limits(&mut fixture, controller::limits()).await?;
    let owners = gateways(&fixture, &controllers, class.clone()).await?;
    let dispatch = dispatcher(&fixture, class.clone(), keys(190)?)?;
    let replica = fixture.appliers[&(0, route.history)].0.clone();
    let query = async |timeout, input| {
        invocation(
            &dispatch,
            &class,
            &cell,
            CellQueryConsistency::Stale,
            timeout,
            input,
        )
        .await
    };
    // Deadlines count whole milliseconds from the domain's own start.
    let (elapsed, sampled) = fixture
        .cluster
        .domain
        .run(async { (cellule::asyncrt::mono_us(), std::time::Instant::now()) })
        .await?;
    let origin = sampled - Duration::from_micros(elapsed);
    for round in 0..64 {
        // A pooled connection keeps the exchange short enough for the request
        // to arrive early in the next millisecond.
        query(Duration::from_secs(5), b"")
            .await?
            .execute_remote(&fixture.transports[1], MemberId::new(1)?)
            .await?;
        let mut held = query(ATTEMPT, HELD).await?;
        while origin.elapsed().as_micros() % 1000 < 800 {
            std::hint::spin_loop();
        }
        let error = held
            .execute_remote(&fixture.transports[1], MemberId::new(1)?)
            .await
            .err()
            .context("a held replica query must expire")?;
        anyhow::ensure!(
            error.is_deadline_exceeded(),
            "expired query {round} reported {:?}",
            dispatch_fault(&error)
        );
        drop(held);
        wait_for(async || {
            Ok(replica.usage()?.retained_operations == 0
                && dispatch.usage() == (0, 0)
                && fixture.transports[1].usage().query_items == 0)
        })
        .await?;
    }
    drop(owners);
    for controller in controllers {
        controller.close().await?;
    }
    fixture.close().await?;
    Ok(())
}

async fn routed_queries(rooted: bool, modes: std::ops::Range<usize>) -> Result<()> {
    for mode in modes {
        let (entered, started) = tokio::sync::oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let held = Mutex::new(held);
        let blocked = AtomicBool::new(false);
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let class = Arc::new(RaftClass::new("Counter", 1, [81; 32])?.query(
            "Get",
            [82; 32],
            move |ctx, input| {
                count.fetch_add(1, Ordering::SeqCst);
                assert!(input == b"warm" || input == b"captured-input");
                if input == b"captured-input" && !blocked.swap(true, Ordering::SeqCst) {
                    entered
                        .lock()
                        .unwrap()
                        .take()
                        .context("first entry")?
                        .send(())
                        .map_err(|_| anyhow::anyhow!("entry observer"))?;
                    held.lock().unwrap().recv_timeout(Duration::from_secs(15))?;
                }
                Ok(ctx
                    .query_row("SELECT n FROM value", [], |r| r.get::<_, i64>(0))?
                    .to_be_bytes()
                    .to_vec())
            },
        )?);
        let (mut fixture, route, a, b) = Box::pin(registered::setup(rooted, &class)).await?;
        // Automatic Strong prefers the observed leader. Start those cuts on
        // that leader so their first blocked callback still exercises local
        // physical retention and a healthy remote fallback, as intended.
        let caller = if mode >= 4 { 0 } else { 1 };
        if mode >= 4 {
            assert_eq!(
                fixture.runtimes[caller].status(route.history).await?.leader,
                Some(1)
            );
        }
        let controllers = controller::start_with_limits(&mut fixture, controller::limits()).await?;
        let owners = gateways(&fixture, &controllers, class.clone()).await?;
        let dispatch = dispatcher(&fixture, class.clone(), keys(190)?)?;
        let options = fixture.cell_options_at(&a, caller).await?;
        let request = |tag, input: &[u8], consistency| -> Result<CellQueryRequest> {
            Ok(CellQueryRequest {
                invocation: ProposalId::new([tag; 16])?,
                contract: class.contract("Get").context("Get")?,
                input: input.to_vec(),
                consistency,
            })
        };
        let bounds = CellRoutingLimits {
            timeout: Duration::from_secs(2),
            max_attempts: if mode == 2 || mode == 5 { 1 } else { 4 },
        };
        for policy in [
            CellQueryRouting::Replicas {
                members: vec![],
                attempt_timeout: Duration::from_millis(180),
                leader_fallback: false,
            },
            CellQueryRouting::Replicas {
                members: vec![MemberId::new(2)?, MemberId::new(2)?],
                attempt_timeout: Duration::from_millis(180),
                leader_fallback: false,
            },
            CellQueryRouting::Replicas {
                members: vec![MemberId::new(2)?],
                attempt_timeout: Duration::ZERO,
                leader_fallback: false,
            },
            CellQueryRouting::Replicas {
                members: vec![MemberId::new(2)?],
                attempt_timeout: Duration::from_secs(3),
                leader_fallback: false,
            },
        ] {
            assert!(matches!(
                dispatch.query_routed(
                    a.clone(),
                    request(211, b"warm", CellQueryConsistency::Stale)?,
                    bounds,
                    None,
                    policy
                ),
                Err(CellDispatchError::Invalid("query replica routing bounds"))
            ));
        }
        assert_eq!(dispatch.usage(), (0, 0));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let warm = dispatch.query_routed(
            a.clone(),
            request(212, b"warm", CellQueryConsistency::Linearizable)?,
            bounds,
            None,
            CellQueryRouting::Replicas {
                members: vec![MemberId::new(3)?],
                attempt_timeout: Duration::from_millis(180),
                leader_fallback: false,
            },
        )?;
        let warm = controllers[caller]
            .query(warm, options.clone())?
            .response()
            .await?;
        let token = warm.token().clone();
        let observed = warm.observation().clone();
        assert_eq!(warm.replica().member, MemberId::new(3)?);
        assert_eq!(
            warm.replica().node_identity(),
            fixture.cluster.voters[2]
                .log
                .cell_group(&route.history)?
                .identity()
                .node_identity()
        );
        assert_eq!(fixture.transports[caller].usage().query_items, 1);
        drop(warm);
        wait_for(async || {
            Ok(fixture.transports[caller].usage().query_items == 0
                && dispatch.usage() == (0, 0)
                && controllers[caller].usage().retained_commands == 0)
        })
        .await?;

        let now = fixture
            .cluster
            .domain
            .run(async { cellule::asyncrt::wall_ms().max(0) as u64 })
            .await?;
        let wrong_schema = keys(190)?.issue_cell(&observed, [99; 32], now)?;
        let invalid = dispatch.query_routed(
            a.clone(),
            request(215, b"warm", CellQueryConsistency::AtLeast(wrong_schema))?,
            bounds,
            None,
            CellQueryRouting::Replicas {
                members: vec![MemberId::new(3)?, MemberId::new(1)?],
                attempt_timeout: Duration::from_millis(180),
                leader_fallback: true,
            },
        )?;
        assert!(matches!(
            controllers[caller]
                .query(invalid, options.clone())?
                .response()
                .await
                .err()
                .context("wrong schema")?
                .as_ref(),
            CellDispatchError::Version(VersionError::WrongSchema)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // Delivery may wake this task before the sending producer has returned.
        // Observe its joined cleanup; the reply itself is not release authority.
        wait_for(async || {
            Ok(dispatch.usage() == (0, 0) && controllers[caller].usage().retained_commands == 0)
        })
        .await?;
        assert_eq!(dispatch.usage(), (0, 0));
        assert_eq!(fixture.transports[caller].usage().query_items, 0);

        let (members, fallback, held_node) = match mode {
            0 | 2 => (vec![MemberId::new(2)?, MemberId::new(3)?], false, 1),
            1 => (vec![MemberId::new(3)?], true, 2),
            4..=6 => (vec![MemberId::new(2)?, MemberId::new(3)?], false, caller),
            _ => (vec![MemberId::new(1)?], true, 0),
        };
        let routed = dispatch.query_routed(
            a.clone(),
            request(
                213,
                b"captured-input",
                if mode >= 4 {
                    CellQueryConsistency::Linearizable
                } else {
                    CellQueryConsistency::AtLeast(token.clone())
                },
            )?,
            bounds,
            None,
            if mode == 6 {
                CellQueryRouting::Local
            } else if mode >= 4 {
                CellQueryRouting::Automatic
            } else {
                CellQueryRouting::Replicas {
                    members,
                    attempt_timeout: Duration::from_millis(180),
                    leader_fallback: fallback,
                }
            },
        )?;
        let response = controllers[caller].query(routed, options.clone())?;
        tokio::time::timeout(Duration::from_secs(5), started).await??;
        let response = response.response().await;
        if mode < 2 || mode == 4 {
            let response = response?;
            assert_eq!(response.result(), 0i64.to_be_bytes());
            assert_eq!(response.observation(), &observed);
            let member = match mode {
                0 => 3,
                4 => 2,
                _ => 1,
            };
            assert_eq!(response.replica().member, MemberId::new(member)?);
            assert_eq!(
                response.replica().node_identity(),
                fixture.cluster.voters[member as usize - 1]
                    .log
                    .cell_group(&route.history)?
                    .identity()
                    .node_identity()
            );
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            drop(response);
        } else {
            let error = response.err().context("bounded routing must refuse")?;
            if mode == 2 {
                assert!(
                    matches!(
                        dispatch_fault(error.as_ref()),
                        Some(DispatchFault::Routing(CellRoutingError {
                            reason: CellRoutingFailure::AttemptsExhausted,
                            ..
                        }))
                    ),
                    "mode={mode} error={error:?}"
                );
            } else {
                assert!(
                    matches!(
                        dispatch_fault(error.as_ref()),
                        Some(
                            DispatchFault::Runtime(RuntimeError::DeadlineExceeded)
                                | DispatchFault::Transport(
                                    TransportError::Timeout
                                        | TransportError::Query(CommandFailure::VersionUnavailable)
                                )
                        )
                    ),
                    "mode={mode} error={error:?}"
                );
            }
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
        let held_pool = fixture.appliers[&(held_node, route.history)].0.clone();
        assert_eq!(held_pool.usage()?.retained_operations, 1);
        assert_eq!(controllers[held_node].usage().retained_commands, 1);
        if held_node == caller {
            assert_eq!(
                dispatch.usage().1,
                1,
                "expired local callback retains invocation admission"
            );
            assert!(dispatch.usage().0 >= 8192 + 2 * b"captured-input".len());
        }
        release.send(())?;
        wait_for(async || {
            Ok(held_pool.usage()?.retained_operations == 0
                && controllers[held_node].usage().retained_commands == 0
                && dispatch.usage() == (0, 0)
                && fixture.transports[caller].usage().query_items == 0)
        })
        .await?;
        // A correctly signed token for the other cell cannot be retried into A.
        let before = calls.load(Ordering::SeqCst);
        let wrong = dispatch.query_routed(
            b.clone(),
            request(214, b"warm", CellQueryConsistency::AtLeast(token))?,
            bounds,
            None,
            CellQueryRouting::Replicas {
                members: vec![MemberId::new(2)?, MemberId::new(3)?],
                attempt_timeout: Duration::from_millis(180),
                leader_fallback: true,
            },
        )?;
        assert!(matches!(
            controllers[caller]
                .query(wrong, fixture.cell_options_at(&b, caller).await?)?
                .response()
                .await
                .err()
                .context("foreign token")?
                .as_ref(),
            CellDispatchError::Version(VersionError::WrongHistory)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), before);
        drop(owners);
        for controller in controllers {
            controller.close().await?;
        }
        fixture.close().await?;
    }
    Ok(())
}
