// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real TLS output proofs, original deadlines and physical response ownership.
use super::*;
use cellule::raft::hosting::{VersionKeys, VersionSigningKey};
use cellule::raft::verification::cell_groups::{
    dispatch_fault, CellCommandGateway, CellRemoteCommandResponse, CellRemoteEnrollmentResponse,
    CellRemoteReceiptResponse, DispatchFault,
};
#[path = "cell_group_s3_remote_wire.rs"]
mod wire;
pub(crate) use wire::s3_remote_slow_delivery;

pub(super) struct Remote {
    gateway: CellCommandGateway,
    router: super::super::query_origins::Router,
}

impl Remote {
    pub(super) fn transport(&self) -> &RaftTransport {
        &self.router.transport
    }

    pub(super) async fn start(h: &Harness, dispatcher: CellGroupDispatcher) -> Result<Self> {
        let gateway = Self::install_gateway(h, dispatcher).await?;
        let router = super::super::query_origins::Router::start(&h.fixture).await?;
        router
            .transport
            .install_cell_query_group(h.fixture.tcp_route(h.route.history)?)?;
        router.grant(&h.fixture, 1)?;
        h.fixture.transports[0].grant_command_origin(
            cellule::raft::hosting::NamespaceCommandOrigin {
                cluster: h.route.history.cluster,
                namespace: h.route.history.namespace,
                revision: 1,
                peer: router.peer.clone(),
            },
        )?;
        Ok(Self { gateway, router })
    }

    async fn install_gateway(
        h: &Harness,
        dispatcher: CellGroupDispatcher,
    ) -> Result<CellCommandGateway> {
        // A gateway derives history paths below a namespace base. Nesting that
        // base inside an existing cell's disposable SQLite directory leaves a
        // foreign child which must make a later local reopen refuse.
        let mut options = h.fixture.cell_options(&h.cell).await?;
        let base = h
            .fixture
            .cluster
            ._root
            .path()
            .join("remote-command-namespace");
        match &mut options {
            CellSqlOptions::Materialized(options) => options.directory = base,
            CellSqlOptions::Extents(options) => options.cache_directory = base,
        }
        Ok(h.fixture.transports[0].install_cell_command_gateway(
            dispatcher,
            h.controllers[0].clone(),
            cellule::raft::verification::cell_groups::CellGroupNamespaceStorage::new(options)?,
        )?)
    }

    async fn rebind(self, h: &Harness, dispatcher: CellGroupDispatcher) -> Result<Self> {
        let Self { gateway, router } = self;
        drop(gateway);
        let gateway = match Self::install_gateway(h, dispatcher).await {
            Ok(gateway) => gateway,
            Err(error) => {
                router
                    .close()
                    .await
                    .context(format!("gateway rebinding: {error:#}"))?;
                return Err(error);
            }
        };
        Ok(Self { gateway, router })
    }

    pub(super) async fn close(self) -> Result<()> {
        drop(self.gateway);
        self.router.close().await
    }
}

pub(super) fn command_request(
    h: &Harness,
    sequence: u64,
    input: &[u8],
    durability: Durability,
) -> Result<CellCommandRequest> {
    Ok(CellCommandRequest {
        id: CommandId::new(ClientId::new([188; 16])?, sequence)?,
        contract: h.class.contract("Add").context("Add")?,
        input: input.to_vec(),
        durability,
        retry_until_ms: h.retry_until,
    })
}

async fn command(
    h: &Harness,
    remote: &Remote,
    sequence: u64,
    input: &[u8],
    durability: Durability,
) -> Result<CellRemoteCommandResponse> {
    command_using(
        h,
        remote,
        command_request(h, sequence, input, durability)?,
        bounds(),
    )
    .await
}

pub(super) async fn command_using(
    h: &Harness,
    remote: &Remote,
    request: CellCommandRequest,
    limits: CellRoutingLimits,
) -> Result<CellRemoteCommandResponse> {
    let mut invocation = h
        .dispatcher
        .command(h.cell.clone(), request, limits, None)
        .await?;
    invocation.begin().await?;
    Ok(invocation
        .execute_remote(&remote.router.transport, MemberId::new(1)?)
        .await?)
}

async fn receipt(
    h: &Harness,
    remote: &Remote,
    known: bool,
    durability: Durability,
) -> Result<CellRemoteReceiptResponse> {
    let mut request = h.receipt_request(1, b"remote", durability)?;
    if !known {
        request.id = CommandId::new(ClientId::new([189; 16])?, 1)?;
    }
    let mut invocation = h
        .dispatcher
        .lookup_receipt(h.cell.clone(), request, bounds(), None)?;
    invocation.begin().await?;
    Ok(invocation
        .execute_remote(&remote.router.transport, MemberId::new(1)?)
        .await?)
}

async fn enrollment(
    h: &Harness,
    remote: &Remote,
    durability: Durability,
) -> Result<CellRemoteEnrollmentResponse> {
    let mut invocation = h
        .dispatcher
        .enroll(
            h.cell.clone(),
            CellEnrollmentRequest {
                creation: ProposalId::new([210; 16])?,
                durability,
            },
            bounds(),
            None,
        )
        .await?;
    invocation.begin().await?;
    Ok(invocation
        .execute_remote(&remote.router.transport, MemberId::new(1)?)
        .await?)
}

fn bounds() -> CellRoutingLimits {
    CellRoutingLimits {
        timeout: Duration::from_secs(15),
        max_attempts: 4,
    }
}

async fn refunded(h: &Harness) -> Result<()> {
    controller::wait_for(async || {
        Ok(h.controllers[0].usage().retained_s3 == 0
            && h.controllers[0].usage().retained_commands == 0
            && h.fixture.transports[0].usage().query_items == 0)
    })
    .await
}

pub(crate) async fn s3_remote_outputs(rooted: bool, store: Arc<dyn ObjectStore>) -> Result<()> {
    for minimum in [Durability::Quorum, Durability::S3] {
        let store = Arc::new(object_store::prefix::PrefixStore::new(
            store.clone(),
            ObjectPath::from(if minimum == Durability::S3 {
                "minimum-s3"
            } else {
                "minimum-quorum"
            }),
        ));
        let mut h = Harness::with_minimum(rooted, store, 1, minimum).await?;
        let remote = Remote::start(&h, h.dispatcher.clone()).await?;
        let requested = if minimum == Durability::S3 {
            Durability::Quorum
        } else {
            Durability::S3
        };
        let response = command(&h, &remote, 1, b"remote", requested).await?;
        assert_eq!(response.durability(), Durability::S3);
        assert_eq!(response.result(), b"remote");
        assert_eq!(response.observation().version.sequence.get(), 2);
        let expected = response.observation().clone();
        drop(response);
        refunded(&h).await?;
        let found = receipt(&h, &remote, true, Durability::Quorum).await?;
        assert_eq!(found.durability(), Durability::S3);
        assert_eq!(found.result(), Some(b"remote".as_slice()));
        assert_eq!(*found.observation(), expected);
        drop(found);
        refunded(&h).await?;
        let empty = command(&h, &remote, 2, b"", requested).await?;
        assert_eq!(empty.result(), b"");
        assert_eq!(empty.durability(), Durability::S3);
        drop(empty);
        refunded(&h).await?;
        let unknown = receipt(&h, &remote, false, requested).await?;
        assert_eq!(unknown.durability(), Durability::S3);
        assert_eq!(unknown.result(), None);
        assert_eq!(unknown.observation().version.sequence.get(), 3);
        drop(unknown);
        refunded(&h).await?;
        assert_eq!(h.calls.load(Ordering::SeqCst), 2);
        h.cell.cell = CellId::new("remote-created")?;
        let created = enrollment(&h, &remote, requested).await?;
        assert_eq!(created.durability(), Durability::S3);
        assert_eq!(created.record().cell(), &h.cell);
        let original = created.record().clone();
        drop(created);
        refunded(&h).await?;
        let changed = command(&h, &remote, 1, b"changed", requested).await?;
        assert_eq!(changed.durability(), Durability::S3);
        drop(changed);
        refunded(&h).await?;
        let retry = enrollment(&h, &remote, requested).await?;
        assert_eq!(retry.record(), &original);
        assert_eq!(retry.durability(), Durability::S3);
        drop(retry);
        refunded(&h).await?;
        assert_eq!(h.initializations.load(Ordering::SeqCst), 1);
        assert_eq!(h.calls.load(Ordering::SeqCst), 3);
        assert!(h.controllers[0].group_failure(h.route.history)?.is_none());
        remote.close().await?;
        h.close().await?;
    }
    // Reachable S3 and a bound sender cannot lend an unbound gateway a proof.
    let h = Harness::new(
        rooted,
        Arc::new(object_store::prefix::PrefixStore::new(store, "unbound")),
        1,
    )
    .await?;
    let unbound = CellGroupDispatcher::new(
        &h.fixture.cluster.domain,
        h.fixture.cluster.directory.clone(),
        h.class.clone(),
        VersionKeys::new(
            VersionSigningKey::new([89; 32], u64::MAX)?,
            vec![],
            Duration::from_secs(30),
        )?,
        CellDispatchLimits {
            max_cached_routes: 32,
            route_cache_bytes: 256 * 1024,
            max_invocations: 8,
            retained_bytes: 1024 * 1024,
            max_input_bytes: 1024,
        },
    )?;
    let remote = Remote::start(&h, unbound.clone()).await?;
    let mut attempt = h
        .dispatcher
        .command(
            h.cell.clone(),
            command_request(&h, 1, b"remote", Durability::S3)?,
            bounds(),
            None,
        )
        .await?;
    attempt.begin().await?;
    let error = attempt
        .execute_remote(&remote.router.transport, MemberId::new(1)?)
        .await
        .err()
        .context("unbound command")?;
    // The authenticated gateway rejects the missing S3 capability before
    // admission. Only this transmission is resolved; prior uncertainty would
    // remain sticky in the invocation's remote-submission state.
    assert!(!error.ambiguous, "unbound remote S3 command: {error}");
    let id = error.command;
    assert!(matches!(
        dispatch_fault(&error.cause),
        Some(DispatchFault::Execution(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability
        )))
    ));
    assert!(receipt(&h, &remote, false, Durability::S3).await.is_err());
    assert!(enrollment(&h, &remote, Durability::S3).await.is_err());
    assert_eq!(h.calls.load(Ordering::SeqCst), 0);
    assert_eq!(h.initializations.load(Ordering::SeqCst), 0);
    refunded(&h).await?;

    // A later explicit rejection settles only its own transmission. Preserve
    // uncertainty when this invocation already lost an admitted command's reply.
    let remote = remote.rebind(&h, h.dispatcher.clone()).await?;
    h.remote.outage.store(true, Ordering::Release);
    attempt.retry().await?;
    let pending = Box::pin(attempt.execute_remote(&remote.router.transport, MemberId::new(1)?));
    match futures_util::future::select(pending, Box::pin(h.waiting())).await {
        futures_util::future::Either::Left((Ok(_), _)) => {
            anyhow::bail!("command completed before admitted S3 wait")
        }
        futures_util::future::Either::Left((Err(error), _)) => {
            anyhow::bail!("command failed before admitted S3 wait: {error}")
        }
        futures_util::future::Either::Right((waiting, pending)) => {
            waiting?;
            drop(pending);
        }
    }
    assert_eq!(h.calls.load(Ordering::SeqCst), 1);
    h.remote.outage.store(false, Ordering::Release);
    refunded(&h).await?;
    let remote = remote.rebind(&h, unbound).await?;
    attempt.retry().await?;
    let error = attempt
        .execute_remote(&remote.router.transport, MemberId::new(1)?)
        .await
        .err()
        .context("rejected retry of uncertain command")?;
    assert!(error.ambiguous);
    assert_eq!(error.command, id);
    assert!(matches!(
        dispatch_fault(&error.cause),
        Some(DispatchFault::Execution(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability
        )))
    ));
    assert_eq!(h.calls.load(Ordering::SeqCst), 1);
    assert_eq!(h.initializations.load(Ordering::SeqCst), 0);
    drop(attempt);
    // The known rejection consumed no target sequence. Bind the real archive
    // owner, retry the exact command and prove that replay runs no second callback.
    let remote = remote.rebind(&h, h.dispatcher.clone()).await?;
    let accepted = command(&h, &remote, 1, b"remote", Durability::S3).await?;
    assert_eq!(accepted.durability(), Durability::S3);
    assert_eq!(accepted.result(), b"remote");
    let expected = accepted.observation().clone();
    drop(accepted);
    refunded(&h).await?;
    let replay = command(&h, &remote, 1, b"remote", Durability::S3).await?;
    assert_eq!(replay.durability(), Durability::S3);
    assert_eq!(*replay.observation(), expected);
    assert_eq!(replay.result(), b"remote");
    assert_eq!(h.calls.load(Ordering::SeqCst), 1);
    assert_eq!(h.initializations.load(Ordering::SeqCst), 0);
    drop(replay);
    refunded(&h).await?;
    remote.close().await?;
    h.close().await
}

async fn deadline_attempt(h: &Harness, remote: &Remote, kind: &str) -> Result<String> {
    let bounds = CellRoutingLimits {
        timeout: Duration::from_millis(800),
        max_attempts: 4,
    };
    match kind {
        "command" => {
            let mut i = h
                .dispatcher
                .command(
                    h.cell.clone(),
                    command_request(h, 1, b"deadline", Durability::S3)?,
                    bounds,
                    None,
                )
                .await?;
            i.begin().await?;
            let error = i
                .execute_remote(&remote.router.transport, MemberId::new(1)?)
                .await
                .err()
                .context("S3 command deadline")?;
            assert!(error.ambiguous);
            Ok(format!("{error:?}"))
        }
        "enrollment" => {
            let mut i = h
                .dispatcher
                .enroll(
                    h.cell.clone(),
                    CellEnrollmentRequest {
                        creation: ProposalId::new([210; 16])?,
                        durability: Durability::S3,
                    },
                    bounds,
                    None,
                )
                .await?;
            i.begin().await?;
            let error = i
                .execute_remote(&remote.router.transport, MemberId::new(1)?)
                .await
                .err()
                .context("S3 enrollment deadline")?;
            assert!(error.ambiguous);
            Ok(format!("{error:?}"))
        }
        "receipt" => {
            let mut request = h.receipt_request(1, b"remote", Durability::S3)?;
            request.id = CommandId::new(ClientId::new([189; 16])?, 1)?;
            let mut i = h
                .dispatcher
                .lookup_receipt(h.cell.clone(), request, bounds, None)?;
            i.begin().await?;
            let error = i
                .execute_remote(&remote.router.transport, MemberId::new(1)?)
                .await
                .err()
                .context("S3 receipt deadline")?;
            Ok(format!("{error:?}"))
        }
        _ => anyhow::bail!("deadline kind"),
    }
}

pub(crate) async fn s3_remote_deadlines(rooted: bool, store: Arc<dyn ObjectStore>) -> Result<()> {
    for kind in ["command", "enrollment", "receipt"] {
        for cancel in [false, true] {
            let store = Arc::new(object_store::prefix::PrefixStore::new(
                store.clone(),
                ObjectPath::from(format!("{kind}-{cancel}")),
            ));
            let mut h = Harness::new(rooted, store, 1).await?;
            if kind == "enrollment" {
                h.cell.cell = CellId::new("deadline-creation")?;
            }
            let remote = Remote::start(&h, h.dispatcher.clone()).await?;
            h.remote.outage.store(true, Ordering::Release);
            let early = {
                let mut pending = Box::pin(deadline_attempt(&h, &remote, kind));
                let early =
                    match futures_util::future::select(pending.as_mut(), Box::pin(h.waiting()))
                        .await
                    {
                        futures_util::future::Either::Left((result, _)) => Some(result),
                        futures_util::future::Either::Right((result, _)) => {
                            result?;
                            None
                        }
                    };
                if early.is_none() && !cancel {
                    let _ = pending.await?;
                }
                early
            };
            if let Some(result) = early {
                let usage = h.controllers[0].usage();
                let sql = h.fixture.appliers[&(0, h.route.history)]
                    .0
                    .usage()
                    .map(|usage| usage.active_cells);
                let failure = anyhow::anyhow!("{kind} completed before S3 wait: {result:?}; retained_s3={}, retained_commands={}, sql_active_cells={sql:?}, initializers={}, callbacks={}",
                    usage.retained_s3, usage.retained_commands,
                    h.initializations.load(Ordering::Acquire), h.calls.load(Ordering::Acquire));
                // An ambiguous initializer may still be node-owned. Keep its
                // disks and join both owners before returning the failure.
                h.fixture.cluster._root.disable_cleanup(true);
                eprintln!(
                    "retained remote deadline disk: {}",
                    h.fixture.cluster._root.path().display()
                );
                let remote_closed = remote.close().await;
                let host_closed = h.close().await;
                return Err(failure.context(format!(
                    "cleanup: remote={remote_closed:?}, host={host_closed:?}"
                )));
            }
            refunded(&h).await?;
            assert!(h.controllers[0].group_failure(h.route.history)?.is_none());
            let next = if kind == "command" { 2 } else { 1 };
            let successor = h
                .command(
                    next,
                    b"successor",
                    Durability::Quorum,
                    Duration::from_secs(15),
                )
                .await?
                .response()
                .await?;
            drop(successor);
            h.remote.outage.store(false, Ordering::Release);
            match kind {
                "command" => {
                    let r = command(&h, &remote, 1, b"deadline", Durability::S3).await?;
                    assert_eq!(r.result(), b"deadline");
                    assert_eq!(r.durability(), Durability::S3);
                    drop(r);
                    assert_eq!(h.calls.load(Ordering::SeqCst), 2);
                }
                "enrollment" => {
                    let r = enrollment(&h, &remote, Durability::S3).await?;
                    assert_eq!(r.durability(), Durability::S3);
                    drop(r);
                    assert_eq!(h.initializations.load(Ordering::SeqCst), 1);
                    assert_eq!(h.calls.load(Ordering::SeqCst), 1);
                }
                "receipt" => {
                    let r = receipt(&h, &remote, false, Durability::S3).await?;
                    assert_eq!(r.result(), None);
                    assert_eq!(r.durability(), Durability::S3);
                    drop(r);
                    assert_eq!(h.initializations.load(Ordering::SeqCst), 0);
                    assert_eq!(h.calls.load(Ordering::SeqCst), 1);
                }
                _ => unreachable!(),
            }
            refunded(&h).await?;
            remote.close().await?;
            h.close().await?;
        }
    }
    Ok(())
}

pub(crate) async fn s3_remote_receipt_reconciliation(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let h = Harness::new(rooted, store, 1).await?;
    let Remote { gateway, router } = Remote::start(&h, h.dispatcher.clone()).await?;
    let log = router.log;
    let transport = router.transport;
    let sql = CellGroupSqlPool::start(
        &log,
        h.fixture.appliers[&(0, h.route.history)].0.usage()?.limits,
    )?;
    let ingress = CellGroupController::start(
        router.runtime,
        router.events,
        transport.clone(),
        sql,
        vec![],
        controller::limits(),
    )
    .await?;
    let before = h.fixture.runtimes[0]
        .status(h.route.history)
        .await?
        .applied
        .index
        .get();
    let gate = h.remote.hold_publication_after(before);
    let limits = CellRoutingLimits {
        timeout: Duration::from_secs(5),
        max_attempts: 3,
    };
    let result = async {
        let call = ingress.dispatch_command(
            &h.dispatcher,
            h.cell.clone(),
            command_request(&h, 1, b"s3-original", Durability::S3)?,
            limits,
            h.fixture.cell_options(&h.cell).await?,
        )?;
        let mut response = Box::pin(call.response());
        cellule::asyncrt::select! {
            completed = &mut response => match completed {
                Ok(_) => anyhow::bail!("S3 command escaped its held publication"),
                Err(error) => anyhow::bail!("S3 command failed before its publication gate: {error}"),
            },
            () = gate.entered.notified() => (),
        }
        anyhow::ensure!(h.calls.load(Ordering::SeqCst) == 1, "one original S3 callback");
        anyhow::ensure!(h.controllers[0].usage().retained_s3 == 1, "original S3 proof owns admission");
        let mut view = h.fixture.tcp_route(h.route.history)?;
        view.revision += 1;
        transport.install_cell_query_group(view)?;
        // The original reply will fail its captured sender generation after
        // physical S3 publication. Repair must read the same ID and require S3.
        gate.release.notify_one();
        let response = response.await.context("reconcile original S3 receipt")?;
        anyhow::ensure!(response.result() == b"s3-original", "original S3 result");
        anyhow::ensure!(response.durability() == Durability::S3, "S3 proof cannot downgrade");
        anyhow::ensure!(response.local_receipt().is_none(), "no local SQL producer authority");
        anyhow::ensure!(transport.usage().query_items == 1, "resolved result keeps physical reply credits");
        let mut lookup = h.dispatcher.lookup_receipt(
            h.cell.clone(), h.receipt_request(1, b"s3-original", Durability::S3)?, limits, None,
        )?;
        lookup.begin().await?;
        let found = lookup.execute_remote(&transport, MemberId::new(1)?).await?;
        anyhow::ensure!(found.result() == Some(response.result()), "exact stored S3 receipt");
        anyhow::ensure!(found.durability() == Durability::S3, "independent S3 observation");
        anyhow::ensure!(*found.observation() == response.observation(), "same S3 cell decision");
        anyhow::ensure!(h.calls.load(Ordering::SeqCst) == 1, "S3 repair never repeats a callback");
        drop(found);
        drop(lookup);
        drop(response);
        refunded(&h).await?;
        controller::wait_for(async || Ok(transport.usage().query_items == 0)).await?;
        anyhow::ensure!(log.cell_groups()?.is_empty(), "S3 ingress has no replicas");
        Ok::<_, anyhow::Error>(())
    }.await;
    gate.release.notify_one();
    drop(gateway);
    let mut cleanup = Vec::new();
    if let Err(error) = ingress.close().await {
        cleanup.push(format!("ingress: {error}"));
    }
    if let Err(error) = log.close().await {
        cleanup.push(format!("router log: {error}"));
    }
    if let Err(error) = h.close().await {
        cleanup.push(format!("S3 fixture: {error}"));
    }
    result.with_context(|| {
        format!("S3 receipt reconciliation rooted={rooted}; cleanup={cleanup:?}")
    })?;
    anyhow::ensure!(cleanup.is_empty(), "{cleanup:?}");
    Ok(())
}
