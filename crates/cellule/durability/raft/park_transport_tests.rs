// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_logic::consensus::{DiskLineage, GroupId, IncarnationId, MemberId, ProcessGeneration};

fn route() -> anyhow::Result<(
    Route,
    ReplicaIdentity<GroupHistory>,
    ReplicaIdentity<GroupHistory>,
)> {
    let history = GroupHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        group: GroupId::new([3; 16])?,
        incarnation: IncarnationId::new([4; 16])?,
    };
    let replica = |id| -> anyhow::Result<_> {
        Ok(ReplicaIdentity {
            scope: history,
            member: MemberId::new(u64::from(id))?,
            node: NodeId::new([id; 16])?,
            disk: DiskLineage::new([id + 3; 16])?,
            process: ProcessGeneration::new([id + 6; 16])?,
        })
    };
    let leader = replica(1)?;
    let voter = replica(2)?;
    let route = Route::new_group(&leader, "leader", &voter, "voter", [5; 32])?;
    Ok((route, leader, voter))
}

#[test]
fn park_reply_is_bound_to_tls_request_cut_and_process() -> anyhow::Result<()> {
    let auth = PeerAuth::new([8; 32], "leader")?;
    let options = TransportOptions::default();
    let wire = Wire {
        auth: &auth,
        exporter: &[9; 32],
        options: &options,
        max_body: 0,
    };
    let (route, leader, voter) = route()?;
    let cut = serde_json::from_str(r#"{"generation":3,"term":2,"membership_revision":1}"#)?;
    let request = Request {
        route,
        cut,
        timeout_ms: 100,
        certificate_digest: None,
    };
    assert_eq!(request.deadline(10, 109)?, 110);
    assert!(matches!(
        request.deadline(10, 110),
        Err(TransportError::Timeout)
    ));
    let head = wire.encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], &request, &[])?;
    let reply = wire.encode(
        RESPONSE_MAGIC,
        RESPONSE_PURPOSE,
        &head.tag,
        &Reply::Acknowledged { sequence: 6 },
        &[],
    )?;

    let mut rebooted = voter.clone();
    rebooted.process = ProcessGeneration::new([19; 16])?;
    let other_route = Route::new_group(&leader, "leader", &rebooted, "voter", [5; 32])?;
    let other = Request {
        route: other_route,
        cut: request.cut.clone(),
        timeout_ms: request.timeout_ms,
        certificate_digest: None,
    };
    let other_head = wire.encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], &other, &[])?;
    assert!(matches!(
        wire.decode::<Reply>(
            RESPONSE_MAGIC,
            RESPONSE_PURPOSE,
            &reply,
            Some(&other_head.tag)
        ),
        Err(TransportError::Authentication)
    ));
    let other_cut = Request {
        route: request.route.clone(),
        cut: serde_json::from_str(r#"{"generation":4,"term":2,"membership_revision":1}"#)?,
        timeout_ms: request.timeout_ms,
        certificate_digest: None,
    };
    let other_head = wire.encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], &other_cut, &[])?;
    assert!(matches!(
        wire.decode::<Reply>(
            RESPONSE_MAGIC,
            RESPONSE_PURPOSE,
            &reply,
            Some(&other_head.tag)
        ),
        Err(TransportError::Authentication)
    ));
    let install = Request {
        route: request.route.clone(),
        cut: request.cut.clone(),
        timeout_ms: request.timeout_ms,
        certificate_digest: Some(Sha256::digest(b"certificate").into()),
    };
    let install_head = wire.encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], &install, b"")?;
    assert!(matches!(
        wire.decode::<Reply>(
            RESPONSE_MAGIC,
            RESPONSE_PURPOSE,
            &reply,
            Some(&install_head.tag)
        ),
        Err(TransportError::Authentication)
    ));
    assert!(matches!(
        install.certificate(b"modified certificate"),
        Err(TransportError::Authentication)
    ));
    let other_wire = Wire {
        exporter: &[10; 32],
        ..wire
    };
    assert!(matches!(
        other_wire.decode::<Reply>(RESPONSE_MAGIC, RESPONSE_PURPOSE, &reply, Some(&head.tag)),
        Err(TransportError::Authentication)
    ));

    let decoded: Reply = wire.decode(RESPONSE_MAGIC, RESPONSE_PURPOSE, &reply, Some(&head.tag))?;
    let expected_cut = request.cut.clone();
    let receipt = decoded.acknowledgement(request)?;
    assert_eq!(receipt.voter, voter);
    assert_eq!(receipt.leader, leader.member);
    assert_eq!(receipt.cut, expected_cut);
    assert_eq!(receipt.sync_sequence, 6);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn park_certificate_delivery_and_wake_over_three_tls_voters() -> anyhow::Result<()> {
    exercise_certificate_delivery(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_certificate_delivery_wakes_and_rejects_late_replay() -> anyhow::Result<()> {
    exercise_certificate_delivery(true).await
}

async fn exercise_certificate_delivery(partial: bool) -> anyhow::Result<()> {
    use crate::{
        asyncrt::ExecutionDomain,
        raft::{
            catalog::{Catalog, CatalogOptions, InitialMember, NamespaceConfig},
            cell_groups::{
                CellGroupApplier, CellGroupApplyImages, CellGroupBirthSpec, CellGroupEffect,
                CellGroupRuntime, DirectoryLimits, ManifestPageStore, ManifestTree,
                ParkPrepareRequest, RangeDirectory,
            },
            options::{LogOpenMode, RaftRuntimeOptions, ReplicaLogOptions},
            storage::ReplicaLog,
        },
    };
    use anyhow::Context as _;
    use cellule_logic::{
        cell_group::{CellRange, MembershipRevision, ParkGeneration, RouteEpoch},
        consensus::ProposalId,
    };
    use cellule_ltx::{
        generation::{GenerationStore, ReadServices},
        DirectFileSystem,
    };

    let mut root = tempfile::tempdir()?;
    root.disable_cleanup(true);
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut logs = Vec::new();
    let mut runtimes = Vec::new();
    let mut transports = Vec::new();
    let mut pumps = Vec::new();
    let (stop_pumps, pump_stop) = tokio::sync::watch::channel(false);
    let (start_pumps, pump_start) = tokio::sync::watch::channel(false);
    // Preserve the original certificate lifetimes through owner shutdown.
    let mut selected_certificate = None;
    let mut retry_certificate = None;
    let result = Box::pin(async {
        let (_, leader, _) = route()?;
        let history = leader.scope;
        let catalog = Catalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            CatalogOptions::default(),
        )?;
        let namespace = domain
            .run(catalog.open_namespace(NamespaceConfig::new(
                history.cluster,
                history.namespace,
                cellule_logic::NamespaceMode::Raft,
                [5; 32],
            )))
            .await??;
        let directory = RangeDirectory::new(namespace, DirectoryLimits::default())?;
        let voters = (1..=3)
            .map(|id| -> anyhow::Result<_> {
                Ok(InitialMember {
                    member: MemberId::new(u64::from(id))?,
                    node: NodeId::new([id; 16])?,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let birth_request = directory.prepare_group_birth(CellGroupBirthSpec {
            history,
            range: CellRange::all(),
            epoch: RouteEpoch::new(1)?,
            creation: ProposalId::new([18; 16])?,
            voters: voters.clone(),
            learners: vec![],
        })?;
        domain
            .run(directory.reserve_group_birth(&birth_request))
            .await??;
        let initialize = directory
            .prepare_initialization(ProposalId::new([19; 16])?, &[birth_request.route().clone()])?;
        domain.run(directory.publish(&initialize)).await??;
        let birth = domain
            .run(directory.materialize_group_birth(&birth_request))
            .await??;

        let mut peers = Vec::new();
        for (index, voter) in voters.iter().enumerate() {
            let base = root.path().join(format!("voter-{index}"));
            let log = domain
                .run(ReplicaLog::open(
                    ReplicaLogOptions::new(
                        base.join("log"),
                        voter.node,
                        DiskLineage::new([index as u8 + 11; 16])?,
                        ProcessGeneration::new([index as u8 + 21; 16])?,
                        LogOpenMode::Create,
                    ),
                    Arc::new(DirectFileSystem),
                ))
                .await??;
            logs.push(log.clone());
            let permit = domain
                .run(directory.bootstrap_group_member(&birth, &log))
                .await??;
            let group = permit.group().clone();
            let identity = group.identity().clone();
            let (root, applier) = domain
                .blocking(move || -> anyhow::Result<_> {
                    let mut pages = ManifestPageStore::open(
                        &base.join("pages"),
                        Arc::new(DirectFileSystem),
                        128,
                        1024 * 1024,
                        16,
                    )?;
                    let marker = group.group_manifest()?.context("genesis")?;
                    let tree = ManifestTree::new(marker.route().clone(), Default::default())?;
                    let root = tree.prepare_complete(
                        &group,
                        &mut pages,
                        marker.root(),
                        marker.position(),
                        marker.membership_revision(),
                        |_| unreachable!("empty genesis"),
                    )?;
                    let images = CellGroupApplyImages::Materialized {
                        images: GenerationStore::open(
                            base.join("images"),
                            Arc::new(DirectFileSystem),
                            Default::default(),
                        )?,
                        services: ReadServices {
                            now_unix_millis: Arc::new(crate::asyncrt::wall_ms),
                            fill_random: Arc::new(|bytes| bytes.fill(17)),
                        },
                    };
                    let applier = CellGroupApplier::new(
                        group,
                        pages,
                        images,
                        Default::default(),
                        Default::default(),
                        32,
                    )?;
                    Ok((root, applier))
                })?
                .await??;
            let (runtime, mut events) = CellGroupRuntime::start(
                log.clone(),
                RaftRuntimeOptions {
                    election_seed: Some([index as u8 + 31; 32]),
                    ..Default::default()
                },
            )
            .await
            .with_context(|| format!("park fixture runtime start voter={index}"))?;
            runtimes.push(runtime.clone());
            let tls = RaftTls::new(
                vec![include_bytes!("../../transport/tcp/fixtures/ca.der")
                    .to_vec()
                    .into()],
                vec![include_bytes!("../../transport/tcp/fixtures/server.der")
                    .to_vec()
                    .into()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(
                    include_bytes!("../../transport/tcp/fixtures/key.der").to_vec(),
                )
                .into(),
            )?;
            let label = format!("park-voter-{index}");
            let transport = RaftTransport::start_shared(
                runtime.clone(),
                Arc::new(PeerAuth::new([8; 32], &label)?),
                tls,
                TcpListener::bind("127.0.0.1:0").await?,
                TcpListener::bind("127.0.0.1:0").await?,
                TcpListener::bind("127.0.0.1:0").await?,
                TransportOptions::default(),
            )
            .await?;
            transports.push(transport.clone());
            runtime
                .attach(permit, root)
                .await
                .with_context(|| format!("park fixture attach voter={index}"))?;
            let pump = domain.spawn({
                let runtime = runtime.clone();
                let transport = transport.clone();
                let mut stopped = pump_stop.clone();
                let mut started = pump_start.clone();
                async move {
                    loop {
                        let ready = *started.borrow_and_update();
                        if ready {
                            break;
                        }
                        crate::asyncrt::select_biased! {
                            "stop unstarted park pumps before cleanup";
                            _ = stopped.changed() => return Ok::<_, anyhow::Error>(()),
                            ready = started.changed() => ready.context("park route installation")?,
                        }
                    }
                    loop {
                        let event = crate::asyncrt::select_biased! {
                            "stop pump intake before runtime shutdown";
                            _ = stopped.changed() => break,
                            event = events.recv() => event,
                        };
                        let Some(event) = event else { break };
                        match event
                            .effect()
                            .map_err(Clone::clone)
                            .with_context(|| format!("park fixture event effect voter={index}"))?
                        {
                            CellGroupEffect::Message(_) => {
                                // The transport owns queued delivery independent of the waiter.
                                let _delivery =
                                    transport.submit_cell_group_event(&event).with_context(
                                        || format!("park fixture submit event voter={index}"),
                                    )?;
                            }
                            CellGroupEffect::Apply(_) => {
                                let work = event.retain_apply().context("physical apply")?;
                                drop(event);
                                let prepare = work.clone();
                                let applier = applier.clone();
                                let next = crate::asyncrt::blocking(move || {
                                    let performance = crate::raft::performance::Registry::new(
                                        crate::asyncrt::services().domain_token().ok_or(
                                            crate::raft::execution::ExecutionError::Invalid(
                                                "park transport apply domain",
                                            ),
                                        )?,
                                    );
                                    applier
                                        .prepare(&prepare, &performance, None, |_| Ok(None))
                                        .map(|result| result.first)
                                })
                                .await??;
                                runtime
                                    .complete_apply(history, work, next)
                                    .await
                                    .with_context(|| {
                                        format!("park fixture complete apply voter={index}")
                                    })?;
                            }
                            _ => (),
                        }
                    }
                    Ok::<_, anyhow::Error>(())
                }
            })?;
            peers.push(RaftPeer {
                replica: identity,
                label,
                server_name: "localhost".into(),
                control_address: transport.control_address(),
                data_address: transport.data_address(),
                query_address: transport.query_address(),
            });
            pumps.push(pump);
        }
        for transport in &transports {
            transport.install_physical_group(GroupRoute {
                scope: history,
                schema_digest: birth.route().schema_digest,
                revision: 1,
                peers: peers.clone(),
            })?;
        }
        // An early voter's election can enqueue messages while later voters
        // are still opening disks. Forward them only after every physical route
        // exists; UnknownGroup remains an error throughout the actual scenario.
        start_pumps.send_replace(true);
        let runtime = &runtimes[0];
        let transport = &transports[0];
        let log = &logs[0];
        runtime
            .campaign(history)
            .await
            .context("park fixture campaign")?;
        let status = wait_park_test(&domain, || async {
            let status = runtime.status(history).await?;
            Ok(status.ready.then_some(status))
        })
        .await
        .context("park fixture ready leader")?;
        let abandoned = ParkGeneration::new(status.applied.index.get() + 1)?;
        let deadline = log.domain().mono_ms()? + MAX_PARK_NEGOTIATION_MS;
        let status = wait_park_test(&domain, || async {
            match runtime
                .fence_managed_park(history, abandoned, status.term, deadline)
                .await
            {
                Ok(()) => Ok(Some(runtime.status(history).await?)),
                Err(RuntimeError::NotReady) => Ok(None),
                Err(error) => Err(error.into()),
            }
        })
        .await
        .context("park fixture abandoned generation fence")?;
        assert!(status.applied.index.get() > abandoned.get());
        assert!(log
            .cell_group(&history)?
            .group_manifest()?
            .context("root")?
            .park_cut()
            .is_none());
        let deadline = log.domain().mono_ms()? + MAX_PARK_NEGOTIATION_MS;
        let request = ParkPrepareRequest {
            proposal: ProposalId::new([20; 16])?,
            term: status.term,
            membership: MembershipRevision::new(1)?,
            expected_applied: status.applied,
            deadline_ms: deadline,
        };
        let prepared = wait_park_test(&domain, || async {
            match runtime.prepare_park(history, request).await {
                Ok(prepared) => Ok(Some(prepared)),
                Err(RuntimeError::NotReady) => Ok(None),
                Err(error) => Err(error.into()),
            }
        })
        .await
        .context("park fixture prepare park")?;
        let cut = wait_park_test(&domain, || async {
            Ok(log
                .cell_group(&history)?
                .group_manifest()?
                .and_then(|marker| marker.park_cut().cloned())
                .filter(|cut| cut.position() == prepared.proposal.position))
        })
        .await
        .context("park fixture persisted cut")?;
        selected_certificate = Some(
            transport
                .collect_park_certificate(history, cut.clone(), deadline)
                .await
                .context("park fixture collect certificate")?,
        );
        let certificate = selected_certificate
            .as_ref()
            .context("selected park fixture certificate")?;
        if partial {
            // Lose the certificate deliveries to the final voter after the leader
            // and one follower synced their exact authenticated certificate. The
            // still-active voter must wake its peers through ordinary elections.
            for (index, runtime) in runtimes[..2].iter().enumerate() {
                transports[index]
                    .handle
                    .0
                    .retry_park(deadline, || async {
                        Ok(runtime
                            .enter_park(history, certificate.certificate().clone())
                            .await?)
                    })
                    .await
                    .with_context(|| format!("park fixture partial enter voter={index}"))?;
            }
            for log in &logs[..2] {
                assert!(log
                    .cell_group(&history)?
                    .read()?
                    .local_park
                    .as_ref()
                    .is_some_and(|record| record.parked()));
            }
            assert!(!logs[2]
                .cell_group(&history)?
                .read()?
                .local_park
                .as_ref()
                .context("third voter acknowledged the certificate")?
                .parked());
            let resumed = wait_park_test(&domain, || async {
                let mut all_fresh = true;
                for runtime in &runtimes {
                    let status = runtime.status(history).await?;
                    all_fresh &= status.term > cut.position().term
                        && status.applied.index > cut.position().index
                        && status.applied.term == status.term;
                }
                Ok(all_fresh.then_some(()))
            })
            .await
            .context("park fixture partial wake fresh term");
            // Join the owners even if the liveness assertion failed.
            let rejected = async {
                resumed?;
                for runtime in &runtimes {
                    assert!(matches!(
                        runtime
                            .enter_park(history, certificate.certificate().clone())
                            .await,
                        Err(RuntimeError::NotReady)
                    ));
                }
                assert!(transport
                    .deliver_park_certificate(history, certificate, deadline)
                    .await
                    .is_err());
                Ok::<_, anyhow::Error>(())
            }
            .await;
            return rejected;
        }
        transport
            .deliver_park_certificate(history, certificate, deadline)
            .await?;
        for log in &logs {
            let group = log.cell_group(&history)?;
            let cache = group.read()?;
            let parked = cache.local_park.as_ref().context("durable park")?;
            assert!(parked.parked());
            assert_eq!(parked.certificate(), Some(certificate.certificate()));
        }
        assert!(!runtime.status(history).await?.ready);
        let deadline = log.domain().mono_ms()? + MAX_PARK_NEGOTIATION_MS;
        assert!(matches!(
            runtime.park_admission(history, deadline).await,
            Err(RuntimeError::NotReady)
        ));
        assert!(matches!(
            runtime
                .wake_park(
                    history,
                    ParkGeneration::new(cut.generation() - 1)?,
                    deadline
                )
                .await,
            Err(RuntimeError::StaleCompletion)
        ));
        assert!(matches!(
            runtime
                .prepare_park(
                    history,
                    ParkPrepareRequest {
                        deadline_ms: deadline,
                        ..request
                    }
                )
                .await,
            Err(RuntimeError::NotReady)
        ));
        retry_certificate = Some(
            transport
                .collect_park_certificate(history, cut.clone(), deadline)
                .await
                .context("park fixture retry certificate")?,
        );
        let retry = retry_certificate
            .as_ref()
            .context("selected retry park fixture certificate")?;
        assert_eq!(retry.certificate(), certificate.certificate());
        transport
            .deliver_park_certificate(history, retry, deadline)
            .await?;
        let observed = runtime
            .wake_park(history, ParkGeneration::new(cut.generation())?, deadline)
            .await?;
        assert!(observed.root().position().index > cut.position().index);
        drop(observed);
        let resumed = wait_park_test(&domain, || async {
            let status = runtime.status(history).await?;
            Ok((status.ready && status.applied.index > cut.position().index).then_some(status))
        })
        .await?;
        assert!(resumed.term > cut.position().term);
        assert!(matches!(
            runtime
                .enter_park(history, certificate.certificate().clone())
                .await,
            Err(RuntimeError::NotReady)
        ));

        Ok::<_, anyhow::Error>(())
    })
    .await;
    // Join begun owners after the scenario returns, including failure. Preserve it instead of
    // replacing it with a later cleanup error; all fixture disks remain private.
    let mut cleanup = Vec::new();
    // Finish any begun pump turn while its runtime/transport are still live.
    // Runtime shutdown invalidates outbound admission: doing that first races
    // a dequeued Message against submit_cell_group_event. Stop new turns, join
    // begun I/O, then close the runtimes; every pump error remains reportable.
    stop_pumps.send_replace(true);
    for (index, pump) in pumps.into_iter().enumerate() {
        match pump.await {
            Ok(Ok(())) => (),
            Ok(Err(error)) => cleanup.push(format!("pump {index}: {error:#}")),
            Err(error) => cleanup.push(format!("pump join {index}: {error}")),
        }
    }
    for (index, runtime) in runtimes.iter().enumerate() {
        if let Err(error) = runtime.close().await {
            cleanup.push(format!("runtime {index}: {error}"));
        }
    }
    for transport in &transports {
        transport.close().await;
    }
    for (index, log) in logs.iter().enumerate() {
        if let Err(error) = log.close().await {
            cleanup.push(format!("log {index}: {error}"));
        }
    }
    domain.shutdown().await;
    match result {
        Err(error) if cleanup.is_empty() => Err(error),
        Err(error) => Err(error.context(format!("park fixture cleanup: {}", cleanup.join("; ")))),
        Ok(()) if cleanup.is_empty() => Ok(()),
        Ok(()) => anyhow::bail!("park fixture cleanup: {}", cleanup.join("; ")),
    }
}

async fn wait_park_test<T, F: Future<Output = anyhow::Result<Option<T>>>>(
    domain: &crate::asyncrt::ExecutionDomain,
    mut sample: impl FnMut() -> F,
) -> anyhow::Result<T> {
    domain
        .run(crate::asyncrt::timeout(
            std::time::Duration::from_secs(10),
            async {
                loop {
                    if let Some(value) = sample().await? {
                        return Ok(value);
                    }
                    crate::asyncrt::sleep(std::time::Duration::from_millis(10)).await;
                }
            },
        ))
        .await??
}
