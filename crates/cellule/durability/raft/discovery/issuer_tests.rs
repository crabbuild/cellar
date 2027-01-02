// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Live managed supervisors and a separately enrolled service in the same
//! partition. All three have to reach the same catalog issuer barrier.
use super::*;
use crate::raft::fleet_catalog::FleetIssuerStage as Stage;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_issuer_rotates_live_managed_and_service_listeners() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 1).await?;
    let old = issuer()?;
    let new = issuer()?;
    let change = RaftFocaTrustChange::new(vec![old.der().clone()], vec![new.der().clone()])?;
    let [_, _, target] = change.fingerprints();
    let mut owners = Vec::new();
    let mut signers = Vec::new();
    let mut rotations = Vec::new();
    for n in 1..=2u128 {
        let managed = spec(n);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (tls, rotation) = options(&old, listener.local_addr()?)?.with_rotation();
        cut = catalog
            .register_node(&cut, &request(&cut, n), &managed, TIMEOUT)
            .await?
            .snapshot;
        let auth = catalog.authorize_host(&cut, managed.node, TIMEOUT).await?;
        let signer = PeerProbeSigner::generate();
        auth.bind_boot(
            EngineInstanceId::new(n.to_be_bytes())?,
            ProcessGeneration::new(n.to_be_bytes())?,
            ProposalId::new((n + 1000).to_be_bytes())?,
            signer.public_key_bytes(),
            Some(tls.advertise),
            TIMEOUT,
        )
        .await?;
        cut = catalog.read(TIMEOUT).await?;
        let key = KeyPair::generate()?;
        let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &new)?;
        rotations.push((
            rotation,
            cert.der().clone(),
            PrivatePkcs8KeyDer::from(key.serialize_der()),
        ));
        owners.push(Service {
            monitor: Monitor::default(),
            options: tls,
            listener: Some(listener),
            local: managed.node,
            revision: 1,
            hints: Queue::default(),
        });
        signers.push(signer);
    }
    let directory = tempfile::tempdir()?;
    let path = directory.path().to_owned();
    let operation = request(&cut, 43).operation;
    let enrollment = FleetServiceEnrollment {
        spec: spec(9),
        reservation: request(&cut, 9),
        replaces: None,
        campaign: Some((operation, change.clone())),
    };
    let (stop, rx) = watch::channel(false);
    let (report, mut latest) = watch::channel(None);
    let serving = catalog.clone();
    let task = domain.spawn(async move {
        enrollment
            .run_supervised(
                &serving,
                path,
                |req| {
                    let ca = if matches!(req.stage, Stage::Reissued | Stage::Final) {
                        &new
                    } else {
                        &old
                    };
                    async move {
                        let socket = TcpListener::bind("127.0.0.1:0").await?;
                        Ok(FleetServiceMaterial {
                            discovery: options(ca, socket.local_addr()?)?,
                            socket,
                            address: ([127, 0, 0, 1], 18081).into(),
                            application: None,
                        })
                    }
                },
                watch::channel(None).1,
                report,
                rx,
            )
            .await
    })?;
    let checks = domain
        .run(async {
            let original = asyncrt::timeout(TIMEOUT, latest.wait_for(Option::is_some))
                .await
                .context("initial service deadline")??
                .as_ref()
                .context("initial service")?
                .boot;
            let trust = catalog.base_trust(None, TIMEOUT).await?;
            let latest = latest.clone();
            Box::pin(tests::with_owners(
                &domain,
                &tokio::runtime::Handle::current(),
                owners,
                signers,
                trust,
                |_, monitors| async move {
                    let cut = catalog.read(TIMEOUT).await?;
                    catalog
                        .begin_mixed_discovery_rollout(&cut, &request(&cut, 43), &change, TIMEOUT)
                        .await?;
                    let rolls = rotations.into_iter().map(|(rotation, cert, key)| {
                        let change = change.clone();
                        async move {
                            rotation
                                .roll_trust(operation, change, vec![cert], key.into())
                                .await
                        }
                    });
                    asyncrt::timeout(TIMEOUT * 3, async {
                        let generations = futures_util::future::try_join_all(rolls).await?;
                        ensure!(generations == [4, 4]);
                        loop {
                            let snapshot = catalog.read(TIMEOUT).await?;
                            let status =
                                snapshot.service_rollout().context("lost service floor")?;
                            let mut complete = status.floor == Stage::Final;
                            for monitor in &monitors {
                                let page =
                                    monitor.page(None, 2)?.context("missing managed listener")?;
                                complete &= page.fresh
                                    && page.observed_revision >= snapshot.revision()
                                    && page.trust_bundle == target
                                    && page.observed_peers == 2
                                    && page.rollout_steps == 3
                                    && page.members.iter().filter(|m| m.service_only).count() == 1;
                            }
                            if let Some(service) = latest.borrow().as_ref().filter(|_| complete) {
                                if let Some(page) = service.page(None, 2)?.filter(|p| {
                                    p.fresh
                                        && p.observed_revision >= snapshot.revision()
                                        && p.trust_bundle == target
                                        && p.observed_peers == 2
                                }) {
                                    ensure!(service.boot != original && page.renewal_samples == 0);
                                    ensure!(page.rollout.is_some_and(|r| {
                                        r.participants == 3
                                            && r.retired == 3
                                            && r.managed_inbound_recent.is_none()
                                            && r.managed_outbound_recent.is_none()
                                    }));
                                    return Ok::<_, anyhow::Error>(());
                                }
                            }
                            asyncrt::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .with_context(|| {
                        let status = |page: RaftDiscoveryPage| {
                            let rollout = page.rollout.as_ref();
                            format!(
                                "{} gen={} observed={} steps={} samples={} leaves={:?} retired={:?} traffic={:?}",
                                page.phase, page.generation, page.observed_peers,
                                page.rollout_steps, page.renewal_samples,
                                rollout.map(|r| r.leaves_ready), rollout.map(|r| r.retired),
                                rollout.map(|r| (r.managed_inbound_recent, r.managed_outbound_recent))
                            )
                        };
                        let managed: Vec<_> = monitors.iter()
                            .map(|m| m.page(None, 2).ok().flatten().map(status))
                            .collect();
                        let service = latest.borrow().as_ref()
                            .and_then(|s| s.page(None, 2).ok().flatten()).map(status);
                        format!("mixed issuer convergence deadline, managed {managed:?}, service {service:?}")
                    })?
                },
            ))
            .await
        })
        .await;
    stop.send_replace(true);
    let joined = task.await?;
    domain.shutdown().await;
    checks??;
    joined?;
    ensure!(latest.borrow().is_none());
    Ok(())
}
