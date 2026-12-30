// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One original group-inspection request owns trust discovery and cancellation.
use super::*;
use cellule::raft::hosting::{FleetCatalog, FleetQuorumCheck, InspectionError, RaftCellsOperator};
use cellule::raft::verification::cell_groups::GroupHistory;
use futures_util::{stream::FuturesUnordered, StreamExt};
use managed_fixture::{ArchiveSetup, FirstGroupSetup, ManagedCluster};
use std::sync::atomic::AtomicUsize;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_inspection_catches_up_and_cancels_owned_discovery() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(qualify(rooted)).await?;
    }
    Ok(())
}

/// Routers and operators inspect the same voter while its group changes. They
/// share its one catalog reader in a short line; only a full line refuses.
async fn overlap(
    catalog: &FleetCatalog,
    source: &RaftCells,
    history: GroupHistory,
    store: &fault::Store,
) -> Result<()> {
    let cut = catalog.read(TIMEOUT).await?;
    let authorization = catalog.authorize_group(&cut, &history, TIMEOUT).await?;
    let operator = RaftCellsOperator::new(source);
    let inspect = |timeout| {
        tokio::spawn(operator.observe_peer_fleet_membership(
            operator.identity().node,
            authorization.clone(),
            cut.revision(),
            timeout,
        ))
    };
    store.hold_next_fleet_read.store(true, Ordering::Release);
    let reading = inspect(TIMEOUT);
    tokio::time::timeout(TIMEOUT, async {
        while store.active_fleet_reads.load(Ordering::Acquire) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("hold the first inspection's read")?;
    // A wait ends at the caller's own deadline.
    let expired = tokio::time::timeout(TIMEOUT, inspect(Duration::from_millis(100)))
        .await
        .context("inspection waited past its deadline")??;
    ensure!(expired.is_err());
    // Three fit behind the reader, so one of these four is refused at once.
    let mut waiting: FuturesUnordered<_> = (0..4).map(|_| inspect(TIMEOUT)).collect();
    let refused = tokio::time::timeout(TIMEOUT, waiting.next())
        .await
        .context("a full inspection line did not refuse")?
        .context("overlapping inspection")??;
    ensure!(matches!(refused, Err(InspectionError::Overloaded)));
    // A cancelled caller leaves its place to the next one.
    waiting.iter().next().context("waiting inspection")?.abort();
    ensure!(waiting
        .next()
        .await
        .context("cancelled inspection")?
        .is_err_and(|error| error.is_cancelled()));
    waiting.push(inspect(TIMEOUT));
    ensure!(
        store.active_fleet_reads.load(Ordering::Acquire) == 2
            && !reading.is_finished()
            && waiting.iter().all(|inspection| !inspection.is_finished())
    );
    store.fleet_read_hang.store(false, Ordering::Release);
    store.fleet_read_resume.notify_waiters();
    waiting.push(reading);
    while let Some(inspection) = waiting.next().await {
        let observed = inspection?.context("waiting inspection was refused")?;
        ensure!(
            observed.progress().history == history
                && observed
                    .node()
                    .fleet_trust_revision
                    .is_some_and(|revision| revision >= cut.revision())
        );
    }
    Ok(())
}

async fn qualify(rooted: bool) -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let class = managed_fixture::counter_class_with_callback(move || {
        counted.fetch_add(1, Ordering::AcqRel);
    })?;
    let mut first = Fixture::with_class(rooted, class).await?;
    let store = Arc::new(fault::Store::around(first.store.clone()));
    first.catalog = Fixture::open_catalog(
        &first.domain,
        store.clone(),
        first.declaration.namespace.cluster,
    )?;
    first.host_store = Some(store.clone());
    first.settle_periodic_purges = false;
    let cluster = ManagedCluster::start_with_applications(
        first,
        &[],
        ArchiveSetup::Disabled,
        true,
        None,
        FirstGroupSetup::Normal,
    )
    .await?;
    let result = async {
        managed_fixture::leader(&cluster.hosts, cluster.history).await?;
        let source = &cluster.hosts[0];
        let catalog = Fixture::open_catalog(
            &cluster.fixtures[0].domain,
            cluster.fixtures[0].store.clone(),
            cluster.history.cluster,
        )?;
        // Hold the actual periodic reader, leaving a separate demand reader
        // able to obtain and install a complete authenticated successor cut.
        store.fleet_read_hang.store(true, Ordering::Release);
        store.hold_next_fleet_read.store(true, Ordering::Release);
        tokio::time::timeout(TIMEOUT, async {
            while store.active_fleet_reads.load(Ordering::Acquire) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .context("hold group observer's periodic trust refresh")?;
        let mut remote_cut = None;
        for step in 0..3_u8 {
            let id = 9 + step;
            let mut spare = cluster.fixtures[0].spec.clone();
            spare.node = NodeId::new([id; 16])?;
            spare.disk = DiskLineage::new([id + 10; 16])?;
            spare.physical_host = IncarnationId::new([id + 90; 16])?;
            spare.label = format!("group-inspection-spare-{id}");
            let cut = catalog.read(TIMEOUT).await?;
            let cut = catalog
                .register_node(&cut, &request(id, cut.revision()), &spare, TIMEOUT)
                .await?
                .snapshot;
            let revision = cut.revision();
            let authorization = catalog
                .authorize_group(&cut, &cluster.history, TIMEOUT)
                .await?;
            ensure!(RaftCellsOperator::new(source)
                .observe_node(TIMEOUT)
                .await?
                .fleet_trust_revision
                .is_some_and(|r| r < revision));
            if step == 0 {
                let observed = RaftCellsOperator::new(source)
                    .observe_peer_fleet_membership(
                        RaftCellsOperator::new(source).identity().node,
                        authorization,
                        revision,
                        TIMEOUT,
                    )
                    .await
                    .context("one local group inspection must catch up")?;
                ensure!(
                    observed.progress().history == cluster.history
                        && observed
                            .node()
                            .fleet_trust_revision
                            .is_some_and(|r| r >= revision)
                );
            } else if step == 1 {
                let pending = RaftCellsOperator::new(source).observe_peer_fleet_membership(
                    cluster.fixtures[1].spec.node,
                    authorization,
                    revision,
                    TIMEOUT,
                );
                // Invocation starts the owned remote discovery even before the
                // caller polls its response. A physical observation cannot
                // advance installed trust by itself.
                tokio::time::timeout(TIMEOUT, async {
                    loop {
                        if RaftCellsOperator::new(source)
                            .observe_node(TIMEOUT)
                            .await?
                            .fleet_trust_revision
                            .is_some_and(|r| r >= revision)
                        {
                            return Ok::<_, anyhow::Error>(());
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .context("unpolled group inspection did not start discovery")??;
                let observed = pending
                    .await
                    .context("one remote group inspection must catch up")?;
                remote_cut = Some(observed.published_cut().clone());
                ensure!(
                    observed.progress().history == cluster.history
                        && observed
                            .node()
                            .fleet_trust_revision
                            .is_some_and(|r| r >= revision)
                );
            } else {
                let check = FleetQuorumCheck::new(
                    authorization.clone(),
                    remote_cut.as_ref().context("remote publication")?,
                )?;
                let before = RaftCellsOperator::new(source).resource_usage().control;
                store.hold_next_fleet_read.store(true, Ordering::Release);
                let cancelled = RaftCellsOperator::new(source).observe_peer_fleet_membership(
                    cluster.fixtures[1].spec.node,
                    authorization,
                    revision,
                    Duration::from_secs(30),
                );
                tokio::time::timeout(TIMEOUT, async {
                    while store.active_fleet_reads.load(Ordering::Acquire) != 2 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .context("hold owned group-inspection discovery")?;
                let charged = RaftCellsOperator::new(source).resource_usage().control;
                ensure!(charged.items > before.items && charged.bytes > before.bytes);
                drop(cancelled);
                // The 30-second request cannot expire inside this five-second
                // oracle. Only cancellation can release this owned discovery.
                tokio::time::timeout(TIMEOUT, async {
                    loop {
                        let usage = RaftCellsOperator::new(source).resource_usage().control;
                        if store.active_fleet_reads.load(Ordering::Acquire) == 1
                            && usage.items == before.items
                            && usage.bytes == before.bytes
                        {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .context("cancelled group inspection retained discovery or quota")?;
                // The new batch path retains one admission across every frame.
                // Cancelling a pending route lookup must release that too.
                let operator = RaftCellsOperator::new(source);
                store.hold_next_fleet_read.store(true, Ordering::Release);
                let batch = tokio::spawn(operator.recheck_fleet_memberships(
                    cluster.fixtures[1].spec.node,
                    ProposalId::new([54; 16])?,
                    [55; 32],
                    vec![check],
                    revision,
                    Duration::from_secs(30),
                ));
                tokio::time::timeout(TIMEOUT, async {
                    while store.active_fleet_reads.load(Ordering::Acquire) != 2 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .context("hold batch discovery")?;
                ensure!(operator.resource_usage().control.bytes > before.bytes);
                batch.abort();
                ensure!(batch.await.is_err_and(|error| error.is_cancelled()));
                tokio::time::timeout(TIMEOUT, async {
                    loop {
                        let usage = operator.resource_usage().control;
                        if store.active_fleet_reads.load(Ordering::Acquire) == 1
                            && usage.items == before.items
                            && usage.bytes == before.bytes
                        {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .context("cancelled batch retained discovery or quota")?;
                ensure!(RaftCellsOperator::new(source)
                    .observe_node(TIMEOUT)
                    .await?
                    .fleet_trust_revision
                    .is_some_and(|r| r < revision));
            }
            ensure!(store.active_fleet_reads.load(Ordering::Acquire) == 1);
        }
        overlap(&catalog, source, cluster.history, &store).await?;
        ensure!(
            calls.load(Ordering::Acquire) == 0,
            "metadata inspection entered application code"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    store.fleet_read_hang.store(false, Ordering::Release);
    store.fleet_read_resume.notify_waiters();
    let mut joined = Ok(());
    for (node, host) in cluster.nodes.into_iter().zip(&cluster.hosts) {
        let stopped = async {
            ensure!(matches!(
                node.shutdown(ShutdownMode::Preserve).await?,
                NodeOutcome::Stopped(_)
            ));
            let report = RaftCellsOperator::new(host).close().await?;
            ensure!(
                report.groups_total == 1
                    && report.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if joined.is_ok() {
            joined = stopped;
        }
    }
    cluster.fixtures[0].domain.shutdown().await;
    if result.is_err() || joined.is_err() {
        for root in cluster.roots {
            eprintln!(
                "retained failed group-inspection disk: {}",
                root.keep().display()
            );
        }
    }
    result.with_context(|| format!("group inspection, extents={rooted}; joined={joined:?}"))?;
    joined
}
