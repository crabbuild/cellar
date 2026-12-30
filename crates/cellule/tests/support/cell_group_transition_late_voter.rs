// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A transition asks its voters to attach the child archive only while it is
//! Active, and a Quorum group never asks. A voter that was slow then must still
//! get its archive owner.
use super::*;

/// A parent voter coordinates, so that stopping it leaves every child voter.
const COORDINATOR: usize = 0;
const CHILDREN: std::ops::Range<usize> = 3..6;
const LATE: usize = 4;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_child_voter_attaches_its_archive() -> Result<()> {
    let mut cluster = Box::pin(ManagedCluster::start_with_catalog_clients(
        true,
        &[7, 8, 9],
        ArchiveSetup::Initialized,
        Arc::new(catalog_fault::Store::default()),
        true,
    ))
    .await?;
    let mut split = Split::default();
    let result = Box::pin(exercise(&cluster, &mut split)).await;
    let joined = split.close(&mut cluster).await;
    result.with_context(|| format!("late child archive; joined={joined:?}"))?;
    joined
}

#[derive(Default)]
struct Split {
    workers: [Option<RaftFleetTransitionService>; 6],
    roots: Vec<tempfile::TempDir>,
    operation: Option<(RaftFleetControl, String, String)>,
}

impl Split {
    async fn admit(&mut self, cluster: &ManagedCluster) -> Result<()> {
        let coordinator = Box::pin(control(cluster, true, &mut self.roots)).await?;
        let (request, admitted) = admit_split(cluster, &coordinator, [CHILDREN.start; 2]).await?;
        let consent = RaftFleetTransitionExecutionRequest {
            catalog_id: coordinator.catalog_id().into(),
            namespace_id: request.namespace_id.clone(),
            operation_id: request.operation_id.clone(),
            request_id: hex::encode([236; 16]),
            expected_revision: cluster.fixtures[0].catalog.read(TIMEOUT).await?.revision(),
            plan_digest: admitted.plan_digest,
        };
        coordinator
            .authorize_transition_execution("automatic-test", &consent, TIMEOUT)
            .await?;
        self.operation = Some((coordinator, request.namespace_id, request.operation_id));
        Ok(())
    }

    async fn start(&mut self, cluster: &ManagedCluster, node: usize) -> Result<()> {
        let endpoint = Box::pin(control(cluster, true, &mut self.roots)).await?;
        self.workers[node] = Some(
            endpoint
                .start_transition_service(
                    &cluster.hosts[node],
                    options(node == COORDINATOR, true, false),
                    TIMEOUT,
                )
                .await?,
        );
        Ok(())
    }

    async fn stop(&mut self, node: usize) -> Result<()> {
        let worker = self.workers[node].take();
        worker
            .context("running transition service")?
            .shutdown()
            .await;
        Ok(())
    }

    async fn wait(&self, phase: TransitionPhase) -> Result<()> {
        let (control, namespace, operation) = self.operation.as_ref().context("admitted split")?;
        wait_phase(control, namespace, operation, &self.workers, phase).await
    }

    async fn close(self, cluster: &mut ManagedCluster) -> Result<()> {
        for worker in self.workers.into_iter().flatten() {
            worker.shutdown().await;
        }
        let joined = movement::close(std::mem::take(&mut cluster.nodes), &cluster.hosts).await;
        cluster.fixtures[0].domain.shutdown().await;
        joined.map(drop)
    }
}

fn children(cluster: &ManagedCluster) -> Result<[GroupHistory; 2]> {
    let child = |id| -> Result<_> {
        Ok(GroupHistory {
            group: GroupId::new([id; 16])?,
            incarnation: IncarnationId::new([id; 16])?,
            ..cluster.history
        })
    };
    Ok([child(232)?, child(233)?])
}

async fn exercise(cluster: &ManagedCluster, split: &mut Split) -> Result<()> {
    seed_cells(&cluster.hosts, cluster.history).await?;
    for node in 0..6 {
        split.start(cluster, node).await?;
    }
    split.admit(cluster).await?;
    // Only voters activate children, and only a coordinator initializes their
    // archives. Alternate the two so that activation ends before that setup.
    split.wait(TransitionPhase::Installed).await?;
    for node in CHILDREN {
        split.stop(node).await?;
    }
    split.wait(TransitionPhase::Published).await?;
    split.stop(COORDINATOR).await?;
    for node in CHILDREN {
        split.start(cluster, node).await?;
    }
    split.wait(TransitionPhase::Active).await?;
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let status = split.workers[LATE].as_ref().context("late voter")?.status();
            if status.last_action == Some("attach-child-archive") {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("late voter looked for an archive")??;
    split.stop(LATE).await?;
    let late = children(cluster)?
        .map(|child| RaftCellsOperator::new(&cluster.hosts[LATE]).group(child))
        .into_iter()
        .collect::<std::result::Result<Vec<_>, _>>()?;
    for child in &late {
        ensure!(child.archive_status()?.is_none());
    }
    split.start(cluster, COORDINATOR).await?;
    split.wait(TransitionPhase::Retired).await?;
    // The controller looks again after a pause that has doubled a few times.
    tokio::time::timeout(Duration::from_secs(60), async {
        for child in &late {
            while child
                .archive_status()?
                .is_none_or(|archive| archive.published.is_none())
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("the late voter never attached its children's archives")?
}
