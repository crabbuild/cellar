// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
#[path = "cell_queue_contract.rs"]
mod contract;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cell_queue_quorum_recovers_unsettled_claim() -> Result<()> {
    let observed = Arc::new(contract::Observed::default());
    let app = Arc::new(contract::application(true, observed.clone())?);
    let mut options = configuration::options("quorum-cell-queue");
    options.do_classes.push("Counter".into());
    app.validate_deployment(&configuration::deployment(options.clone()))?;
    let class = app.resolve_raft_class("Counter")?;
    let mut fixture = Fixture::with_definition_policies(
        false,
        vec![(class, Durability::Quorum)],
        app,
        Arc::new(catalog_fault::Store::default()),
    )
    .await?;
    fixture.configuration = Some(options);
    fixture.effects = Some(RaftEffectOptions {
        callback_timeout_ms: 5000,
        ..Default::default()
    });
    let domain = fixture.domain.clone();
    let started = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await;
    let mut cluster = match started {
        Ok(cluster) => cluster,
        Err(error) => {
            domain.shutdown().await;
            return Err(error);
        }
    };
    let result = domain
        .run(async {
            named_service::grant(&cluster).await?;
            managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let client = reqwest::Client::builder()
                .no_proxy()
                .timeout(TIMEOUT)
                .build()?;
            let url = |cluster: &ManagedCluster, path: &str| {
                format!("http://{}/{path}", cluster.nodes[0].info().public_address)
            };
            let response = client.post(url(&cluster, "start")).send().await?;
            ensure!(
                response.status().is_success(),
                "queue enqueue failed: {}",
                response.text().await?
            );
            ensure!(response.text().await? == "true");
            cellule::asyncrt::timeout(TIMEOUT, observed.claimed.notified())
                .await
                .context("first queue delivery")?;
            ensure!(!observed.has_retried(), "retry preceded RF3 restart");
            bindings::restart(&mut cluster).await?;
            named_service::grant(&cluster).await?;
            cellule::asyncrt::timeout(Duration::from_secs(25), observed.done.notified())
                .await
                .context("recovered queue delivery")?;
            let response = client.get(url(&cluster, "read")).send().await?;
            ensure!(response.status().is_success() && response.text().await? == "true");
            Ok::<_, anyhow::Error>(())
        })
        .await;
    let closed =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    domain.shutdown().await;
    result??;
    closed
}
