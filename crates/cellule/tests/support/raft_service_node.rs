// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The discovery identity is separate from this ordinary Fleet node's lease.
//! The node drain must nevertheless include work admitted over named RPC.
use super::{order, wait, Fixture, InventoryRegistration, InventoryService, Platform, TIMEOUT};
use anyhow::{ensure, Result};
use cellule::{asyncrt, bucket::Bucket, sdk::*};
use std::{
    path::Path,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

#[path = "../../../../tools/qualification/durable_bucket.rs"]
mod durable_bucket;
#[allow(dead_code)]
#[path = "html.rs"]
mod fixture;
// The shared native_node fixture uses a host timer before a node exists.
#[allow(dead_code, clippy::disallowed_methods)]
#[path = "node_fixture.rs"]
mod node_fixture;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fleet_node_drains_admitted_rpc_and_retires_registration() -> Result<()> {
    let f = Fixture::new().await?;
    let hosts = Platform::new()?;
    let orders = Box::pin(hosts.caller(&f)).await?;
    let core = node_fixture::Executor::new("service-node")?;
    let root = hosts.root.path();
    let bucket = durable_bucket::open(root, &["inventory"])?;
    let (config, services) =
        node_fixture::inputs("inventory", &root.join("node"), &core, Some(bucket), 0).await?;
    let apps = CompiledApplications::default().register("embedded-node", "test", || {
        Ok(Arc::new(Registry::new(|_, _| {
            Box::pin(async { Ok(Output::Done) })
        })))
    })?;
    let node = Box::pin(Node::start(
        config,
        services,
        fixture::graph("embedded-node", "", vec![]),
        apps,
    ))
    .await?;
    node_fixture::ready(&node).await?;
    let target = hosts.handler("inventory");
    let service = Box::pin(
        hosts
            .builder(&f, 2, "inventory")
            .await?
            .start_on(&node, InventoryRegistration::service(target.clone())?),
    )
    .await?;
    let client = orders.service::<InventoryService>("inventory")?;
    let reserve = client.reserve_with_timeout(order("hold"), TIMEOUT);
    let drain = async {
        wait(&f, || Ok(target.calls.load(Ordering::SeqCst) == 1)).await?;
        let mut stopped = Box::pin(node.shutdown(ShutdownMode::Handoff));
        let outcome = f
            .domain
            .run(async {
                ensure!(
                    asyncrt::timeout(Duration::from_millis(150), &mut stopped)
                        .await
                        .is_err(),
                    "node finished while a service assignment was active"
                );
                target.release.notify_one();
                asyncrt::timeout(Duration::from_secs(12), stopped)
                    .await
                    .map_err(|_| anyhow::anyhow!("node drain timed out"))?
            })
            .await??;
        let NodeOutcome::Stopped(report) = outcome else {
            anyhow::bail!("unexpected node outcome")
        };
        ensure!(report.ingress_drained && !report.deadline_elapsed && !report.drain_timed_out);
        Ok::<_, anyhow::Error>(())
    };
    let (response, result) = tokio::join!(reserve, drain);
    result?;
    ensure!(response?.instance == "inventory");
    f.domain
        .run(asyncrt::timeout(TIMEOUT, service.closed()))
        .await?
        .map_err(|_| anyhow::anyhow!("node closure left listener running"))?;
    service.shutdown().await?;
    ensure!(
        client
            .reserve(order("retired"))
            .await
            .unwrap_err()
            .outcome()
            == rpc::EffectOutcome::NotCommitted
    );
    ensure!(target.calls.load(Ordering::SeqCst) == 1);
    orders.shutdown().await?;
    ensure!(f.catalog.read(TIMEOUT).await?.discovery_service_count() == 0);
    f.close().await;
    Ok(())
}
