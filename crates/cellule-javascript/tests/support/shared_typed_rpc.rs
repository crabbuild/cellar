// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Run the generated Counter caller and provider through shared public ingress.
use super::shared_cluster::{self, Cluster, Deployment, Ingress, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::{consensus::*, Application};
use serde_json::{json, Value};
use std::sync::Arc;

pub const SERVICE: &str = "example.counter.v1.Counter";
pub const DESCRIPTOR: &[u8] = include_bytes!("../../../../tools/rpc/fixtures/counter.binpb");
const WIDE: &str = "9007199254740993";

async fn request(
    client: &reqwest::Client,
    cluster: &Cluster,
    voter: usize,
    path: &str,
    query: &[(&str, &str)],
    expected: Value,
) -> Result<()> {
    let response = client
        .get(format!("{}/rpc/{path}", cluster.urls[voter]))
        .query(query)
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(
        status.is_success(),
        "{path} via voter {voter}: {status}: {body}"
    );
    let actual: Value = serde_json::from_str(&body)?;
    ensure!(
        actual == expected,
        "{path} via voter {voter}: expected {expected}, got {actual}"
    );
    Ok(())
}

pub async fn run(
    application: Arc<dyn Application>,
    class: &'static str,
    binding: &'static str,
    target: &str,
    image: RaftImageStorage,
    minimum: Durability,
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> Result<()> {
    let cluster = shared_cluster::start(
        application,
        Deployment {
            class,
            binding,
            vars: vec![],
            image,
            minimum,
            ingress: Ingress::Native,
            store,
        },
    )
    .await?;
    let outcome = async {
        let leader = cluster.leader().await?;
        let caller = (leader + 1) % cluster.urls.len();
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(TIMEOUT)
            .build()?;
        let read = [("target", target)];
        let original = [("target", target), ("delta", WIDE), ("id", "original")];
        request(
            &client,
            &cluster,
            caller,
            "read",
            &read,
            json!({"value": "0"}),
        )
        .await?;
        request(
            &client,
            &cluster,
            caller,
            "increment",
            &original,
            json!({"value": WIDE}),
        )
        .await?;
        let successor = cluster.move_leader().await?;
        ensure!(
            successor != leader,
            "the provider group did not change leaders"
        );
        request(
            &client,
            &cluster,
            leader,
            "increment",
            &original,
            json!({"value": WIDE}),
        )
        .await?;
        let conflict = [("target", target), ("delta", "1"), ("id", "original")];
        request(
            &client,
            &cluster,
            leader,
            "increment",
            &conflict,
            json!({"error": "operation_conflict"}),
        )
        .await?;
        let observer = (successor + 1) % cluster.urls.len();
        request(
            &client,
            &cluster,
            observer,
            "read",
            &read,
            json!({"value": WIDE}),
        )
        .await?;
        let next = [("target", target), ("delta", "7"), ("id", "next")];
        request(
            &client,
            &cluster,
            leader,
            "increment",
            &next,
            json!({"value": "9007199254741000"}),
        )
        .await?;
        request(
            &client,
            &cluster,
            observer,
            "read",
            &read,
            json!({"value": "9007199254741000"}),
        )
        .await?;
        Ok(())
    }
    .await;
    let closed = cluster.close().await;
    outcome.and(closed)
}

#[allow(dead_code)] // The CPython fixture uses the materialized Quorum profile.
pub async fn run_dependent(
    application: Arc<dyn Application>,
    class: &'static str,
    binding: &'static str,
    target: &str,
    ingress: Ingress,
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> Result<()> {
    run_dependent_on(
        application,
        Deployment {
            class,
            binding,
            vars: vec![],
            image: RaftImageStorage::Materialized,
            minimum: Durability::Quorum,
            ingress,
            store,
        },
        target,
    )
    .await
}

pub async fn run_dependent_on(
    application: Arc<dyn Application>,
    deployment: Deployment,
    target: &str,
) -> Result<()> {
    let cluster = shared_cluster::start_with_bindings(
        application,
        deployment,
        &["RpcCaller"],
        |deployment| {
            deployment.options.do_classes.push("RpcCaller".into());
            deployment
                .options
                .bindings
                .push(("CALLERS".into(), "RpcCaller".into()));
        },
    )
    .await?;
    let outcome = async {
        let leader = cluster.leader().await?;
        let entry = (leader + 1) % cluster.urls.len();
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(TIMEOUT)
            .build()?;
        let read = [("target", target)];
        let original = [("delta", WIDE), ("id", "dependent-original")];
        let next = [("delta", "7"), ("id", "dependent-next")];
        let conflict = [("delta", "1"), ("id", "dependent-original")];
        let count = json!({"value": "9007199254741000"});
        request(
            &client,
            &cluster,
            entry,
            "read",
            &read,
            json!({"value": "0"}),
        )
        .await?;
        request(
            &client,
            &cluster,
            entry,
            "dependent/increment",
            &original,
            json!({"value": WIDE}),
        )
        .await
        .context("original dependent RPC write")?;

        let target = shared_cluster::history_at(0)?;
        let caller = shared_cluster::history_at(1)?;
        let before = RaftCellsOperator::new(&cluster.cells[leader])
            .group(target)?
            .status()
            .await?;
        let successor = cluster.move_leader().await?;
        let after = RaftCellsOperator::new(&cluster.cells[successor])
            .group(target)?
            .status()
            .await?;
        ensure!(
            successor != leader
                && after.ready
                && after.term > before.term
                && after.leader == Some(cluster.members[successor]),
            "the dependent RPC target did not move to a higher term"
        );

        // Advance the target first so the original receipt differs from the
        // current value. Every dependent request enters a normal guest cell.
        request(
            &client,
            &cluster,
            leader,
            "dependent/increment",
            &next,
            count.clone(),
        )
        .await
        .context("dependent RPC write on the successor")?;
        request(
            &client,
            &cluster,
            leader,
            "dependent/increment",
            &original,
            json!({"value": WIDE}),
        )
        .await
        .context("original dependent RPC receipt replay")?;
        request(
            &client,
            &cluster,
            leader,
            "dependent/increment",
            &conflict,
            json!({"error": "operation_conflict"}),
        )
        .await?;
        request(
            &client,
            &cluster,
            leader,
            "dependent/read",
            &[],
            count.clone(),
        )
        .await?;
        let observer = (successor + 1) % cluster.urls.len();
        request(&client, &cluster, observer, "read", &read, count).await?;
        for history in [caller, target] {
            let proof = RaftCellsOperator::new(&cluster.cells[observer])
                .group(history)?
                .quorum_membership(TIMEOUT)
                .await?;
            ensure!(
                proof.replica().scope == history
                    && proof.root().route().history == history
                    && proof.root().root().cells() == 1
                    && proof.configuration().get_voters() == [1, 2, 3],
                "the dependent RPC lacks its exact caller or target RF3 history"
            );
        }
        Ok(())
    }
    .await;
    let closed = cluster.close().await;
    outcome.and(closed)
}
