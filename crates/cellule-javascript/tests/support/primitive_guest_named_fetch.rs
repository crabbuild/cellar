// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise both public named fetch forms against a separate guest cell group.

use super::{relay, shared_cluster, storage_fixture};
use anyhow::{bail, ensure, Context as _, Result};
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::{
    consensus::{GroupHistory, MemberId, Term},
    Application,
};
use reqwest::StatusCode;
use serde_json::json;
use std::{sync::Arc, time::Duration};

async fn leader(cluster: &shared_cluster::Cluster, history: GroupHistory) -> Result<(usize, Term)> {
    tokio::time::timeout(shared_cluster::TIMEOUT, async {
        loop {
            for (slot, cells) in cluster.cells.iter().enumerate() {
                let status = RaftCellsOperator::new(cells)
                    .group(history)?
                    .status()
                    .await?;
                if status.ready && status.leader == Some(cluster.members[slot]) {
                    return Ok((slot, status.term));
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("guest named fetch group did not elect a ready leader")?
}

async fn transfer(
    cluster: &shared_cluster::Cluster,
    history: GroupHistory,
    target: usize,
) -> Result<()> {
    let (original, term) = leader(cluster, history).await?;
    ensure!(original != target, "the transfer needs a different voter");
    let member = MemberId::new(cluster.members[target])?;
    tokio::time::timeout(shared_cluster::TIMEOUT, async {
        loop {
            let (slot, current) = leader(cluster, history).await?;
            if slot == target && current > term {
                return Ok(());
            }
            // A successful admission does not prove the target has won election.
            let _ = RaftCellsOperator::new(&cluster.cells[slot])
                .group(history)?
                .transfer_leader(member)
                .await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("guest named fetch target did not move to a higher term")?
}

async fn exercise(cluster: &shared_cluster::Cluster) -> Result<()> {
    use storage_fixture::expect;

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(shared_cluster::TIMEOUT)
        .build()?;
    let read = |voter: usize, path| client.get(format!("{}/{path}", cluster.urls[voter]));
    let write = |address: &str, kind, id, delta| {
        client
            .post(format!("{address}/named-retry/{kind}"))
            .json(&json!({"id":id,"delta":delta}))
    };
    let empty = json!({"count":0,"writes":0});
    expect(read(0, "cells/one"), StatusCode::OK, empty.clone()).await?;
    expect(read(0, "peer-cells/one"), StatusCode::OK, empty.clone()).await?;

    let source_history = shared_cluster::history_at(0)?;
    let target_history = shared_cluster::history_at(1)?;
    let source = leader(cluster, source_history).await?.0;
    let mut target = leader(cluster, target_history).await?.0;
    if source == target {
        target = (source + 1) % cluster.urls.len();
        transfer(cluster, target_history, target).await?;
    }
    let observer = 3 - source - target;
    let ingress = cluster.urls[source].as_str();
    let first = json!({"count":2,"writes":1});
    let second = json!({"count":5,"writes":2});
    expect(
        write(ingress, "buffered", "original", 2),
        StatusCode::OK,
        first.clone(),
    )
    .await?;

    let upstream = ingress
        .strip_prefix("http://")
        .context("missing loopback listener")?
        .parse()?;
    let relay = relay::Relay::start(upstream).await?;
    relay.arm();
    let lost = write(
        &format!("http://{}", relay.address()),
        "stream",
        "stream",
        3,
    )
    .send()
    .await;
    let failure = match lost {
        Ok(response) => bail!(
            "the relay passed the streamed named reply: {}: {}",
            response.status(),
            response.text().await?
        ),
        Err(failure) => failure,
    };
    ensure!(
        !failure.is_timeout(),
        "the streamed named request timed out: {failure}"
    );
    relay.settled(1)?;
    expect(
        read(observer, "peer-cells/one"),
        StatusCode::OK,
        second.clone(),
    )
    .await?;

    transfer(cluster, target_history, observer).await?;
    let final_state = json!({"count":9,"writes":3});
    expect(
        write(ingress, "buffered", "next", 4),
        StatusCode::OK,
        final_state.clone(),
    )
    .await?;
    expect(
        write(ingress, "buffered", "original", 2),
        StatusCode::OK,
        first,
    )
    .await?;
    expect(
        write(ingress, "stream", "stream", 3),
        StatusCode::OK,
        second,
    )
    .await?;
    for (kind, id, delta) in [("buffered", "original", 3), ("stream", "stream", 4)] {
        expect(
            write(ingress, kind, id, delta),
            StatusCode::CONFLICT,
            json!({"error":"operation identity conflict"}),
        )
        .await?;
    }
    expect(read(target, "cells/one"), StatusCode::OK, empty).await?;
    expect(read(target, "peer-cells/one"), StatusCode::OK, final_state).await?;
    for history in [source_history, target_history] {
        let proof = RaftCellsOperator::new(&cluster.cells[target])
            .group(history)?
            .quorum_membership(shared_cluster::TIMEOUT)
            .await?;
        ensure!(
            proof.replica().scope == history
                && proof.root().route().history == history
                && proof.root().root().cells() == 1
                && proof.configuration().get_voters() == [1, 2, 3],
            "the named fetch lacks its exact source or target RF3 history"
        );
    }
    Ok(())
}

pub fn run(application: Arc<dyn Application>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async move {
            let cluster = storage_fixture::start(application, None).await?;
            let checked = exercise(&cluster).await;
            let closed = cluster.close().await;
            checked.and(closed)
        })
}
