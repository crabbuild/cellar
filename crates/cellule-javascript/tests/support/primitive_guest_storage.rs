// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Common native RF3 HTTP and leader-transfer checks for guest storage.

use super::{relay, shared_cluster};
use anyhow::{bail, ensure, Context as _, Result};
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::{
    consensus::{Durability, RaftImageStorage},
    Application,
};
use reqwest::{RequestBuilder, StatusCode};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[path = "../../../cellule/tests/support/cell_group_primitive_python_readback.rs"]
mod readback;

pub const INITIALIZER: &str =
    include_str!("../../../../examples/primitive-guest-storage/schema.sql");

pub(super) async fn expect(
    request: RequestBuilder,
    status: StatusCode,
    expected: Value,
) -> Result<()> {
    let response = request.send().await?;
    let url = response.url().clone();
    let actual_status = response.status();
    let body = response.text().await?;
    ensure!(actual_status == status, "{url}: {actual_status}: {body}");
    let actual: Value = serde_json::from_str(&body).with_context(|| format!("{url}: {body}"))?;
    ensure!(
        actual == expected,
        "{url}: expected {expected}, got {actual}"
    );
    Ok(())
}

/// Measure one invocation with its guest gate held open between a proven
/// checkpoint and the final mutation. The stateless gate and the concurrent
/// same-cell read run no checkpoints of their own.
pub(super) async fn exercise_writer_parking(
    cluster: &shared_cluster::Cluster,
    client: &reqwest::Client,
    leader: usize,
) -> Result<()> {
    use cellule::sdk::consensus::RaftCells;

    fn counts(cells: &RaftCells) -> Result<(u64, u64)> {
        let snapshot = RaftCellsOperator::new(cells).performance();
        let counter = |name| {
            snapshot
                .counters
                .iter()
                .find(|counter| counter.name == name)
                .map(|counter| counter.value)
                .with_context(|| format!("missing invocation counter {name}"))
        };
        Ok((
            counter("sql_invocation_writer_parks")?,
            counter("sql_invocation_writer_resumes")?,
        ))
    }

    let cells = &cluster.cells[leader];
    let owner = &cluster.urls[leader];
    let peer = &cluster.urls[(leader + 1) % cluster.urls.len()];
    let (base_parks, base_resumes) = counts(cells)?;
    let delta = || -> Result<(u64, u64)> {
        let (parks, resumes) = counts(cells)?;
        Ok((
            parks
                .checked_sub(base_parks)
                .context("park counter decreased")?,
            resumes
                .checked_sub(base_resumes)
                .context("resume counter decreased")?,
        ))
    };

    let held = expect(
        client.post(format!("{owner}/lifecycle/profile")),
        StatusCode::OK,
        json!("resumed"),
    );
    tokio::pin!(held);
    let while_parked = cellule::asyncrt::select_biased! {
        "reject an invocation reply before releasing the profile gate";
        result = &mut held => bail!("profile invocation returned before release: {result:?}"),
        sampled = async {
            loop {
                let ready = client.get(format!("{peer}/lifecycle/profile-ready"))
                    .send().await?.error_for_status()?.json::<bool>().await?;
                if ready {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            expect(
                client.get(format!("{peer}/lifecycle/profile")),
                StatusCode::OK,
                json!("parked"),
            ).await?;
            let (parks, resumes) = delta()?;
            ensure!(parks == resumes + 1, "held guest: {parks} parks, {resumes} resumes");
            Ok::<_, anyhow::Error>((parks, resumes))
        } => sampled?,
    };
    let release = expect(
        client.post(format!("{peer}/lifecycle/profile-release")),
        StatusCode::OK,
        json!(true),
    );
    tokio::try_join!(held, release)?;
    let (parks, resumes) = delta()?;
    ensure!(
        parks >= while_parked.0 && resumes >= while_parked.0 && parks == resumes,
        "completed guest: {parks} parks, {resumes} resumes after held sample {while_parked:?}"
    );
    expect(
        client.get(format!("{peer}/lifecycle/profile")),
        StatusCode::OK,
        json!("resumed"),
    )
    .await?;
    eprintln!("guest writer transitions: held={while_parked:?}, completed=({parks}, {resumes})");
    Ok(())
}

async fn exercise_cluster(cluster: &shared_cluster::Cluster, python_storage: bool) -> Result<()> {
    let initial = cluster.leader().await?;
    let follower = (initial + 1) % cluster.urls.len();
    let observer = (initial + 2) % cluster.urls.len();
    let url = |voter: usize, route| format!("{}/{route}", cluster.urls[voter]);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(shared_cluster::TIMEOUT)
        .build()?;
    let read = |voter, route| client.get(url(voter, route));
    let write = |address: String, id, delta| {
        client
            .post(address)
            .json(&json!({"id": id, "delta": delta}))
    };
    let primary = "cells/one";
    let peer = "peer-cells/one";

    let first = json!({"count": 2, "writes": 1});
    let other = json!({"count": 5, "writes": 1});
    if python_storage {
        expect(
            read(observer, "cells/one/storage"),
            StatusCode::OK,
            readback::expected(None, None),
        )
        .await?;
    }
    expect(
        write(url(follower, peer), "original", 5),
        StatusCode::OK,
        other.clone(),
    )
    .await?;

    // Drop just the first bytes of a successful upstream reply and confirm
    // the committed guest state through a different voter before replay.
    let upstream = cluster.urls[follower]
        .strip_prefix("http://")
        .context("expected the fixture's loopback HTTP listener")?
        .parse()?;
    let relay = relay::Relay::start(upstream).await?;
    relay.arm();
    let lost = write(
        format!("http://{}/{primary}", relay.address()),
        "original",
        2,
    )
    .send()
    .await;
    ensure!(lost.is_err(), "the caller received the lost guest reply");
    relay.settled(1)?;
    expect(read(observer, primary), StatusCode::OK, first.clone()).await?;
    if python_storage {
        expect(
            read(observer, "cells/one/storage"),
            StatusCode::OK,
            readback::expected(Some(2), Some(2)),
        )
        .await?;
    }

    let successor = cluster.move_leader().await?;
    ensure!(
        successor != initial,
        "the original leader still owns the group"
    );
    let final_state = json!({"count": 6, "writes": 2});
    expect(
        write(url(initial, primary), "next", 4),
        StatusCode::OK,
        final_state.clone(),
    )
    .await?;
    if python_storage {
        expect(
            read(observer, "cells/one/storage"),
            StatusCode::OK,
            readback::expected(Some(6), None),
        )
        .await?;
    }
    expect(
        write(url(initial, primary), "original", 2),
        StatusCode::OK,
        first,
    )
    .await?;
    expect(
        write(url(initial, primary), "original", 3),
        StatusCode::CONFLICT,
        json!({"error": "operation identity conflict"}),
    )
    .await?;
    expect(read(successor, primary), StatusCode::OK, final_state).await?;
    expect(read(initial, peer), StatusCode::OK, other).await?;
    if python_storage {
        expect(
            read(successor, "cells/one/storage"),
            StatusCode::OK,
            readback::expected(Some(6), None),
        )
        .await?;
        expect(
            read(initial, "peer-cells/one/storage"),
            StatusCode::OK,
            readback::expected(Some(5), Some(5)),
        )
        .await?;
    }
    for slot in 0..2 {
        let history = shared_cluster::history_at(slot)?;
        let proof = RaftCellsOperator::new(&cluster.cells[observer])
            .group(history)?
            .quorum_membership(shared_cluster::TIMEOUT)
            .await?;
        ensure!(
            proof.replica().scope == history
                && proof.root().route().history == history
                && proof.root().root().cells() == 1
                && proof.configuration().get_voters() == [1, 2, 3],
            "guest storage did not exercise one cell on each RF3 history"
        );
    }
    Ok(())
}

pub fn run(application: Arc<dyn Application>, python_storage: bool) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async move {
            let cluster = start(application, None).await?;
            let checked = exercise_cluster(&cluster, python_storage).await;
            let closed = cluster.close().await;
            checked.and(closed)
        })
}

pub(super) async fn start(
    application: Arc<dyn Application>,
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> Result<shared_cluster::Cluster> {
    start_with_vars(application, store, vec![]).await
}

pub(super) async fn start_with_vars(
    application: Arc<dyn Application>,
    store: Option<Arc<dyn object_store::ObjectStore>>,
    vars: Vec<(String, String)>,
) -> Result<shared_cluster::Cluster> {
    let deployment = shared_cluster::Deployment {
        class: "StorageProbe",
        binding: "PROBES",
        vars,
        image: RaftImageStorage::Materialized,
        minimum: Durability::Quorum,
        ingress: shared_cluster::Ingress::Native,
        store,
    };
    shared_cluster::start_with_bindings(application, deployment, &["StoragePeer"], |graph| {
        graph.options.do_classes.push("StoragePeer".into());
        graph
            .options
            .bindings
            .push(("PEERS".into(), "StoragePeer".into()));
    })
    .await
}
