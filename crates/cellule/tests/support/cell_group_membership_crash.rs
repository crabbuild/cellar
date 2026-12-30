// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Retained voter disks resume joint consensus through production TCP controllers.
use super::retained_cluster::{disk_name, owned_disk, RetainedCluster, RetainedNode};
use super::*;
use raft::{
    prelude::{ConfChangeTransition, ConfChangeType, ConfChangeV2, ConfState},
    Storage,
};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Oracle {
    rooted: bool,
    image_storage: RaftImageStorage,
    joint: bool,
    source_directory: String,
    expected: GroupManifest,
    objects: Vec<(String, Vec<u8>)>,
}

fn configuration(conf: &ConfState, joint: bool) {
    assert_eq!(conf.voters, vec![1, 2]);
    if joint {
        assert_eq!(conf.voters_outgoing, vec![1, 2, 3]);
        assert_eq!(conf.learners_next, vec![3]);
        assert!(conf.learners.is_empty());
    } else {
        assert!(conf.voters_outgoing.is_empty());
        assert!(conf.learners_next.is_empty());
        assert_eq!(conf.learners, vec![3]);
    }
    assert!(!conf.auto_leave);
}

pub(crate) async fn membership_crash(rooted: bool) -> Result<()> {
    for cut in ["joint", "left"] {
        let directory = crash_fixture::retained_directory()?;
        crash_fixture::kill_at(directory.path(), "membership_process_fixture", rooted, cut).await?;
        Box::pin(recover(directory.path(), rooted, cut == "joint"))
            .await
            .with_context(|| format!("membership restart rooted={rooted} cut={cut}"))?;
    }
    Ok(())
}

pub(crate) async fn membership_process_fixture() -> Result<()> {
    let (root, rooted, cut) = crash_fixture::parameters()?;
    anyhow::ensure!(
        cut == "joint" || cut == "left",
        "invalid membership crash cut"
    );
    let class = RaftClass::new("Counter", 1, [81; 32])?;
    let (mut fixture, route, _, _) = Box::pin(registered::setup_in(
        rooted,
        &class,
        tempfile::tempdir_in(&root)?,
        Arc::new(DirectFileSystem),
    ))
    .await?;
    let _controllers = controller::start_with_limits(&mut fixture, controller::limits()).await?;
    membership::configure(
        &fixture,
        &route,
        membership::change(
            3,
            ConfChangeType::AddLearnerNode,
            ConfChangeTransition::Explicit,
        ),
        &[],
    )
    .await?;
    if cut == "left" {
        membership::configure(&fixture, &route, ConfChangeV2::default(), &[]).await?;
    }
    let expected = fixture.cluster.voters[0]
        .log
        .cell_group(&route.history)?
        .group_manifest()?
        .context("source root")?;
    for voter in &fixture.cluster.voters {
        let group = voter.log.cell_group(&route.history)?;
        configuration(&group.initial_state()?.conf_state, cut == "joint");
        assert_eq!(group.group_manifest()?.as_ref(), Some(&expected));
    }
    let source_directory = disk_name(&fixture)?;
    let objects = crash_fixture::capture_catalog(fixture.cluster.store.as_ref()).await?;
    crash_fixture::save(
        &root.join("oracle.json"),
        &serde_json::to_vec(&Oracle {
            rooted,
            image_storage: fixture.cluster.directory.namespace_config().image_storage,
            joint: cut == "joint",
            source_directory,
            expected,
            objects,
        })?,
    )?;
    crash_fixture::stop_at(&root).await
}

async fn applied(nodes: &[RetainedNode], history: GroupHistory, index: LogIndex) -> Result<()> {
    controller::wait_for(async || {
        for node in nodes {
            if node.runtime.status(history).await?.applied.index < index {
                return Ok(false);
            }
        }
        Ok(true)
    })
    .await
}

async fn enroll(
    nodes: &[RetainedNode],
    leader: usize,
    route: &GroupRoute,
    rooted: bool,
    name: &str,
) -> Result<LogIndex> {
    let cell = history(route, name)?;
    let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES(91);")?;
    let accepted = nodes[leader]
        .runtime
        .propose(
            route.history,
            apply::enrollment_bytes(route, &cell, &bytes, rooted)?,
        )
        .await?;
    applied(nodes, route.history, accepted.position.index).await?;
    Ok(accepted.position.index)
}

async fn recover(root: &Path, rooted: bool, joint: bool) -> Result<()> {
    let oracle: Oracle = serde_json::from_slice(&std::fs::read(root.join("oracle.json"))?)?;
    assert_eq!(oracle.rooted, rooted);
    assert_eq!(oracle.joint, joint);
    let route = oracle.expected.route().clone();
    let cluster = RetainedCluster::reopen(
        owned_disk(root, &oracle.source_directory)?,
        rooted,
        route.clone(),
        oracle.objects,
        oracle.image_storage,
    )
    .await
    .context("retained joint voters reopen without fresh quorum authority")?;
    for node in &cluster.nodes {
        let reopened = &node.reopened;
        assert_eq!(reopened.selected, oracle.expected);
        configuration(&reopened.conf, joint);
        assert_eq!(
            reopened.membership_revision,
            oracle.expected.membership_revision()
        );
        assert_eq!(reopened.marker, oracle.expected);
        assert_eq!(reopened.pinned_images, 2);
    }
    let leader = cluster.elect().await?;
    let nodes = &cluster.nodes;
    assert!(
        leader < 2,
        "demoted/outgoing-only member cannot lead the incoming configuration"
    );
    enroll(nodes, leader, &route, rooted, "after-joint-restart").await?;
    for node in nodes {
        configuration(
            &node
                .log
                .cell_group(&route.history)?
                .initial_state()?
                .conf_state,
            joint,
        );
    }
    if joint {
        let group = nodes[leader].log.cell_group(&route.history)?;
        let request = CellGroupMembershipChange::new(
            &route,
            &group.membership()?,
            ConfChangeV2::default(),
            &[],
        )?;
        let left = nodes[leader]
            .runtime
            .configure(route.history, request)
            .await?;
        applied(nodes, route.history, left.position.index).await?;
    }
    for node in nodes {
        configuration(
            &node
                .log
                .cell_group(&route.history)?
                .initial_state()?
                .conf_state,
            false,
        );
    }
    let final_index = enroll(nodes, leader, &route, rooted, "after-joint-completion").await?;
    for node in nodes {
        let manifest = node
            .log
            .cell_group(&route.history)?
            .group_manifest()?
            .context("final root")?;
        assert_eq!(manifest.root().cells(), 4);
        assert!(manifest.position().index >= final_index);
    }
    for name in [
        "registered-a",
        "registered-b",
        "after-joint-restart",
        "after-joint-completion",
    ] {
        let cell = history(&route, name)?;
        let deadline = cluster
            .domain
            .run(async { cellule::asyncrt::mono_ms() + 5000 })
            .await?;
        let selected = nodes[leader]
            .runtime
            .read_authority(
                route.history,
                cell.clone(),
                CellReadConsistency::Linearizable,
                deadline,
            )
            .await?;
        assert_eq!(selected.cell().version.history, cell);
        assert_eq!(selected.cell().version.sequence.get(), 1);
    }
    assert!(!nodes[2].runtime.status(route.history).await?.ready);
    eprintln!("membership crash rooted={rooted} joint_at_kill={joint} killed=true recovered_replicas=3 final_cells=4 final_index={}", final_index.get());
    cluster.close().await
}
