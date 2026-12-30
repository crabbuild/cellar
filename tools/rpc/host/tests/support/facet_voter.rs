// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One RF3 member in a dedicated interpreter process. Only the parent's
//! private pipes carry lifecycle control. Work goes through normal ingress.
use super::shared_cluster::{self, Cluster, Deployment, Voter};
use anyhow::{ensure, Result};
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::Application;
use serde::Deserialize;
use serde_json::json;
use std::{
    io::{self, Write},
    path::PathBuf,
    sync::Arc,
};

#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Backend {
    V8,
    Node,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub(super) enum Profile {
    S3,
    Quorum,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub(super) enum Parent {
    Rust,
    Python,
    Javascript,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub backend: Backend,
    pub profile: Option<Profile>,
    pub parent: Parent,
    slot: usize,
    ports: [[u16; 3]; 3],
    root: PathBuf,
    resume: bool,
    operation_ms: u64,
    background_ms: Option<u64>,
}

pub(super) async fn serve(
    app: Arc<dyn Application>,
    deployment: Deployment,
    config: &Config,
) -> Result<()> {
    if std::env::var_os("CELLULE_FACET_TRACE").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(
                "cellule::raft::archive_store=trace,cellule::raft::group_archive=debug",
            )
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
            .try_init()
            .map_err(|e| anyhow::anyhow!("{e}"))?;
    }
    let voter = Voter {
        slot: config.slot,
        ports: config.ports,
        root: config.root.clone(),
        resume: config.resume,
        operation_ms: config.operation_ms,
        background_ms: config.background_ms,
    };
    let cluster = shared_cluster::start_voter(app, deployment, voter).await?;
    let outcome = control(&cluster).await;
    let closed = cluster.close().await;
    outcome.and(closed)
}

// block_on drives this task on the supervisor thread. The multi-thread
// executor runs every node service independently while the pipe is idle.
async fn control(cluster: &Cluster) -> Result<()> {
    let operator = RaftCellsOperator::new(&cluster.cells[0]);
    let group = operator.group(shared_cluster::history_at(0)?)?;
    let reply = |value: serde_json::Value| -> io::Result<()> {
        let mut output = io::stdout().lock();
        writeln!(output, "{value}")?;
        output.flush()
    };
    reply(json!({"url": cluster.urls[0], "member": cluster.members[0]}))?;
    for line in io::stdin().lines() {
        let action = line?;
        if action == "stop" {
            return Ok(());
        }
        if action == "refusals" {
            let snapshot = operator.performance();
            let counts: std::collections::BTreeMap<_, _> = snapshot
                .counters
                .into_iter()
                .filter(|counter| counter.name.ends_with("_refusals") && counter.value > 0)
                .map(|counter| (counter.name, counter.value))
                .collect();
            let phases: std::collections::BTreeMap<_, _> = snapshot
                .operations
                .iter()
                .filter(|phase| phase.count > 0 && phase.name.starts_with("cell_command_"))
                .map(|phase| {
                    (
                        phase.name,
                        json!({"count": phase.count, "sum_us": phase.sum_us}),
                    )
                })
                .collect();
            reply(json!({"available": snapshot.available, "counts": counts, "phases": phases}))?;
            continue;
        }
        ensure!(action == "status", "unexpected voter command");
        let status = group.status().await?;
        let archive = group.archive_status()?.map(|status| json!({
            "published": status.published.map(|m| m.position().index.get()),
            "attempts": status.attempts, "failed": status.error.is_some(), "stopped": status.stopped
        }));
        reply(json!({
            "archive": archive,
            "leader": status.leader, "term": status.term.get(), "ready": status.ready,
            "applied_term": status.applied.term.get(), "applied": status.applied.index.get(), "committed": status.committed.get()
        }))?;
    }
    anyhow::bail!("controller closed unexpectedly")
}
