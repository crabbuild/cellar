// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Process configuration and asset paths are CLI boundary operations.
#![allow(clippy::disallowed_methods)]

//! Process configuration and I/O belong to this binary, outside Cellule nodes.

use anyhow::{Context, Result};
use cellule_admin::{AuditStore, Console, Fleet, FleetInfo, Permission, Principal};
use serde::Deserialize;
use std::{collections::BTreeMap, future::Future, net::SocketAddr, path::PathBuf, pin::pin};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen: SocketAddr,
    assets: PathBuf,
    audit: PathBuf,
    origins: Vec<String>,
    fleets: Vec<FleetConfig>,
    users: Vec<UserConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FleetConfig {
    id: String,
    name: String,
    environment: String,
    bucket: Option<String>,
    endpoint: Option<String>,
    #[serde(default = "region")]
    region: String,
    local_store: Option<PathBuf>,
    exclusion_directory: Option<PathBuf>,
    #[serde(default)]
    allow_public_peers: bool,
    #[serde(default)]
    raft: Option<cellule::fleet::management::RaftFleetConnection>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UserConfig {
    id: String,
    token_env: String,
    grants: BTreeMap<String, Vec<Permission>>,
}

fn region() -> String {
    "us-east-1".into()
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 2 || args[0] != "--config" {
        eprintln!("Usage: cellule-dashboard --config console.json");
        anyhow::ensure!(
            args.is_empty() || args == ["--help"],
            "expected --config FILE"
        );
        return Ok(());
    }
    let file = std::fs::canonicalize(&args[1]).context("locate dashboard configuration")?;
    let base = file
        .parent()
        .context("configuration has no parent directory")?;
    let config: Config = serde_json::from_slice(&std::fs::read(&file)?)?;
    let domain = std::sync::Arc::new(cellule::sdk::ExecutionDomain::new(
        tokio::runtime::Handle::current(),
    ));
    let router = domain
        .run(async {
            let mut fleets = BTreeMap::new();
            for fleet in config.fleets {
                let bucket = match (fleet.local_store, fleet.bucket) {
                    (Some(path), None) => cellule::dev::open_local_bucket(&base.join(path))?,
                    (None, Some(bucket)) => cellule::fleet::bucket_client(
                        &bucket,
                        fleet.endpoint.as_deref(),
                        &fleet.region,
                    )?,
                    _ => anyhow::bail!(
                        "fleet {} needs exactly one of bucket or local_store",
                        fleet.id
                    ),
                };
                let id = fleet.id.clone();
                let mut client = cellule::fleet::management::FleetClient::new(
                    bucket.clone(),
                    fleet.allow_public_peers,
                );
                if let Some(directory) = fleet.exclusion_directory {
                    client = client.with_local_supervisor(base.join(directory));
                }
                if let Some(connection) = fleet.raft {
                    let control = cellule::fleet::management::RaftFleetControl::connect(
                        &domain,
                        bucket,
                        connection,
                        std::time::Duration::from_secs(30),
                    )
                    .await?;
                    client = client.with_raft_fleet(control);
                }
                let value = Fleet {
                    info: FleetInfo {
                        id: fleet.id,
                        name: fleet.name,
                        environment: fleet.environment,
                    },
                    client,
                };
                anyhow::ensure!(fleets.insert(id, value).is_none(), "duplicate fleet ID");
            }
            let principals = config
                .users
                .into_iter()
                .map(|user| {
                    let token = std::env::var(&user.token_env).with_context(|| {
                        format!("missing token environment variable {}", user.token_env)
                    })?;
                    Principal::new(user.id, &token, user.grants)
                })
                .collect::<Result<Vec<_>>>()?;
            cellule_admin::router(Console {
                domain: domain.clone(),
                fleets,
                principals,
                audit: AuditStore::open(&base.join(config.audit))?,
                assets: base.join(config.assets),
                origins: config.origins,
            })
        })
        .await??;
    // For a load balancer or supervisor. It says that this process answers, not
    // that a fleet is healthy, and it needs no token.
    let router = router.route(
        "/.well-known/cellule/health",
        axum::routing::get(|| async { axum::Json(serde_json::json!({"ok": true})) }),
    );
    let stop = stop_requested()?;
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    eprintln!(
        "Cellule dashboard listening on http://{}",
        listener.local_addr()?
    );
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(stop)
        .await;
    domain.shutdown().await;
    result?;
    Ok(())
}

/// Resolves on Ctrl-C, or on the SIGTERM that systemd, Docker and Kubernetes send.
/// Requests that are running then still finish, so their outcome gets recorded.
fn stop_requested() -> Result<impl Future<Output = ()> + Send + 'static> {
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    Ok(async move {
        let interrupt = pin!(tokio::signal::ctrl_c());
        #[cfg(unix)]
        futures_util::future::select(interrupt, pin!(terminate.recv())).await;
        #[cfg(not(unix))]
        let _ = interrupt.await;
    })
}
