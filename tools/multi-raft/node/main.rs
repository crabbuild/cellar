// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Disposable shared-group voters/operator for the Docker disaster drill.
//! This is qualification infrastructure, not production deployment policy.
#![allow(clippy::disallowed_methods)]
mod cg13;
mod config;
mod facet_case;
mod managed_bootstrap;
mod managed_operator;
mod managed_recovery;
mod managed_relay;
mod managed_store;
mod managed_voter;
mod physical;
mod recovery;
mod service;

use anyhow::{ensure, Context, Result};
use cellule::application::consensus::*;
use cellule::raft::hosting::{VersionKeys, VersionSigningKey};
use cellule::raft::verification::{cell_groups::*, *};
use cellule::sdk::ExecutionDomain;
use cellule_ltx::{
    generation::{GenerationStore, ReadServices},
    internal::{CacheLimits, NodeExtentStore, EXTENT_BYTES},
    stream_snapshot::{ScratchLimits, ScratchPool},
    DirectFileSystem,
};
use config::{Config, Options};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    // CG-13 roles carry five slots and their own private inputs.
    let action = std::env::var("CELLULE_GROUP_ACTION").unwrap_or_default();
    if action.starts_with("cg13-") {
        let result = domain.run(cg13::run(domain.clone(), &action)).await?;
        domain.shutdown().await;
        return result;
    }
    let options = Options::load()?;
    let result = domain
        .run(async {
            if options.action == "managed-node" {
                return managed_voter::run(domain.clone(), &options).await;
            }
            if options.action == "managed-bootstrap" {
                return managed_bootstrap::run(&domain, &options).await;
            }
            if options.action == "managed-recovery" {
                return managed_recovery::run(&domain, &options).await;
            }
            if options.action == "managed-s3-relay" {
                return managed_relay::run(&domain, &options).await;
            }
            if options.action.starts_with("managed-") {
                return managed_operator::run(&domain, &options).await;
            }
            let config = Arc::new(Config::load(&options.config)?);
            match options.action.as_str() {
                "node" => service::run(domain.clone(), config.clone(), &options).await,
                "seed" => recovery::seed(&domain, &config, &options).await,
                action => recovery::operator(&domain, &config, &options, action).await,
            }
        })
        .await?;
    domain.shutdown().await;
    result
}

fn output(value: Value) -> Result<()> {
    cellule::cli_output::Output::new(cellule::cli_output::Format::Json)
        .line(format_args!("{}", serde_json::to_string(&value)?))
}

fn bounds() -> CellRoutingLimits {
    CellRoutingLimits {
        timeout: Duration::from_secs(20),
        max_attempts: 4,
    }
}

fn keys() -> Result<VersionKeys> {
    Ok(VersionKeys::new(
        VersionSigningKey::new([89; 32], u64::MAX)?,
        vec![],
        Duration::from_secs(600),
    )?)
}
