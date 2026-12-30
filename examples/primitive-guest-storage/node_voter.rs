// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A Raft voter for the inventory-bound Node storage guest.
#![allow(clippy::disallowed_methods)]

mod javascript_voter;
mod voter;

use anyhow::{Context as _, Result};
use cellule::protocol::FEATURE_NODE_V1;
use cellule_javascript::{NodeOptions, NodeRuntime, Source};

fn main() -> Result<()> {
    let voter = voter::Voter::from_env("Node")?;
    let (node, inventory) = NodeOptions::packaged()?
        .context("Node storage voter requires a build-bound CELLULE_NODE_INVENTORY")?;
    NodeRuntime::run(
        javascript_voter::options(voter.admission_limit()),
        node,
        javascript_voter::register(Source::module())?,
        move |application| {
            let stop = application.clone();
            voter.run(
                application,
                javascript_voter::admission_usage,
                move |host| {
                    host.runtime_inventory(FEATURE_NODE_V1, inventory)?
                        .run_until(async move { stop.stopped().await })
                },
            )
        },
    )
}
