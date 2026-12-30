// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Reference workload hosted by the existing Fleet/bucket native output gate.
use anyhow::Result;
use cellule::sdk::Application;
use std::sync::Arc;

mod baseline_workload;
mod deployment;
mod embedded;
mod object_clients;
mod primitive_app;
mod reference_workload;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn application(node: Arc<str>) -> Result<Arc<dyn Application>> {
    baseline_workload::application(
        node,
        baseline_workload::Options {
            secret: std::env::var("CELLULE_PERF_TOKEN")?,
            run_id: std::env::var("CELLULE_PERF_RUN_ID")?,
            policy: std::env::var("CELLULE_PERF_DURABILITY")?,
        },
    )
}

fn main() -> Result<()> {
    if std::env::var_os("CELLULE_PERF_PRIMITIVE").is_some() {
        return embedded::run(primitive_app::graph()?, |_| {
            primitive_app::application(false)
        });
    }
    embedded::run(deployment::graph(), application)
}

#[cfg(test)]
#[path = "baseline_tests.rs"]
mod tests;
