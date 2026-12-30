// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! FleetCare on fleet-managed Raft cell groups at quorum durability.
//!
//! With `FLEETCARE_RAFT` naming this voter's configuration:
//!
//! ```text
//! fleetcare-raft provision
//! fleetcare-raft plan
//! fleetcare-raft --data-dir DIR --listen ADDR --bucket s3://... [NODE OPTIONS]
//! ```
use anyhow::Result;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> Result<()> {
    let command = std::env::args().nth(1);
    match command.as_deref() {
        Some("provision") => fleetcare::raft::provision(),
        Some("plan") => {
            cellule::cli_output::Output::new(cellule::cli_output::Format::Json).line(format_args!(
                "{}",
                serde_json::to_string_pretty(&fleetcare::raft::plan()?)?
            ))
        }
        _ => fleetcare::raft::serve(),
    }
}
