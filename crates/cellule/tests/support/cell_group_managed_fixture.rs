// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared managed fixtures for the lifecycle and public request targets.

use anyhow::{ensure, Context as _, Result};
use cellule::bucket::{Bucket, StorageBackend};
use cellule::raft::verification::cell_groups::RangeDirectory;
use cellule::sdk::{consensus::*, *};
use std::{
    path::Path,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

#[path = "cell_group_archive_verifier.rs"]
mod archive_verifier;
#[path = "cell_group_managed_fixture_archive.rs"]
pub mod archives;
#[path = "cell_group_managed_fixture_cluster.rs"]
mod cluster;
#[path = "cell_group_managed_diagnostics.rs"]
pub mod diagnostics;
#[path = "cell_group_memory_retention.rs"]
pub mod memory;
pub use crate::catalog_fault as fault;
#[path = "html.rs"]
pub mod graph;
#[path = "cell_group_managed_http.rs"]
pub mod http;
#[path = "cell_group_managed_fixture_maintenance.rs"]
pub mod maintenance;
#[path = "cell_group_managed_fixture_movement.rs"]
pub mod movement;
#[path = "cell_group_managed_fixture_node.rs"]
mod node;
#[path = "cell_group_managed_fixture_operator.rs"]
pub mod operator;
#[path = "cell_group_managed_fixture_peer_ports.rs"]
mod peer_ports;
#[path = "cell_group_managed_requests.rs"]
pub mod requests;
#[path = "cell_group_managed_fixture_seed_failure.rs"]
pub mod seed_failures;
#[path = "cell_group_managed_fixture_verifier.rs"]
pub mod verifier;

pub use cluster::*;
pub use node::{limits, request, start_node, start_node_with_filesystem, Fixture, NoListing};

pub const TIMEOUT: Duration = Duration::from_secs(5);

// A campaign starts after 20..40 ticks at the default 100 ms cadence.
// Allow three election windows for a split vote or a lost leader's lease.
pub const LEADER_TIMEOUT: Duration = Duration::from_secs(12);
