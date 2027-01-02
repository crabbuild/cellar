// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Use the same node, catalog, archive and movement fixtures as the SDK tests.
//! The library test does not link the external CLI and Axum test drivers.
#![allow(dead_code)]
use super::*;

pub(super) const TIMEOUT: Duration = Duration::from_secs(5);

// Match the managed fixture's allowance for three election windows.
pub(super) const LEADER_TIMEOUT: Duration = Duration::from_secs(12);
pub(super) use crate::test_catalog_fault as fault;
use crate::test_deployment as graph;
#[path = "cell_group_managed_fixture_node.rs"]
pub(super) mod node;
#[path = "cell_group_managed_fixture_peer_ports.rs"]
pub(super) mod peer_ports;
use node::{limits, request, start_node, Fixture, NoListing};
#[path = "cell_group_managed_fixture_cluster.rs"]
pub(super) mod cluster;
use cluster::*;
#[path = "cell_group_archive_verifier.rs"]
mod archive_verifier;
#[path = "cell_group_managed_fixture_archive.rs"]
pub(super) mod archives;
#[path = "cell_group_managed_fixture_movement.rs"]
pub(super) mod movement;
#[path = "cell_group_managed_fixture_seed_failure.rs"]
mod seed_failures;
#[path = "cell_group_managed_fixture_verifier.rs"]
pub(super) mod verifier;

mod http {
    pub enum Owner {}

    impl Owner {
        pub fn serve(&self, _: tokio::net::TcpListener, _: cellule::sdk::IngressHandle) {
            match *self {}
        }
    }
}

mod operator {
    use super::*;
    use cellule::raft::hosting::{FleetGroupAuthorization, RaftManagedFirstGroupRequest};

    pub(super) async fn provision(
        _: &Fixture,
        _: &RangeDirectory,
        _: &RaftCells,
        _: RaftManagedFirstGroupRequest,
    ) -> Result<FleetGroupAuthorization> {
        anyhow::bail!("the CLI qualification requires the managed integration target")
    }
}
