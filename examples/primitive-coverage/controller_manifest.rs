// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The private client manifest for the external Docker fixture.

use cellule::sdk::containers::{BackendIdentity, ExecutionControllerLimits};
use cellule_container::controller::{docker::DockerOptions, remote::RemoteOptions};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

pub const BINDING: &str = "DOCKER";
pub const PROVIDER: &str = "docker-exec";
pub const TLS_NAME: &str = "localhost";
pub const MAX_ENDPOINT_BYTES: u64 = 64 * 1024;

/// The client identity and exact authority for one controller. The file
/// contains a private key, so it must stay in an owner-only directory.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerEndpoint {
    pub address: SocketAddr,
    pub identity: BackendIdentity,
    pub limits: ExecutionControllerLimits,
    pub ca: Vec<u8>,
    pub server_pin: [u8; 32],
    pub client_certificate: Vec<u8>,
    pub client_key: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbound: Option<DockerOptions>,
}

pub fn transport_options(address: SocketAddr) -> RemoteOptions {
    RemoteOptions {
        address,
        max_connections: 16,
        max_frame_bytes: 1024 * 1024,
        timeout_ms: 5000,
    }
}
