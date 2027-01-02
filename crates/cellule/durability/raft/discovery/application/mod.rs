// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Application assignments use a separate TLS channel and an exact boot
//! proof. Discovery hints and cached liveness never authorize a connection.
mod client;
mod credentials;
pub(crate) use credentials::CallerCredentials;
pub use credentials::FleetServiceCredentialSource;
mod names;
pub use names::{FleetNamedService, FleetServiceInstances, FleetServiceName, FleetServiceWatch};
mod reads;
mod server;
pub use client::{FleetServiceConnection, FleetServiceDialError, FleetServiceResolver};
pub use server::FleetServiceApplication;

use crate::{
    asyncrt,
    raft::fleet_catalog::{FleetCatalog, FleetServiceEndpoint},
};
use anyhow::ensure;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio::net::TcpStream;

const ALPN: &[u8] = b"cellule-service-1";
const LIMIT: Duration = Duration::from_secs(5);
const READY: u8 = 1;
const UNREADY: u8 = 2;
const BUSY: u8 = 3;
const START: u8 = 4;
const ADMIT: u8 = 5;
const DENIED: u8 = 6;
const EXPIRED: u8 = 7;

/// Read-only directory traffic for this client and its owned resolvers.
/// These are protocol requests. Count S3 operations on the relay catalog.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct FleetServiceRelayTraffic {
    pub resolves: u64,
    pub confirms: u64,
    pub pages: u64,
    pub direct: u64,
    pub handshakes: u64,
    pub rejected: u64,
}

/// Dedicated TLS 1.3 credentials. The provisioner selects the authorized
/// peer CAs for this service. Use distinct leaves for each server boot,
/// callers, storage and discovery. Do not trust a general-purpose client CA.
#[derive(Clone)]
pub struct FleetServiceCredentials {
    pin: [u8; 32],
    leaf: Arc<CertificateDer<'static>>,
    trust: Arc<[CertificateDer<'static>]>,
    client: Arc<rustls::ClientConfig>,
    server: Arc<rustls::ServerConfig>,
}

impl FleetServiceCredentials {
    /// SHA-256 fingerprint for an explicit application TLS grant.
    pub fn fingerprint(&self) -> [u8; 32] {
        self.pin
    }

    pub(crate) fn reader_roots(&self) -> Result<Arc<rustls::RootCertStore>, rustls::Error> {
        let mut roots = rustls::RootCertStore::empty();
        for cert in self.trust.iter() {
            roots.add(cert.clone())?;
        }
        Ok(Arc::new(roots))
    }

    pub(crate) fn worker_tls(
        &self,
        protocol: &[u8],
    ) -> (Arc<rustls::ClientConfig>, Arc<rustls::ServerConfig>) {
        let mut client = (*self.client).clone();
        let mut server = (*self.server).clone();
        client.alpn_protocols = vec![protocol.to_vec()];
        server.alpn_protocols = client.alpn_protocols.clone();
        (Arc::new(client), Arc::new(server))
    }

    pub fn new(
        trust: Vec<CertificateDer<'static>>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> anyhow::Result<Self> {
        ensure!(
            (1..=128).contains(&trust.len()) && (1..=16).contains(&chain.len()),
            "service certificate count"
        );
        let pin = Sha256::digest(chain[0].as_ref()).into();
        let leaf = Arc::new(chain[0].clone());
        let identity = rustls::sign::CertifiedKey::from_der(
            chain,
            key,
            &rustls::crypto::ring::default_provider(),
        )?;
        let (client, server) =
            super::tls::mutual_tls(trust.clone(), Arc::new(identity.into()), ALPN)?;
        Ok(Self {
            pin,
            leaf,
            trust: trust.into(),
            client: Arc::new(client),
            server: Arc::new(server),
        })
    }
}

fn peer(session: &rustls::CommonState) -> Option<[u8; 32]> {
    if session.alpn_protocol() != Some(ALPN) {
        return None;
    }
    Some(Sha256::digest(session.peer_certificates()?.first()?.as_ref()).into())
}

// A fixed-size response inside the authenticated channel. The server derives
// every field after the challenge from its own publication and protocol.
fn proof(endpoint: &FleetServiceEndpoint, challenge: [u8; 32], protocol: u16) -> [u8; 146] {
    let mut frame = [0; 146];
    frame[..32].copy_from_slice(&challenge);
    frame[32..64].copy_from_slice(&endpoint.catalog);
    frame[64..80].copy_from_slice(&endpoint.node.bytes());
    frame[80..96].copy_from_slice(&endpoint.boot.bytes());
    frame[96..112].copy_from_slice(&endpoint.process.bytes());
    frame[112..144].copy_from_slice(&endpoint.capability_digest);
    frame[144..].copy_from_slice(&protocol.to_be_bytes());
    frame
}

// An unrelated head advance, including a gossip renewal, is harmless.
fn successor(previous: &FleetServiceEndpoint, current: &FleetServiceEndpoint) -> bool {
    let mut expected = previous.clone();
    expected.revision = current.revision;
    current.revision >= previous.revision && expected == *current
}
