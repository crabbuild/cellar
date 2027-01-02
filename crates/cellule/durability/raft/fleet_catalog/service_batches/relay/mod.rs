// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A deployment may explicitly trust a pinned read-only catalog adapter
//! for client discovery. The adapter owns its own S3 credentials and grant
//! clock. It never accepts a target address or an arbitrary object path.
mod client;
mod server;
mod wire;

pub(in crate::raft::fleet_catalog) use client::Client;
pub(in crate::raft::fleet_catalog) use wire::Page;

use crate::raft::fleet_catalog::{
    service_availability::sample, FleetCatalog, FleetCatalogError as Error,
    FleetServiceAvailability, FleetServiceEndpoint, FleetServiceReadMode, FleetServiceStatus,
    Result,
};
use crate::{asyncrt, bucket::CatalogPurpose, raft::discovery::FleetServiceCredentials};
use cellule_logic::consensus::NodeId;
use rustls::pki_types::ServerName;
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddr, num::NonZeroU16, sync::Arc, time::Duration};
use tokio::net::TcpStream;
use wire::{receive, send, Answer, Query, Reply, Request, PROTOCOL, QUERIES, TIMEOUT};

type Digest = [u8; 32];

const MAX_REQUEST: usize = 1024;
const MAX_REPLY: usize = 16 * 1024;
const SESSION_MS: u64 = 8_000;

// In addition to the normal TLS handshake at the current time, require
// the peer chain to remain valid for the maximum session lifetime.
fn horizon(start: u64) -> Result<rustls::pki_types::UnixTime> {
    let end = start.checked_add(SESSION_MS).ok_or(Error::Limit)?;
    Ok(rustls::pki_types::UnixTime::since_unix_epoch(
        Duration::from_millis(end),
    ))
}

fn session_live(start: u64) -> Result<()> {
    if !sample()
        .wall
        .checked_sub(start)
        .is_some_and(|age| age < SESSION_MS)
    {
        return Err(Error::Unconfirmed);
    }
    Ok(())
}

fn peer(session: &rustls::CommonState) -> Result<Digest> {
    if session.alpn_protocol() != Some(PROTOCOL) {
        return Err(Error::Conflict);
    }
    let leaf = session
        .peer_certificates()
        .and_then(|chain| chain.first())
        .ok_or(Error::Conflict)?;
    Ok(Sha256::digest(leaf.as_ref()).into())
}
