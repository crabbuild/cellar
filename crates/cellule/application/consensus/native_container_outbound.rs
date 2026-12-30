// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The private, term-local command carrying one provider interception request.

use super::{
    native_fetch, CellHistory, ClientId, CommandFailure, OperationContract, OperationKind,
};
use crate::application::{
    containers::{BindingJournal, ExecutionControllerFailure},
    service::Fetcher,
    Context, Request,
};
use anyhow::{ensure, Result};
use cellule_egress::{Destination, Host, HttpTarget, Protocol};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

pub(crate) const OPERATION: &str = "__sys_raft_container_outbound";
const MAGIC: &[u8] = b"CEGR\x01";
const SOCKET_MAX: usize = 64;

pub(crate) fn client() -> ClientId {
    ClientId::new(*b"ContainerEgress1").expect("compiled container egress client")
}

pub(crate) fn system_client(
    history: &CellHistory,
    operation: &str,
) -> Result<ClientId, CommandFailure> {
    if operation == OPERATION {
        Ok(client())
    } else {
        crate::raft::effects::system_client(history)
    }
}

pub(super) fn contract() -> OperationContract {
    OperationContract {
        operation: OPERATION.into(),
        kind: OperationKind::Command,
        digest: Sha256::digest(b"cellule-container-outbound-command-1").into(),
    }
}

pub(crate) struct Call {
    pub id: [u8; 16],
    pub binding: String,
    pub destination: SocketAddr,
    pub request: Request,
}

impl Call {
    pub(crate) fn encode(&self, nonce: [u8; 16], limit: usize) -> Result<Vec<u8>> {
        crate::storage::container_bindings::validate_name(&self.binding)?;
        let destination = self.destination.to_string();
        ensure!(
            destination.len() <= SOCKET_MAX,
            CommandFailure::UnsupportedCapability
        );
        let prefix = MAGIC.len() + 32 + 2 + self.binding.len() + destination.len();
        let limit = limit
            .checked_sub(prefix)
            .ok_or(CommandFailure::Overloaded)?;
        let body = native_fetch::encode_request(None, &self.request, limit)?;
        let mut input = Vec::with_capacity(prefix + body.len());
        input.extend_from_slice(MAGIC);
        input.extend_from_slice(&nonce);
        input.extend_from_slice(&self.id);
        input.push(self.binding.len() as u8);
        input.extend_from_slice(self.binding.as_bytes());
        input.push(destination.len() as u8);
        input.extend_from_slice(destination.as_bytes());
        input.extend_from_slice(&body);
        Ok(input)
    }

    pub(super) fn decode(input: &[u8]) -> Result<Self> {
        let refused = CommandFailure::UnsupportedCapability;
        let input = input.strip_prefix(MAGIC).ok_or_else(|| refused.clone())?;
        let id: [u8; 16] = input
            .get(16..32)
            .ok_or_else(|| refused.clone())?
            .try_into()?;
        ensure!(id != [0; 16], refused);
        let (binding, input) = text(&input[32..], 128)?;
        crate::storage::container_bindings::validate_name(binding)?;
        let (destination, input) = text(input, SOCKET_MAX)?;
        let destination: SocketAddr = destination.parse()?;
        ensure!(destination.port() != 0, refused);
        Ok(Self {
            id,
            binding: binding.to_owned(),
            destination,
            request: native_fetch::decode_buffered_request(input)?,
        })
    }

    pub(super) async fn dispatch(self, context: Context, limit: usize) -> Result<Vec<u8>> {
        let journal = BindingJournal::open(&context, &self.binding)?;
        let route = crate::storage::container_outbound::load(&self.binding, self.id)
            .map_err(stale_refusal)?;
        journal
            .check_outbound_claim(&context, &route.claim)
            .map_err(stale_refusal)?;
        ensure!(
            route.deployment == context.service_generation()?,
            CommandFailure::Unavailable
        );
        check_destination(&route.target, self.destination, &self.request)?;

        let fetcher =
            Fetcher::from_route(route.deployment, &route.service, context.io.host_services());
        // Shared Fetcher owns the source checkpoint and proves it at this
        // command's effective namespace durability before polling target I/O.
        let response = fetcher.fetch(&context, self.request).await?;
        journal
            .check_outbound_claim(&context, &route.claim)
            .map_err(stale_refusal)?;
        ensure!(
            route.deployment == context.service_generation()?,
            CommandFailure::Unavailable
        );
        ensure!(
            response.status != 101 && response.websocket.is_none(),
            CommandFailure::UnsupportedCapability
        );
        native_fetch::encode_response(&response, limit)
    }
}

fn stale_refusal(error: anyhow::Error) -> anyhow::Error {
    if error.downcast_ref() == Some(&ExecutionControllerFailure::StaleClaim) {
        CommandFailure::Unavailable.into()
    } else {
        error
    }
}

fn text(input: &[u8], limit: usize) -> Result<(&str, &[u8])> {
    let (&len, tail) = input
        .split_first()
        .ok_or(CommandFailure::UnsupportedCapability)?;
    let len = usize::from(len);
    ensure!(
        len != 0 && len <= limit,
        CommandFailure::UnsupportedCapability
    );
    let (value, tail) = tail
        .split_at_checked(len)
        .ok_or(CommandFailure::UnsupportedCapability)?;
    Ok((std::str::from_utf8(value)?, tail))
}

pub(in crate::application) fn check_destination(
    target: &HttpTarget,
    socket: SocketAddr,
    request: &Request,
) -> Result<()> {
    ensure!(
        !request.method.eq_ignore_ascii_case("CONNECT")
            && !request
                .headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("upgrade")),
        CommandFailure::UnsupportedCapability
    );
    let url = url::Url::parse(&request.url)?;
    let protocol = match url.scheme() {
        "http" => Protocol::Http,
        "https" => Protocol::Https,
        _ => return Err(CommandFailure::UnsupportedCapability.into()),
    };
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && url.port_or_known_default() == Some(socket.port()),
        CommandFailure::UnsupportedCapability
    );
    let host = match url.host() {
        Some(url::Host::Domain(name)) => Some(Host::parse(name)?),
        Some(_) => None,
        None => return Err(CommandFailure::UnsupportedCapability.into()),
    };
    ensure!(
        target.matches(&Destination {
            socket,
            host: host.as_ref(),
            protocol
        }),
        CommandFailure::UnsupportedCapability
    );
    Ok(())
}

#[cfg(test)]
#[path = "native_container_outbound_tests.rs"]
mod tests;
