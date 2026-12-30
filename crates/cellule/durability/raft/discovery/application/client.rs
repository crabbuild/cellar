// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::fleet_catalog::{FleetCatalogError, FleetServiceStatus};
use cellule_logic::consensus::NodeId;
use rand::RngCore;
use rustls::pki_types::ServerName;
use std::{fmt, num::NonZeroU16};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Semaphore,
};
use tokio_rustls::{client::TlsStream, TlsConnector};

/// A single application assignment. Never pool this stream or use it as a
/// storage peer. The owning protocol still authenticates individual calls.
pub struct FleetServiceConnection {
    pub endpoint: FleetServiceEndpoint,
    pub stream: TlsStream<TcpStream>,
}

/// Connection setup never sends application requests or retries a mutation.
#[derive(Debug)]
pub enum FleetServiceDialError {
    Invalid,
    Overloaded,
    Deadline,
    NotFound,
    NotReady,
    Expired,
    Superseded,
    Unauthorized,
    IncompatibleProtocol,
    Authority(FleetCatalogError),
    Transport(std::io::Error),
}

impl fmt::Display for FleetServiceDialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "service connection: {self:?}")
    }
}

impl std::error::Error for FleetServiceDialError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Authority(source) => Some(source),
            Self::Transport(source) => Some(source),
            _ => None,
        }
    }
}

impl From<std::io::Error> for FleetServiceDialError {
    fn from(error: std::io::Error) -> Self {
        Self::Transport(error)
    }
}

impl From<FleetCatalogError> for FleetServiceDialError {
    fn from(error: FleetCatalogError) -> Self {
        match error {
            FleetCatalogError::Conflict => Self::Unauthorized,
            FleetCatalogError::Overloaded => Self::Overloaded,
            other => Self::Authority(other),
        }
    }
}

type Error = FleetServiceDialError;

/// A provisioned dependency in one catalog. Clones share the same dial
/// limit and cannot select another service, protocol or capability.
#[derive(Clone)]
pub struct FleetServiceResolver {
    catalog: FleetCatalog,
    node: NodeId,
    protocol: NonZeroU16,
    capability: [u8; 32],
    tls: FleetServiceCredentials,
    slots: Arc<Semaphore>,
}

impl FleetServiceResolver {
    pub fn new(
        catalog: &FleetCatalog,
        node: NodeId,
        protocol: NonZeroU16,
        capability: [u8; 32],
        tls: FleetServiceCredentials,
        max_dials: NonZeroU16,
    ) -> Result<Self, FleetServiceDialError> {
        if capability == [0; 32] {
            return Err(Error::Invalid);
        }
        Ok(Self {
            catalog: catalog.owned_client(catalog.service_domain()),
            node,
            protocol,
            capability,
            tls,
            slots: Arc::new(Semaphore::new(usize::from(max_dials.get()))),
        })
    }

    /// Dial the current exact ID without depending on gossip. One monotonic
    /// budget covers both authority reads, TLS and the application challenge.
    pub async fn connect(
        &self,
        timeout: Duration,
    ) -> Result<FleetServiceConnection, FleetServiceDialError> {
        if timeout < Duration::from_millis(1) || timeout > LIMIT {
            return Err(Error::Invalid);
        }
        let _slot = self.slots.try_acquire().map_err(|_| Error::Overloaded)?;
        let domain = self.catalog.service_domain();
        let catalog = self.catalog.owned_client(domain.clone());
        domain
            .run(async {
                let end = asyncrt::mono_ms().saturating_add(timeout.as_millis() as u64);
                let result = asyncrt::timeout_at(end, self.dial(&catalog, timeout)).await;
                if asyncrt::mono_ms() >= end {
                    return Err(Error::Deadline);
                }
                result.map_err(|_| Error::Deadline)?
            })
            .await
            .map_err(|_| Error::Authority(FleetCatalogError::Closed))?
    }

    async fn dial(
        &self,
        catalog: &FleetCatalog,
        timeout: Duration,
    ) -> Result<FleetServiceConnection, Error> {
        let first = catalog
            .service_status(self.node, timeout)
            .await?
            .ok_or(Error::NotFound)?;
        let target = &first.endpoint;
        let pin = target
            .application_certificate
            .ok_or(Error::IncompatibleProtocol)?;
        if target.capability_digest != self.capability
            || self.tls.pin == pin
            || self.tls.pin == target.discovery_certificate
        {
            return Err(Error::Unauthorized);
        }
        let initial_deadline = live_until(&first)?;
        let name =
            ServerName::try_from(target.server_name.clone()).map_err(|_| Error::Unauthorized)?;
        let tcp = TcpStream::connect(target.address).await?;
        tcp.set_nodelay(true)?;
        let mut stream = TlsConnector::from(self.tls.client.clone())
            .connect(name, tcp)
            .await?;
        if peer(stream.get_ref().1) != Some(pin) {
            return Err(Error::Unauthorized);
        }
        let mut challenge = [0; 32];
        asyncrt::rng("service-connection").fill_bytes(&mut challenge);
        stream.write_all(&challenge).await?;
        stream.flush().await?;
        check_status(stream.read_u8().await?, READY)?;
        let mut response = [0; 146];
        stream.read_exact(&mut response).await?;
        let expected = proof(target, challenge, self.protocol.get());
        if response[..144] != expected[..144] {
            return Err(Error::Unauthorized);
        }
        if response[144..] != expected[144..] {
            return Err(Error::IncompatibleProtocol);
        }
        // Never hand a dial back to the application based on the pre-dial
        // cut alone. This also catches withdrawal, denial and address reuse.
        let current = catalog
            .service_status(self.node, timeout)
            .await?
            .ok_or(Error::Superseded)?;
        if !successor(target, &current.endpoint) {
            return Err(Error::Superseded);
        }
        let deadline = initial_deadline.min(live_until(&current)?);
        if asyncrt::mono_ms() >= deadline {
            return Err(Error::Expired);
        }
        stream.write_u8(START).await?;
        stream.flush().await?;
        check_status(stream.read_u8().await?, ADMIT)?;
        if asyncrt::mono_ms() >= deadline {
            return Err(Error::Expired);
        }
        Ok(FleetServiceConnection {
            endpoint: current.endpoint,
            stream,
        })
    }
}

fn live_until(status: &FleetServiceStatus) -> Result<u64, Error> {
    use crate::raft::fleet_catalog::FleetServiceAvailability;
    match status.availability {
        FleetServiceAvailability::Unconfirmed => Err(Error::NotReady),
        FleetServiceAvailability::Expired => Err(Error::Expired),
        FleetServiceAvailability::Live { .. } => status.deadline.ok_or(Error::Expired),
    }
}

fn check_status(status: u8, expected: u8) -> Result<(), Error> {
    match status {
        s if s == expected => Ok(()),
        UNREADY => Err(Error::NotReady),
        BUSY => Err(Error::Overloaded),
        DENIED => Err(Error::Superseded),
        EXPIRED => Err(Error::Expired),
        _ => Err(Error::IncompatibleProtocol),
    }
}
