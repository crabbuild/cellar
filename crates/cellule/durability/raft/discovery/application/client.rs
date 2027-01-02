// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::fleet_catalog::{FleetCatalogError, FleetServiceStatus};
use cellule_logic::consensus::{NodeId, ProposalId};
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
    pub(crate) assignment: Option<crate::discovery::routing::Assignment>,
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
    SharedAuthority(Arc<FleetCatalogError>),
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
            Self::SharedAuthority(source) => Some(source.as_ref()),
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
    pub(super) reads: Option<reads::Reads>,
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
            reads: None,
            slots: Arc::new(Semaphore::new(usize::from(max_dials.get()))),
        })
    }

    /// Group concurrent authority checks within this credential and phase.
    /// Each collection window uses one millisecond of the original deadline.
    pub fn with_shared_reads(mut self) -> Self {
        self.reads = Some(reads::Reads::default());
        self
    }

    /// Dial the current exact ID without depending on gossip. One monotonic
    /// budget covers both authority reads, TLS and the application challenge.
    pub async fn connect(
        &self,
        timeout: Duration,
    ) -> Result<FleetServiceConnection, FleetServiceDialError> {
        self.connect_boot(timeout, None, None)
            .await?
            .ok_or(Error::NotFound)
    }

    // None asks the named caller to refresh a speculative page. It is
    // returned only before opening a socket, never after starting a dial.
    pub(super) async fn connect_boot(
        &self,
        timeout: Duration,
        boot: Option<ProposalId>,
        name_index: Option<[u8; 32]>,
    ) -> Result<Option<FleetServiceConnection>, Error> {
        if timeout < Duration::from_millis(1) || timeout > LIMIT {
            return Err(Error::Invalid);
        }
        let _slot = self.slots.try_acquire().map_err(|_| Error::Overloaded)?;
        let domain = self.catalog.service_domain();
        let catalog = self.catalog.owned_client(domain.clone());
        domain
            .run(async {
                let end = asyncrt::mono_ms().saturating_add(timeout.as_millis() as u64);
                let result =
                    asyncrt::timeout_at(end, self.dial(&catalog, timeout, boot, name_index)).await;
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
        boot: Option<ProposalId>,
        name_index: Option<[u8; 32]>,
    ) -> Result<Option<FleetServiceConnection>, Error> {
        let first = reads::status(
            self.reads.as_ref(),
            reads::Phase::Resolve,
            catalog,
            self.node,
            timeout,
        )
        .await?;
        if let Some(index) = name_index {
            if !first
                .as_ref()
                .is_some_and(|status| status.verifies_name_index(index))
            {
                return Ok(None);
            }
        }
        let first = first.ok_or(Error::NotFound)?;
        let target = &first.endpoint;
        if boot.is_some_and(|expected| target.boot != expected) {
            return Err(Error::Superseded);
        }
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
        let current = reads::status(
            self.reads.as_ref(),
            reads::Phase::Confirm,
            catalog,
            self.node,
            timeout,
        )
        .await?
        .ok_or(Error::Superseded)?;
        if !successor(target, &current.endpoint) {
            return Err(Error::Superseded);
        }
        let deadline = initial_deadline.min(live_until(&current)?);
        if asyncrt::mono_ms() >= deadline
            || asyncrt::wall_ms() as u64 >= first.wall_end.min(current.wall_end)
        {
            return Err(Error::Expired);
        }
        stream.write_u8(START).await?;
        stream.flush().await?;
        check_status(stream.read_u8().await?, ADMIT)?;
        if asyncrt::mono_ms() >= deadline
            || asyncrt::wall_ms() as u64 >= first.wall_end.min(current.wall_end)
        {
            return Err(Error::Expired);
        }
        Ok(Some(FleetServiceConnection {
            assignment: None,
            endpoint: current.endpoint,
            stream,
        }))
    }
}

fn live_until(status: &FleetServiceStatus) -> Result<u64, Error> {
    use crate::raft::fleet_catalog::FleetServiceAvailability;
    match status.availability {
        FleetServiceAvailability::Unconfirmed => Err(Error::NotReady),
        FleetServiceAvailability::Expired => Err(Error::Expired),
        FleetServiceAvailability::Live { .. } => status.live_deadline().ok_or(Error::Expired),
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
