// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::asyncrt::DomainToken;
use cellule_logic::service_availability::Sample;
use rustls::client::danger::ServerCertVerifier;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Semaphore;
use tokio_rustls::{client::TlsStream, TlsConnector};

use crate::raft::discovery::FleetServiceRelayTraffic;

#[derive(Default)]
struct Counters {
    resolves: AtomicU64,
    confirms: AtomicU64,
    pages: AtomicU64,
    direct: AtomicU64,
    handshakes: AtomicU64,
    rejected: AtomicU64,
}

struct Channel {
    stream: TlsStream<TcpStream>,
    sequence: u16,
    start: Sample,
}

pub(in crate::raft::fleet_catalog) struct Client {
    owner: DomainToken,
    scope: Digest,
    address: SocketAddr,
    name: ServerName<'static>,
    pin: Digest,
    tls: TlsConnector,
    verifier: Arc<rustls::client::WebPkiServerVerifier>,
    capacity: Semaphore,
    idle: parking_lot::Mutex<Vec<Channel>>,
    counters: Counters,
}

impl FleetCatalog {
    /// Create an application reader that explicitly trusts this pinned relay
    /// for the same catalog. Use a dedicated client leaf and CA. Only shared
    /// client lookups in Granted mode use it. Direct mode bypasses the relay.
    /// Configure a fresh catalog before cloning or sharing it. Replace the
    /// client when changing pins or credentials.
    pub fn with_service_read_relay(
        mut self,
        address: SocketAddr,
        server_name: &str,
        server_pin: Digest,
        tls: &FleetServiceCredentials,
        max_requests: NonZeroU16,
    ) -> Result<Self> {
        if self.inner.heartbeat_io.relay.is_some()
            || server_pin == [0; 32]
            || server_pin == tls.fingerprint()
            || address.ip().is_unspecified()
            || address.ip().is_multicast()
            || address.port() == 0
        {
            return Err(Error::Invalid("service read relay"));
        }
        let name = ServerName::try_from(server_name.to_owned())
            .map_err(|_| Error::Invalid("service reader name"))?;
        let relay = Arc::new(Client {
            owner: self.service_domain(),
            scope: self.catalog_id()?,
            address,
            name,
            pin: server_pin,
            tls: TlsConnector::from(tls.worker_tls(PROTOCOL).0),
            verifier: rustls::client::WebPkiServerVerifier::builder_with_provider(
                tls.reader_roots()
                    .map_err(|_| Error::Invalid("reader roots"))?,
                Arc::new(rustls::crypto::ring::default_provider()),
            )
            .build()
            .map_err(|_| Error::Invalid("reader verifier"))?,
            capacity: Semaphore::new(usize::from(max_requests.get())),
            idle: Default::default(),
            counters: Default::default(),
        });
        let io = Arc::get_mut(&mut self.inner)
            .and_then(|inner| Arc::get_mut(&mut inner.heartbeat_io))
            .ok_or(Error::Invalid("configure relay before sharing catalog"))?;
        io.relay = Some(relay);
        Ok(self)
    }

    pub fn service_read_relay_traffic(&self) -> Option<FleetServiceRelayTraffic> {
        let c = &self.inner.heartbeat_io.relay.as_ref()?.counters;
        Some(FleetServiceRelayTraffic {
            resolves: c.resolves.load(Ordering::Relaxed),
            confirms: c.confirms.load(Ordering::Relaxed),
            pages: c.pages.load(Ordering::Relaxed),
            direct: c.direct.load(Ordering::Relaxed),
            handshakes: c.handshakes.load(Ordering::Relaxed),
            rejected: c.rejected.load(Ordering::Relaxed),
        })
    }

    pub(crate) async fn granted_application_status(
        &self,
        node: NodeId,
        timeout: Duration,
        generation: u64,
        purpose: CatalogPurpose,
    ) -> Result<Option<FleetServiceStatus>> {
        let Some(client) = &self.inner.heartbeat_io.relay else {
            return self.granted_service_status(node, timeout, generation).await;
        };
        let query = match purpose {
            CatalogPurpose::ClientResolve => Query::Resolve(node.bytes()),
            CatalogPurpose::ClientConfirm => Query::Confirm(node.bytes()),
            _ => return self.granted_service_status(node, timeout, generation).await,
        };
        let (response, sent) = client.ask(self, query).await?;
        match response {
            Answer::Endpoint(status) => status.status(client.scope, node, sent, sample()).map(Some),
            Answer::Missing => Ok(None),
            Answer::Direct => self.grouped_service_status(node, timeout).await,
            _ => Err(Error::Corrupt("unexpected relay status")),
        }
    }
}

impl Client {
    pub(in crate::raft::fleet_catalog) async fn page(
        &self,
        catalog: &FleetCatalog,
        capability: Digest,
        after: [u8; 16],
    ) -> Result<Option<Page>> {
        match self
            .ask(catalog, Query::Page { capability, after })
            .await?
            .0
        {
            Answer::Page(page) => Ok(Some(page)),
            Answer::Direct | Answer::Missing => Ok(None),
            _ => Err(Error::Corrupt("unexpected relay page")),
        }
    }

    async fn channel(&self, now: Sample) -> Result<Channel> {
        {
            let mut idle = self.idle.lock();
            while let Some(channel) = idle.pop() {
                if [
                    now.mono.checked_sub(channel.start.mono),
                    now.wall.checked_sub(channel.start.wall),
                ]
                .into_iter()
                .all(|age| age.is_some_and(|v| v < 1500))
                {
                    return Ok(channel);
                }
            }
        }
        self.counters.handshakes.fetch_add(1, Ordering::Relaxed);
        let socket = TcpStream::connect(self.address)
            .await
            .map_err(|_| Error::Unconfirmed)?;
        socket.set_nodelay(true).map_err(|_| Error::Unconfirmed)?;
        let stream = self
            .tls
            .connect(self.name.clone(), socket)
            .await
            .map_err(|_| Error::Unconfirmed)?;
        if peer(stream.get_ref().1)? != self.pin {
            return Err(Error::Conflict);
        }
        let (leaf, chain) = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.split_first())
            .ok_or(Error::Conflict)?;
        self.verifier
            .verify_server_cert(leaf, chain, &self.name, &[], horizon(now.wall)?)
            .map_err(|_| Error::Conflict)?;
        Ok(Channel {
            stream,
            sequence: 0,
            start: now,
        })
    }

    async fn ask(&self, catalog: &FleetCatalog, query: Query) -> Result<(Answer, Sample)> {
        if !self.owner.same_owner(&catalog.service_domain())
            || self.scope != catalog.catalog_id()?
        {
            return Err(Error::Conflict);
        }
        let sent = sample();
        let result = asyncrt::timeout(TIMEOUT, self.exchange(query, sent))
            .await
            .unwrap_or(Err(Error::Unconfirmed));
        if result.is_err() {
            self.counters.rejected.fetch_add(1, Ordering::Relaxed);
        }
        result.map(|answer| (answer, sent))
    }

    async fn exchange(&self, query: Query, sent: Sample) -> Result<Answer> {
        let _permit = self.capacity.try_acquire().map_err(|_| Error::Overloaded)?;
        let count = match query {
            Query::Resolve(_) => &self.counters.resolves,
            Query::Confirm(_) => &self.counters.confirms,
            Query::Page { .. } => &self.counters.pages,
        };
        count.fetch_add(1, Ordering::Relaxed);
        let mut channel = self.channel(sent).await?;
        session_live(channel.start.wall)?;
        // Only a complete request and matching response can return the
        // channel. Cancellation drops it, including any unread late frame.
        let sequence = channel.sequence;
        send(
            &mut channel.stream,
            &Request {
                catalog: self.scope,
                sequence,
                query,
            },
            MAX_REQUEST,
        )
        .await?;
        let reply: Reply = receive(&mut channel.stream, MAX_REPLY).await?;
        session_live(channel.start.wall)?;
        if reply.sequence != sequence || reply.catalog != self.scope {
            return Err(Error::Conflict);
        }
        match reply.answer {
            Answer::Denied => return Err(Error::Conflict),
            Answer::Busy => return Err(Error::Overloaded),
            Answer::Failed => return Err(Error::Unconfirmed),
            Answer::Direct => {
                self.counters.direct.fetch_add(1, Ordering::Relaxed);
            }
            _ => (),
        }
        channel.sequence += 1;
        if channel.sequence < QUERIES {
            self.idle.lock().push(channel);
        }
        Ok(reply.answer)
    }
}
