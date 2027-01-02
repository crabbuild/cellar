// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::discovery::ServiceIngress;
use cellule_logic::consensus::{NodeId, ProcessGeneration, ProposalId};
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt};
use std::{future::Future, net::SocketAddr, num::NonZeroU16};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{watch, OwnedSemaphorePermit, Semaphore},
};
use tokio_rustls::{server::TlsStream, TlsAcceptor};

const HANDSHAKES: usize = 32;

type Stream = TlsStream<TcpStream>;
type Install =
    Box<dyn FnOnce(FleetServiceEndpoint) -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync>;
type Handler = dyn Fn(Stream) -> BoxFuture<'static, ()> + Send + Sync;

struct Assignment {
    stream: Stream,
    capacity: OwnedSemaphorePermit,
    ingress: Option<crate::actor::PublicRequestGuard>,
    deadline: u64,
    wall_end: u64,
}

/// A bound application protocol served alongside one durable registration.
/// Each admitted stream is a single assignment. The handler must own its
/// work until completion, tolerate cancellation and check request permissions.
pub struct FleetServiceApplication {
    socket: TcpListener,
    advertised_ip: Option<std::net::IpAddr>,
    tls: FleetServiceCredentials,
    protocol: NonZeroU16,
    ready: watch::Receiver<bool>,
    ingress: Option<Arc<dyn ServiceIngress>>,
    reads: Option<reads::Reads>,
    capacity: Arc<Semaphore>,
    drain: Duration,
    handler: Arc<Handler>,
    install: Option<Install>,
}

impl FleetServiceApplication {
    /// Signal readiness only after the application can serve this protocol.
    /// False or a closed sender refuses new work. Graceful listener stop
    /// cancels handshakes and allows existing assignments the drain budget.
    pub fn new<F, Fut>(
        socket: TcpListener,
        tls: FleetServiceCredentials,
        protocol: NonZeroU16,
        ready: watch::Receiver<bool>,
        max_assignments: NonZeroU16,
        drain: Duration,
        handler: F,
    ) -> anyhow::Result<Self>
    where
        F: Fn(Stream) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        ensure!(
            (Duration::from_millis(1)..=Duration::from_secs(60)).contains(&drain),
            "application drain timeout"
        );
        Ok(Self {
            socket,
            advertised_ip: None,
            ingress: None,
            tls,
            protocol,
            ready,
            reads: None,
            capacity: Arc::new(Semaphore::new(usize::from(max_assignments.get()))),
            drain,
            install: None,
            handler: Arc::new(move |stream| Box::pin(handler(stream))),
        })
    }

    /// Group concurrent authority checks and remote batch renewal reads.
    /// Application checks collect for one millisecond per queue. Acknowledged
    /// remote renewals collect for four milliseconds within their own budget.
    pub fn with_shared_reads(mut self) -> Self {
        self.reads = Some(reads::Reads::default());
        self
    }

    /// The embedded builder may bind all interfaces and advertise one
    /// concrete address. The port must always be the actual bound port.
    pub(crate) fn advertise_ip(mut self, ip: std::net::IpAddr) -> anyhow::Result<Self> {
        let bound = self.socket.local_addr()?;
        ensure!(
            !ip.is_unspecified()
                && !ip.is_multicast()
                && ip.is_ipv4() == bound.is_ipv4()
                && (bound.ip().is_unspecified() || bound.ip() == ip),
            "invalid service advertisement"
        );
        self.advertised_ip = Some(ip);
        Ok(self)
    }

    pub(in crate::raft::discovery) fn shares_reads(&self) -> bool {
        self.reads.is_some()
    }

    pub(in crate::raft::discovery) fn validate(
        &self,
        address: SocketAddr,
        name: &str,
        discovery: [u8; 32],
    ) -> anyhow::Result<()> {
        let bound = self.socket.local_addr()?;
        ensure!(
            SocketAddr::new(self.advertised_ip.unwrap_or(bound.ip()), bound.port()) == address,
            "service application bind mismatch"
        );
        ensure!(
            self.tls.pin != discovery,
            "service requires a separate application leaf"
        );
        let cert = rustls::server::ParsedCertificate::try_from(self.tls.leaf.as_ref())?;
        rustls::client::verify_server_name(&cert, &rustls::pki_types::ServerName::try_from(name)?)?;
        Ok(())
    }

    pub(in crate::raft::discovery) fn pin(&self) -> [u8; 32] {
        self.tls.pin
    }

    pub(crate) fn with_ingress(mut self, ingress: Option<Arc<dyn ServiceIngress>>) -> Self {
        self.ingress = ingress;
        self
    }

    pub(crate) fn with_install(mut self, install: Install) -> Self {
        self.install = Some(install);
        self
    }

    fn available(&self) -> bool {
        self.service_ready() && self.ingress.as_ref().is_none_or(|node| node.ready())
    }

    fn service_ready(&self) -> bool {
        self.ready.has_changed().is_ok() && *self.ready.borrow()
    }

    // Keep protocol handlers and half-open handshakes in separate sets.
    // Dropping the listener cancels both, even during DNS-free TCP/TLS I/O.
    pub(in crate::raft::discovery) async fn run(
        mut self,
        catalog: &FleetCatalog,
        node: NodeId,
        boot: ProposalId,
        process: ProcessGeneration,
        mut stop: watch::Receiver<bool>,
        mut gossip: BoxFuture<'_, anyhow::Result<()>>,
    ) -> anyhow::Result<()> {
        let catalog = catalog.owned_client(catalog.service_domain());
        let endpoint = catalog
            .resolve_service(node, LIMIT)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing service application"))?;
        ensure!(
            endpoint.boot == boot
                && endpoint.process == process
                && endpoint.application_certificate == Some(self.pin()),
            "superseded service application"
        );
        if let Some(install) = self.install.take() {
            asyncrt::timeout(Duration::from_secs(30), install(endpoint.clone())).await??;
        }
        let mut opening = FuturesUnordered::new();
        let mut active = FuturesUnordered::new();
        let mut node_closed = match &self.ingress {
            Some(node) => node.closed(),
            None => Box::pin(std::future::pending()),
        };
        while !*stop.borrow() && stop.has_changed().is_ok() {
            asyncrt::select! {
                _ = stop.changed() => break,
                _ = &mut node_closed => break,
                result = &mut gossip => { result?; break; },
                incoming = self.socket.accept(), if opening.len() < HANDSHAKES => {
                    let (tcp,_) = incoming?;
                    let end = asyncrt::mono_ms().saturating_add(LIMIT.as_millis() as u64);
                    opening.push(asyncrt::timeout_at(end,self.authorize(tcp,&catalog,&endpoint,end)));
                },
                Some(result) = opening.next(), if !opening.is_empty() => {
                    // A malformed, denied or stalled connection only loses
                    // its own slot. Never take down discovery or other calls.
                    if let Ok(Ok(Some(assignment))) = result {
                        // A node drain occurring after admission waits for this
                        // guard. Only the service's own stop can cancel startup.
                        if *stop.borrow() || stop.has_changed().is_err() || !self.service_ready() || asyncrt::mono_ms() >= assignment.deadline || asyncrt::wall_ms() as u64 >= assignment.wall_end {
                            continue;
                        }
                        let work = (self.handler)(assignment.stream);
                        active.push(async move {
                            let _guards = (assignment.capacity,assignment.ingress);
                            work.await;
                        });
                    }
                },
                Some(()) = active.next(), if !active.is_empty() => (),
            }
        }
        drop(opening);
        drop(self.socket);
        drop(gossip);
        asyncrt::timeout(self.drain, async { while active.next().await.is_some() {} })
            .await
            .map_err(|_| anyhow::anyhow!("service application drain timed out"))
    }

    async fn authorize(
        &self,
        tcp: TcpStream,
        catalog: &FleetCatalog,
        endpoint: &FleetServiceEndpoint,
        end: u64,
    ) -> anyhow::Result<Option<Assignment>> {
        tcp.set_nodelay(true)?;
        let mut stream = TlsAcceptor::from(self.tls.server.clone())
            .accept(tcp)
            .await?;
        let caller = peer(stream.get_ref().1)
            .ok_or_else(|| anyhow::anyhow!("missing application identity"))?;
        ensure!(
            caller != self.pin() && caller != endpoint.discovery_certificate,
            "service TLS role mismatch"
        );
        let mut challenge = [0; 32];
        stream.read_exact(&mut challenge).await?;
        if !self.available() {
            return reject(stream, UNREADY).await;
        }
        stream.write_u8(READY).await?;
        stream
            .write_all(&proof(endpoint, challenge, self.protocol.get()))
            .await?;
        stream.flush().await?;
        ensure!(
            stream.read_u8().await? == START,
            "unconfirmed service proof"
        );
        // Slow or incompatible peers may occupy a handshake slot, never an
        // assignment slot while waiting for the client to verify its cut.
        let Ok(permit) = self.capacity.clone().try_acquire_owned() else {
            return reject(stream, BUSY).await;
        };
        // Never trust just the poller's cached cut. This independent turn
        // cannot contend with the listener's catalog turn or renew its trust.
        let reader = catalog.owned_client(catalog.service_domain());
        let generation = reader.service_read_status().generation;
        let current = reads::status(
            self.reads.as_ref(),
            reads::Phase::Admit(caller),
            &reader,
            endpoint.node,
            LIMIT,
        )
        .await?;
        let Some(current) = current.filter(|row| successor(endpoint, &row.endpoint)) else {
            return reject(stream, DENIED).await;
        };
        if !crate::bucket::CatalogPurpose::ServerAdmit
            .during(reader.allows_service_caller(&current, caller))
            .await?
            || reader.service_read_status().generation != generation
        {
            return reject(stream, DENIED).await;
        }
        let Some(deadline) = current.live_deadline() else {
            return reject(stream, EXPIRED).await;
        };
        let end = end.min(deadline);
        if !self.available() {
            return reject(stream, UNREADY).await;
        }
        ensure!(
            asyncrt::mono_ms() < end && (asyncrt::wall_ms() as u64) < current.wall_end,
            "service handshake expired"
        );
        // Count this exact stream before the client can send application data.
        // The guard also covers transmission failure and handler cancellation.
        let ingress = if let Some(node) = &self.ingress {
            let Some(guard) = node.admit() else {
                return reject(stream, UNREADY).await;
            };
            Some(guard)
        } else {
            None
        };
        stream.write_u8(ADMIT).await?;
        stream.flush().await?;
        ensure!(
            asyncrt::mono_ms() < end && (asyncrt::wall_ms() as u64) < current.wall_end,
            "service handshake expired"
        );
        Ok(Some(Assignment {
            stream,
            capacity: permit,
            ingress,
            deadline: end,
            wall_end: current.wall_end,
        }))
    }
}

async fn reject(mut stream: Stream, status: u8) -> anyhow::Result<Option<Assignment>> {
    stream.write_u8(status).await?;
    stream.shutdown().await?;
    Ok(None)
}
