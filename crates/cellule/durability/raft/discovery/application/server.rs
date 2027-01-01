// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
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
type Handler = dyn Fn(Stream) -> BoxFuture<'static, ()> + Send + Sync;

/// A bound application protocol served alongside one durable registration.
/// Each admitted stream is a single assignment. The handler must own its
/// work until completion, tolerate cancellation and check request permissions.
pub struct FleetServiceApplication {
    socket: TcpListener,
    tls: FleetServiceCredentials,
    protocol: NonZeroU16,
    ready: watch::Receiver<bool>,
    reads: Option<reads::Reads>,
    capacity: Arc<Semaphore>,
    drain: Duration,
    handler: Arc<Handler>,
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
            tls,
            protocol,
            ready,
            reads: None,
            capacity: Arc::new(Semaphore::new(usize::from(max_assignments.get()))),
            drain,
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

    pub(in crate::raft::discovery) fn shares_reads(&self) -> bool {
        self.reads.is_some()
    }

    pub(in crate::raft::discovery) fn validate(
        &self,
        address: SocketAddr,
        name: &str,
        discovery: [u8; 32],
    ) -> anyhow::Result<()> {
        ensure!(
            self.socket.local_addr()? == address,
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

    fn available(&self) -> bool {
        self.ready.has_changed().is_ok() && *self.ready.borrow()
    }

    // Keep protocol handlers and half-open handshakes in separate sets.
    // Dropping the listener cancels both, even during DNS-free TCP/TLS I/O.
    pub(in crate::raft::discovery) async fn run(
        self,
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
        let mut opening = FuturesUnordered::new();
        let mut active = FuturesUnordered::new();
        while !*stop.borrow() && stop.has_changed().is_ok() {
            asyncrt::select! {
                _ = stop.changed() => break,
                result = &mut gossip => { result?; break; },
                incoming = self.socket.accept(), if opening.len() < HANDSHAKES => {
                    let (tcp,_) = incoming?;
                    let end = asyncrt::mono_ms().saturating_add(LIMIT.as_millis() as u64);
                    opening.push(asyncrt::timeout_at(end,self.authorize(tcp,&catalog,&endpoint,end)));
                },
                Some(result) = opening.next(), if !opening.is_empty() => {
                    // A malformed, denied or stalled connection only loses
                    // its own slot. Never take down discovery or other calls.
                    if let Ok(Ok(Some((stream,permit,(deadline,wall_end))))) = result {
                        if *stop.borrow() || stop.has_changed().is_err() || !self.available() || asyncrt::mono_ms() >= deadline || asyncrt::wall_ms() as u64 >= wall_end {
                            continue;
                        }
                        let work = (self.handler)(stream);
                        active.push(async move {
                            let _permit = permit;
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
    ) -> anyhow::Result<Option<(Stream, OwnedSemaphorePermit, (u64, u64))>> {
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
        let Some(deadline) = current.deadline.filter(|&d| d > asyncrt::mono_ms()) else {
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
        stream.write_u8(ADMIT).await?;
        stream.flush().await?;
        ensure!(
            asyncrt::mono_ms() < end && (asyncrt::wall_ms() as u64) < current.wall_end,
            "service handshake expired"
        );
        Ok(Some((stream, permit, (end, current.wall_end))))
    }
}

async fn reject(
    mut stream: Stream,
    status: u8,
) -> anyhow::Result<Option<(Stream, OwnedSemaphorePermit, (u64, u64))>> {
    stream.write_u8(status).await?;
    stream.shutdown().await?;
    Ok(None)
}
