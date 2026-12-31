// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Direct, provisioned mTLS transport for the signed heartbeat protocol.
//! Gossip has no authority to select or replace the writer.
use super::tls;
use crate::{
    asyncrt,
    raft::fleet_catalog::{FleetCatalog, FleetCatalogError},
};
use anyhow::ensure;
use futures_util::{stream::FuturesUnordered, StreamExt};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

const ALPN: &[u8] = b"cellule-service-heartbeat-1";
const BUDGET: Duration = Duration::from_millis(2500);
pub(crate) const FRAME: usize = 2048;
const ACCEPTED: u8 = 1;
const REJECTED: u8 = 2;

/// Dedicated TLS credentials. Provision the writer and its publishers
/// under a private CA, with separate leaves from storage and application
/// traffic. Each boot must additionally sign its own renewals.
#[derive(Clone)]
pub struct FleetHeartbeatCredentials {
    client: Arc<rustls::ClientConfig>,
    server: Arc<rustls::ServerConfig>,
    pin: [u8; 32],
}

impl FleetHeartbeatCredentials {
    pub fn new(
        roots: Vec<CertificateDer<'static>>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> anyhow::Result<Self> {
        ensure!(
            (1..=128).contains(&roots.len()) && (1..=16).contains(&chain.len()),
            "heartbeat certificate count"
        );
        let pin = Sha256::digest(chain[0].as_ref()).into();
        let identity = rustls::sign::CertifiedKey::from_der(
            chain,
            key,
            &rustls::crypto::ring::default_provider(),
        )?;
        let (client, server) = tls::mutual_tls(roots, Arc::new(identity.into()), ALPN)?;
        Ok(Self {
            client: Arc::new(client),
            server: Arc::new(server),
            pin,
        })
    }

    pub fn fingerprint(&self) -> [u8; 32] {
        self.pin
    }
}

/// Immutable writer address and TLS identity. The same endpoint can be
/// rebound by a replacement process with a higher provisioned writer epoch.
#[derive(Clone)]
pub struct FleetHeartbeatRoute {
    address: SocketAddr,
    name: ServerName<'static>,
    pin: [u8; 32],
    tls: FleetHeartbeatCredentials,
    epoch: Option<std::num::NonZeroU64>,
    standbys: Vec<Self>,
}

impl FleetHeartbeatRoute {
    pub fn new(
        address: SocketAddr,
        server_name: String,
        writer_pin: [u8; 32],
        credentials: FleetHeartbeatCredentials,
    ) -> anyhow::Result<Self> {
        ensure!(
            address.port() != 0
                && !address.ip().is_unspecified()
                && !address.ip().is_multicast()
                && writer_pin != [0; 32]
                && writer_pin != credentials.pin,
            "invalid heartbeat writer"
        );
        Ok(Self {
            address,
            name: ServerName::try_from(server_name)?,
            pin: writer_pin,
            tls: credentials,
            epoch: None,
            standbys: Vec::new(),
        })
    }

    /// Pin the writer epoch before adding standbys. Each writer checks this
    /// value before accepting work. Use distinct epochs and identities.
    pub fn at_epoch(mut self, epoch: std::num::NonZeroU64) -> anyhow::Result<Self> {
        ensure!(
            self.standbys.is_empty() && self.epoch.is_none(),
            "heartbeat epoch already configured"
        );
        self.epoch = Some(epoch);
        Ok(self)
    }

    /// Preauthorize up to seven successors in increasing epoch order.
    /// A route without explicit epochs supports only the original single standby.
    pub fn with_standby(mut self, standby: Self) -> anyhow::Result<Self> {
        self.append(standby)?;
        Ok(self)
    }

    pub(crate) fn append(&mut self, standby: Self) -> anyhow::Result<()> {
        let tail = self.standbys.last().unwrap_or(self);
        let ordered = match (tail.epoch, standby.epoch) {
            (Some(left), Some(right)) => left < right,
            (None, None) => self.standbys.is_empty(),
            _ => false,
        };
        ensure!(
            ordered
                && self.standbys.len() < 7
                && standby.standbys.is_empty()
                && self.tls.pin == standby.tls.pin
                && std::iter::once(&*self)
                    .chain(self.standbys.iter())
                    .all(|r| r.address != standby.address && r.pin != standby.pin),
            "invalid heartbeat standby"
        );
        self.standbys.push(standby);
        Ok(())
    }

    pub(crate) fn candidates(&self) -> impl Iterator<Item = &Self> {
        std::iter::once(self).chain(self.standbys.iter())
    }

    pub(crate) fn writer(&self) -> ([u8; 32], Option<std::num::NonZeroU64>) {
        (self.pin, self.epoch)
    }

    async fn connect(&self) -> anyhow::Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let tcp = TcpStream::connect(self.address).await?;
        tcp.set_nodelay(true)?;
        let stream = TlsConnector::from(self.tls.client.clone())
            .connect(self.name.clone(), tcp)
            .await?;
        ensure!(
            peer(stream.get_ref().1) == Some(self.pin),
            "incorrect heartbeat writer"
        );
        Ok(stream)
    }

    pub(crate) async fn submit(&self, request: &[u8]) -> anyhow::Result<bool> {
        ensure!((1..=FRAME).contains(&request.len()));
        let mut stream = self.connect().await?;
        stream.write_u16(request.len().try_into()?).await?;
        stream.write_all(request).await?;
        stream.flush().await?;
        match stream.read_u8().await? {
            ACCEPTED => Ok(true),
            REJECTED => Ok(false),
            _ => anyhow::bail!("unconfirmed heartbeat"),
        }
    }

    // Zero cannot be the length of a submission. A preview has its own
    // bounded request and response, never a one-byte publication receipt.
    pub(crate) async fn preview(&self, request: &[u8]) -> Result<Vec<u8>, FleetCatalogError> {
        let exchange = async {
            ensure!((1..=FRAME).contains(&request.len()));
            let mut stream = self.connect().await?;
            stream.write_u16(0).await?;
            stream.write_u16(request.len().try_into()?).await?;
            stream.write_all(request).await?;
            stream.flush().await?;
            let length = stream.read_u16().await?;
            match length {
                0 => return Ok(Err(FleetCatalogError::Conflict)),
                u16::MAX => return Ok(Err(FleetCatalogError::Limit)),
                _ => (),
            }
            ensure!(usize::from(length) <= FRAME);
            let mut response = vec![0; usize::from(length)];
            stream.read_exact(&mut response).await?;
            Ok::<_, anyhow::Error>(Ok(response))
        };
        asyncrt::timeout(BUDGET, exchange)
            .await
            .map_err(|_| FleetCatalogError::Unconfirmed)?
            .map_err(|_| FleetCatalogError::Unconfirmed)?
    }
}

fn peer(session: &rustls::CommonState) -> Option<[u8; 32]> {
    if session.alpn_protocol() != Some(ALPN) {
        return None;
    }
    Some(Sha256::digest(session.peer_certificates()?.first()?.as_ref()).into())
}

impl FleetCatalog {
    /// Serve a bounded number of one-shot publisher requests. Dropping this
    /// future or closing the stop channel cancels all uncompleted requests.
    /// Publishers must reconcile ambiguous writes against S3.
    pub async fn serve_heartbeat_batches(
        &self,
        listener: TcpListener,
        tls: FleetHeartbeatCredentials,
        mut stop: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        ensure!(self.is_batch_writer(), "local heartbeat writer required");
        self.service_domain()
            .run(async {
                let mut calls = FuturesUnordered::new();
                while !*stop.borrow() && stop.has_changed().is_ok() {
                    asyncrt::select! {
                        _ = stop.changed() => break,
                        accepted = listener.accept(), if calls.len() < 128 => {
                            let (tcp, _) = accepted?;
                            calls.push(asyncrt::timeout(BUDGET, self.serve_heartbeat(tcp, &tls)));
                        },
                        Some(_) = calls.next(), if !calls.is_empty() => (),
                    }
                }
                Ok::<_, anyhow::Error>(())
            })
            .await?
    }

    async fn serve_heartbeat(
        &self,
        tcp: TcpStream,
        tls: &FleetHeartbeatCredentials,
    ) -> anyhow::Result<()> {
        tcp.set_nodelay(true)?;
        let mut stream = TlsAcceptor::from(tls.server.clone()).accept(tcp).await?;
        ensure!(
            peer(stream.get_ref().1).is_some_and(|pin| pin != tls.pin),
            "heartbeat publisher identity"
        );
        let prefix = stream.read_u16().await?;
        let preview = prefix == 0;
        let length = usize::from(if preview {
            stream.read_u16().await?
        } else {
            prefix
        });
        ensure!((1..=FRAME).contains(&length));
        let mut request = vec![0; length];
        stream.read_exact(&mut request).await?;
        let catalog = self.owned_client(self.service_domain());
        if preview {
            match catalog.receive_heartbeat_preview(&request).await {
                Ok(bytes) => {
                    ensure!((1..=FRAME).contains(&bytes.len()));
                    stream.write_u16(bytes.len().try_into()?).await?;
                    stream.write_all(&bytes).await?;
                }
                Err(FleetCatalogError::Limit) => stream.write_u16(u16::MAX).await?,
                Err(FleetCatalogError::Conflict) => stream.write_u16(0).await?,
                Err(_) => return Ok(()),
            }
            stream.flush().await?;
            return Ok(());
        }
        let code = match catalog.receive_heartbeat(&request).await {
            Ok(()) => ACCEPTED,
            Err(
                FleetCatalogError::Conflict
                | FleetCatalogError::Limit
                | FleetCatalogError::Refused(_),
            ) => REJECTED,
            Err(_) => return Ok(()),
        };
        stream.write_u8(code).await?;
        stream.flush().await?;
        Ok(())
    }
}
