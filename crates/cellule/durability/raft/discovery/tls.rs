// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One bounded request and optional reply per mutual TLS connection. Dial
//! addresses and certificate pins always come from the same catalog cut.
use super::RaftFocaTrustChange;
use bytes::Bytes;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const FRAME_RECEIVED: u8 = 1;
const FRAME_WITH_REPLY: u8 = 2;
const PROTOCOL: &[u8] = b"cellule-foca-1";
pub(super) const MAX_PACKET: usize = 8192 - 64 - 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Advertisement {
    pub(crate) address: SocketAddr,
    pub(crate) certificate: [u8; 32],
    pub(crate) bundle: [u8; 32],
    // The installed leaf was also preflighted against this set alone.
    pub(crate) verified_by: [u8; 32],
}

impl Advertisement {
    pub(crate) fn valid(&self) -> bool {
        self.address.port() != 0
            && !self.address.ip().is_unspecified()
            && !self.address.ip().is_multicast()
            && self.certificate != [0; 32]
            && self.bundle != [0; 32]
            && self.verified_by != [0; 32]
    }
}

/// Private discovery listener. Each managed node needs a distinct leaf
/// certificate valid for client and server authentication and for the
/// registered server name. Use a rotation handle to change credentials on a live boot.
#[derive(Clone)]
pub struct RaftFocaOptions {
    pub(super) observe_only: bool,
    pub(crate) bind: SocketAddr,
    pub(crate) advertise: Advertisement,
    identity: Arc<rustls::sign::SingleCertAndKey>,
    restricted: Option<Arc<RaftFocaOptions>>,
    client: Arc<rustls::ClientConfig>,
    server: Arc<rustls::ServerConfig>,
    #[cfg(test)]
    receipt_delay: std::time::Duration,
    pub(super) rotations:
        Option<Arc<parking_lot::Mutex<Option<tokio::sync::mpsc::Receiver<Rotation>>>>>,
}

impl std::fmt::Debug for RaftFocaOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftFocaOptions")
            .field("bind", &self.bind)
            .finish_non_exhaustive()
    }
}

impl RaftFocaOptions {
    /// Construct a separate TLS 1.3 listener with explicit fleet trust roots.
    pub fn new(
        bind: SocketAddr,
        advertise: SocketAddr,
        trust: Vec<CertificateDer<'static>>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=128).contains(&trust.len()) && (1..=16).contains(&chain.len()),
            "discovery certificate count"
        );
        let bundle = super::bundle::fingerprint(&trust)?;
        let advertise = Advertisement {
            bundle,
            verified_by: bundle,
            address: advertise,
            certificate: Sha256::digest(chain[0].as_ref()).into(),
        };
        anyhow::ensure!(
            bind.port() != 0 && advertise.valid(),
            "invalid discovery address"
        );
        let identity = rustls::sign::CertifiedKey::from_der(
            chain,
            key,
            &rustls::crypto::ring::default_provider(),
        )?;
        Self::build(bind, advertise, trust, Arc::new(identity.into()))
    }

    fn build(
        bind: SocketAddr,
        advertise: Advertisement,
        trust: Vec<CertificateDer<'static>>,
        identity: Arc<rustls::sign::SingleCertAndKey>,
    ) -> anyhow::Result<Self> {
        let (client, server) = mutual_tls(trust, identity.clone(), PROTOCOL)?;
        Ok(Self {
            bind,
            advertise,
            identity,
            restricted: None,
            client: Arc::new(client),
            server: Arc::new(server),
            #[cfg(test)]
            receipt_delay: std::time::Duration::ZERO,
            rotations: None,
            observe_only: false,
        })
    }

    /// Restart during a fleet rollover using both trust sets. Construct the
    /// base options with only the roots that must independently verify the leaf.
    pub fn with_overlap(mut self, change: &RaftFocaTrustChange) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.advertise.bundle == change.from || self.advertise.bundle == change.to,
            "unexpected discovery trust set"
        );
        let mut ad = self.advertise;
        ad.bundle = change.both;
        let mut joint = Self::build(self.bind, ad, change.overlap.clone(), self.identity.clone())?;
        joint.rotations = self.rotations.take();
        joint.restricted = Some(Arc::new(self));
        Ok(joint)
    }

    pub(super) async fn send(
        &self,
        destination: Advertisement,
        name: String,
        scope: [u8; 64],
        packet: Bytes,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        anyhow::ensure!(packet.len() <= MAX_PACKET, "oversized discovery frame");
        let tcp = TcpStream::connect(destination.address).await?;
        tcp.set_nodelay(true)?;
        let mut tls = tokio_rustls::TlsConnector::from(self.client.clone())
            .connect(ServerName::try_from(name)?, tcp)
            .await?;
        anyhow::ensure!(
            leaf(tls.get_ref().1)? == destination.certificate,
            "discovery destination mismatch"
        );
        tls.write_all(&scope).await?;
        tls.write_u16(u16::try_from(packet.len())?).await?;
        tls.write_all(&packet).await?;
        tls.flush().await?;
        // Exercise slow successful exchanges inside the real dial deadline.
        #[cfg(test)]
        if !self.receipt_delay.is_zero() {
            crate::asyncrt::sleep(self.receipt_delay).await;
        }
        // A completed write alone does not prove that the remote listener
        // accepted our client certificate or read the scoped frame. Let
        // the listener close first so dials do not retain ephemeral ports.
        read_receipt(&mut tls).await
    }

    pub(super) async fn receive(
        &self,
        tcp: TcpStream,
        scope: [u8; 64],
    ) -> anyhow::Result<([u8; 32], Vec<u8>, Receipt)> {
        tcp.set_nodelay(true)?;
        let mut tls = tokio_rustls::TlsAcceptor::from(self.server.clone())
            .accept(tcp)
            .await?;
        let source = leaf(tls.get_ref().1)?;
        let mut received = [0; 64];
        tls.read_exact(&mut received).await?;
        anyhow::ensure!(received == scope, "foreign discovery scope");
        let len = usize::from(tls.read_u16().await?);
        anyhow::ensure!((1..=MAX_PACKET).contains(&len), "invalid discovery frame");
        let mut packet = vec![0; len];
        tls.read_exact(&mut packet).await?;
        Ok((source, packet, Receipt(tls)))
    }
}

// The request already binds the scope to this connection. A reply can
// never switch destinations or outlive the original inbound deadline.
#[derive(Debug)]
pub(super) struct Receipt(tokio_rustls::server::TlsStream<TcpStream>);

impl Receipt {
    pub(super) async fn finish(mut self, reply: Option<Bytes>) -> anyhow::Result<()> {
        if let Some(packet) = reply {
            anyhow::ensure!(
                (1..=MAX_PACKET).contains(&packet.len()),
                "invalid discovery reply"
            );
            self.0.write_u8(FRAME_WITH_REPLY).await?;
            self.0.write_u16(u16::try_from(packet.len())?).await?;
            self.0.write_all(&packet).await?;
        } else {
            self.0.write_u8(FRAME_RECEIVED).await?;
        }
        self.0.shutdown().await?;
        Ok(())
    }
}

pub(super) async fn read_receipt(
    mut tls: impl tokio::io::AsyncRead + Unpin,
) -> anyhow::Result<Option<Vec<u8>>> {
    let reply = match tls.read_u8().await? {
        FRAME_RECEIVED => None,
        FRAME_WITH_REPLY => {
            let len = usize::from(tls.read_u16().await?);
            anyhow::ensure!(
                (1..=MAX_PACKET).contains(&len),
                "invalid discovery reply length"
            );
            let mut packet = vec![0; len];
            tls.read_exact(&mut packet).await?;
            Some(packet)
        }
        _ => anyhow::bail!("invalid discovery frame receipt"),
    };
    anyhow::ensure!(
        tls.read(&mut [0; 1]).await? == 0,
        "trailing discovery reply"
    );
    Ok(reply)
}

pub(super) fn mutual_tls(
    trust: Vec<CertificateDer<'static>>,
    identity: Arc<rustls::sign::SingleCertAndKey>,
    protocol: &[u8],
) -> anyhow::Result<(rustls::ClientConfig, rustls::ServerConfig)> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in trust {
        roots.add(cert)?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let clients = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots.clone()),
        provider.clone(),
    )
    .build()?;
    let mut client = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots)
        .with_client_cert_resolver(identity.clone());
    client.alpn_protocols = vec![protocol.to_vec()];
    client.resumption = rustls::client::Resumption::disabled();
    let mut server = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_client_cert_verifier(clients)
        .with_cert_resolver(identity.clone());
    server.alpn_protocols = client.alpn_protocols.clone();
    Ok((client, server))
}

fn leaf(session: &rustls::CommonState) -> anyhow::Result<[u8; 32]> {
    anyhow::ensure!(
        session.alpn_protocol() == Some(PROTOCOL),
        "discovery protocol mismatch"
    );
    let cert = session
        .peer_certificates()
        .and_then(|chain| chain.first())
        .ok_or_else(|| anyhow::anyhow!("missing discovery certificate"))?;
    Ok(Sha256::digest(cert.as_ref()).into())
}

/// Issuer-facing handle for a single managed host. Keep CA signing keys
/// outside Cellule. Dropping the handle leaves the current identity active.
#[derive(Clone)]
pub struct RaftFocaRotation {
    bind: SocketAddr,
    address: SocketAddr,
    sender: tokio::sync::mpsc::Sender<Rotation>,
}

pub(super) struct Rotation {
    pub activate_unix_ms: u64,
    pub campaign: Option<([u8; 16], RaftFocaTrustChange)>,
    pub options: RaftFocaOptions,
    pub reply: tokio::sync::oneshot::Sender<anyhow::Result<u64>>,
}

impl RaftFocaOptions {
    /// Start with authenticated gossip and telemetry but leave endpoint and
    /// failure-probe prioritization entirely to the targeted directory.
    pub fn observe_only(mut self) -> Self {
        self.observe_only = true;
        self
    }

    /// Enable hot replacement before passing these options to one host.
    pub fn with_rotation(mut self) -> (Self, RaftFocaRotation) {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        self.rotations = Some(Arc::new(parking_lot::Mutex::new(Some(receiver))));
        let handle = RaftFocaRotation {
            bind: self.bind,
            address: self.advertise.address,
            sender,
        };
        (self, handle)
    }

    // Exercise both authentication roles, including the registered DNS name,
    // before retiring any working connections or publishing a new leaf pin.
    pub(crate) async fn preflight(&self, name: String) -> anyhow::Result<()> {
        if let Some(base) = &self.restricted {
            base.test_pair(name.clone()).await?;
        }
        self.test_pair(name).await
    }

    async fn test_pair(&self, name: String) -> anyhow::Result<()> {
        let (a, b) = tokio::io::duplex(16384);
        let client = tokio_rustls::TlsConnector::from(self.client.clone());
        let server = tokio_rustls::TlsAcceptor::from(self.server.clone());
        futures_util::try_join!(
            client.connect(ServerName::try_from(name)?, a),
            server.accept(b)
        )?;
        Ok(())
    }
}

impl RaftFocaRotation {
    #[cfg(test)]
    pub(super) async fn rotate_with_slow_receipts(
        &self,
        trust: Vec<CertificateDer<'static>>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> anyhow::Result<u64> {
        let mut options = RaftFocaOptions::new(self.bind, self.address, trust, chain, key)?;
        options.receipt_delay = std::time::Duration::from_millis(300);
        self.submit(0, options, None).await
    }

    /// Stage a fleet trust bundle and dual-role leaf. Returns the generation
    /// installed by the host, independent of quorum availability. Cancellation
    /// after submission does not revoke an in-flight catalog mutation.
    pub async fn rotate(
        &self,
        trust: Vec<CertificateDer<'static>>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> anyhow::Result<u64> {
        self.rotate_at(0, trust, chain, key).await
    }

    /// Stage credentials in memory for automatic activation at or after
    /// the specified Unix millisecond. Re-submit after a physical restart.
    /// The result confirms local installation, not remote convergence.
    pub async fn rotate_at(
        &self,
        activate_unix_ms: u64,
        trust: Vec<CertificateDer<'static>>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> anyhow::Result<u64> {
        let options = RaftFocaOptions::new(self.bind, self.address, trust, chain, key)?;
        self.submit(activate_unix_ms, options, None).await
    }

    /// Join a catalog-authorized root change. Stage only this host's new
    /// identity. The live owner installs the overlap, switches the leaf and
    /// retires old roots as the fleet acknowledges each step. Retry the same
    /// operation and leaf after a lost response or a managed restart.
    pub async fn roll_trust(
        &self,
        operation: [u8; 16],
        change: RaftFocaTrustChange,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> anyhow::Result<u64> {
        anyhow::ensure!(operation != [0; 16], "missing trust rollout operation");
        let options =
            RaftFocaOptions::new(self.bind, self.address, change.next.clone(), chain, key)?;
        self.submit(0, options, Some((operation, change))).await
    }

    async fn submit(
        &self,
        activate_unix_ms: u64,
        options: RaftFocaOptions,
        campaign: Option<([u8; 16], RaftFocaTrustChange)>,
    ) -> anyhow::Result<u64> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.sender
            .try_send(Rotation {
                activate_unix_ms,
                campaign,
                options,
                reply,
            })
            .map_err(|_| anyhow::anyhow!("discovery rotation unavailable or busy"))?;
        result.await?
    }
}
