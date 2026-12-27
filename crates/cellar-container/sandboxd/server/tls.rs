// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Terminate private TLS at the CLI boundary. The node itself always listens
//! on numeric loopback and independently authenticates every HTTP request.
use anyhow::{ensure, Context as _, Result};
use futures_util::{stream::FuturesUnordered, StreamExt};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

pub(super) struct Front {
    listener: TcpListener,
    tls: TlsAcceptor,
}

impl Front {
    pub(super) async fn from_env() -> Result<Option<Self>> {
        let Some(bind) = std::env::var_os("CELLAR_SANDBOX_TLS_BIND") else {
            return Ok(None);
        };
        let address: SocketAddr = bind.to_str().context("invalid bind")?.parse()?;
        ensure!(
            address.ip().is_loopback()
                || match address.ip() {
                    std::net::IpAddr::V4(v) => v.is_private(),
                    std::net::IpAddr::V6(v) => v.is_unique_local() && v.to_ipv4_mapped().is_none(),
                },
            "private TLS bind required"
        );
        let cert = std::env::var_os("CELLAR_SANDBOX_TLS_CERT_FILE").context("missing TLS chain")?;
        let key = std::env::var_os("CELLAR_SANDBOX_TLS_KEY_FILE").context("missing TLS key")?;
        let certificates = CertificateDer::pem_file_iter(cert)?.collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_file(key)?;
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(certificates, key)?;
        let listener = TcpListener::bind(address).await?;
        Ok(Some(Self {
            listener,
            tls: Arc::new(config).into(),
        }))
    }

    pub(super) fn address(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    pub(super) async fn run(self, local: SocketAddr) -> Result<()> {
        let mut connections = FuturesUnordered::new();
        loop {
            cellar::asyncrt::select_biased! { "reap finished clients before admitting additional connections";
                _=connections.next(), if !connections.is_empty()=>{},
                incoming=self.listener.accept(), if connections.len()<64=>{
                    let (socket,_)=incoming?;
                    let accept=self.tls.clone();
                    connections.push(async move {
                        let proxy=async move{
                            let mut client=tokio::time::timeout(Duration::from_secs(5),accept.accept(socket)).await??;
                            let mut host=TcpStream::connect(local).await?;
                            tokio::io::copy_bidirectional(&mut client,&mut host).await?;
                            Ok::<_,anyhow::Error>(())
                        };
                        let _=tokio::time::timeout(Duration::from_secs(120),proxy).await;
                    });
                }
            }
        }
    }
}
