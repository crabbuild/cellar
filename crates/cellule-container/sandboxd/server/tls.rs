// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Terminate private TLS at the CLI boundary. The node itself always listens
//! on numeric loopback and independently authenticates every HTTP request.
use anyhow::{ensure, Context as _, Result};
use futures_util::{stream::FuturesUnordered, StreamExt};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{copy, split, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

pub(super) struct Front {
    listener: TcpListener,
    tls: TlsAcceptor,
}

impl Front {
    pub(super) async fn from_env() -> Result<Option<Self>> {
        let Some(bind) = std::env::var_os("CELLULE_SANDBOX_TLS_BIND") else {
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
        let cert =
            std::env::var_os("CELLULE_SANDBOX_TLS_CERT_FILE").context("missing TLS chain")?;
        let key = std::env::var_os("CELLULE_SANDBOX_TLS_KEY_FILE").context("missing TLS key")?;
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

    pub(super) async fn run(self, local: SocketAddr, stop: &CancellationToken) -> Result<()> {
        let mut connections = FuturesUnordered::new();
        let outcome = loop {
            cellule::asyncrt::select_biased! { "stop accepting before draining previously admitted clients";
                _=stop.cancelled()=>break Ok(()),
                _=connections.next(), if !connections.is_empty()=>{},
                incoming=self.listener.accept(), if connections.len()<64=>{
                    let (socket,_) = match incoming {
                        Ok(pair) => pair,
                        Err(error) => {
                            stop.cancel();
                            break Err(error.into());
                        }
                    };
                    let accept=self.tls.clone();
                    connections.push(async move {
                        let _=tokio::time::timeout(Duration::from_secs(120),forward(accept,socket,local)).await;
                    });
                }
            }
        };
        drop(self.listener);
        // Each connection keeps its original deadline throughout shutdown.
        while connections.next().await.is_some() {}
        outcome
    }
}

async fn forward(accept: TlsAcceptor, socket: TcpStream, local: SocketAddr) -> Result<()> {
    let client = tokio::time::timeout(Duration::from_secs(5), accept.accept(socket)).await??;
    let mut host = TcpStream::connect(local).await?;
    let (mut input, mut output) = split(client);
    let (mut reader, mut writer) = host.split();
    let request = async {
        copy(&mut input, &mut writer).await?;
        writer.shutdown().await
    };
    let mut response = Box::pin(async {
        copy(&mut reader, &mut output).await?;
        output.shutdown().await
    });
    // A client can half-close its request and still expect a response.
    // Once the node closes its response, an idle client cannot delay exit.
    cellule::asyncrt::select_biased! { "finish returning the response before reading further requests";
        result=&mut response=>result?,
        result=request=>{
            result?;
            response.await?;
        },
    }
    Ok(())
}

#[cfg(test)]
#[path = "tls_tests.rs"]
mod tests;
