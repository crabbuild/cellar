// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use rustls::pki_types::{PrivatePkcs8KeyDer, ServerName};
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn tls_forwards_a_response_after_listener_shutdown() -> Result<()> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.cert.der().clone()],
            PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        )?;
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.cert.der().clone())?;
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let front = Front {
        listener: TcpListener::bind("127.0.0.1:0").await?,
        tls: Arc::new(tls).into(),
    };
    let address = front.address()?;
    let upstream = TcpListener::bind("127.0.0.1:0").await?;
    let stop = CancellationToken::new();
    let serve = front.run(upstream.local_addr()?, &stop);
    let client = async {
        let mut stream = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(
                ServerName::try_from("localhost")?,
                TcpStream::connect(address).await?,
            )
            .await?;
        stream.write_all(b"save").await?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await?;
        assert_eq!(response, b"committed");
        Ok::<_, anyhow::Error>(())
    };
    let node = async {
        let (mut stream, _) = upstream.accept().await?;
        let mut request = [0; 4];
        stream.read_exact(&mut request).await?;
        assert_eq!(&request, b"save");
        stop.cancel();
        // The TLS proxy must be draining while the node is still busy.
        tokio::task::yield_now().await;
        assert!(TcpStream::connect(address).await.is_err());
        stream.write_all(b"committed").await?;
        stream.shutdown().await?;
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        futures_util::future::try_join3(serve, client, node),
    )
    .await??;
    Ok(())
}
