// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Mirror just two Ethernet ports across a private per-process socket.
//! The router attaches first on each side. All routing stays in the parent.
use super::super::Network;
use anyhow::Result;
use std::{future::Future, path::Path};

#[cfg(unix)]
use super::super::{network::MAX_FRAME, EthernetPort};
#[cfg(unix)]
use std::{os::unix::net::UnixDatagram, path::PathBuf, sync::Arc};
#[cfg(unix)]
use tokio::sync::Notify;

pub(super) struct Link {
    #[cfg(unix)]
    socket: UnixDatagram,
    #[cfg(unix)]
    peer: PathBuf,
    #[cfg(unix)]
    port: EthernetPort,
    #[cfg(unix)]
    wake: Arc<Notify>,
}

#[cfg(unix)]
fn bind(network: Network, dir: &Path, local: &str, remote: &str) -> Result<Link> {
    let socket = UnixDatagram::bind(dir.join(local))?;
    socket.set_nonblocking(true)?;
    let wake = Arc::new(Notify::new());
    Ok(Link {
        socket,
        peer: dir.join(remote),
        port: network.attach_router(wake.clone())?,
        wake,
    })
}

pub(super) fn bind_host(network: Option<Network>, dir: &Path) -> Result<Option<Link>> {
    let Some(network) = network else {
        return Ok(None);
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        // Ephemeral IPC inside Guard's private scratch directory. Only
        // this subdirectory is shared with the namespace launcher.
        let port = dir.join("port");
        std::fs::DirBuilder::new().mode(0o700).create(&port)?;
        Ok(Some(bind(network, &port, "router", "guest")?))
    }
    #[cfg(not(unix))]
    {
        let _ = (network, dir);
        anyhow::bail!("isolated Ethernet requires a Unix host")
    }
}

pub(super) async fn bind_guest(network: Option<Network>) -> Result<Option<Link>> {
    let Some(network) = network else {
        return Ok(None);
    };
    #[cfg(unix)]
    {
        cellar::asyncrt::try_blocking(move || bind(network, Path::new("port"), "guest", "router"))?
            .await?
            .map(Some)
    }
    #[cfg(not(unix))]
    {
        let _ = network;
        anyhow::bail!("isolated Ethernet requires a Unix host")
    }
}

pub(super) async fn drive<T>(
    link: Option<Link>,
    job: impl Future<Output = Result<T>>,
) -> Result<T> {
    #[cfg(unix)]
    if let Some(Link {
        socket,
        peer,
        port,
        wake,
    }) = link
    {
        let socket = tokio::net::UnixDatagram::from_std(socket)?;
        let pump = async move {
            let mut bytes = [0u8; MAX_FRAME + 1];
            let mut pending = false;
            loop {
                cellar::asyncrt::select_biased! {
                    "bound the packet drain before polling the peer again";
                    n=socket.recv(&mut bytes)=>port.send(&bytes[..n?])?,
                    _=async { if !pending {wake.notified().await} }=>{
                        pending=true;
                        for _ in 0..16 {
                            let Some(packet)=port.try_receive() else {pending=false;break};
                            socket.send_to(&packet,&peer).await?;
                        }
                    },
                }
            }
        };
        return cellar::asyncrt::select_biased! {
            "stop forwarding at completion";
            result=job=>result,
            error=pump=>error,
        };
    }
    #[cfg(not(unix))]
    let _ = link;
    job.await
}
