// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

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
    host: bool,
    #[cfg(unix)]
    port: EthernetPort,
    #[cfg(unix)]
    wake: Arc<Notify>,
}

#[cfg(unix)]
fn bind(network: Network, dir: &Path, host: bool) -> Result<Link> {
    let (local, remote) = if host {
        ("router", "guest")
    } else {
        ("guest", "router")
    };
    let socket = UnixDatagram::bind(dir.join(local))?;
    socket.set_nonblocking(true)?;
    let wake = Arc::new(Notify::new());
    Ok(Link {
        socket,
        peer: dir.join(remote),
        host,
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
        Ok(Some(bind(network, &port, true)?))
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
        cellule::asyncrt::try_blocking(move || bind(network, Path::new("port"), false))?
            .await?
            .map(Some)
    }
    #[cfg(not(unix))]
    {
        let _ = network;
        anyhow::bail!("isolated Ethernet requires a Unix host")
    }
}

#[cfg(unix)]
impl Link {
    async fn forward(self) -> Result<()> {
        let Self {
            socket,
            peer,
            host,
            port,
            wake,
        } = self;
        let socket = tokio::net::UnixDatagram::from_std(socket)?;
        let mut bytes = [0u8; MAX_FRAME + 1];
        let mut pending = false;
        loop {
            cellule::asyncrt::select_biased! {
                "bound the packet drain before polling the peer again";
                n=socket.recv(&mut bytes)=>port.send(&bytes[..n?])?,
                _=async { if !pending {wake.notified().await} }=>{
                    pending=true;
                    for _ in 0..16 {
                        let Some(packet)=port.try_receive() else {pending=false;break};
                        if let Err(error) = socket.send_to(&packet, &peer).await {
                            // The worker drops its socket before serializing the
                            // result. Late TCP replies then hit a stale Unix path.
                            // Retire only the host bridge. Pipes and wait status
                            // still decide whether this worker succeeded.
                            if host && error.kind() == std::io::ErrorKind::ConnectionRefused {
                                return Ok(());
                            }
                            return Err(error.into());
                        }
                    }
                },
            }
        }
    }
}

pub(super) async fn drive<T>(
    link: Option<Link>,
    job: impl Future<Output = Result<T>>,
) -> Result<T> {
    #[cfg(unix)]
    if let Some(link) = link {
        let mut job = std::pin::pin!(job);
        cellule::asyncrt::select_biased! {
            "stop forwarding at completion";
            result=&mut job=>return result,
            result=link.forward()=>result?,
        }
        return job.await;
    }
    #[cfg(not(unix))]
    let _ = link;
    job.await
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn late_frame_after_worker_disconnect_only_retires_host_bridge() -> Result<()> {
    for host in [true, false] {
        let scratch = tempfile::tempdir()?;
        let net = Network::default();
        let link = bind(net.clone(), scratch.path(), host)?;
        let sender = net.attach()?;
        let mut packet = [0; 64];
        packet[..6].copy_from_slice(&link.port.mac());
        packet[6..12].copy_from_slice(&sender.mac());
        drop(UnixDatagram::bind(&link.peer)?);
        sender.send(&packet)?;
        let result = link.forward().await;
        if host {
            result?;
        } else {
            let error = result.unwrap_err().downcast::<std::io::Error>()?;
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
        }
    }
    Ok(())
}
