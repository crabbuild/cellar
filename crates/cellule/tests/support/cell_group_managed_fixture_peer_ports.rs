// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Address history for physical peers simulated on one loopback interface.
//! A stopped peer can remain authenticated in the directory. Its assigned
//! ports must not become another logical node's endpoints. Advertised
//! listeners remain owned and closed by the actual node.

use super::*;
use cellule::raft::hosting::NodeRaftListeners;
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    net::Ipv4Addr,
    sync::{atomic::AtomicUsize, Mutex},
};
use tokio::net::{TcpListener, TcpSocket};

// Hold one non-listening marker per block below the default macOS and Linux
// ephemeral ranges. Other fixtures, including separate processes, skip a
// claimed block even while every advertised listener is suspended. The last
// fixture clone releases the markers. Unrelated applications can still
// occupy a published address, in which case resume must fail.
#[derive(Default)]
struct DiscoveryBlocks {
    offset: u16,
    markers: Vec<TcpSocket>,
}

impl DiscoveryBlocks {
    fn next(&mut self) -> io::Result<u16> {
        const BLOCK: u16 = 64;
        const FIRST: u16 = 11_000;
        const END: u16 = 31_000;
        while self.offset < END - FIRST {
            let port = FIRST + self.offset;
            if self.offset.is_multiple_of(BLOCK) {
                let marker = TcpSocket::new_v4()?;
                marker.set_reuseaddr(false)?;
                match marker.bind((Ipv4Addr::LOCALHOST, port).into()) {
                    Ok(()) => self.markers.push(marker),
                    Err(error) if error.kind() == ErrorKind::AddrInUse => {
                        self.offset += BLOCK;
                        continue;
                    }
                    Err(error) => return Err(error),
                }
                self.offset += 1;
                continue;
            }
            self.offset += 1;
            return Ok(port);
        }
        Err(io::Error::new(
            ErrorKind::AddrNotAvailable,
            "fixture discovery ports exhausted",
        ))
    }
}

#[derive(Default)]
pub(crate) struct PeerPorts {
    owners: Mutex<BTreeMap<u16, NodeId>>,
    rejected: AtomicUsize,
    discovery: Mutex<DiscoveryBlocks>,
}

impl PeerPorts {
    pub(crate) async fn discovery_listener(&self) -> io::Result<TcpListener> {
        // Only pre-publication allocation can choose a different port.
        loop {
            let port = self
                .discovery
                .lock()
                .map_err(|_| io::Error::other("fixture discovery ports poisoned"))?
                .next()?;
            match TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
                Err(error) if error.kind() == ErrorKind::AddrInUse => continue,
                result => return result,
            }
        }
    }

    pub(super) fn rejections(&self) -> usize {
        self.rejected.load(Ordering::Relaxed)
    }

    pub(super) async fn bind(
        &self,
        node: NodeId,
        candidate: Option<TcpListener>,
    ) -> std::io::Result<NodeRaftListeners> {
        Ok(NodeRaftListeners {
            control: self.one(node, candidate).await?,
            data: self.one(node, None).await?,
            query: self.one(node, None).await?,
        })
    }

    async fn one(
        &self,
        node: NodeId,
        mut candidate: Option<TcpListener>,
    ) -> std::io::Result<TcpListener> {
        // This bounds pre-boot address selection, before any publication. It
        // does not retry a boot/command or extend an invocation's deadline.
        for _ in 0..64 {
            let listener = match candidate.take() {
                Some(listener) => listener,
                None => TcpListener::bind("127.0.0.1:0").await?,
            };
            let address = listener.local_addr()?;
            if address.ip() != std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST) {
                return Err(std::io::Error::other("fixture peer must use IPv4 loopback"));
            }
            // The one-interface u16 port space also bounds retained metadata.
            let foreign = {
                let mut owners = self
                    .owners
                    .lock()
                    .map_err(|_| std::io::Error::other("fixture peer port history poisoned"))?;
                *owners.entry(address.port()).or_insert(node) != node
            };
            if foreign {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                drop(listener);
                continue;
            }
            return Ok(listener);
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "fixture peer port selection exhausted",
        ))
    }
}
