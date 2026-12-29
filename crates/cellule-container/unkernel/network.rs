// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A bounded, process-local Ethernet switch. One Network is one trust domain.
use anyhow::{ensure, Result};
use bytes::Bytes;
use std::{
    collections::HashMap,
    sync::{mpsc, Arc, Mutex},
};
use tokio::sync::Notify;

pub(super) const MAX_FRAME: usize = 2048;

type Address = [u8; 6];

#[derive(Default)]
struct Switch {
    next: u32,
    peers: HashMap<Address, Peer>,
}

struct Peer {
    tx: mpsc::SyncSender<Bytes>,
    wake: Option<Arc<Notify>>,
}

/// An isolated Ethernet segment. Clones share the same switch. Attach a host
/// port to supply a gateway, or leave it private for guest-to-guest traffic.
#[derive(Clone, Default)]
pub struct Network(Arc<Mutex<Switch>>);

/// One nonblocking Ethernet endpoint. Dropping it disconnects the port.
pub struct EthernetPort {
    network: Network,
    mac: Address,
    rx: mpsc::Receiver<Bytes>,
}

impl Network {
    /// Attach a port with a unique locally administered unicast address.
    pub fn attach(&self) -> Result<EthernetPort> {
        self.attach_inner(None)
    }

    pub(super) fn attach_router(&self, wake: Arc<Notify>) -> Result<EthernetPort> {
        self.attach_inner(Some(wake))
    }

    fn attach_inner(&self, wake: Option<Arc<Notify>>) -> Result<EthernetPort> {
        let mut switch = self.0.lock().unwrap();
        ensure!(switch.peers.len() < 64, "Ethernet port limit");
        switch.next = switch
            .next
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("Ethernet address space exhausted"))?;
        let [a, b, c, d] = switch.next.to_be_bytes();
        let mac = [2, 0, a, b, c, d];
        let (tx, rx) = mpsc::sync_channel(128);
        switch.peers.insert(mac, Peer { tx, wake });
        Ok(EthernetPort {
            network: self.clone(),
            mac,
            rx,
        })
    }
}

impl EthernetPort {
    /// The assigned MAC address.
    pub fn mac(&self) -> [u8; 6] {
        self.mac
    }

    /// Send a frame without a trailing FCS. Unknown unicast and packets to
    /// saturated receivers are dropped. Source address spoofing is rejected.
    pub fn send(&self, frame: &[u8]) -> Result<()> {
        ensure!(
            (14..=MAX_FRAME).contains(&frame.len()) && frame[6..12] == self.mac,
            "invalid Ethernet frame"
        );
        let switch = self.network.0.lock().unwrap();
        let packet = Bytes::copy_from_slice(frame);
        for (mac, peer) in &switch.peers {
            if *mac != self.mac
                && (frame[0] & 1 != 0 || *mac == frame[..6])
                && peer.tx.try_send(packet.clone()).is_ok()
            {
                if let Some(wake) = &peer.wake {
                    wake.notify_one();
                }
            }
        }
        Ok(())
    }

    /// Poll one complete frame without blocking.
    pub fn try_receive(&self) -> Option<Bytes> {
        self.rx.try_recv().ok()
    }
}

impl Drop for EthernetPort {
    fn drop(&mut self) {
        self.network.0.lock().unwrap().peers.remove(&self.mac);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn router_wakes_only_for_its_own_queued_frames() -> Result<()> {
        use futures_util::FutureExt;
        let net = Network::default();
        let wake = Arc::new(Notify::new());
        let router = net.attach_router(wake.clone())?;
        let guest = net.attach()?;
        let mut frame = [0; 64];
        frame[6..12].copy_from_slice(&guest.mac());
        guest.send(&frame)?;
        assert!(wake.notified().now_or_never().is_none());
        frame[..6].copy_from_slice(&router.mac());
        guest.send(&frame)?;
        assert!(wake.notified().now_or_never().is_some());
        assert_eq!(router.try_receive().as_deref(), Some(frame.as_slice()));
        assert!(wake.notified().now_or_never().is_none());
        Ok(())
    }

    #[test]
    fn switch_isolates_segments_and_bounds_queues() -> Result<()> {
        let net = Network::default();
        let a = net.attach()?;
        let b = net.attach()?;
        let c = net.attach()?;
        let isolated = Network::default().attach()?;
        let mut frame = [0; 64];
        frame[..6].copy_from_slice(&b.mac());
        frame[6..12].copy_from_slice(&a.mac());
        assert!(b.send(&frame).is_err());
        a.send(&frame)?;
        assert_eq!(b.try_receive().as_deref(), Some(frame.as_slice()));
        assert!(c.try_receive().is_none());
        frame[..6].fill(255);
        for _ in 0..200 {
            a.send(&frame)?;
        }
        assert_eq!(std::iter::from_fn(|| b.try_receive()).count(), 128);
        assert!(c.try_receive().is_some());
        assert!(isolated.try_receive().is_none() && a.try_receive().is_none());
        assert!(a.send(&[]).is_err());
        drop(c);
        assert_eq!(net.0.lock().unwrap().peers.len(), 2);
        Ok(())
    }
}
