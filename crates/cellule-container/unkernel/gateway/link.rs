// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One isolated Ethernet link per job. Only validated TCP and ARP frames enter
//! the IP stack. Local services and datagrams share the same checksum checks.
use super::{EthernetPort, GUEST, ROUTER};
use anyhow::Result;
use bytes::Bytes;
use smoltcp::{
    phy::{self, ChecksumCapabilities, DeviceCapabilities},
    time::Instant,
    wire::{
        EthernetAddress, EthernetFrame, EthernetProtocol, IpProtocol, Ipv4Packet, Ipv4Repr,
        TcpControl, TcpPacket, TcpRepr, UdpPacket, UdpRepr,
    },
};
use std::net::{Ipv4Addr, SocketAddrV4};

pub(super) const MAX_UDP: usize = 1472;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Route {
    pub mac: EthernetAddress,
    pub port: u16,
    pub remote: SocketAddrV4,
}

pub(super) enum Input<'a> {
    Arp,
    Dhcp(EthernetAddress, &'a [u8]),
    Udp(Route, &'a [u8]),
    Tcp(Route, bool),
}

// Linux can hand off partial TCP/UDP checksums on this private virtual
// link. No raw guest packet leaves it. The host socket stack computes new
// checksums upstream and smoltcp computes checksums toward the guest.
fn checksums() -> ChecksumCapabilities {
    let mut caps = ChecksumCapabilities::default();
    caps.tcp = phy::Checksum::Tx;
    caps.udp = phy::Checksum::Tx;
    caps
}

pub(super) fn parse(frame: &[u8]) -> Option<Input<'_>> {
    let eth = EthernetFrame::new_checked(frame).ok()?;
    match eth.ethertype() {
        EthernetProtocol::Arp => return Some(Input::Arp),
        EthernetProtocol::Ipv4 => {}
        _ => return None,
    }
    let caps = checksums();
    let packet = Ipv4Packet::new_checked(eth.payload()).ok()?;
    // Keep the gateway's packet boundary even if another dependency enables
    // smoltcp's IPv4 reassembly feature through Cargo feature unification.
    if packet.more_frags() || packet.frag_offset() != 0 || packet.total_len() > 1500 {
        return None;
    }
    let ip = Ipv4Repr::parse(&packet, &caps).ok()?;
    if ip.hop_limit == 0 {
        return None;
    }
    let src = ip.src_addr.into();
    let dst = ip.dst_addr.into();
    let route = |port, remote| Route {
        mac: eth.src_addr(),
        port,
        remote: SocketAddrV4::new(ip.dst_addr, remote),
    };
    match ip.next_header {
        IpProtocol::Udp => {
            let udp = UdpPacket::new_checked(packet.payload()).ok()?;
            let header = UdpRepr::parse(&udp, &src, &dst, &caps).ok()?;
            if header.src_port == 68
                && header.dst_port == 67
                && (ip.src_addr.is_unspecified() || ip.src_addr == GUEST)
                && (ip.dst_addr.is_broadcast() || ip.dst_addr == ROUTER)
            {
                return Some(Input::Dhcp(eth.src_addr(), udp.payload()));
            }
            if ip.src_addr != GUEST || header.src_port == 0 {
                return None;
            }
            Some(Input::Udp(
                route(header.src_port, header.dst_port),
                udp.payload(),
            ))
        }
        IpProtocol::Tcp if ip.src_addr == GUEST => {
            let tcp = TcpPacket::new_checked(packet.payload()).ok()?;
            let header = TcpRepr::parse(&tcp, &src, &dst, &caps).ok()?;
            Some(Input::Tcp(
                route(header.src_port, header.dst_port),
                header.control == TcpControl::Syn && header.ack_number.is_none(),
            ))
        }
        _ => None,
    }
}

pub(super) struct Link {
    port: EthernetPort,
    pub input: Option<Bytes>,
    failed: bool,
}

impl Link {
    pub fn new(port: EthernetPort) -> Self {
        Self {
            port,
            input: None,
            failed: false,
        }
    }

    pub fn mac(&self) -> EthernetAddress {
        EthernetAddress(self.port.mac())
    }

    pub fn receive(&self) -> Option<Bytes> {
        self.port.try_receive()
    }

    pub fn check(&self) -> Result<()> {
        anyhow::ensure!(!self.failed, "gateway Ethernet transmission failed");
        Ok(())
    }

    pub fn reply(&self, route: Route, data: &[u8], broadcast: bool) -> Result<()> {
        anyhow::ensure!(data.len() <= MAX_UDP, "UDP payload exceeds guest MTU");
        let caps = checksums();
        let mut bytes = vec![0; 14 + 20 + 8 + data.len()];
        let mut frame = EthernetFrame::new_unchecked(&mut bytes[..]);
        frame.set_src_addr(self.mac());
        frame.set_dst_addr(if broadcast {
            EthernetAddress::BROADCAST
        } else {
            route.mac
        });
        frame.set_ethertype(EthernetProtocol::Ipv4);
        let repr = Ipv4Repr {
            src_addr: *route.remote.ip(),
            dst_addr: if broadcast {
                Ipv4Addr::BROADCAST
            } else {
                GUEST
            },
            next_header: IpProtocol::Udp,
            payload_len: data.len() + 8,
            hop_limit: 64,
        };
        let mut ip = Ipv4Packet::new_unchecked(frame.payload_mut());
        repr.emit(&mut ip, &caps);
        let udp = UdpRepr {
            src_port: route.remote.port(),
            dst_port: route.port,
        };
        udp.emit(
            &mut UdpPacket::new_unchecked(ip.payload_mut()),
            &repr.src_addr.into(),
            &repr.dst_addr.into(),
            data.len(),
            |buf| buf.copy_from_slice(data),
            &caps,
        );
        self.port.send(&bytes)
    }
}

pub(super) struct Rx(Bytes);

pub(super) struct Tx<'a>(&'a mut Link);

impl phy::Device for Link {
    type RxToken<'a> = Rx;
    type TxToken<'a> = Tx<'a>;

    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.medium = phy::Medium::Ethernet;
        caps.checksum = checksums();
        caps.max_transmission_unit = 1514;
        caps
    }

    fn receive(&mut self, _: Instant) -> Option<(Rx, Tx<'_>)> {
        let data = self.input.take()?;
        Some((Rx(data), Tx(self)))
    }

    fn transmit(&mut self, _: Instant) -> Option<Tx<'_>> {
        Some(Tx(self))
    }
}

impl phy::RxToken for Rx {
    fn consume<R, F: FnOnce(&[u8]) -> R>(self, f: F) -> R {
        f(&self.0)
    }
}

impl phy::TxToken for Tx<'_> {
    fn consume<R, F: FnOnce(&mut [u8]) -> R>(self, len: usize, f: F) -> R {
        let mut out = vec![0; len];
        let result = f(&mut out);
        if self.0.port.send(&out).is_err() {
            self.0.failed = true;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unkernel::Network;

    #[test]
    fn gateway_rejects_first_and_later_fragments() -> Result<()> {
        let network = Network::default();
        let sender = Link::new(network.attach()?);
        let peer = network.attach()?;
        let route = Route {
            mac: EthernetAddress(peer.mac()),
            port: 7000,
            remote: SocketAddrV4::new(GUEST, 8000),
        };
        sender.reply(route, b"datagram", false)?;
        let frame = peer.try_receive().unwrap();
        assert!(matches!(parse(&frame), Some(Input::Udp(_, b"datagram"))));
        for (more, offset) in [(true, 0), (false, 8)] {
            let mut fragment = frame.to_vec();
            let mut packet = Ipv4Packet::new_checked(&mut fragment[14..]).unwrap();
            packet.set_dont_frag(false);
            packet.set_more_frags(more);
            packet.set_frag_offset(offset);
            packet.fill_checksum();
            assert!(parse(&fragment).is_none());
        }
        Ok(())
    }
}
