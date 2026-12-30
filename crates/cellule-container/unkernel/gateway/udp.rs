// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One connected host socket per guest UDP flow. The OS filters replies by
//! source. Closing the job drops every mapping without a background listener.
use super::{
    link::{Link, Route, MAX_UDP},
    policy::{Budget, Destination, Grant, Payload, Protocol, Slot},
};
use anyhow::Result;
use cellule::{asyncrt, sdk::Context};
use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;

struct Flow<'a> {
    _slot: Slot<'a>,
    route: Route,
    socket: Transport,
    last: Instant,
}

enum Transport {
    Direct(UdpSocket),
    Relay(super::wisp::Tunnel),
}

impl Transport {
    fn try_send(&mut self, data: &[u8]) -> io::Result<usize> {
        match self {
            Self::Direct(s) => s.try_send(data),
            Self::Relay(s) => s.write(data),
        }
    }

    fn try_recv(&mut self, data: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Direct(s) => s.try_recv(data),
            Self::Relay(s) => s.read(data),
        }
    }
}

enum Mapping {
    Connected(usize),
    New(Destination),
}

#[derive(Default)]
pub(super) struct Udp<'a>(Vec<Flow<'a>>);

impl<'a> Udp<'a> {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn expire(&mut self, now: Instant) {
        self.0
            .retain(|flow| now.saturating_duration_since(flow.last) < Duration::from_secs(15));
    }

    fn mapping(&mut self, grant: &Grant, route: Route, now: Instant) -> Option<Mapping> {
        if grant.revoked.is_cancelled() {
            return None;
        }
        // A datagram can arrive before the next pump. Never revive an idle
        // mapping. DNS expiry only controls admission of a new host socket.
        self.expire(now);
        if let Some(index) = self.0.iter().position(|flow| flow.route == route) {
            return Some(Mapping::Connected(index));
        }
        grant
            .target(Protocol::Udp, route.remote, now)
            .map(Mapping::New)
    }

    pub async fn send(
        &mut self,
        context: &Context,
        grant: &'a Grant,
        budget: &mut Budget<'_>,
        route: Route,
        data: &[u8],
    ) -> Result<()> {
        let Some(mapping) = self.mapping(grant, route, asyncrt::instant()) else {
            grant.count(|s| s.denied += 1);
            return Ok(());
        };
        let authority = context.container_provider_authority()?;
        authority.before_effect(context).await?;
        let index = match mapping {
            Mapping::Connected(index) => index,
            Mapping::New(target) => {
                let Some(slot) = grant.slot() else {
                    return Ok(());
                };
                let socket = if let Destination::Wisp { relay, target } = target {
                    let tunnel = super::wisp::Tunnel::open(relay, target, Protocol::Udp).await?;
                    Transport::Relay(tunnel)
                } else {
                    let Ok(target) = target.endpoint().await else {
                        grant.count(|s| s.denied += 1);
                        return Ok(());
                    };
                    authority.before_effect(context).await?;
                    let bind = if target.is_ipv4() {
                        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
                    } else {
                        IpAddr::V6(Ipv6Addr::UNSPECIFIED)
                    };
                    let socket = UdpSocket::bind((bind, 0)).await?;
                    socket.connect(target).await?;
                    Transport::Direct(socket)
                };
                self.0.push(Flow {
                    _slot: slot,
                    route,
                    socket,
                    last: asyncrt::instant(),
                });
                grant.count(|s| s.udp_flows += 1);
                self.0.len() - 1
            }
        };
        let flow = &mut self.0[index];
        if let Transport::Direct(socket) = &flow.socket {
            socket.writable().await?;
        }
        authority.check(context)?;
        let sent = budget.transfer(Payload::UdpWrite, data.len(), |_| {
            flow.socket.try_send(data)
        })?;
        match sent {
            Ok(_) => flow.last = asyncrt::instant(),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(_) => {
                self.0.swap_remove(index);
            }
        }
        Ok(())
    }

    pub fn pump(&mut self, link: &Link, budget: &mut Budget<'_>) -> Result<()> {
        let now = asyncrt::instant();
        self.expire(now);
        let mut data = [0u8; MAX_UDP + 1];
        for flow in &mut self.0 {
            for _ in 0..4 {
                let Ok(size) = flow.socket.try_recv(&mut data) else {
                    break;
                };
                if size > MAX_UDP {
                    budget.grant.count(|s| s.limited += 1);
                    continue;
                }
                budget.transfer(Payload::UdpRead, size, |_| Ok(size))??;
                link.reply(flow.route, &data[..size], false)?;
                flow.last = now;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unkernel::gateway::{domain::TTL, Gateway};
    use smoltcp::wire::EthernetAddress;
    use std::net::SocketAddrV4;

    #[tokio::test]
    async fn active_flow_outlives_alias_but_new_idle_and_revoked_flows_do_not() -> Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let grant = Grant::new(Gateway::default().allow_public_udp("example.com", 443)?);
                let (ip, _) = grant.resolve("example.com").unwrap();
                let route = Route {
                    mac: EthernetAddress([2, 0, 0, 0, 0, 1]),
                    port: 5000,
                    remote: SocketAddrV4::new(ip, 443),
                };
                let now = asyncrt::instant();
                let expired = now + Duration::from_secs(TTL.into());
                let mut udp = Udp::default();
                assert!(matches!(
                    udp.mapping(&grant, route, now),
                    Some(Mapping::New(_))
                ));
                let socket = UdpSocket::bind("127.0.0.1:0").await?;
                let peer = UdpSocket::bind("127.0.0.1:0").await?;
                socket.connect(peer.local_addr()?).await?;
                udp.0.push(Flow {
                    _slot: grant.slot().unwrap(),
                    route,
                    socket: Transport::Direct(socket),
                    last: expired - Duration::from_secs(1),
                });
                assert!(matches!(
                    udp.mapping(&grant, route, expired),
                    Some(Mapping::Connected(0))
                ));
                assert!(udp
                    .mapping(
                        &grant,
                        Route {
                            port: 5001,
                            ..route
                        },
                        expired
                    )
                    .is_none());
                assert!(udp
                    .mapping(&grant, route, expired + Duration::from_secs(14))
                    .is_none());
                assert_eq!(grant.stats().active_flows, 0);
                grant.resolve("example.com").unwrap();
                udp.0.push(Flow {
                    _slot: grant.slot().unwrap(),
                    route,
                    socket: Transport::Direct(peer),
                    last: now,
                });
                grant.revoked.cancel();
                assert!(udp.mapping(&grant, route, now).is_none());
                Ok::<_, anyhow::Error>(())
            })
            .await;
        domain.shutdown().await;
        result?
    }
}
