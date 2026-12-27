// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One connected host socket per guest UDP flow. The OS filters replies by
//! source. Closing the job drops every mapping without a background listener.
use super::{
    link::{Link, Route, MAX_UDP},
    policy::{Budget, Grant, Payload, Protocol, Slot},
};
use anyhow::Result;
use cellar::{asyncrt, sdk::Context};
use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;

struct Flow<'a> {
    _slot: Slot<'a>,
    route: Route,
    socket: UdpSocket,
    last: Instant,
}

#[derive(Default)]
pub(super) struct Udp<'a>(Vec<Flow<'a>>);

impl<'a> Udp<'a> {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub async fn send(
        &mut self,
        context: &Context,
        grant: &'a Grant,
        budget: &mut Budget<'_>,
        route: Route,
        data: &[u8],
    ) -> Result<()> {
        let Some(target) = grant.policy.target(Protocol::Udp, route.remote) else {
            grant.count(|s| s.denied += 1);
            return Ok(());
        };
        let authority = context.container_provider_authority()?;
        authority.before_effect(context).await?;
        let index = if let Some(index) = self.0.iter().position(|flow| flow.route == route) {
            index
        } else {
            let Some(slot) = grant.slot() else {
                return Ok(());
            };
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
            self.0.push(Flow {
                _slot: slot,
                route,
                socket,
                last: asyncrt::instant(),
            });
            grant.count(|s| s.udp_flows += 1);
            self.0.len() - 1
        };
        let flow = &mut self.0[index];
        flow.socket.writable().await?;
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
        self.0
            .retain(|flow| now.saturating_duration_since(flow.last) < Duration::from_secs(15));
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
