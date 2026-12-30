// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A job-private, userspace IPv4 gateway. The driver and all outbound sockets
//! are owned by the invocation future, including while Linux obtains DHCP.
mod domain;
mod guest;
pub(super) use guest::{down, ready};
mod inspect;
mod link;
mod policy;
mod services;
mod tcp;
mod udp;
mod usage;
mod wisp;

use super::{EthernetPort, Network};
use anyhow::Result;
use cellule::{asyncrt, sdk::Context};
use link::{Input, Link, Route};
pub(super) use policy::Grant;
pub use policy::{Gateway, NetworkStats};
use smoltcp::time::Instant;
use std::{
    future::Future,
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Notify;

const ROUTER: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 1);
const GUEST: Ipv4Addr = Ipv4Addr::new(10, 77, 0, 2);

pub(super) struct Driver<'a> {
    grant: &'a Grant,
    online: bool,
    wake: Arc<Notify>,
    link: Link,
    tcp: tcp::Tcp<'a>,
    udp: udp::Udp<'a>,
}

impl<'a> Driver<'a> {
    pub(super) fn attach(grant: &'a Grant, network: &Network, online: bool) -> Result<Self> {
        anyhow::ensure!(!grant.revoked.is_cancelled(), crate::Validation);
        let wake = Arc::new(Notify::new());
        let mut link = Link::new(network.attach_router(wake.clone())?);
        let tcp = tcp::Tcp::new(&mut link)?;
        Ok(Self {
            grant,
            online,
            wake,
            link,
            tcp,
            udp: udp::Udp::default(),
        })
    }

    pub(super) async fn run<T>(
        self,
        context: &Context,
        job: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.run_checked(context, job, || Ok(())).await
    }

    pub(super) async fn run_checked<T>(
        mut self,
        context: &Context,
        job: impl Future<Output = Result<T>>,
        check: impl Fn() -> Result<()>,
    ) -> Result<T> {
        let revoke = self.grant.revoked.clone();
        asyncrt::select_biased! {
            "stop egress as soon as the guest job completes";
            _ = revoke.cancelled() => Err(crate::Cancelled { before_dispatch: false }.into()),
            result = job => result,
            result = self.serve(context,check) => result,
        }
    }

    async fn serve<T>(&mut self, context: &Context, check: impl Fn() -> Result<()>) -> Result<T> {
        let start = asyncrt::instant();
        let authority = context.container_provider_authority()?;
        let mut budget = policy::Budget::new(self.grant);
        let mut leased = false;
        let mut pending = false;
        loop {
            // No forwarding or timer work exists before the first frame or
            // between flows. Notify retains a permit across the drain/wait
            // race. Recheck ownership on wake, before processing any packet.
            if !pending && self.tcp.is_empty() && self.udp.is_empty() {
                self.wake.notified().await;
            } else {
                // A single wake can cover multiple batches. Yield between
                // batches and keep polling until host flows have drained.
                asyncrt::sleep(Duration::from_millis(2)).await;
            }
            authority.check(context)?;
            check()?;
            let now = Instant::from_millis(
                asyncrt::instant()
                    .saturating_duration_since(start)
                    .as_millis() as i64,
            );
            // Bound synchronous work even when a guest continuously sends.
            pending = true;
            for _ in 0..32 {
                let Some(frame) = self.link.receive() else {
                    pending = false;
                    break;
                };
                match link::parse(&frame) {
                    Some(Input::Dhcp(mac, packet)) => {
                        if let Some((data, ack)) = services::dhcp(mac, packet) {
                            let route = Route {
                                mac,
                                port: 68,
                                remote: SocketAddrV4::new(ROUTER, 67),
                            };
                            self.link.reply(route, &data, true)?;
                            if ack {
                                leased = true;
                                self.grant.count(|s| s.leases += 1);
                            }
                        }
                    }
                    Some(Input::Arp) => {
                        self.link.input = Some(frame);
                        self.tcp.poll(now, &mut self.link)?;
                    }
                    Some(Input::Udp(route, data)) if leased && self.online => {
                        if route.remote == SocketAddrV4::new(ROUTER, 53) {
                            if let Some(response) = services::dns(self.grant, data) {
                                self.link.reply(route, &response, false)?;
                            }
                        } else {
                            self.udp
                                .send(context, self.grant, &mut budget, route, data)
                                .await?;
                        }
                    }
                    Some(Input::Tcp(route, syn)) if leased && self.online => {
                        if syn {
                            self.tcp.listen(context, self.grant, route).await?;
                        }
                        self.link.input = Some(frame);
                        self.tcp.poll(now, &mut self.link)?;
                    }
                    _ => {}
                }
            }
            self.udp.pump(&self.link, &mut budget)?;
            self.tcp.pump(context, &mut budget).await?;
            self.tcp.poll(now, &mut self.link)?;
            self.tcp.reap();
        }
    }
}
