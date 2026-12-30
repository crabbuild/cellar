// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Terminate guest TCP with smoltcp. A pending host connect owns a slot but
//! cannot acknowledge a guest SYN until the matching host socket is connected.
use super::{
    inspect::{self, Decision},
    link::{Link, Route},
    policy::{Budget, Destination, Grant, Payload, Protocol, Slot},
    ROUTER,
};
use anyhow::Result;
use cellule::{asyncrt, sdk::Context};
use futures_util::{future::BoxFuture, FutureExt};
use rand::RngCore;
use smoltcp::{
    iface::{Config, Interface, SocketHandle, SocketSet},
    socket::tcp::{Socket, SocketBuffer, State},
    time::{Duration, Instant},
    wire::{IpCidr, IpListenEndpoint},
};
use std::io;
use tokio::{io::AsyncWriteExt, net::TcpStream};

const BUFFER: usize = 16384;

enum Transport {
    Direct(TcpStream),
    Relay(super::wisp::Tunnel),
}

impl Transport {
    fn try_write(&mut self, data: &[u8]) -> io::Result<usize> {
        match self {
            Self::Direct(s) => s.try_write(data),
            Self::Relay(s) => s.write(data),
        }
    }

    fn try_read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Direct(s) => s.try_read(data),
            Self::Relay(s) => s.read(data),
        }
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        match self {
            Self::Direct(s) => s.shutdown().await,
            Self::Relay(s) => {
                s.finish();
                Ok(())
            }
        }
    }
}

enum Upstream {
    Inspect {
        address: std::net::SocketAddr,
        name: String,
        tls: bool,
        seen: usize,
    },
    Connecting(BoxFuture<'static, io::Result<Transport>>),
    Open(Transport),
}

struct Flow<'a> {
    _slot: Slot<'a>,
    route: Route,
    handle: SocketHandle,
    upstream: Upstream,
    remaining: Option<usize>,
    sent_fin: bool,
    eof: bool,
}

pub(super) struct Tcp<'a> {
    interface: Interface,
    sockets: SocketSet<'static>,
    flows: Vec<Flow<'a>>,
}

impl<'a> Tcp<'a> {
    pub fn is_empty(&self) -> bool {
        self.flows.is_empty()
    }

    pub fn new(link: &mut Link) -> Result<Self> {
        let mut config = Config::new(link.mac().into());
        config.random_seed = asyncrt::rng("unkernel.gateway.tcp").next_u64();
        let mut interface = Interface::new(config, link, Instant::ZERO);
        interface.update_ip_addrs(|ips| {
            ips.push(IpCidr::new(ROUTER.into(), 24))
                .expect("one gateway IPv4 address");
        });
        interface.routes_mut().add_default_ipv4_route(ROUTER)?;
        interface.set_any_ip(true);
        Ok(Self {
            interface,
            sockets: SocketSet::new(Vec::new()),
            flows: Vec::new(),
        })
    }

    pub fn poll(&mut self, now: Instant, link: &mut Link) -> Result<()> {
        self.interface.poll(now, link, &mut self.sockets);
        link.check()
    }

    pub async fn listen(
        &mut self,
        context: &Context,
        grant: &'a Grant,
        route: Route,
    ) -> Result<()> {
        if self.flows.iter().any(|flow| flow.route == route) {
            return Ok(());
        }
        let Some(target) = grant.target(Protocol::Tcp, route.remote, asyncrt::instant()) else {
            grant.count(|s| s.denied += 1);
            return Ok(());
        };
        let Some(slot) = grant.slot() else {
            return Ok(());
        };
        let mut socket = Socket::new(
            SocketBuffer::new(vec![0; BUFFER]),
            SocketBuffer::new(vec![0; BUFFER]),
        );
        socket.set_timeout(Some(Duration::from_secs(30)));
        socket.set_ack_delay(None);
        socket.set_nagle_enabled(false);
        socket.listen(IpListenEndpoint {
            addr: Some((*route.remote.ip()).into()),
            port: route.remote.port(),
        })?;
        // Name-checked flows must complete the guest handshake to obtain
        // the first flight. No upstream socket is created until it passes.
        let upstream = match target {
            Destination::Inspected { address, name, tls } => Upstream::Inspect {
                address,
                name,
                tls,
                seen: 0,
            },
            _ => {
                socket.pause_synack(true);
                Upstream::Connecting(connect(target).boxed())
            }
        };
        context
            .container_provider_authority()?
            .before_effect(context)
            .await?;
        self.flows.push(Flow {
            _slot: slot,
            route,
            handle: self.sockets.add(socket),
            upstream,
            remaining: None,
            sent_fin: false,
            eof: false,
        });
        Ok(())
    }

    pub async fn pump(&mut self, context: &Context, budget: &mut Budget<'_>) -> Result<()> {
        for flow in &mut self.flows {
            let sock = self.sockets.get_mut::<Socket>(flow.handle);
            // Listen is installed for one validated SYN only. A rejected
            // segment must never leave a listener for an unrelated flow.
            match sock.state() {
                State::Listen => {
                    sock.abort();
                    continue;
                }
                State::Closed | State::TimeWait => continue,
                _ => {}
            }
            if let Upstream::Inspect {
                address,
                name,
                tls,
                seen,
            } = &mut flow.upstream
            {
                if sock.state() == State::SynReceived {
                    continue;
                }
                let size = sock.recv_queue();
                if *seen == size && sock.state() == State::Established {
                    continue;
                }
                *seen = size;
                let mut first = vec![0; size];
                let n = sock.peek_slice(&mut first)?;
                let decision = if *tls {
                    inspect::tls(name, &first[..n])
                } else {
                    inspect::http(name, address.port(), &first[..n])
                };
                match decision {
                    Decision::Pending if n < BUFFER && sock.state() == State::Established => {
                        continue
                    }
                    Decision::Allow => {
                        context
                            .container_provider_authority()?
                            .before_effect(context)
                            .await?;
                        if !*tls {
                            flow.remaining = Some(n);
                        }
                        flow.upstream =
                            Upstream::Connecting(connect(Destination::Fixed(*address)).boxed());
                    }
                    _ => {
                        budget.grant.count(|s| s.denied += 1);
                        sock.abort();
                        continue;
                    }
                }
            }
            if let Upstream::Connecting(pending) = &mut flow.upstream {
                context.container_provider_authority()?.check(context)?;
                match pending.as_mut().now_or_never() {
                    None => continue,
                    Some(Err(error)) => {
                        if error.kind() == io::ErrorKind::PermissionDenied {
                            budget.grant.count(|s| s.denied += 1);
                        }
                        sock.abort();
                        continue;
                    }
                    Some(Ok(stream)) => {
                        flow.upstream = Upstream::Open(stream);
                        sock.pause_synack(false);
                        budget.grant.count(|s| s.tcp_connections += 1);
                    }
                }
            }
            let Upstream::Open(stream) = &mut flow.upstream else {
                continue;
            };
            if sock.state() == State::SynReceived {
                continue;
            }
            if flow
                .remaining
                .is_some_and(|allowed| sock.recv_queue() > allowed)
            {
                budget.grant.count(|s| s.denied += 1);
                sock.abort();
                continue;
            }
            if sock.can_recv() {
                context
                    .container_provider_authority()?
                    .before_effect(context)
                    .await?;
                let result = sock.recv(|data| {
                    let written = budget.transfer(Payload::TcpWrite, data.len(), |n| {
                        stream.try_write(&data[..n])
                    });
                    let consumed = match &written {
                        Ok(Ok(n)) => *n,
                        _ => 0,
                    };
                    (consumed, written)
                })??;
                match result {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Ok(0) | Err(_) => {
                        sock.abort();
                        continue;
                    }
                    Ok(n) => {
                        if let Some(remaining) = &mut flow.remaining {
                            *remaining -= n;
                        }
                    }
                }
            }
            if (!sock.may_recv() || flow.remaining == Some(0)) && !flow.sent_fin {
                if stream.shutdown().await.is_err() {
                    sock.abort();
                    continue;
                }
                flow.sent_fin = true;
            }
            if sock.can_send() && !flow.eof {
                let result = sock.send(|data| {
                    let read = budget.transfer(Payload::TcpRead, data.len(), |n| {
                        stream.try_read(&mut data[..n])
                    });
                    let produced = match &read {
                        Ok(Ok(n)) => *n,
                        _ => 0,
                    };
                    (produced, read)
                })??;
                match result {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(_) => sock.abort(),
                    Ok(0) => {
                        flow.eof = true;
                        sock.close();
                    }
                    Ok(_) => {}
                }
            }
        }
        Ok(())
    }

    pub fn reap(&mut self) {
        self.flows.retain(|flow| {
            let sock = self.sockets.get_mut::<Socket>(flow.handle);
            if matches!(sock.state(), State::Closed | State::TimeWait) {
                self.sockets.remove(flow.handle);
                false
            } else {
                true
            }
        });
    }
}

async fn connect(target: Destination) -> io::Result<Transport> {
    if let Destination::Wisp { relay, target } = target {
        return super::wisp::Tunnel::open(relay, target, Protocol::Tcp)
            .await
            .map(Transport::Relay);
    }
    let target = target.endpoint().await?;
    asyncrt::timeout(
        std::time::Duration::from_secs(5),
        TcpStream::connect(target),
    )
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    .map(Transport::Direct)
}
