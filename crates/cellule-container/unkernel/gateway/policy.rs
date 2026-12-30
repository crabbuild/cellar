// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::super::{Config, Runtime, Unkernel};
use super::domain::{self, Aliases, Domains};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use cellule::{asyncrt, sdk::Context};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(super) enum Protocol {
    Tcp,
    Udp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub(super) enum Destination {
    Fixed(SocketAddr),
    Wisp {
        relay: String,
        target: SocketAddr,
    },
    Inspected {
        address: SocketAddr,
        name: String,
        tls: bool,
    },
    Public {
        fqdn: String,
        port: u16,
    },
    Resolved {
        hostname: String,
        port: u16,
        allowed: BTreeSet<IpAddr>,
    },
}

impl Destination {
    // Resolve host policy data once per new flow. Never pass a hostname to
    // connect, and never treat a failed lookup as a grant for a pinned IP.
    pub(super) async fn endpoint(self) -> io::Result<SocketAddr> {
        let (hostname, port, allowed) = match self {
            Self::Wisp { .. } => return Err(io::ErrorKind::PermissionDenied.into()),
            Self::Fixed(socket) => return Ok(socket),
            Self::Inspected { .. } => return Err(io::ErrorKind::PermissionDenied.into()),
            Self::Public { fqdn, port } => {
                let lookup = tokio::net::lookup_host((fqdn.as_str(), port));
                let mut answers = asyncrt::timeout(Duration::from_secs(2), lookup)
                    .await
                    .map_err(|_| io::ErrorKind::TimedOut)??;
                return answers
                    .find(|s| *s == SocketAddr::new(s.ip(), port) && domain::public(*s))
                    .ok_or_else(|| io::ErrorKind::PermissionDenied.into());
            }
            Self::Resolved {
                hostname,
                port,
                allowed,
            } => (hostname, port, allowed),
        };
        let lookup = tokio::net::lookup_host((hostname.as_str(), port));
        let mut answers = asyncrt::timeout(Duration::from_secs(2), lookup)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
        answers
            .find(|socket| {
                allowed.contains(&socket.ip()) && *socket == SocketAddr::new(socket.ip(), port)
            })
            .ok_or_else(|| io::ErrorKind::PermissionDenied.into())
    }
}

/// Host-owned IP destination pins. Each name has a private address on the
/// guest link. Only explicit transport/port pairs have routes to host sockets.
#[derive(Clone)]
pub struct Gateway {
    domains: Domains,
    hosts: BTreeMap<String, BTreeMap<(Protocol, u16), Destination>>,
    max_flows: usize,
    job_bytes: usize,
    bytes_per_second: usize,
}

impl Default for Gateway {
    fn default() -> Self {
        Self {
            hosts: BTreeMap::new(),
            domains: Domains::default(),
            max_flows: 16,
            job_bytes: 16 * 1024 * 1024,
            bytes_per_second: 4 * 1024 * 1024,
        }
    }
}

impl Gateway {
    /// Pin a TCP destination and require its exact TLS ClientHello server name.
    /// The guest remains responsible for authenticating the server. The policy
    /// cannot inspect encrypted HTTP headers or inner ECH names.
    pub fn allow_tls_sni(self, name: &str, address: SocketAddr) -> Result<Self> {
        self.inspected(name, address, true)
    }

    /// Allow one GET or HEAD with this exact HTTP Host on each connection.
    /// No body, protocol upgrade, tunnelling or persistent requests.
    pub fn allow_http_host(self, name: &str, address: SocketAddr) -> Result<Self> {
        self.inspected(name, address, false)
    }

    fn inspected(self, name: &str, address: SocketAddr, tls: bool) -> Result<Self> {
        Self::validate(address)?;
        let canonical = cellule_egress::Host::parse(name)?;
        self.insert(
            name,
            address.port(),
            Protocol::Tcp,
            Destination::Inspected {
                name: canonical.as_str().into(),
                address,
                tls,
            },
        )
    }

    /// Enable a rotating public DNS destination on one TCP port. A leading
    /// *. grants subdomains only. The host resolver is trusted. For private
    /// networks, use explicit pins. This cannot enforce HTTP Host or TLS SNI.
    pub fn allow_public_tcp(mut self, pattern: &str, port: u16) -> Result<Self> {
        self.domains.insert(pattern, port, Protocol::Tcp)?;
        Ok(self)
    }

    /// Like allow_public_tcp, for connected UDP mappings.
    pub fn allow_public_udp(mut self, pattern: &str, port: u16) -> Result<Self> {
        self.domains.insert(pattern, port, Protocol::Udp)?;
        Ok(self)
    }

    /// Permit TCP to this exact IPv4 endpoint via the supplied guest DNS name.
    pub fn allow_tcp(self, name: &str, address: SocketAddrV4) -> Result<Self> {
        self.allow(name, address.into(), Protocol::Tcp)
    }

    /// Permit UDP to this exact IPv4 endpoint via the supplied guest DNS name.
    pub fn allow_udp(self, name: &str, address: SocketAddrV4) -> Result<Self> {
        self.allow(name, address.into(), Protocol::Udp)
    }

    /// Route a guest IPv4 TCP alias to a host IPv6 endpoint.
    pub fn allow_tcp_v6(self, name: &str, address: SocketAddrV6) -> Result<Self> {
        self.allow(name, address.into(), Protocol::Tcp)
    }

    /// Route a guest IPv4 UDP alias to a host IPv6 endpoint.
    pub fn allow_udp_v6(self, name: &str, address: SocketAddrV6) -> Result<Self> {
        self.allow(name, address.into(), Protocol::Udp)
    }

    /// Resolve a trusted hostname for each new TCP flow. Only explicitly
    /// permitted addresses from the current answer may receive traffic.
    pub fn allow_tcp_dns(
        self,
        alias: &str,
        hostname: &str,
        port: u16,
        allowed: &[IpAddr],
    ) -> Result<Self> {
        self.allow_dns(alias, hostname, port, allowed, Protocol::Tcp)
    }

    /// Resolve once per connected UDP mapping, with the same checks as TCP.
    pub fn allow_udp_dns(
        self,
        alias: &str,
        hostname: &str,
        port: u16,
        allowed: &[IpAddr],
    ) -> Result<Self> {
        self.allow_dns(alias, hostname, port, allowed, Protocol::Udp)
    }

    fn allow_dns(
        self,
        alias: &str,
        hostname: &str,
        port: u16,
        allowed: &[IpAddr],
        protocol: Protocol,
    ) -> Result<Self> {
        let hostname = cellule_egress::Host::parse(hostname)?.as_str().to_owned();
        ensure!((1..=32).contains(&allowed.len()), Validation);
        for &ip in allowed {
            Self::validate(SocketAddr::new(ip, port))?;
        }
        self.insert(
            alias,
            port,
            protocol,
            Destination::Resolved {
                hostname,
                port,
                allowed: allowed.iter().copied().collect(),
            },
        )
    }

    fn allow(self, name: &str, address: SocketAddr, protocol: Protocol) -> Result<Self> {
        Self::validate(address)?;
        self.insert(name, address.port(), protocol, Destination::Fixed(address))
    }

    /// Send only this pinned TCP endpoint via a trusted Wisp v1 relay.
    pub fn allow_wisp_tcp(self, name: &str, target: SocketAddr, relay: &str) -> Result<Self> {
        self.via_wisp(name, target, relay, Protocol::Tcp)
    }

    /// Send only this pinned UDP endpoint via a trusted Wisp v1 relay.
    pub fn allow_wisp_udp(self, name: &str, target: SocketAddr, relay: &str) -> Result<Self> {
        self.via_wisp(name, target, relay, Protocol::Udp)
    }

    fn via_wisp(
        self,
        name: &str,
        target: SocketAddr,
        relay: &str,
        protocol: Protocol,
    ) -> Result<Self> {
        Self::validate(target)?;
        let url = url::Url::parse(relay).context(Validation)?;
        ensure!(
            relay.len() <= 2048
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && (url.scheme() == "wss"
                    || (url.scheme() == "ws"
                        && matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback()))),
            Validation
        );
        self.insert(
            name,
            target.port(),
            protocol,
            Destination::Wisp {
                relay: url.to_string(),
                target,
            },
        )
    }

    fn validate(address: SocketAddr) -> Result<()> {
        let ip = address.ip();
        ensure!(
            address.port() != 0
                && !ip.is_unspecified()
                && !ip.is_multicast()
                && match address {
                    SocketAddr::V4(v4) => !v4.ip().is_broadcast(),
                    SocketAddr::V6(v6) =>
                        v6.ip().to_ipv4_mapped().is_none()
                            && v6.scope_id() == 0
                            && v6.flowinfo() == 0
                            && !v6.ip().is_unicast_link_local(),
                },
            Validation
        );
        Ok(())
    }

    fn insert(
        mut self,
        name: &str,
        port: u16,
        protocol: Protocol,
        target: Destination,
    ) -> Result<Self> {
        let name = cellule_egress::Host::parse(name)?;
        let pins = self.hosts.entry(name.as_str().into()).or_default();
        ensure!(
            pins.len() < 32 && pins.insert((protocol, port), target).is_none(),
            Validation
        );
        ensure!(self.hosts.len() <= 64, Validation);
        Ok(self)
    }

    /// Bound concurrent flows per cell, total payload per job and combined
    /// payload per cell per one-second window. Limits include both directions.
    pub fn limits(
        mut self,
        max_flows: usize,
        job_bytes: usize,
        bytes_per_second: usize,
    ) -> Result<Self> {
        ensure!(
            (1..=64).contains(&max_flows) && job_bytes > 0 && bytes_per_second > 0,
            Validation
        );
        self.max_flows = max_flows;
        self.job_bytes = job_bytes;
        self.bytes_per_second = bytes_per_second;
        Ok(self)
    }

    pub(super) fn resolve(&self, name: &str) -> Option<Ipv4Addr> {
        let index = self.hosts.keys().position(|key| key == name)?;
        Some(Ipv4Addr::new(198, 18, 0, index as u8 + 1))
    }

    pub(super) fn target(&self, protocol: Protocol, endpoint: SocketAddrV4) -> Option<Destination> {
        let [198, 18, 0, id] = endpoint.ip().octets() else {
            return None;
        };
        let pins = self.hosts.values().nth(usize::from(id.checked_sub(1)?))?;
        pins.get(&(protocol, endpoint.port())).cloned()
    }

    pub(in crate::unkernel) fn fingerprint(&self) -> Result<Vec<u8>> {
        // Tuple keys are not JSON object keys. Serialize the ordered pairs.
        let entries: Vec<_> = self
            .hosts
            .iter()
            .map(|(name, pins)| (name, pins.iter().collect::<Vec<_>>()))
            .collect();
        Ok(serde_json::to_vec(&(
            entries,
            &self.domains,
            self.max_flows,
            self.job_bytes,
            self.bytes_per_second,
        ))?)
    }
}

/// Provider-local, cumulative counters for one cell scope. Bytes count host
/// socket payload, excluding Ethernet, protocol headers and local DHCP/DNS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct NetworkStats {
    pub leases: u64,
    pub dns_queries: u64,
    pub denied: u64,
    pub limited: u64,
    pub active_flows: usize,
    pub tcp_connections: u64,
    pub udp_flows: u64,
    pub bytes_sent: u64,
    pub bytes_received: u64,
}

#[derive(Default)]
struct Meter {
    aliases: Aliases,
    stats: NetworkStats,
    window: Option<Instant>,
    bytes: usize,
}

pub(in crate::unkernel) struct Grant {
    pub(in crate::unkernel) policy: Gateway,
    meter: Mutex<Meter>,
    pub(super) flushed: tokio::sync::Mutex<NetworkStats>,
    pub(super) revoked: tokio_util::sync::CancellationToken,
}

impl Config {
    /// Authorize only this canonical cell scope. Use the scope of the cell ID
    /// from its namespace. Jobs must also opt in with Job::gateway().
    pub fn allow_gateway(mut self, scope: &str, policy: Gateway) -> Result<Self> {
        ensure!(
            matches!(self.runtime, Runtime::Wasmtime(_))
                && scope
                    .split_once(':')
                    .is_some_and(|(class, id)| class == self.class && !id.is_empty())
                && (!policy.hosts.is_empty() || !policy.domains.is_empty()),
            Validation
        );
        let grant = Grant::new(policy);
        ensure!(
            self.gateways.insert(scope.into(), grant).is_none(),
            Validation
        );
        Ok(self)
    }
}

impl Unkernel {
    /// Permanently withdraw this provider's grant for one cell. Active
    /// drivers are canceled and future jobs require a newly configured provider.
    /// Already sent bytes and remote effects cannot be rolled back.
    pub fn revoke_gateway(&self, scope: &str) -> Result<()> {
        let grant = self.host.config.gateways.get(scope).context(Validation)?;
        grant.revoked.cancel();
        Ok(())
    }

    pub(in crate::unkernel) fn gateway_grant(&self, context: &Context) -> Result<&Grant> {
        context.container_provider_authority()?.check(context)?;
        let identity = context.identity().context(Validation)?;
        ensure!(identity.class == self.host.config.class, Validation);
        self.host
            .config
            .gateways
            .get(&identity.scope)
            .context(Validation)
    }

    /// Read the calling cell's gateway accounting, including completed jobs.
    pub fn network_stats(&self, context: &Context) -> Result<NetworkStats> {
        Ok(self.gateway_grant(context)?.meter.lock().unwrap().stats)
    }
}

pub(super) struct Slot<'a>(&'a Grant);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.meter.lock().unwrap().stats.active_flows -= 1;
    }
}

impl Grant {
    pub(super) fn new(policy: Gateway) -> Self {
        Self {
            policy,
            meter: Mutex::default(),
            flushed: Default::default(),
            revoked: Default::default(),
        }
    }

    pub(super) fn stats(&self) -> NetworkStats {
        self.meter.lock().unwrap().stats
    }

    pub(super) fn resolve(&self, name: &str) -> Option<(Ipv4Addr, u32)> {
        if self.revoked.is_cancelled() {
            return None;
        }
        // Explicit aliases shadow wildcard grants for every port.
        if let Some(ip) = self.policy.resolve(name) {
            return Some((ip, 0));
        }
        self.meter
            .lock()
            .unwrap()
            .aliases
            .resolve(&self.policy.domains, name, asyncrt::instant())
            .map(|ip| (ip, domain::TTL))
    }

    pub(super) fn target(
        &self,
        protocol: Protocol,
        endpoint: SocketAddrV4,
        now: Instant,
    ) -> Option<Destination> {
        if self.revoked.is_cancelled() {
            return None;
        }
        self.policy.target(protocol, endpoint).or_else(|| {
            self.meter
                .lock()
                .unwrap()
                .aliases
                .target(&self.policy.domains, protocol, endpoint, now)
        })
    }

    pub(super) fn count(&self, update: impl FnOnce(&mut NetworkStats)) {
        update(&mut self.meter.lock().unwrap().stats);
    }

    pub(super) fn slot(&self) -> Option<Slot<'_>> {
        let mut meter = self.meter.lock().unwrap();
        if self.revoked.is_cancelled() {
            return None;
        }
        if meter.stats.active_flows >= self.policy.max_flows {
            meter.stats.limited += 1;
            return None;
        }
        meter.stats.active_flows += 1;
        Some(Slot(self))
    }
}

#[derive(Clone, Copy)]
pub(super) enum Payload {
    TcpRead,
    TcpWrite,
    UdpRead,
    UdpWrite,
}

pub(super) struct Budget<'a> {
    pub grant: &'a Grant,
    remaining: usize,
}

impl<'a> Budget<'a> {
    pub fn new(grant: &'a Grant) -> Self {
        Self {
            grant,
            remaining: grant.policy.job_bytes,
        }
    }

    // The caller supplies a nonblocking operation only. Checking and charging
    // under the same short lock prevents concurrent jobs spending the same bytes.
    pub fn transfer(
        &mut self,
        kind: Payload,
        bytes: usize,
        op: impl FnOnce(usize) -> std::io::Result<usize>,
    ) -> Result<std::io::Result<usize>> {
        let now = asyncrt::instant();
        let mut meter = self.grant.meter.lock().unwrap();
        ensure!(
            !self.grant.revoked.is_cancelled(),
            crate::Cancelled {
                before_dispatch: false
            }
        );
        if meter
            .window
            .is_none_or(|start| now.saturating_duration_since(start) >= Duration::from_secs(1))
        {
            meter.window = Some(now);
            meter.bytes = 0;
        }
        let available = self
            .remaining
            .min(self.grant.policy.bytes_per_second - meter.bytes)
            .min(bytes);
        let allowance = match kind {
            // Preserve a clean EOF at exactly the byte limit. Probe at most
            // one byte, and never forward an excess byte to the guest.
            Payload::TcpRead => available.max(1).min(bytes),
            Payload::TcpWrite if available > 0 => available,
            _ if available == bytes => available,
            _ => {
                meter.stats.limited += 1;
                anyhow::bail!("gateway payload limit exceeded");
            }
        };
        let result = op(allowance);
        if let Ok(n) = result {
            if n > available {
                meter.stats.limited += 1;
                anyhow::bail!("gateway payload limit exceeded");
            }
            self.remaining -= n;
            meter.bytes += n;
            if matches!(kind, Payload::TcpWrite | Payload::UdpWrite) {
                meter.stats.bytes_sent += n as u64;
            } else {
                meter.stats.bytes_received += n as u64;
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
#[path = "policy_tests.rs"]
mod tests;
