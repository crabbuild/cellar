// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Hostname grants are transport grants, not HTTP authority or TLS checks.
//! Each flow resolves an absolute name once and connects to that address.
//! A cached guest DNS answer never authorizes a cached upstream address.
use super::policy::{Destination, Protocol};
use crate::Validation;
use anyhow::{ensure, Result};
use serde::Serialize;
use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

#[derive(Clone, Default, Serialize)]
pub(super) struct Domains(BTreeSet<(String, bool, Protocol, u16)>);

impl Domains {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn insert(&mut self, pattern: &str, port: u16, protocol: Protocol) -> Result<()> {
        let wildcard = pattern.starts_with("*.");
        let suffix = cellule_egress::Host::parse(pattern.strip_prefix("*.").unwrap_or(pattern))?;
        let name = suffix.as_str();
        ensure!(
            name.contains('.')
                && port != 0
                && self.0.len() < 64
                && self.0.insert((name.to_owned(), wildcard, protocol, port)),
            Validation
        );
        Ok(())
    }

    fn matches(&self, name: &str, flow: Option<(Protocol, u16)>) -> bool {
        self.0.iter().any(|(suffix, wildcard, proto, port)| {
            if flow.is_some_and(|f| f != (*proto, *port)) {
                return false;
            }
            if *wildcard {
                name.strip_suffix(suffix.as_str())
                    .is_some_and(|prefix| prefix.len() > 1 && prefix.ends_with('.'))
            } else {
                name == suffix
            }
        })
    }
}

// Never recycle a synthetic address into a different name on a live grant.
// Refuse further names after the cap. Refreshing an existing alias is free.
#[derive(Default)]
pub(super) struct Aliases(Vec<(String, Instant)>);

pub(super) const TTL: u32 = 30;

impl Aliases {
    pub fn resolve(&mut self, domains: &Domains, name: &str, now: Instant) -> Option<Ipv4Addr> {
        if !domains.matches(name, None) {
            return None;
        }
        let id = if let Some(index) = self.0.iter().position(|(key, _)| key == name) {
            self.0[index].1 = now;
            index + 1
        } else {
            if self.0.len() >= 1024 {
                return None;
            }
            self.0.push((name.to_owned(), now));
            self.0.len()
        };
        let [hi, lo] = (id as u16).to_be_bytes();
        Some(Ipv4Addr::new(198, 19, hi, lo))
    }

    pub fn target(
        &self,
        domains: &Domains,
        protocol: Protocol,
        socket: std::net::SocketAddrV4,
        now: Instant,
    ) -> Option<Destination> {
        let [198, 19, hi, lo] = socket.ip().octets() else {
            return None;
        };
        let index = usize::from(u16::from_be_bytes([hi, lo])).checked_sub(1)?;
        let (name, start) = self.0.get(index)?;
        if now.saturating_duration_since(*start) >= Duration::from_secs(TTL.into())
            || !domains.matches(name, Some((protocol, socket.port())))
        {
            return None;
        }
        Some(Destination::Public {
            fqdn: format!("{name}."),
            port: socket.port(),
        })
    }
}

// Conservative subset of global unicast. Block the entire special-purpose
// parent prefixes (including their globally reachable exceptions), transition
// addresses, documentation networks and provider-local service endpoints.
pub(super) fn public(socket: SocketAddr) -> bool {
    match socket.ip() {
        IpAddr::V4(ip) => !matches!(
            ip.octets(),
            [0 | 10 | 127 | 224..=255, ..]
                | [100, 64..=127, ..]
                | [169, 254, ..]
                | [172, 16..=31, ..]
                | [192, 0, 0 | 2, _]
                | [192, 88, 99, _]
                | [192, 168, ..]
                | [198, 18 | 19, ..]
                | [198, 51, 100, _]
                | [203, 0, 113, _]
                | [168, 63, 129, 16]
        ),
        IpAddr::V6(ip) => {
            let [a, b, ..] = ip.segments();
            (0x2000..=0x3fff).contains(&a)
                && !matches!(
                    (a, b),
                    (0x2001, 0..=0x01ff | 0x0db8) | (0x2002, _) | (0x3fff, 0..=0x0fff)
                )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excludes_local_and_special_addresses() -> Result<()> {
        for address in [
            "0.0.0.0",
            "127.0.0.1",
            "10.0.0.1",
            "169.254.169.254",
            "100.64.1.1",
            "172.17.0.1",
            "192.168.1.1",
            "224.0.0.2",
            "::1",
            "::ffff:127.0.0.1",
            "64:ff9b::a00:1",
            "2002::1",
            "2001:db8::1",
            "fe80::1",
            "fd00::1",
        ] {
            assert!(!public(SocketAddr::new(address.parse()?, 443)), "{address}");
        }
        for address in ["1.1.1.1", "2606:4700:4700::1111"] {
            assert!(public(SocketAddr::new(address.parse()?, 443)));
        }
        Ok(())
    }
}
