// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn transport_pins_are_exact_and_stable_in_receipts() -> Result<()> {
    let target = "192.0.2.5:443".parse()?;
    let udp = "192.0.2.6:443".parse()?;
    let policy = Gateway::default()
        .allow_tcp("EXAMPLE.test.", target)?
        .allow_udp("example.test", udp)?;
    let reordered = Gateway::default()
        .allow_udp("example.test", udp)?
        .allow_tcp("example.test", target)?;
    assert_eq!(policy.fingerprint()?, reordered.fingerprint()?);
    assert_ne!(
        policy.fingerprint()?,
        reordered.limits(2, 1024, 1024)?.fingerprint()?
    );
    let ip = policy.resolve("example.test").unwrap();
    let remote = SocketAddrV4::new(ip, 443);
    assert_eq!(
        policy.target(Protocol::Tcp, remote),
        Some(Destination::Fixed(target.into()))
    );
    assert_eq!(
        policy.target(Protocol::Udp, remote),
        Some(Destination::Fixed(udp.into()))
    );
    assert_eq!(policy.target(Protocol::Tcp, target), None);
    assert_eq!(
        policy.target(Protocol::Tcp, SocketAddrV4::new(ip, 444)),
        None
    );
    assert_eq!(policy.resolve("other.example.test"), None);
    assert!(policy.allow_tcp("example.test", udp).is_err());
    for host in ["", "*.test", "127.0.0.1", "one..two", "a/b"] {
        assert!(Gateway::default().allow_tcp(host, target).is_err());
    }
    for bad in [
        "127.0.0.1:0",
        "255.255.255.255:80",
        "0.0.0.0:80",
        "224.0.0.1:80",
    ] {
        assert!(Gateway::default()
            .allow_udp("app.test", bad.parse()?)
            .is_err());
    }
    assert!(Gateway::default().limits(0, 1, 1).is_err());
    assert!(Gateway::default().limits(65, 1, 1).is_err());
    Ok(())
}

#[tokio::test]
async fn job_and_cell_limits_charge_actual_io_and_release_slots() -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let grant = Grant {
                policy: Gateway::default().limits(1, 4, 6)?,
                meter: Mutex::default(),
                flushed: Default::default(),
                revoked: Default::default(),
            };
            let slot = grant.slot().unwrap();
            assert!(grant.slot().is_none());
            drop(slot);
            assert!(grant.slot().is_some());
            let mut first = Budget::new(&grant);
            let mut second = Budget::new(&grant);
            first.transfer(Payload::TcpWrite, 9, |n| {
                assert_eq!(n, 4);
                Ok(3)
            })??;
            assert!(first
                .transfer(Payload::UdpWrite, 2, |_| panic!(
                    "oversized datagram was sent"
                ))
                .is_err());
            first.transfer(Payload::TcpRead, 16, Ok)??;
            first.transfer(Payload::TcpRead, 16, |_| Ok(0))??;
            assert!(first.transfer(Payload::TcpRead, 16, Ok).is_err());
            second.transfer(Payload::UdpRead, 2, Ok)??;
            assert!(second.transfer(Payload::TcpWrite, 1, Ok).is_err());
            grant.revoked.cancel();
            assert!(grant.slot().is_none());
            assert!(Budget::new(&grant)
                .transfer(Payload::TcpWrite, 1, |_| panic!("revoked grant"))
                .is_err());
            let stats = grant.meter.lock().unwrap().stats;
            assert_eq!(
                (
                    stats.bytes_sent,
                    stats.bytes_received,
                    stats.limited,
                    stats.active_flows
                ),
                (3, 3, 4, 0)
            );
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[test]
fn guest_alias_routes_only_pinned_ipv6_transports() -> Result<()> {
    let dest = "[::1]:443".parse()?;
    let policy = Gateway::default().allow_tcp_v6("local.test", dest)?;
    let guest = SocketAddrV4::new(policy.resolve("local.test").unwrap(), 443);
    assert_eq!(
        policy.target(Protocol::Tcp, guest),
        Some(Destination::Fixed(SocketAddr::V6(dest)))
    );
    assert_eq!(policy.target(Protocol::Udp, guest), None);
    for bad in [
        "[::]:80",
        "[ff02::1]:80",
        "[::ffff:127.0.0.1]:80",
        "[fe80::1]:80",
    ] {
        assert!(Gateway::default()
            .allow_udp_v6("local.test", bad.parse()?)
            .is_err());
    }
    Ok(())
}

#[tokio::test]
async fn hostname_resolution_intersects_only_explicit_ips_and_ports() -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let approved = ["127.0.0.1".parse()?, "::1".parse()?];
            let host = "service.test";
            let policy = Gateway::default().allow_tcp_dns(host, "localhost", 443, &approved)?;
            let endpoint = SocketAddrV4::new(policy.resolve(host).unwrap(), 443);
            let socket = policy
                .target(Protocol::Tcp, endpoint)
                .unwrap()
                .endpoint()
                .await?;
            assert!(approved.contains(&socket.ip()));
            assert_eq!(socket.port(), 443);
            assert!(policy.target(Protocol::Udp, endpoint).is_none());
            let blocked = Gateway::default().allow_tcp_dns(
                host,
                "localhost",
                443,
                &["192.0.2.1".parse()?],
            )?;
            assert_ne!(blocked.fingerprint()?, policy.fingerprint()?);
            assert_eq!(
                blocked
                    .target(Protocol::Tcp, endpoint)
                    .unwrap()
                    .endpoint()
                    .await
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::PermissionDenied
            );
            assert!(Gateway::default()
                .allow_udp_dns(host, "localhost", 53, &[])
                .is_err());
            assert!(Gateway::default()
                .allow_tcp_dns(host, "*", 443, &approved)
                .is_err());
            assert!(Gateway::default()
                .allow_udp_dns(host, "localhost", 0, &approved)
                .is_err());
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test]
async fn rotating_aliases_are_scoped_bounded_and_expire() -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let policy = Gateway::default()
                .allow_public_tcp("*.Example.com", 443)?
                .allow_public_udp("example.com", 55)?;
            assert!(Gateway::default().allow_public_tcp("*.com", 443).is_err());
            let now = asyncrt::instant();
            let mut aliases = Aliases::default();
            let routes = &policy.domains;
            assert!(aliases.resolve(routes, "evil-example.com", now).is_none());
            let name = "docs.example.com";
            let ip = aliases.resolve(routes, name, now).unwrap();
            let endpoint = SocketAddrV4::new(ip, 443);
            let tcp = Protocol::Tcp;
            let target = aliases.target(routes, tcp, endpoint, now);
            assert!(
                matches!(target, Some(Destination::Public{fqdn,..}) if fqdn=="docs.example.com.")
            );
            assert!(aliases
                .target(routes, Protocol::Udp, endpoint, now)
                .is_none());
            assert!(aliases
                .target(routes, tcp, SocketAddrV4::new(ip, 80), now)
                .is_none());
            assert!(aliases
                .target(routes, tcp, endpoint, now + Duration::from_secs(30))
                .is_none());
            for i in 1..1024 {
                let alias = format!("host-{i}.example.com");
                assert!(aliases.resolve(routes, &alias, now).is_some());
            }
            assert!(aliases
                .resolve(routes, "overflow.example.com", now)
                .is_none());
            assert_eq!(aliases.resolve(routes, name, now), Some(ip));
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[test]
fn inspected_routes_bind_protocol_and_name_to_receipts() -> Result<()> {
    let target: SocketAddr = "192.0.2.2:8080".parse()?;
    let name = "mirror.test";
    let host = Gateway::default().allow_http_host(name, target)?;
    let sni = Gateway::default().allow_tls_sni(name, target)?;
    let raw = Gateway::default().allow_tcp(name, "192.0.2.2:8080".parse()?)?;
    assert_ne!(host.fingerprint()?, sni.fingerprint()?);
    assert_ne!(host.fingerprint()?, raw.fingerprint()?);
    assert!(host.allow_tls_sni(name, target).is_err());
    Ok(())
}
