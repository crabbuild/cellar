// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn provider_profile_keeps_bridge_ingress_closed() -> Result<()> {
    let program = Program::render(&[], 39189, 39190, false, true, true)?;
    assert!(program
        .as_str()
        .contains("type filter hook input priority 0; policy drop;"));
    assert!(program.as_str().contains("iifname \"lo\" accept"));
    assert!(program.as_str().contains("ip daddr 127.0.0.1 return"));
    assert!(program
        .as_str()
        .contains("type filter hook output priority 0; policy drop;"));
    assert!(!Program::with_https(&[], 39189, 39190, false, true)?
        .as_str()
        .contains("inbound_fence"));
    Ok(())
}

#[test]
fn https_is_explicit_and_keeps_mark_and_offline_guards() -> Result<()> {
    let targets = [HttpTarget::https("*.internal")?];
    assert!(Program::new(&targets, 39189, 39190, false).is_err());
    let program = Program::with_https(&targets, 39189, 39190, false, true)?;
    assert!(program.as_str().contains("tcp dport { 80, 443 } redirect"));
    assert!(program.as_str().contains("meta mark 0xce1101 return"));
    assert!(program.as_str().contains("policy drop"));
    assert!(Program::with_https(&targets, 443, 39190, false, true).is_err());
    Ok(())
}

#[test]
fn invalid_or_conflicting_ports_and_over_budget_tables_refuse_before_effects() -> Result<()> {
    for (http, dns) in [
        (0, 39190),
        (39189, 0),
        (39189, 39189),
        (53, 39190),
        (39189, 53),
        (80, 39190),
        (39189, 80),
    ] {
        assert!(Program::new(&[], http, dns, false).is_err());
    }
    for port in [53, 39189, 39190] {
        assert!(Program::new(
            &[HttpTarget::parse(&format!("192.0.2.7:{port}"))?],
            39189,
            39190,
            false
        )
        .is_err());
    }
    let targets = (0..65)
        .map(|n| HttpTarget::parse(&format!("host{n}.internal")))
        .collect::<Result<Vec<_>>>()?;
    assert!(Program::new(&targets, 39189, 39190, false).is_err());
    assert!(Program::new(&targets[..64], 39189, 39190, false).is_ok());
    assert!(Program::new(
        &[
            HttpTarget::parse("192.0.2.7")?,
            HttpTarget::parse("192.0.2.7:80")?
        ],
        39189,
        39190,
        false
    )
    .is_err());
    Ok(())
}
