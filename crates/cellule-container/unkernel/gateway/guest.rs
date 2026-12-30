// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Each activation uses a new switch. Attach the router first so the guest
//! always gets the same MAC as the interface captured in Linux memory.
use super::Driver;
use crate::{
    unkernel::{job::LIMITS, Network, Unkernel},
    Operation, Session, Validation,
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::Context;
use serde_json::json;

impl Unkernel {
    /// Linux enumerates eth0 at boot. When a configured cell creates an
    /// offline base, service only boot DHCP and take the link down before
    /// executing any setup. Neither a grant nor a driver enters a checkpoint.
    pub(in crate::unkernel) fn private_link(
        &self,
        context: &Context,
        online: bool,
        new_base: bool,
    ) -> Result<(Option<Network>, Option<Driver<'_>>)> {
        let provision = new_base
            && self
                .host
                .config
                .gateways
                .get(&context.identity().context(Validation)?.scope)
                .is_some_and(|grant| !grant.revoked.is_cancelled());
        if !online && !provision {
            return Ok((None, None));
        }
        let grant = self.gateway_grant(context)?;
        let network = Network::default();
        let driver = Driver::attach(grant, &network, online)?;
        Ok((Some(network), Some(driver)))
    }
}

async fn configure(session: &Session, context: &Context, script: &str) -> Result<()> {
    let command = ["/run/kw-lower/bin/busybox", "sh", "-ec", script];
    let result = session
        .execute(
            context,
            Operation::ExecOutput,
            json!({
                "options":{"cmd":command},"max_bytes":4096
            }),
            &LIMITS,
        )
        .await?;
    ensure!(
        result["exit_code"] == 0,
        "guest gateway configuration failed (exit {})",
        result["exit_code"]
    );
    Ok(())
}

pub(in crate::unkernel) async fn ready(
    session: &Session,
    context: &Context,
    restored: bool,
    online: bool,
) -> Result<()> {
    // The pinned initramfs starts udhcpc in the background on first boot.
    // A restored kernel needs a fresh lease even with the same guest IP.
    let script = if restored {
        r#"PATH=/run/kw-lower/bin
        test -e /sys/class/net/eth0 || exit 80
        ip link set eth0 up
        udhcpc -i eth0 -s /usr/lib/kw/udhcpc -q -n -t 3 -T 1 >/dev/null"#
    } else {
        "/usr/lib/kw/net wait"
    };
    // Keep DHCP and verification (or offline teardown) in one guest
    // invocation. The shell runs with -e, so a failed lease aborts setup.
    let finish = if online {
        r#"PATH=/run/kw-lower/bin
        ip -4 addr show eth0 | grep -q 'inet 10[.]77[.]0[.]2/24 '
        ip route | grep -q '^default via 10[.]77[.]0[.]1 '
        grep -q '^nameserver 10[.]77[.]0[.]1$' /etc/resolv.conf"#
    } else {
        DOWN
    };
    configure(session, context, &format!("{script}\n{finish}")).await
}

const DOWN: &str = r#"PATH=/run/kw-lower/bin
    ip addr flush dev eth0
    ip link set eth0 down
    rm -f /etc/resolv.conf
    : > /etc/resolv.conf
    if ip route | grep -q 'dev eth0'; then exit 81; fi"#;

pub(in crate::unkernel) async fn down(session: &Session, context: &Context) -> Result<()> {
    // The host has already dropped the forwarding driver. Clear the guest's
    // configuration too so an offline clone doesn't inherit a usable route.
    configure(session, context, DOWN).await
}
