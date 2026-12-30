// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Summaries survive provider restarts. An interrupted job can leave
//! unflushed counters. These totals are diagnostics, not billing receipts.
use super::policy::{Grant, NetworkStats};
use crate::unkernel::Unkernel;
use anyhow::{Context as _, Result};
use cellule::sdk::Context;

impl Grant {
    pub(super) async fn flush(&self, context: &Context) -> Result<NetworkStats> {
        let authority = context.container_provider_authority()?;
        let mut previous = self.flushed.lock().await;
        authority.check(context)?;
        let db = context.storage()?;
        let current = self.stats();
        let counts = |s: NetworkStats| {
            [
                s.leases,
                s.dns_queries,
                s.denied,
                s.limited,
                s.tcp_connections,
                s.udp_flows,
                s.bytes_sent,
                s.bytes_received,
            ]
        };
        let mut values = Vec::new();
        for (n, old) in counts(current).into_iter().zip(counts(*previous)) {
            values.push(
                i64::try_from(n.checked_sub(old).context("network counter regressed")?)?.into(),
            );
        }
        let totals = db.transaction_sync(|tx| {
            let db = tx.storage();
            db.sql("CREATE TABLE IF NOT EXISTS unkernel_network_usage (
                id INTEGER PRIMARY KEY CHECK(id=1),leases INTEGER NOT NULL,dns INTEGER NOT NULL,
                denied INTEGER NOT NULL,limited INTEGER NOT NULL,tcp INTEGER NOT NULL,udp INTEGER NOT NULL,
                sent INTEGER NOT NULL,received INTEGER NOT NULL)", &[])?;
            let (_, rows, _) = db.sql("INSERT INTO unkernel_network_usage VALUES(1,?,?,?,?,?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET leases=leases+excluded.leases,dns=dns+excluded.dns,
                denied=denied+excluded.denied,limited=limited+excluded.limited,tcp=tcp+excluded.tcp,
                udp=udp+excluded.udp,sent=sent+excluded.sent,received=received+excluded.received
                RETURNING leases,dns,denied,limited,tcp,udp,sent,received", &values)?;
            let row = rows.first().context("missing usage summary")?;
            let field = |i: usize| -> Result<u64> {
                Ok(u64::try_from(row[i].as_i64().context("invalid usage counter")?)?)
            };
            Ok(NetworkStats {
                leases: field(0)?,
                dns_queries: field(1)?,
                denied: field(2)?,
                limited: field(3)?,
                tcp_connections: field(4)?,
                udp_flows: field(5)?,
                bytes_sent: field(6)?,
                bytes_received: field(7)?,
                active_flows: current.active_flows,
            })
        })?;
        // A lost durability acknowledgement must not replay the local delta.
        *previous = current;
        drop(previous);
        db.sync().await?;
        authority.check(context)?;
        Ok(totals)
    }
}

impl Unkernel {
    /// Flush counters to the calling cell and return cumulative usage.
    /// Active flow count is an instantaneous reading, never restored.
    /// As with run_once, syncing also commits preceding cell writes.
    pub async fn flush_network_stats(&self, context: &Context) -> Result<NetworkStats> {
        self.gateway_grant(context)?.flush(context).await
    }
}
