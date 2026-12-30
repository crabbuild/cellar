// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One conditional object per service node, outside the fleet head. Its body
//! is also the receipt for the current heartbeat. Only the exact publication
//! can use it. No heartbeat can publish, withdraw or grant storage authority.
use super::*;
use crate::asyncrt;
use cellule_logic::{
    consensus::{NodeId, ProcessGeneration, ProposalId},
    service_availability::{Sample, Window, LIFETIME_MS},
};
use rand::Rng;
use serde::Deserialize;

const KIND: u8 = 196;
const MAX_BYTES: usize = 2048;
const TURN: Duration = Duration::from_secs(3);

/// Availability of the listener, independent of application readiness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FleetServiceAvailability {
    /// No confirmed heartbeat for this publication. Includes services whose
    /// provisioner owns liveness externally.
    Unconfirmed,
    /// A current exact-process heartbeat. The expiry is for diagnostics only.
    Live { sequence: u64, expires_at_ms: u64 },
    /// Too old or outside the allowed clock and commit bounds.
    Expired,
}

/// A targeted observation. It never authorizes a connection by itself.
#[derive(Clone, Debug)]
pub struct FleetServiceStatus {
    pub endpoint: FleetServiceEndpoint,
    pub availability: FleetServiceAvailability,
    pub(crate) deadline: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Heartbeat {
    catalog: [u8; 32],
    node: [u8; 16],
    boot: [u8; 16],
    process: [u8; 16],
    sequence: u64,
    issued: u64,
    predecessor_expiry: u64,
}

impl Heartbeat {
    fn window(&self) -> Window {
        Window {
            sequence: self.sequence,
            issued: self.issued,
            predecessor_expiry: self.predecessor_expiry,
        }
    }

    fn matches(&self, endpoint: &FleetServiceEndpoint) -> bool {
        self.catalog == endpoint.catalog
            && self.node == endpoint.node.bytes()
            && self.boot == endpoint.boot.bytes()
            && self.process == endpoint.process.bytes()
    }
}

struct Receipt {
    body: Heartbeat,
    token: String,
    modified: u64,
}

fn sample() -> Sample {
    Sample {
        mono: asyncrt::mono_ms(),
        wall: asyncrt::wall_ms() as u64,
    }
}

impl FleetCatalog {
    fn heartbeat_key(&self, node: NodeId) -> String {
        self.inner.key(&format!(
            "availability/{}/{}",
            hex::encode(self.inner.incarnation),
            hex::encode(node.bytes())
        ))
    }

    async fn heartbeat(&self, id: NodeId) -> Result<Option<Receipt>> {
        let Some((bytes, token, modified)) = self
            .inner
            .bucket
            .get_bounded_with_time(&self.heartbeat_key(id), MAX_BYTES)
            .await
            .map_err(FleetCatalogError::Storage)?
        else {
            return Ok(None);
        };
        let body: Heartbeat = decode(KIND, &bytes, MAX_BYTES)?;
        if body.catalog != self.catalog_id()?
            || body.node != id.bytes()
            || ProposalId::new(body.boot).is_err()
            || ProcessGeneration::new(body.process).is_err()
            || !body.window().valid()
            || modified <= 0
        {
            return Err(FleetCatalogError::Corrupt("service heartbeat"));
        }
        Ok(Some(Receipt {
            body,
            token,
            modified: modified as u64,
        }))
    }

    /// Read availability before checking current publication and denials.
    /// A replacement can only match a heartbeat for its own boot and process.
    pub async fn service_status(
        &self,
        id: NodeId,
        timeout: Duration,
    ) -> Result<Option<FleetServiceStatus>> {
        self.inner
            .domain
            .run(self.run(timeout, async {
                let start = sample();
                let receipt = self.heartbeat(id).await?;
                let Some(endpoint) = self.service_endpoint(id).await? else {
                    return Ok(None);
                };
                let mut status = FleetServiceStatus {
                    endpoint,
                    availability: FleetServiceAvailability::Unconfirmed,
                    deadline: None,
                };
                if let Some(r) = receipt.filter(|r| r.body.matches(&status.endpoint)) {
                    let window = r.body.window();
                    status.deadline = window.deadline(r.modified, start, sample());
                    status.availability = if status.deadline.is_some() {
                        FleetServiceAvailability::Live {
                            sequence: window.sequence,
                            expires_at_ms: window.expiry().ok_or(FleetCatalogError::Limit)?,
                        }
                    } else {
                        FleetServiceAvailability::Expired
                    };
                }
                Ok(Some(status))
            }))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
    }

    pub(crate) async fn start_heartbeat(
        &self,
        node: NodeId,
        boot: ProposalId,
        process: ProcessGeneration,
    ) -> Result<ServiceHeartbeat> {
        let catalog = self.owned_client(self.service_domain());
        // Capture the previous token BEFORE checking our boot. A delayed
        // publisher cannot acquire the successor's token after verification.
        let prior = catalog.run(TURN, catalog.heartbeat(node)).await?;
        if prior.as_ref().is_some_and(|r| r.body.boot == boot.bytes()) {
            return Err(FleetCatalogError::Conflict);
        }
        let now = sample();
        let mut lease = ServiceHeartbeat {
            catalog,
            node,
            token: prior.map(|r| r.token),
            body: Heartbeat {
                catalog: self.catalog_id()?,
                node: node.bytes(),
                boot: boot.bytes(),
                process: process.bytes(),
                sequence: 1,
                issued: now.wall,
                predecessor_expiry: 0,
            },
            deadline: now.mono.saturating_add(5000),
            renew_at: now.mono,
        };
        lease.publish(now).await?;
        Ok(lease)
    }
}

pub(crate) struct ServiceHeartbeat {
    catalog: FleetCatalog,
    node: NodeId,
    body: Heartbeat,
    token: Option<String>,
    deadline: u64,
    renew_at: u64,
}

impl ServiceHeartbeat {
    pub(crate) async fn maintain(mut self) -> anyhow::Result<()> {
        loop {
            asyncrt::sleep_until(self.renew_at).await;
            let now = sample();
            let next = self
                .body
                .window()
                .successor(now.wall)
                .ok_or(FleetCatalogError::Refused("service availability clock"))?;
            self.body.sequence = next.sequence;
            self.body.issued = next.issued;
            self.body.predecessor_expiry = next.predecessor_expiry;
            self.publish(now).await?;
        }
    }

    async fn publish(&mut self, issued: Sample) -> Result<()> {
        let bytes = encode(KIND, &self.body, MAX_BYTES)?;
        // Retain the same body and predecessor token across ambiguous writes.
        // The read-back must prove this sequence, even after a successful PUT.
        let (receipt, deadline) = asyncrt::timeout_at(self.deadline, async {
            loop {
                let start = sample();
                if start.mono >= self.deadline {
                    return Err(FleetCatalogError::Unconfirmed);
                }
                match self.catalog.run(TURN, self.attempt(&bytes)).await {
                    Ok(r) => {
                        let end = sample();
                        let deadline = self
                            .body
                            .window()
                            .deadline(r.modified, issued, end)
                            .filter(|_| end.mono < self.deadline)
                            .ok_or(FleetCatalogError::Refused("expired service heartbeat"))?;
                        return Ok((r, deadline));
                    }
                    Err(
                        FleetCatalogError::Unconfirmed
                        | FleetCatalogError::Storage(_)
                        | FleetCatalogError::Overloaded,
                    ) => {
                        let delay = asyncrt::rng("service-heartbeat-retry").gen_range(150..=350);
                        asyncrt::sleep(Duration::from_millis(delay)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        })
        .await
        .map_err(|_| FleetCatalogError::Unconfirmed)??;
        self.token = Some(receipt.token);
        self.deadline = deadline;
        let interval = LIFETIME_MS / 3;
        let jitter = asyncrt::rng("service-heartbeat").gen_range(0..=interval * 2 / 5);
        self.renew_at = issued.mono.saturating_add(interval * 4 / 5 + jitter);
        Ok(())
    }

    async fn attempt(&self, bytes: &[u8]) -> Result<Receipt> {
        let catalog = &self.catalog;
        let Some(endpoint) = catalog.service_endpoint(self.node).await? else {
            return Err(FleetCatalogError::Conflict);
        };
        if !self.body.matches(&endpoint) || asyncrt::mono_ms() >= self.deadline {
            return Err(FleetCatalogError::Conflict);
        }
        let put = catalog
            .inner
            .bucket
            .put_cas(
                &catalog.heartbeat_key(self.node),
                bytes.to_vec(),
                self.token.as_deref(),
            )
            .await;
        let receipt = catalog.heartbeat(self.node).await?;
        if let Some(r) = receipt {
            if r.body == self.body {
                return Ok(r);
            }
            if self.token.as_deref() != Some(r.token.as_str()) {
                return Err(FleetCatalogError::Conflict);
            }
        } else if self.token.is_some() {
            return Err(FleetCatalogError::Corrupt("missing service heartbeat"));
        }
        match put {
            Err(e) => Err(FleetCatalogError::Storage(e)),
            Ok(_) => Err(FleetCatalogError::Conflict),
        }
    }
}
