// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Individual or explicitly batched heartbeats outside the fleet head. Each body
//! is also the receipt for the current heartbeat. Only the exact publication
//! can use it. No heartbeat can publish, withdraw or grant storage authority.
use super::*;
use crate::asyncrt;
use anyhow::Context;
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
pub(super) struct Heartbeat {
    pub(super) catalog: [u8; 32],
    pub(super) node: [u8; 16],
    pub(super) boot: [u8; 16],
    pub(super) process: [u8; 16],
    pub(super) sequence: u64,
    pub(super) issued: u64,
    pub(super) predecessor_expiry: u64,
}

impl Heartbeat {
    pub(super) fn window(&self) -> Window {
        Window {
            sequence: self.sequence,
            issued: self.issued,
            predecessor_expiry: self.predecessor_expiry,
        }
    }

    pub(super) fn matches(&self, endpoint: &FleetServiceEndpoint) -> bool {
        self.catalog == endpoint.catalog
            && self.node == endpoint.node.bytes()
            && self.boot == endpoint.boot.bytes()
            && self.process == endpoint.process.bytes()
    }
}

pub(super) struct Receipt {
    pub(super) body: Heartbeat,
    pub(super) token: String,
    pub(super) modified: u64,
}

pub(super) fn sample() -> Sample {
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

    // A publication selects exactly one availability source. A configured
    // batch reader checks the grant around the shard read. A default reader
    // keeps the original one-cut individual path for unbatched services.
    pub(super) async fn read_service_state(
        &self,
        id: NodeId,
    ) -> Result<Option<(FleetServiceEndpoint, Option<Receipt>)>> {
        let individual = self.inner.service_batches.is_none();
        let initial = if individual {
            self.heartbeat(id).await?
        } else {
            None
        };
        let mut cut = self.inner.current().await?;
        let Some(mut endpoint) = self.endpoint_at(&cut, id).await? else {
            return Ok(None);
        };
        if individual && endpoint.batch.is_none() {
            return Ok(Some((endpoint, initial)));
        }
        loop {
            let receipt = match endpoint.batch {
                Some(grant) => self.batch_receipt(&endpoint, grant).await?,
                None => self.heartbeat(id).await?,
            };
            // Always recheck the mutable pin and head. Only reuse the
            // already verified immutable pages under an identical head.
            let next = self.inner.current().await?;
            if next.head == cut.head {
                return Ok(Some((endpoint, receipt)));
            }
            if next.revision() <= cut.revision() {
                return Err(FleetCatalogError::Conflict);
            }
            let Some(latest) = self.endpoint_at(&next, id).await? else {
                return Ok(None);
            };
            if latest.boot == endpoint.boot && latest.batch == endpoint.batch {
                return Ok(Some((latest, receipt)));
            }
            endpoint = latest;
            cut = next;
        }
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
                let Some((endpoint, receipt)) = self.read_service_state(id).await? else {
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
        signer: Option<ed25519_dalek::SigningKey>,
    ) -> anyhow::Result<ServiceHeartbeat> {
        let catalog = self.owned_client(self.service_domain());
        // Capture the previous token BEFORE checking our boot. A delayed
        // publisher cannot acquire the successor's token after verification.
        let prior = if signer.is_none() {
            catalog
                .run(TURN, catalog.heartbeat(node))
                .await
                .context("read predecessor heartbeat")?
        } else {
            None
        };
        if prior.as_ref().is_some_and(|r| r.body.boot == boot.bytes()) {
            return Err(FleetCatalogError::Conflict.into());
        }
        let now = sample();
        let mut lease = ServiceHeartbeat {
            catalog,
            node,
            token: prior.map(|r| r.token),
            signer,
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
        crate::bucket::CatalogPurpose::Heartbeat
            .during(lease.publish(now))
            .await
            .context("commit and verify first heartbeat")?;
        Ok(lease)
    }
}

pub(crate) struct ServiceHeartbeat {
    catalog: FleetCatalog,
    node: NodeId,
    body: Heartbeat,
    token: Option<String>,
    signer: Option<ed25519_dalek::SigningKey>,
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
            crate::bucket::CatalogPurpose::Heartbeat
                .during(self.publish(now))
                .await?;
        }
    }

    async fn publish(&mut self, issued: Sample) -> Result<()> {
        let bytes = encode(KIND, &self.body, MAX_BYTES)?;
        // Retain the same body and predecessor token across ambiguous writes.
        // The read-back must prove this sequence, even after a successful PUT.
        let mut reconcile = false;
        let (receipt, deadline) = asyncrt::timeout_at(self.deadline, async {
            loop {
                let start = sample();
                if start.mono >= self.deadline {
                    return Err(FleetCatalogError::Unconfirmed);
                }
                // Do not cancel a slow individual CAS at the batch RPC
                // timeout and immediately compete with it. The original
                // absolute startup or renewal deadline still bounds all I/O.
                let turn = if self.signer.is_some() {
                    TURN
                } else {
                    Duration::from_millis(self.deadline - start.mono)
                };
                match self
                    .catalog
                    .run(turn, self.attempt(&bytes, &mut reconcile))
                    .await
                {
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
        let delay = if self.signer.is_some() {
            service_batches::renewal_delay(self.node, issued.wall, interval)
        } else {
            let jitter = asyncrt::rng("service-heartbeat").gen_range(0..=interval * 2 / 5);
            interval * 4 / 5 + jitter
        };
        self.renew_at = issued.mono.saturating_add(delay);
        Ok(())
    }

    async fn attempt(&self, bytes: &[u8], reconcile: &mut bool) -> Result<Receipt> {
        let catalog = &self.catalog;
        if let Some(key) = &self.signer {
            return catalog
                .submit_heartbeat(
                    &self.body,
                    self.token.as_deref(),
                    key,
                    self.deadline,
                    reconcile,
                )
                .await;
        }
        // A cancelled PUT or failed read-back can hide a committed sequence.
        // Reconcile before spending another conditional write. Recheck current
        // authority even when we already have the exact receipt.
        let recovered = if *reconcile {
            self.confirm().await?
        } else {
            None
        };
        let Some(endpoint) = catalog.service_endpoint(self.node).await? else {
            return Err(FleetCatalogError::Conflict);
        };
        if endpoint.batch.is_some()
            || !self.body.matches(&endpoint)
            || asyncrt::mono_ms() >= self.deadline
        {
            return Err(FleetCatalogError::Conflict);
        }
        if let Some(receipt) = recovered {
            return Ok(receipt);
        }
        *reconcile = true;
        let put = catalog
            .inner
            .bucket
            .put_cas(
                &catalog.heartbeat_key(self.node),
                bytes.to_vec(),
                self.token.as_deref(),
            )
            .await;
        if let Some(receipt) = self.confirm().await? {
            return Ok(receipt);
        }
        match put {
            Err(e) => Err(FleetCatalogError::Storage(e)),
            Ok(_) => Err(FleetCatalogError::Conflict),
        }
    }

    // None means the original CAS precondition still holds. Never adopt
    // another sequence's token to make a retry succeed.
    async fn confirm(&self) -> Result<Option<Receipt>> {
        match self.catalog.heartbeat(self.node).await? {
            Some(r) if r.body == self.body => Ok(Some(r)),
            Some(r) if self.token.as_deref() == Some(r.token.as_str()) => Ok(None),
            Some(_) => Err(FleetCatalogError::Conflict),
            None if self.token.is_some() => {
                Err(FleetCatalogError::Corrupt("missing service heartbeat"))
            }
            None => Ok(None),
        }
    }
}
