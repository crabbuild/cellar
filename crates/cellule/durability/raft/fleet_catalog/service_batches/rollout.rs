// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Read-only checks for a single provisioned format change. The writer never
//! queues a shadow operation. Only a real publication can change the source.
use super::*;
use cellule_logic::{consensus::ProposalId, service_availability::LIFETIME_MS};

/// Advisory result for the exact request and predecessor supplied to
/// `preview_heartbeat_change`. Neither variant reserves space or proves liveness.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum FleetHeartbeatChange {
    /// The individual publisher can acquire its own conditional write token.
    Individual {
        previous_policy: NonZeroU64,
        shard: u8,
    },
    /// Projected first publication and next renewal on an otherwise stable shard.
    /// Sizes include space for carrying the new row's original version ID.
    Batched {
        policy: NonZeroU64,
        shard: u8,
        writer_epoch: NonZeroU64,
        rows: usize,
        initial_reserved_bytes: usize,
        renewal_reserved_bytes: usize,
        renewal_delay_ms: u64,
    },
}

impl FleetServiceEndpoint {
    /// The publication's pinned heartbeat policy and shard, or None for
    /// individual records. This does not imply a confirmed heartbeat.
    pub fn heartbeat_batch(&self) -> Option<(NonZeroU64, u8)> {
        self.batch.map(|g| (g.policy, g.shard))
    }
}

impl FleetCatalog {
    /// Select individual heartbeats for future listener registrations on a
    /// separate handle. Existing listeners and readers keep their binding.
    pub fn with_individual_heartbeats(&self) -> Result<Self> {
        let mut client = self.owned_client(self.service_domain());
        Arc::get_mut(&mut client.inner)
            .ok_or(FleetCatalogError::Conflict)?
            .service_batches = None;
        Ok(client)
    }

    /// Check one exact-boot replacement without publishing, withdrawing or
    /// sending a pulse. Run a batch preview on the intended writer itself,
    /// using its actual fencing identity. Run rollback on an individual handle.
    /// The original request, TLS checks, admission and confirmation are still
    /// required. An empty shard cannot establish provider version support.
    pub async fn preview_heartbeat_change(
        &self,
        request: &FleetRequestIdentity,
        service: &FleetServiceRegistration,
        timeout: Duration,
    ) -> Result<FleetHeartbeatChange> {
        histories::validate_request(request)?;
        let node = service.reservation.spec.node;
        let boot = ProposalId::new(request.id)
            .map_err(|_| FleetCatalogError::Invalid("service replacement boot"))?;
        self.inner
            .domain
            .run(self.run(timeout, async {
                let start = sample();
                let cut = self.inner.current().await?;
                if cut.revision() != request.expected_revision
                    || cut.disruption_held()
                    || self.reservation_at(&cut, node).await?.as_ref() != Some(&service.reservation)
                    || self
                        .inner
                        .lookup(cut.head.journal, &hex::encode(request.id))
                        .await?
                        .is_some()
                {
                    return Err(FleetCatalogError::Conflict);
                }
                let current = self
                    .endpoint_at(&cut, node)
                    .await?
                    .ok_or(FleetCatalogError::Conflict)?;
                if service.replaces != Some(current.boot)
                    || boot == current.boot
                    || service.process == current.process
                {
                    return Err(FleetCatalogError::Conflict);
                }
                // For rollback the individual object is only a CAS predecessor.
                // Never consult the retiring writer or require it to be live.
                let prior = self.heartbeat(node).await?;
                let (change, window) = match (current.batch, &self.inner.service_batches) {
                    (Some(grant), None) => {
                        if prior.is_some_and(|p| p.body.boot == request.id) {
                            return Err(FleetCatalogError::Conflict);
                        }
                        (
                            FleetHeartbeatChange::Individual {
                                previous_policy: grant.policy,
                                shard: grant.shard,
                            },
                            None,
                        )
                    }
                    (None, Some(writer)) if writer.route.is_none() => {
                        let prior = prior
                            .filter(|p| p.body.matches(&current))
                            .ok_or(FleetCatalogError::Unconfirmed)?;
                        let mut target = current;
                        target.boot = boot;
                        target.process = service.process;
                        let change = self.shadow_batch(&cut, writer, target).await?;
                        (change, Some((prior.body.window(), prior.modified)))
                    }
                    _ => return Err(FleetCatalogError::Invalid("heartbeat change target")),
                };
                if self.inner.current().await?.head != cut.head {
                    return Err(FleetCatalogError::Conflict);
                }
                if window
                    .is_some_and(|(w, modified)| w.deadline(modified, start, sample()).is_none())
                {
                    return Err(FleetCatalogError::Refused("expired service heartbeat"));
                }
                Ok(change)
            }))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
    }

    async fn shadow_batch(
        &self,
        cut: &FleetSnapshot,
        writer: &Writer,
        mut target: FleetServiceEndpoint,
    ) -> Result<FleetHeartbeatChange> {
        // Disposable signing material never enters a grant in the catalog.
        let key = self.heartbeat_signer().ok_or(FleetCatalogError::Conflict)?;
        let node = target.node;
        let grant = self
            .batch_grant(node, Some(&key))?
            .ok_or(FleetCatalogError::Conflict)?;
        target.batch = Some(grant);
        let current = self.read_batch(grant, None).await?;
        let mut batch = self.next_batch(writer, grant, current.as_ref())?;
        let additions = usize::from(batch.row(node).is_none());
        self.reclaim_rows(cut, &mut batch, additions).await?;
        let mut body = Heartbeat {
            catalog: target.catalog,
            node: node.bytes(),
            boot: target.boot.bytes(),
            process: target.process.bytes(),
            issued: sample().wall,
            sequence: 1,
            predecessor_expiry: 0,
        };
        let first = Pulse::signed(body.clone(), None, grant, &key)?;
        first.verify(&target, grant)?;
        let initial_reserved_bytes = batch.place(&first, batch.reserved_size()?)?;
        let renewal_delay_ms = renewal_delay(node, body.issued, LIFETIME_MS / 3);
        let issued = body
            .issued
            .checked_add(renewal_delay_ms)
            .ok_or(FleetCatalogError::Limit)?;
        let next = body
            .window()
            .successor(issued)
            .ok_or(FleetCatalogError::Limit)?;
        body.issued = next.issued;
        body.predecessor_expiry = next.predecessor_expiry;
        body.sequence = next.sequence;
        let pulse = Pulse::signed(body, Some(hex::encode(first.op.id()?)), grant, &key)?;
        pulse.verify(&target, grant)?;
        batch.revision = batch
            .revision
            .checked_add(1)
            .ok_or(FleetCatalogError::Limit)?;
        let renewal_reserved_bytes = batch.place(&pulse, batch.reserved_size()?)?;
        Ok(FleetHeartbeatChange::Batched {
            policy: batch.policy,
            shard: batch.shard,
            writer_epoch: writer.epoch,
            rows: batch.rows.len(),
            initial_reserved_bytes,
            renewal_reserved_bytes,
            renewal_delay_ms,
        })
    }
}
