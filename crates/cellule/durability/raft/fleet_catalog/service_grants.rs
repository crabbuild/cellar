// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A grant protects the inputs to endpoint_at, never a storage or voting
//! decision. Every writer uses the same head CAS. Before changing any of
//! those inputs it must permanently close the old gate and drain readers.
//! A cancelled writer can leave a closed gate, but cannot reopen it.
use super::service_availability::sample;
use super::*;
use cellule_logic::{
    consensus::NodeId,
    service_availability::{Sample, OFFSET_MS},
};

const KEY: &str = "service-read-grants/open";
const OPEN: &[u8] = b"open";
const CLOSED: &[u8] = b"closed";
const READ_MS: u64 = 2_000;
const REFRESH_MS: u64 = 250;

// Cover both extremes of the existing participant clock bound, including
// a reader whose monotonic clock stops during machine suspension.
const DRAIN_MS: u64 = READ_MS + 2 * OFFSET_MS + 1;

fn path(id: [u8; 16]) -> String {
    format!("service-read-grants/{}", hex::encode(id))
}

impl FleetCatalog {
    /// Arm bounded application reads for a stable service roster. This is
    /// a journaled provisioning operation. Upgrade all catalog writers first.
    /// An authority change closes this generation before publishing and
    /// requires a new request to rearm. Allow at least the drain interval
    /// (just over three seconds) in the changing writer's timeout.
    pub async fn open_service_read_grants(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.check_snapshot(cut)?;
        histories::validate_request(request)?;
        let mutation = FleetMutation {
            id: request.id,
            operation: request.operation,
            principal: request.principal.clone(),
            expected_revision: request.expected_revision,
            changes: vec![FleetChange {
                table: FleetTable::Operations,
                key: KEY.to_owned(),
                value: Some(request.id.to_vec()),
            }],
        };
        mutation.validate()?;
        self.run(
            timeout,
            Box::pin(self.commit_with_disruption(
                cut,
                &mutation,
                None,
                resources::Authority::ServiceGrants,
                || Ok(()),
            )),
        )
        .await
    }

    pub(super) async fn prepare_service_grants(
        &self,
        head: &Head,
        next: &mut Head,
        mutation: &FleetMutation,
        authority: resources::Authority,
    ) -> Result<()> {
        use resources::Authority;
        let opening = authority == Authority::ServiceGrants;
        if opening
            != mutation
                .changes
                .iter()
                .any(|change| change.table == FleetTable::Operations && change.key == KEY)
        {
            return Err(FleetCatalogError::Invalid("service read grant authority"));
        }
        // ServiceRenewal proves that only the gossip generation changed.
        // All other binding mutations, either issuer policy and both kinds
        // of denied leaves must go through the drain.
        let change = (head.services != next.services && authority != Authority::ServiceRenewal)
            || head.discovery_denials != next.discovery_denials
            || head.trust_rollout != next.trust_rollout;
        if opening || change {
            if let Some(id) = head.service_grants {
                self.drain_service_grants(id).await?;
                next.service_grants = None;
            }
            if opening {
                self.inner
                    .create_exact(&path(mutation.id), OPEN, 16)
                    .await?;
                next.service_grants = Some(mutation.id);
            }
        }
        Ok(())
    }

    async fn gate(&self, id: [u8; 16]) -> Result<Option<String>> {
        let (bytes, token) = self
            .inner
            .bucket
            .get_bounded(&self.inner.key(&path(id)), 16)
            .await
            .map_err(FleetCatalogError::Storage)?
            .ok_or(FleetCatalogError::MissingRoot)?;
        match bytes.as_ref() {
            OPEN => Ok(Some(token)),
            CLOSED => Ok(None),
            _ => Err(FleetCatalogError::Corrupt("service read gate")),
        }
    }

    async fn drain_service_grants(&self, id: [u8; 16]) -> Result<()> {
        if let Some(token) = self.gate(id).await? {
            let result = self
                .inner
                .bucket
                .put_cas(&self.inner.key(&path(id)), CLOSED.to_vec(), Some(&token))
                .await;
            // Also reconcile an ambiguous reply or another writer's close.
            if self.gate(id).await?.is_some() {
                return Err(result
                    .err()
                    .map_or(FleetCatalogError::Unconfirmed, FleetCatalogError::Storage));
            }
        }
        // Even a second writer observing CLOSED starts its own full drain.
        // Recheck the actual monotonic time after every timer completion.
        let domain = &self.inner.domain;
        let now = || domain.mono_ms().map_err(|_| FleetCatalogError::Closed);
        let until = now()?
            .checked_add(DRAIN_MS)
            .ok_or(FleetCatalogError::Limit)?;
        while now()? < until {
            domain
                .sleep_until(until)
                .map_err(|_| FleetCatalogError::Closed)?
                .await;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Grants(Mutex<Option<Grant>>);

struct Grant {
    owner: DomainToken,
    generation: u64,
    // Absence can only select the fresh read path. Remember it briefly
    // so a closed gate does not serialize all dials behind its GET.
    authority: Option<(Head, String)>,
    start: Sample,
}

impl Grant {
    fn reusable(&self, owner: &DomainToken, generation: u64, now: Sample) -> bool {
        self.generation == generation
            && self.owner.same_owner(owner)
            && [
                now.wall.checked_sub(self.start.wall),
                now.mono.checked_sub(self.start.mono),
            ]
            .into_iter()
            .all(|age| age.is_some_and(|v| v < READ_MS - REFRESH_MS))
    }
}

impl FleetCatalog {
    // Page continuation may borrow an already-open cut, never wait behind
    // a refresh, open a new grant or advance its observation time. A cached
    // page can only propose a candidate for the exact pre-dial check.
    pub(super) fn cached_service_page_cut(&self, generation: u64) -> Result<Option<FleetSnapshot>> {
        let inner = &self.inner;
        let Ok(cached) = inner.heartbeat_io.grants.0.try_lock() else {
            return Ok(None);
        };
        cached
            .as_ref()
            .filter(|grant| grant.reusable(&inner.domain, generation, sample()))
            .and_then(|grant| grant.authority.as_ref())
            .map(|(head, token)| inner.snapshot(head.clone(), token.clone()))
            .transpose()
    }

    async fn service_grant(&self, generation: u64) -> Result<Option<(FleetSnapshot, Sample)>> {
        let inner = &self.inner;
        let mut cached = inner.heartbeat_io.grants.0.lock().await;
        // One bounded refresh per catalog family. Keep no Arc back to Inner.
        let start = sample();
        if let Some(grant) = cached
            .as_ref()
            .filter(|g| g.reusable(&inner.domain, generation, start))
        {
            return grant
                .authority
                .as_ref()
                .map(|(head, token)| {
                    Ok((inner.snapshot(head.clone(), token.clone())?, grant.start))
                })
                .transpose();
        }
        *cached = None;
        let cut = inner.current().await?;
        let open = match cut.head.service_grants {
            Some(id) => self.gate(id).await?.is_some(),
            None => false,
        };
        let grant = Grant {
            owner: inner.domain.clone(),
            generation,
            authority: open.then(|| (cut.head.clone(), cut.token.clone())),
            start,
        };
        if !grant.reusable(&inner.domain, generation, sample()) {
            return Err(FleetCatalogError::Unconfirmed);
        }
        *cached = Some(grant);
        Ok(open.then_some((cut, start)))
    }

    pub(crate) async fn granted_service_status(
        &self,
        node: NodeId,
        timeout: Duration,
        generation: u64,
    ) -> Result<Option<FleetServiceStatus>> {
        self.inner
            .domain
            .run(self.run(timeout, async {
                if let Some((cut, start)) = self.service_grant(generation).await? {
                    let Some(endpoint) = self.heartbeat_endpoint(&cut, node).await? else {
                        return Ok(None);
                    };
                    if let Some(batch) = endpoint.batch {
                        let (proof, observed) = self.granted_receipt(&endpoint, batch).await?;
                        let mut status = FleetServiceStatus::from_receipt(
                            endpoint,
                            proof,
                            observed,
                            (&cut.head).into(),
                        )?;
                        let now = sample();
                        let mono = start
                            .mono
                            .checked_add(READ_MS)
                            .ok_or(FleetCatalogError::Limit)?;
                        let wall = start
                            .wall
                            .checked_add(READ_MS)
                            .ok_or(FleetCatalogError::Limit)?;
                        if now.mono >= mono
                            || now.wall >= wall
                            || now.wall < start.wall
                            || now.mono < start.mono
                        {
                            return Err(FleetCatalogError::Unconfirmed);
                        }
                        status.deadline = status.deadline.map(|end| end.min(mono));
                        status.wall_end = status.wall_end.min(wall);
                        return Ok(Some(status));
                    }
                }
                // Closed or unarmed, or an individual (unsigned) heartbeat.
                // Never downgrade a failed grant read to a locally cached answer.
                let start = sample();
                let Some((endpoint, receipt, authority)) = self
                    .read_service_state(node, service_availability::ReadPurpose::Grouped)
                    .await?
                else {
                    return Ok(None);
                };
                FleetServiceStatus::from_receipt(endpoint, receipt, start, authority).map(Some)
            }))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
    }
}

#[cfg(test)]
#[path = "service_grants_tests.rs"]
mod tests;
