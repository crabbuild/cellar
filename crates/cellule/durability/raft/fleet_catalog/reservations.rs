// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Provisioners can reserve identities ahead of storage admission. Only the
//! selected partition is read. Cross-partition claims share its publishing CAS.
use super::{
    nodes::{NodeRecord, NODE_KIND},
    resources::Authority,
    *,
};
use cellule_logic::consensus::NodeId;

const PREFIX: &str = "node-reservation/";

pub(super) fn reserved(change: &FleetChange) -> bool {
    change.table == FleetTable::Operations && change.key.starts_with(PREFIX)
}

/// A pending identity has no boot, discovery address, capacity or vote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetNodeReservation {
    /// Original reservation request. A later reservation requires a new ID.
    pub id: [u8; 16],
    pub spec: FleetNodeSpec,
}

pub struct FleetNodeReservationPage {
    pub entries: Vec<FleetNodeReservation>,
    pub next: Option<FleetCursor>,
}

impl FleetSnapshot {
    /// Pending identities across all discovery partitions at this cut.
    pub fn node_reservation_count(&self) -> u64 {
        self.head.reservation_count
    }

    async fn reservation_root(&self, partition: u16) -> Result<Option<[u8; 32]>> {
        if partition >= self.discovery_partitions().get() {
            return Err(FleetCatalogError::Invalid("reservation partition"));
        }
        let key = format!("partition/{partition}");
        self.owner
            .lookup(self.head.reservations, &key)
            .await?
            .map(|v| {
                <[u8; 32]>::try_from(v)
                    .ok()
                    .filter(|id| *id != [0; 32])
                    .ok_or(FleetCatalogError::Corrupt("reservation partition root"))
            })
            .transpose()
    }

    fn decode_reservation(&self, partition: u16, key: &str, bytes: &[u8]) -> Result<NodeRecord> {
        let record: NodeRecord = decode(NODE_KIND, bytes, 4096)?;
        record.validate(&self.owner)?;
        let node = record.reservation()?.spec.node;
        if hex::encode(node.bytes()) != key || self.discovery_partition(node) != partition {
            return Err(FleetCatalogError::Corrupt("reservation assignment"));
        }
        Ok(record)
    }
}

impl FleetCatalog {
    /// Point lookup. The partition comes from this fleet's pinned assignment.
    pub async fn node_reservation(
        &self,
        cut: &FleetSnapshot,
        node: NodeId,
        timeout: Duration,
    ) -> Result<Option<FleetNodeReservation>> {
        self.check_snapshot(cut)?;
        self.run(timeout, self.reservation_at(cut, node)).await
    }

    pub(super) async fn reservation_at(
        &self,
        cut: &FleetSnapshot,
        node: NodeId,
    ) -> Result<Option<FleetNodeReservation>> {
        let partition = cut.discovery_partition(node);
        let key = hex::encode(node.bytes());
        let root = cut.reservation_root(partition).await?;
        self.inner
            .lookup(root, &key)
            .await?
            .map(|v| cut.decode_reservation(partition, &key, &v)?.reservation())
            .transpose()
    }

    /// Continue only against the same immutable partition root.
    pub async fn node_reservation_page(
        &self,
        cut: &FleetSnapshot,
        partition: u16,
        after: Option<&FleetCursor>,
        limit: usize,
        timeout: Duration,
    ) -> Result<FleetNodeReservationPage> {
        self.check_snapshot(cut)?;
        if !(1..=128).contains(&limit) {
            return Err(FleetCatalogError::Limit);
        }
        self.run(timeout, async {
            let root = cut.reservation_root(partition).await?;
            if after.is_some_and(|c| c.index != root) {
                return Err(FleetCatalogError::Invalid("reservation cursor"));
            }
            let page = self.inner.scan(root, after, limit).await?;
            let entries = page
                .entries
                .into_iter()
                .map(|entry| {
                    cut.decode_reservation(partition, &entry.key, &entry.value)?
                        .reservation()
                })
                .collect::<Result<_>>()?;
            Ok(FleetNodeReservationPage {
                entries,
                next: page.next,
            })
        })
        .await
    }

    /// Reserve the node, disk, label and optional engine without taking a
    /// managed slot. Use a fresh request for admission or cancellation.
    pub async fn reserve_node(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        spec: &FleetNodeSpec,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        let record = self.registration_record(request, spec)?;
        let change = command(
            spec.node,
            request.id,
            Some(encode(NODE_KIND, &record, 4096)?),
        );
        self.submit_reservation(cut, request, vec![change], timeout)
            .await
    }

    /// Consume exactly this pending identity and register it for managed boot.
    pub async fn register_reserved_node(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        reservation: &FleetNodeReservation,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        let record = self.registration_record(request, &reservation.spec)?;
        let changes = vec![
            command(reservation.spec.node, reservation.id, None),
            FleetChange {
                table: FleetTable::Nodes,
                key: hex::encode(record.node),
                value: Some(encode(NODE_KIND, &record, 4096)?),
            },
        ];
        self.submit_reservation(cut, request, changes, timeout)
            .await
    }

    /// Release unadmitted claims only. A stale cancellation cannot release
    /// a new reservation for the same node or undo a managed admission.
    pub async fn cancel_node_reservation(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        node: NodeId,
        reservation: [u8; 16],
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.submit_reservation(
            cut,
            request,
            vec![command(node, reservation, None)],
            timeout,
        )
        .await
    }

    async fn submit_reservation(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        changes: Vec<FleetChange>,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.check_snapshot(cut)?;
        if request.principal.len() > 256 {
            return Err(FleetCatalogError::Limit);
        }
        let mutation = FleetMutation {
            id: request.id,
            operation: request.operation,
            expected_revision: request.expected_revision,
            principal: request.principal.clone(),
            changes,
        };
        mutation.validate()?;
        self.run(
            timeout,
            self.commit_with_disruption(
                cut,
                &mutation,
                None,
                Authority::NodeReservation,
                || Ok(()),
            ),
        )
        .await
    }

    // Run after journal reconciliation and before reserving immutable request
    // bytes. Ordinary registrations, imports and first-boot pins all pass here.
    pub(super) async fn apply_reservations(
        &self,
        cut: &FleetSnapshot,
        next: &mut Head,
        mutation: &FleetMutation,
        authority: Authority,
    ) -> Result<()> {
        if authority == Authority::NodeReservation {
            return self.change_reservation(cut, next, mutation).await;
        }
        for change in &mutation.changes {
            if reserved(change) {
                return Err(FleetCatalogError::Invalid("reserved node reservation key"));
            }
            if next.reservations.is_none() || change.table != FleetTable::Nodes {
                continue;
            }
            let value = change.value.as_deref().ok_or(FleetCatalogError::Conflict)?;
            let record: NodeRecord = decode(NODE_KIND, value, 4096)?;
            record.validate(&self.inner)?;
            if change.key != hex::encode(record.node) {
                return Err(FleetCatalogError::Conflict);
            }
            self.check_reservation_claims(cut, &record, None).await?;
        }
        Ok(())
    }

    async fn check_reservation_claims(
        &self,
        cut: &FleetSnapshot,
        record: &NodeRecord,
        expected: Option<[u8; 16]>,
    ) -> Result<Vec<String>> {
        let mut keys = record.reservation_claims();
        keys.push(format!("node/{}", hex::encode(record.node)));
        let refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
        let claims = self.inner.lookup_many(cut.head.reservations, &refs).await?;
        if claims
            .iter()
            .any(|v| v.as_deref() != expected.as_ref().map(|id| id.as_slice()))
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(keys)
    }

    async fn change_reservation(
        &self,
        cut: &FleetSnapshot,
        next: &mut Head,
        mutation: &FleetMutation,
    ) -> Result<()> {
        let invalid = || FleetCatalogError::Invalid("reservation command");
        let (change, admit) = match mutation.changes.as_slice() {
            [one] if reserved(one) => (one, None),
            [one, two]
                if reserved(one) && one.value.is_none() && two.table == FleetTable::Nodes =>
            {
                (one, Some(two))
            }
            _ => return Err(invalid()),
        };
        let (key, id) = change
            .key
            .strip_prefix(PREFIX)
            .and_then(|s| s.split_once('/'))
            .ok_or_else(invalid)?;
        let mut bytes = [0; 16];
        hex::decode_to_slice(key, &mut bytes).map_err(|_| invalid())?;
        let node = NodeId::new(bytes).map_err(|_| invalid())?;
        if change.value.is_none() && self.service_at(cut, node).await?.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        let partition = cut.discovery_partition(node);
        let root = cut.reservation_root(partition).await?;
        let old = self.inner.lookup(root, key).await?;
        let (record, adding) = match (old, &change.value) {
            (None, Some(new)) => (cut.decode_reservation(partition, key, new)?, true),
            (Some(old), None) => (cut.decode_reservation(partition, key, &old)?, false),
            _ => return Err(FleetCatalogError::Conflict),
        };
        let pending = record.reservation()?;
        if hex::encode(pending.id) != id || (adding && pending.id != mutation.id) {
            return Err(FleetCatalogError::Conflict);
        }
        if let Some(index) = &cut.head.retirements {
            self.reject_retired_identity(index, &record).await?;
        }
        if let Some(admit) = admit {
            let request = FleetRequestIdentity {
                id: mutation.id,
                operation: mutation.operation,
                principal: mutation.principal.clone(),
                expected_revision: mutation.expected_revision,
            };
            let exact = self.registration_record(&request, &pending.spec)?;
            if admit.key != key
                || admit.value.as_deref() != Some(encode(NODE_KIND, &exact, 4096)?.as_slice())
            {
                return Err(FleetCatalogError::Conflict);
            }
        }
        if adding || admit.is_some() {
            self.check_new_identity(cut, &record, admit.is_some())
                .await?;
        }
        let claims = self
            .check_reservation_claims(cut, &record, (!adding).then_some(pending.id))
            .await?;
        let updated = self
            .inner
            .update(root, key, change.value.clone(), 0)
            .await?;
        let directory_key = format!("partition/{partition}");
        let mut directory = self
            .inner
            .update(
                next.reservations,
                &directory_key,
                updated.map(|r| r.to_vec()),
                0,
            )
            .await?;
        for claim in claims {
            directory = self
                .inner
                .update(directory, &claim, adding.then(|| pending.id.to_vec()), 0)
                .await?;
        }
        next.reservations = directory;
        next.reservation_count = if adding {
            next.reservation_count
                .checked_add(1)
                .ok_or(FleetCatalogError::Limit)?
        } else {
            next.reservation_count
                .checked_sub(1)
                .ok_or(FleetCatalogError::Corrupt("reservation count"))?
        };
        if directory.is_some() != (next.reservation_count != 0) {
            return Err(FleetCatalogError::Corrupt("reservation directory"));
        }
        Ok(())
    }
}

fn command(node: NodeId, id: [u8; 16], value: Option<Vec<u8>>) -> FleetChange {
    FleetChange {
        table: FleetTable::Operations,
        key: format!("{PREFIX}{}/{}", hex::encode(node.bytes()), hex::encode(id)),
        value,
    }
}

#[cfg(test)]
#[path = "reservations_tests.rs"]
mod tests;
