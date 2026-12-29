// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The permanent Nodes table remains authoritative for inventory, archive
//! lineage and exact retries. A terminal receipt removes only its live slot.
//! A failed CAS cannot publish the smaller roster or its permanent claims.
use super::{
    nodes::{NodeRecord, NODE_KIND},
    records::Retirements,
    *,
};
use cellule_logic::consensus::NodeId;

impl Head {
    pub(super) fn roster_root(&self) -> Option<[u8; 32]> {
        self.retirements
            .as_ref()
            .map_or(self.tables[FleetTable::Nodes.slot()], |r| r.roster)
    }
}

fn keys(record: &NodeRecord) -> Result<Vec<String>> {
    let mut keys = vec![
        format!("node/{}", hex::encode(record.node)),
        format!("disk/{}", hex::encode(record.disk_identity()?.bytes())),
    ];
    if let Some(engine) = record.storage_instance {
        keys.push(format!("engine/{}", hex::encode(engine)));
    }
    Ok(keys)
}

impl FleetCatalog {
    pub(super) async fn check_retired_claims(
        &self,
        snapshot: &FleetSnapshot,
        mutation: &FleetMutation,
    ) -> Result<()> {
        let Some(index) = &snapshot.head.retirements else {
            return Ok(());
        };
        for change in mutation
            .changes
            .iter()
            .filter(|c| c.table == FleetTable::Nodes)
        {
            let value = change.value.as_deref().ok_or(FleetCatalogError::Conflict)?;
            let record: NodeRecord = decode(NODE_KIND, value, 4096)?;
            record.validate(&self.inner)?;
            if change.key != hex::encode(record.node) {
                return Err(FleetCatalogError::Conflict);
            }
            self.reject_retired_identity(index, &record).await?;
        }
        Ok(())
    }

    pub(super) async fn reject_retired_identity(
        &self,
        index: &Retirements,
        record: &NodeRecord,
    ) -> Result<()> {
        let claims = keys(record)?;
        if self
            .inner
            .lookup_many(
                Some(index.claims),
                &claims.iter().map(String::as_str).collect::<Vec<_>>(),
            )
            .await?
            .iter()
            .any(Option::is_some)
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    pub(super) async fn update_roster(
        &self,
        next: &mut Head,
        change: &FleetChange,
        retiring: Option<&NodeRecord>,
    ) -> Result<()> {
        let roster = next.roster_root();
        if let Some(record) = retiring {
            // The terminal mutation contains exactly one node, checked against
            // its removal proof before this function. Recheck the old slot.
            let raw = self
                .inner
                .lookup(roster, &change.key)
                .await?
                .ok_or(FleetCatalogError::Conflict)?;
            let mut old: NodeRecord = decode(NODE_KIND, &raw, 4096)?;
            old.complete_removal(record.operation().ok_or(FleetCatalogError::Conflict)?)?;
            if old != *record {
                return Err(FleetCatalogError::Conflict);
            }
            let digest = hash(change.value.as_deref().ok_or(FleetCatalogError::Conflict)?);
            let mut claims = next.retirements.as_ref().map(|r| r.claims);
            for key in keys(record)? {
                claims = self
                    .inner
                    .update(claims, &key, Some(digest.to_vec()), 0)
                    .await?;
            }
            let roster = self.inner.update(roster, &change.key, None, 0).await?;
            next.retirements = Some(Box::new(Retirements {
                roster,
                claims: claims.ok_or(FleetCatalogError::Conflict)?,
            }));
            // A retired generation is no longer a live publication. The
            // original signed request and its journal receipt remain rooted.
            if next.discovery.is_some() {
                let key = format!("{}{}", discovery_index::PREFIX, change.key);
                next.discovery = self.inner.update(next.discovery, &key, None, 0).await?;
            }
        } else if let Some(index) = next.retirements.as_mut() {
            index.roster = self
                .inner
                .update(roster, &change.key, change.value.clone(), 0)
                .await?;
        }
        Ok(())
    }

    /// A missing live row can be accounted for only by its permanent record
    /// and all three claim paths in the very same catalog cut.
    pub(super) async fn retired_record(
        &self,
        cut: &FleetSnapshot,
        node: [u8; 16],
    ) -> Result<NodeRecord> {
        let index = cut
            .head
            .retirements
            .as_ref()
            .ok_or(FleetCatalogError::InventoryIncomplete)?;
        let bytes = self
            .inner
            .lookup(
                cut.head.tables[FleetTable::Nodes.slot()],
                &hex::encode(node),
            )
            .await?
            .ok_or(FleetCatalogError::InventoryIncomplete)?;
        let record: NodeRecord = decode(NODE_KIND, &bytes, 4096)?;
        record.validate(&self.inner)?;
        if record.node != node || record.state != FleetNodeState::Removed || record.boot.is_none() {
            return Err(FleetCatalogError::InventoryIncomplete);
        }
        let digest = hash(&bytes);
        let claims = keys(&record)?;
        let entries = self
            .inner
            .lookup_many(
                Some(index.claims),
                &claims.iter().map(String::as_str).collect::<Vec<_>>(),
            )
            .await?;
        if entries.len() != 3 || entries.iter().any(|v| v.as_deref() != Some(&digest[..])) {
            return Err(FleetCatalogError::Corrupt("retirement claim"));
        }
        Ok(record)
    }

    pub(super) async fn retired_host(
        &self,
        cut: &FleetSnapshot,
        node: NodeId,
    ) -> Result<FleetHostAuthorization> {
        self.host_record(cut, self.retired_record(cut, node.bytes()).await?)
    }
}
