// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An application index committed by the publication CAS. Neither the
//! index nor a watch result is authority to use a selected instance.
use super::*;
use cellule_logic::consensus::{NodeId, ProposalId};
use std::collections::BTreeMap;

type Candidates = BTreeMap<NodeId, ProposalId>;

impl FleetCatalog {
    async fn name_root(&self, head: &Head, key: &str) -> Result<Option<[u8; 32]>> {
        let Some(bytes) = self.inner.lookup(head.service_names, key).await? else {
            return Ok(None);
        };
        let bad = || FleetCatalogError::Corrupt("service name root");
        let root: [u8; 32] = bytes.try_into().map_err(|_| bad())?;
        if root == [0; 32] {
            return Err(bad());
        }
        Ok(Some(root))
    }

    pub(super) async fn index_service(
        &self,
        next: &mut Head,
        capability: [u8; 32],
        node: &str,
        boot: Option<[u8; 16]>,
    ) -> Result<()> {
        let key = hex::encode(capability);
        let root = self.name_root(next, &key).await?;
        let updated = self
            .inner
            .update(root, node, boot.map(|b| b.to_vec()), 0)
            .await?;
        next.service_names = self
            .inner
            .update(next.service_names, &key, updated.map(|r| r.to_vec()), 0)
            .await?;
        Ok(())
    }

    pub(crate) async fn service_candidates(
        &self,
        capability: [u8; 32],
        timeout: Duration,
    ) -> Result<(u64, Candidates)> {
        self.run(timeout, async {
            let cut = self.inner.current().await?;
            let root = self.name_root(&cut.head, &hex::encode(capability)).await?;
            let mut candidates = Candidates::new();
            let mut cursor = None;
            let bad = || FleetCatalogError::Corrupt("service candidate");
            if let Some(root) = root {
                loop {
                    let page = self.inner.scan(Some(root), cursor.as_ref(), 64).await?;
                    if page.entries.is_empty() {
                        return Err(bad());
                    }
                    for entry in page.entries {
                        if candidates.len() == 1024 {
                            return Err(FleetCatalogError::Limit);
                        }
                        let mut id = [0; 16];
                        hex::decode_to_slice(&entry.key, &mut id).map_err(|_| bad())?;
                        let node = NodeId::new(id).map_err(|_| bad())?;
                        let boot = ProposalId::new(entry.value.try_into().map_err(|_| bad())?)
                            .map_err(|_| bad())?;
                        if candidates.insert(node, boot).is_some() {
                            return Err(bad());
                        }
                    }
                    cursor = page.next;
                    if cursor.is_none() {
                        break;
                    }
                }
            }
            if candidates.len() > cut.discovery_service_count() as usize {
                return Err(bad());
            }
            Ok((cut.revision(), candidates))
        })
        .await
    }
}
